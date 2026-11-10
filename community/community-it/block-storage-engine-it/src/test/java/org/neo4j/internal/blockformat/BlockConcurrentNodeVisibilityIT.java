/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.internal.blockformat;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.graphdb.RelationshipType.withName;
import static org.neo4j.test.Race.throwing;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.NotFoundException;
import org.neo4j.graphdb.Path;
import org.neo4j.graphdb.Relationship;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.ResourceIterable;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.TransientTransactionFailureException;
import org.neo4j.graphdb.traversal.Traverser;
import org.neo4j.graphdb.traversal.Uniqueness;
import org.neo4j.kernel.DeadlockDetectedException;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.DbmsExtension;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

// Deliberately does not set db_format: it runs on the default format (block) and on aligned when
// the test-aligned maven profile overrides the format via NEO4J_OVERRIDE_STORE_FORMAT.
@DbmsExtension
@RandomSupportExtension
class BlockConcurrentNodeVisibilityIT {
    private static final Label LABEL = Label.label("Node");
    private static final RelationshipType CONNECTED = withName("CONNECTED");
    private static final String PROPERTY = "name";
    private static final int LEAVES = 50;
    private static final int EDGES_PER_WRITE = 10;
    private static final int WRITERS = 2;
    private static final int READERS = 4;
    private static final int FIXED = 20;

    @Inject
    private GraphDatabaseAPI db;

    @Inject
    private RandomSupport random;

    @Test
    void nodeCreatedTogetherWithRelationshipMustNotBeReachableBeforeItIsVisible() throws Throwable {
        long[] pool = new long[LEAVES + 1];
        try (Transaction tx = db.beginTx()) {
            Node hub = tx.createNode(LABEL);
            hub.setProperty(PROPERTY, "hub");
            for (int i = 0; i < LEAVES; i++) {
                Node leaf = tx.createNode(LABEL);
                leaf.setProperty(PROPERTY, "leaf" + i);
                leaf.createRelationshipTo(hub, CONNECTED);
                pool[i] = leaf.getId();
            }
            pool[LEAVES] = hub.getId();
            tx.commit();
        }
        long hubId = pool[LEAVES];

        AtomicReference<NotFoundException> anomaly = new AtomicReference<>();
        Race race = new Race().withMaxDuration(10, SECONDS).withEndCondition(() -> anomaly.get() != null);
        race.addContestants(WRITERS, i -> {
            Random rng = new Random(random.seed() + i);
            return throwing(() -> write(pool, rng));
        });
        race.addContestants(READERS, throwing(() -> read(hubId, anomaly)));
        race.go();

        assertThat(anomaly.get())
                .as("traversal reached a node via a visible relationship, but the node record was not visible.")
                .isNull();
    }

    @Test
    void nodeDeletedWithRelationshipMustNotBeReachableAfterItIsDeleted() throws Throwable {
        long[] fixed = new long[FIXED];
        try (Transaction tx = db.beginTx()) {
            for (int i = 0; i < FIXED; i++) {
                Node node = tx.createNode(LABEL);
                node.setProperty(PROPERTY, "fixed" + i);
                fixed[i] = node.getId();
            }
            tx.commit();
        }

        AtomicReference<NotFoundException> anomaly = new AtomicReference<>();
        Race race = new Race().withMaxDuration(10, SECONDS).withEndCondition(() -> anomaly.get() != null);
        race.addContestant(throwing(() -> createThenDeleteCycle(fixed)));
        race.addContestants(READERS, throwing(() -> readRelationshipsOf(fixed, anomaly)));
        race.go();

        assertThat(anomaly.get())
                .as("a relationship remained visible after the node it points to was deleted.")
                .isNull();
    }

    // One cycle per transaction pair: first attach one temp node to each fixed node, then detach-delete all
    // the temp nodes and the new relationships.
    private void createThenDeleteCycle(long[] fixed) {
        try (Transaction tx = db.beginTx()) {
            for (long fixedId : fixed) {
                Node tempNode = tx.createNode(LABEL);
                tempNode.setProperty(PROPERTY, "tempNode");
                tx.getNodeById(fixedId).createRelationshipTo(tempNode, CONNECTED);
            }
            tx.commit();
        }
        try (Transaction tx = db.beginTx()) {
            for (long fixedId : fixed) {
                Node fixedNode = tx.getNodeById(fixedId);
                List<Node> tempNodes = new ArrayList<>();
                try (ResourceIterable<Relationship> rels = fixedNode.getRelationships(CONNECTED)) {
                    rels.forEach(rel -> {
                        tempNodes.add(rel.getOtherNode(fixedNode));
                        rel.delete();
                    });
                }
                tempNodes.forEach(Node::delete);
            }
            tx.commit();
        }
    }

    private void readRelationshipsOf(long[] fixed, AtomicReference<NotFoundException> anomaly) {
        try (Transaction tx = db.beginTx()) {
            for (long fixedId : fixed) {
                Node fixedNode = tx.getNodeById(fixedId);
                try (ResourceIterable<Relationship> rels = fixedNode.getRelationships(Direction.BOTH, CONNECTED)) {
                    for (Relationship rel : rels) {
                        try {
                            rel.getOtherNode(fixedNode).getProperty(PROPERTY);
                        } catch (NotFoundException e) {
                            // Losing the race against a concurrent delete is accepted read-committed behaviour.
                            // What must not happen is that the relationship is still visible while the node it
                            // points to is already gone.
                            if (relationshipStillVisible(fixedNode, rel.getId())) {
                                anomaly.compareAndSet(null, e);
                            }
                            return;
                        }
                    }
                }
            }
            tx.commit();
        } catch (NotFoundException e) {
            anomaly.compareAndSet(null, e);
        } catch (TransientTransactionFailureException e) {
            // a rejected read with a retryable error is an acceptable outcome, ignore
        }
    }

    private static boolean relationshipStillVisible(Node fixedNode, long relationshipId) {
        try (ResourceIterable<Relationship> rels = fixedNode.getRelationships(CONNECTED)) {
            for (Relationship rel : rels) {
                if (rel.getId() == relationshipId) {
                    return true;
                }
            }
        }
        return false;
    }

    private void write(long[] pool, Random rng) {
        try (Transaction tx = db.beginTx()) {
            Node node = tx.createNode(LABEL);
            node.setProperty(PROPERTY, "writer");
            for (int i = 0; i < EDGES_PER_WRITE; i++) {
                node.createRelationshipTo(tx.getNodeById(pool[rng.nextInt(pool.length)]), CONNECTED);
            }
            tx.commit();
        } catch (DeadlockDetectedException e) {
            // writers contending on the same pool nodes may deadlock; retrying is fine
        }
    }

    private void read(long hubId, AtomicReference<NotFoundException> anomaly) {
        try (Transaction tx = db.beginTx()) {
            Traverser traverser = tx.traversalDescription()
                    .breadthFirst()
                    .relationships(CONNECTED, Direction.BOTH)
                    .uniqueness(Uniqueness.NODE_GLOBAL)
                    .traverse(tx.getNodeById(hubId));
            for (Path path : traverser) {
                path.endNode().getProperty(PROPERTY);
            }
            tx.commit();
        } catch (NotFoundException e) {
            anomaly.compareAndSet(null, e);
        } catch (TransientTransactionFailureException e) {
            // a rejected read with a retryable error is an acceptable outcome, ignore
        }
    }
}
