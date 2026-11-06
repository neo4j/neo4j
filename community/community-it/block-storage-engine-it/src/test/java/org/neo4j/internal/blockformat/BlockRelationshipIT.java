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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.graphdb.RelationshipType.withName;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.time.Clocks;
import org.neo4j.time.FakeClock;

public class BlockRelationshipIT extends BlockBaseIT {
    private final FakeClock clock = Clocks.fakeClock(Instant.now());

    @Override
    protected void configure(TestDatabaseManagementServiceBuilder builder) {
        builder.setClock(clock);
    }

    @Test
    void shouldAddPropertyToAnExistingRelationship() {
        // Given
        var relId = execute(tx -> tx.createNode()
                .createRelationshipTo(tx.createNode(), withName("rel"))
                .getElementId());

        // When
        run(tx -> tx.getRelationshipByElementId(relId).setProperty("key", "some value"));

        // Then
        var property = execute(
                txn -> txn.getRelationshipByElementId(relId).getProperty("key").toString());
        assertThat(property).isEqualTo("some value");
    }

    @Test
    void shouldHandleManyRelationships() {
        // Create the node that has a lot of incoming relationships to it
        var nodeId = execute(tx -> tx.createNode().getElementId());

        // Add one relationship at the time
        var rels = new String[1000];
        for (int i = 0; i < rels.length; i++) {
            // Create new node that has relationship to first node
            rels[i] = execute(
                            tx -> tx.createNode().createRelationshipTo(tx.getNodeByElementId(nodeId), withName("many")))
                    .getElementId();
        }

        // Should not be possible to delete here

        // Delete all the relationships
        for (String relId : rels) {
            run(tx -> tx.getRelationshipByElementId(relId).delete());
        }

        // Delete the node
        run(tx -> tx.getNodeByElementId(nodeId).delete());
    }

    @Test
    void shouldReuseLocalRelationshipIdOnceTombstoneIsObsolete() {
        var startNode = execute(tx -> tx.createNode().getElementId());
        var endNode = execute(tx -> tx.createNode().getElementId());

        long first = createRelationship(startNode, endNode);
        deleteRelationship(first);

        long second = createRelationship(startNode, endNode);
        assertThat(localId(second))
                .as("local id of a recently deleted relationship must not be reused")
                .isNotEqualTo(localId(first));
        deleteRelationship(second);

        clock.forward(Duration.ofSeconds(10));
        long third = createRelationship(startNode, endNode);
        assertThat(localId(third))
                .as("local id of a relationship deleted before all running transactions started should be reused")
                .isEqualTo(localId(first));
    }

    private long createRelationship(String startNode, String endNode) {
        return execute(tx -> tx.getNodeByElementId(startNode)
                .createRelationshipTo(tx.getNodeByElementId(endNode), withName("T"))
                .getId());
    }

    private void deleteRelationship(long relationshipId) {
        run(tx -> tx.getRelationshipById(relationshipId).delete());
    }

    private static int localId(long relationshipId) {
        assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
        return RelationshipId.LocalScheme.decode(relationshipId).localId(relationshipId);
    }
}
