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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.neo4j.graphdb.RelationshipType.withName;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.values.storable.RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Entity;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.NotFoundException;
import org.neo4j.graphdb.Relationship;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.ResourceIterable;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.graphdb.Transaction;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.kernel.DeadlockDetectedException;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.test.Race;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.values.storable.Value;

class BlockConcurrentWritesIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("Dude");
    private static final String PROPERTY_KEY = "name";

    /**
     * Used to expose an issue in BlockTransactionApplier regarding applying big values.
     */
    @Test
    void shouldWriteIndexedArrayValueUpdatesConcurrently() {
        // given
        createIndex();
        ConcurrentMap<String, Value> expectedNames = new ConcurrentHashMap<>();

        // when
        Race race = new Race().withEndCondition(() -> false);
        race.addContestants(
                8,
                i -> {
                    RandomValues.Configuration rngConfig = selectStorageEngineDependentConfigurationBuilder(blockDb)
                            .stringMaxLength(100)
                            .arrayMaxLength(10)
                            .maxVectorNumBytes(RandomValues.MAX_NUM_BYTES_IN_INDEX_KEY)
                            .build();
                    RandomValues rng = RandomValues.create(new Random(random.seed() + i), rngConfig);
                    return () -> {
                        float randomValue = rng.nextFloat();
                        try (Transaction tx = beginTx()) {
                            if (randomValue < 0.3) { // Create node
                                Node node = tx.createNode(LABEL);
                                Value name = setNodeName(rng, node);
                                expectedNames.put(node.getElementId(), name);
                            } else if (randomValue < 0.8) { // Set node property
                                Node node = randomExistingNode(tx, rng);
                                safeNodeOperation(node, n -> {
                                    Value name = setNodeName(rng, n);
                                    expectedNames.put(n.getElementId(), name);
                                });
                            } else { // Delete node
                                Node node = randomExistingNode(tx, rng);
                                safeNodeOperation(node, n -> {
                                    n.delete();
                                    expectedNames.remove(n.getElementId());
                                });
                            }
                            tx.commit();
                        }
                    };
                },
                500);
        race.goUnchecked();

        // then
        try (Transaction tx = beginTx()) {
            expectedNames.forEach((nodeId, nameValue) -> {
                Object name = nameValue.asObject();
                Node nodeToLookFor = tx.getNodeByElementId(nodeId);

                // Check node itself
                assertThat(nodeToLookFor.getProperty(PROPERTY_KEY)).isEqualTo(name);

                // Check index
                try (ResourceIterator<Node> indexedNodes = tx.findNodes(LABEL, PROPERTY_KEY, name)) {
                    boolean found = false;
                    while (indexedNodes.hasNext()) {
                        if (indexedNodes.next().equals(nodeToLookFor)) {
                            found = true;
                            break;
                        }
                    }
                    assertThat(found).isTrue();
                }
            });
        }
    }

    /*
     * Makes sure that bloom filter and GBP tree is applied in correct order.
     */
    @Test
    void growToDenseWhileReading() {
        var types = new RelationshipType[] {
            withName("test1"), withName("test2"), withName("test3"),
        };
        var numberOfRelationshipsPerType = MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 1;
        var race = new Race();
        var done = new AtomicBoolean();
        String nodeId;
        // Create the node
        try (var tx = beginTx()) {
            var node = tx.createNode(LABEL);
            nodeId = node.getElementId();
            tx.commit();
        }
        //
        race.withEndCondition(done::get);
        race.addContestant(() -> {
            // Writer. Add a relationship to the node in every transaction while reading
            for (var t = 0; t < types.length; t++) {
                for (var i = 0; i < numberOfRelationshipsPerType; i++) {
                    try (var tx = beginTx()) {
                        var node = tx.getNodeByElementId(nodeId);
                        var otherNode = tx.createNode(LABEL);
                        node.createRelationshipTo(otherNode, types[t]);
                        tx.commit();
                    }
                }
            }
            done.set(true);
        });
        var previousRelationships = new HashSet<String>();
        race.addContestant(() -> {
            // Reader. Read the growing list of relationships from the node.
            var currentRelationships = new HashSet<String>();
            try (var tx = beginTx()) {
                var node = tx.getNodeByElementId(nodeId);
                try (var rels = node.getRelationships()) {
                    for (var rel : rels) {
                        var id = rel.getElementId();
                        // Should not see relationship more than once.
                        assertThat(currentRelationships).doesNotContain(id);
                        currentRelationships.add(id);
                    }
                }
            }
            // Should have seen all the previous relationships. There might be new ones.
            assertThat(currentRelationships).containsAll(previousRelationships);
            previousRelationships.addAll(currentRelationships);
        });
        race.goUnchecked();
    }

    @Test
    void shouldHandleConcurrentIdReuseOfLocalIds() throws KernelException {
        MutableLongList nodes = LongLists.mutable.empty();
        RelationshipType type = withName("t");
        int typeId;

        try (var ktx = beginKtx()) {
            typeId = ktx.tokenWrite().relationshipTypeGetOrCreateForName(type.name());
            for (int i = 0; i < 4; i++) {
                nodes.add(ktx.dataWrite().nodeCreate());
            }
            ktx.commit();
        }
        var idReuses = new AtomicInteger();
        var race = new Race().withEndCondition(() -> idReuses.get() >= 1000);
        Set<Long> usedIds = ConcurrentHashMap.newKeySet();
        race.addContestants(3, throwing(() -> {
            try (var ktx = beginKtx()) {
                long from = random.among(nodes);
                if (random.nextBoolean()) {
                    long to = random.among(nodes);
                    long id = ktx.dataWrite().relationshipCreate(from, typeId, to);
                    if (!usedIds.add(id)) {
                        idReuses.incrementAndGet();
                    }
                } else {
                    try (var relationships =
                            relationships(ktx, from, RelationshipSelection.selection(typeId, Direction.BOTH))) {
                        if (relationships.next()) {
                            ktx.dataWrite().relationshipDelete(relationships.relationshipReference());
                        }
                    }
                }
                ktx.commit();
            } catch (NotFoundException ignored) {
            }
            idReuses.incrementAndGet();
        }));

        assertThatCode(race::go).doesNotThrowAnyException();
    }

    @Test
    void shouldCreateUniqueRelationshipIdsConcurrently() throws KernelException {
        MutableLongList nodeIds = LongLists.mutable.empty();
        List<RelationshipType> types = List.of(withName("foo"), withName("bar"));
        int[] typeIds = new int[types.size()];
        try (var ktx = beginKtx()) {
            ktx.tokenWrite()
                    .relationshipTypeGetOrCreateForNames(
                            types.stream().map(RelationshipType::name).toArray(String[]::new), typeIds);
            for (int i = 0; i < 50; i++) {
                nodeIds.add(ktx.dataWrite().nodeCreate());
            }
            ktx.commit();
        }

        var txCount = new AtomicInteger();
        var mappedCount = new AtomicInteger();
        var localCount = new AtomicInteger();
        var race = new Race()
                .withEndCondition(() -> txCount.get() >= 10000 && mappedCount.get() > 100 && localCount.get() > 5000);
        Set<Long> relationships = ConcurrentHashMap.newKeySet();
        race.addContestants(10, throwing(() -> {
            List<Long> createdRels = new ArrayList<>();
            int numLocal = 0;
            int numMapped = 0;
            try (var ktx = beginKtx()) {
                var from = random.among(nodeIds);
                var to = random.among(nodeIds);
                int numOperations = random.nextInt(10) + 1;
                for (int i = 0; i < numOperations; i++) {
                    int type = random.among(typeIds);
                    long relId = ktx.dataWrite().relationshipCreate(from, type, to);
                    if (RelationshipId.isMapped(relId)) {
                        numMapped++;
                    } else {
                        numLocal++;
                    }

                    if (random.nextInt(1_000) == 0) {
                        throw DeadlockDetectedException.deadlockDetected("");
                    }

                    createdRels.add(relId);
                }
                ktx.commit();

                for (long relId : createdRels) {
                    assertThat(relationships.add(relId))
                            .as("%s should be unique but already existed", relId)
                            .isTrue();
                }
                txCount.incrementAndGet();
                mappedCount.addAndGet(numMapped);
                localCount.addAndGet(numLocal);
            } catch (DeadlockDetectedException e) {
                // It's OK, it could happen
            }
        }));

        race.addContestants(3, throwing(() -> {
            Long[] rels = relationships.toArray(new Long[0]);
            if (rels.length >= 1) {
                Long relId = random.among(rels);
                if (relationships.remove(relId)) {
                    try (var ktx = beginKtx()) {
                        ktx.dataWrite().relationshipDelete(relId);
                        ktx.commit();
                    }
                    txCount.incrementAndGet();
                }
            }
            Thread.sleep(3);
        }));

        race.goUnchecked();
    }

    @Test
    void shouldNotDeadlockRelPropertyUpdates() throws Throwable {
        List<String> nodes;
        String ad;
        String bc;
        String bd;
        String cd;
        RelationshipType t1 = withName("t1");
        RelationshipType t2 = withName("t2");

        try (var tx = beginTx()) {
            Node a = tx.createNode();
            Node b = tx.createNode();
            Node c = tx.createNode();
            Node d = tx.createNode();
            nodes = List.of(a.getElementId(), b.getElementId(), c.getElementId(), d.getElementId());

            ad = a.createRelationshipTo(d, t1).getElementId();
            bc = b.createRelationshipTo(c, t1).getElementId();
            bd = b.createRelationshipTo(d, t1).getElementId();
            cd = c.createRelationshipTo(d, t1).getElementId();
            tx.commit();
        }
        var txCount = new AtomicInteger();
        var deadlocks = new AtomicInteger();
        var race = new Race().withEndCondition(() -> txCount.get() >= 1000);
        race.addContestant(throwing(() -> {
            try (var tx = beginTx()) {
                int value = txCount.incrementAndGet();
                tx.getRelationshipByElementId(bc).setProperty(PROPERTY_KEY, value);
                tx.getRelationshipByElementId(cd).setProperty(PROPERTY_KEY, value);
                tx.commit();
            } catch (DeadlockDetectedException e) {
                deadlocks.incrementAndGet();
                throw e;
            }
        }));
        race.addContestant(throwing(() -> {
            try (var tx = beginTx()) {
                int value = txCount.incrementAndGet();
                tx.getRelationshipByElementId(ad).setProperty(PROPERTY_KEY, value);
                tx.getRelationshipByElementId(bd).setProperty(PROPERTY_KEY, value);
                tx.commit();
            } catch (DeadlockDetectedException e) {
                deadlocks.incrementAndGet();
                throw e;
            }
        }));
        race.addContestants(3, throwing(() -> {
            try (var tx = beginTx()) {
                Node from = tx.getNodeByElementId(random.among(nodes));
                if (random.nextBoolean()) {
                    Node to = tx.getNodeByElementId(random.among(nodes));
                    from.createRelationshipTo(to, t2);
                } else {
                    try (ResourceIterable<Relationship> relationships = from.getRelationships(t2)) {
                        relationships.stream().findAny().ifPresent(Entity::delete);
                    }
                }
                tx.commit();
            } catch (DeadlockDetectedException e) {
                deadlocks.incrementAndGet();
                throw e;
            } catch (NotFoundException ignored) {
            }
        }));

        race.go();
        assertThat(deadlocks).hasValue(0);
    }

    private void safeNodeOperation(Node node, Consumer<Node> action) {
        if (node != null) {
            try {
                action.accept(node);
            } catch (NotFoundException e) {
                // OK
            }
        }
    }

    private Value setNodeName(RandomValues rng, Node node) {
        Value value = rng.nextArray();
        node.setProperty(PROPERTY_KEY, value.asObject());
        return value;
    }

    private Node randomExistingNode(Transaction tx, RandomValues rng) {
        IdGeneratorFactory idGeneratorFactory = dependencies.resolveDependency(IdGeneratorFactory.class);
        IdGenerator idGenerator = idGeneratorFactory.get(BlockStoreIdType.X1);
        long highId = idGenerator.getHighId();
        if (highId == 0) {
            return null;
        }
        try {
            return tx.getNodeById(rng.nextLong(highId));
        } catch (NotFoundException e) {
            return null;
        }
    }

    private void createIndex() {
        try (Transaction tx = beginTx()) {
            tx.schema().indexFor(LABEL).on(PROPERTY_KEY).create();
            tx.commit();
        }
    }
}
