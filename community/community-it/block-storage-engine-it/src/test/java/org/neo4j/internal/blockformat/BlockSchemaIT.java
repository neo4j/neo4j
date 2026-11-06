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
import static org.neo4j.internal.helpers.collection.Iterators.filter;
import static org.neo4j.internal.helpers.collection.Iterators.single;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.util.concurrent.TimeUnit;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EntityType;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.schema.AnyTokens;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.kernel.api.IndexQueryConstraints;
import org.neo4j.internal.kernel.api.TokenPredicate;
import org.neo4j.internal.kernel.api.exceptions.TransactionFailureException;
import org.neo4j.internal.kernel.api.security.LoginContext;
import org.neo4j.internal.schema.IndexOrder;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.impl.api.index.IndexingService;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.schema.SimpleEntityTokenClient;
import org.neo4j.token.api.TokenConstants;

class BlockSchemaIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("Unique");
    private static final RelationshipType TYPE = RelationshipType.withName("Type");
    private static final String KEY = "name";

    @Test
    void shouldCreateAndActivateUniquenessConstraint() {
        // given
        run(tx -> {
            for (int i = 0; i < 10; i++) {
                tx.createNode(LABEL).setProperty(KEY, "name_" + i);
            }
        });

        // when
        run(tx -> tx.schema().constraintFor(LABEL).assertPropertyIsUnique(KEY).create());

        // then
        run(tx -> tx.schema().awaitIndexesOnline(10, TimeUnit.SECONDS));
    }

    @Test
    void shouldCreateAndActivateRelUniquenessConstraint() {
        // given
        run(tx -> {
            for (int i = 0; i < 10; i++) {
                Node node = tx.createNode();
                node.createRelationshipTo(node, TYPE).setProperty(KEY, "name_" + i);
            }
        });

        // when
        run(tx -> tx.schema().constraintFor(TYPE).assertPropertyIsUnique(KEY).create());

        // then
        run(tx -> tx.schema().awaitIndexesOnline(10, TimeUnit.SECONDS));
    }

    // TODO there should be one for NODE_KEY too, but that's enterprise. Time to create an
    // enterprise-it/block-storage-engine-it soon?

    @Test
    void shouldRebuildRelationshipTypeLookupIndexWithOnlyNodeIdsForOutgoingRelationshipTypes() throws KernelException {
        // given a db with data in it
        var relationshipTypes = new RelationshipType[] {
            RelationshipType.withName("T1"), RelationshipType.withName("T2"), RelationshipType.withName("T3")
        };
        try (var tx = blockDb.beginTx()) {
            var nodes = new Node[10];
            for (int i = 0; i < nodes.length; i++) {
                nodes[i] = tx.createNode();
            }
            int numRelationships = nodes.length * 2;
            for (int i = 0; i < numRelationships; i++) {
                var startNode = random.among(nodes);
                var endNode = random.among(nodes);
                startNode.createRelationshipTo(endNode, random.among(relationshipTypes));
            }
            tx.commit();
        }

        // when capturing the contents of the rel type lookup index and recreating that index
        var before = readRelationshipTypeLookupIndexContents(relationshipTypes);
        dropRelationshipTypeLookupIndex();
        createRelationshipTypeLookupIndex();
        awaitIndexPopulation();

        // then after rebuild it should have the same contents,
        // and also only node id/rel type combinations for outgoing relationships
        var after = readRelationshipTypeLookupIndexContents(relationshipTypes);
        assertThat(after).isEqualTo(before);
        assertHasOutgoingRelationships(after);
    }

    private void assertHasOutgoingRelationships(MutableIntObjectMap<LongSet> data) throws TransactionFailureException {
        try (var ktx = beginKtx()) {
            data.forEachKeyValue((relationshipTypeId, nodeIds) -> {
                try {
                    ktx.tokenRead().relationshipTypeName(relationshipTypeId);
                } catch (KernelException e) {
                    throw new RuntimeException(e);
                }
                nodeIds.forEach(nodeId -> assertThat(countRelationships(
                                ktx, nodeId, RelationshipSelection.selection(relationshipTypeId, Direction.OUTGOING)))
                        .isGreaterThan(0));
            });
        }
    }

    private void awaitIndexPopulation() {
        try (var tx = blockDb.beginTx()) {
            tx.schema().awaitIndexesOnline(1, TimeUnit.HOURS);
        }
    }

    private void createRelationshipTypeLookupIndex() {
        try (var tx = blockDb.beginTx()) {
            tx.schema().indexFor(AnyTokens.ANY_RELATIONSHIP_TYPES).create();
            tx.commit();
        }
    }

    private void dropRelationshipTypeLookupIndex() {
        try (var tx = blockDb.beginTx()) {
            Iterables.single(Iterables.filter(
                            tx.schema().getIndexes(),
                            index -> index.getIndexType() == IndexType.LOOKUP && index.isRelationshipIndex()))
                    .drop();
            tx.commit();
        }
    }

    private MutableIntObjectMap<LongSet> readRelationshipTypeLookupIndexContents(RelationshipType[] relationshipTypes)
            throws KernelException {
        var indexDataBeforeRebuild = IntObjectMaps.mutable.<LongSet>empty();
        try (var tx = blockDb.beginTransaction(KernelTransaction.Type.EXPLICIT, LoginContext.AUTH_DISABLED)) {
            var ktx = tx.kernelTransaction();
            var index = single(filter(
                    i -> i.schema().entityType() == EntityType.RELATIONSHIP
                            && i.schema().isAnyTokenSchemaDescriptor(),
                    ktx.schemaRead().indexesGetAll()));
            for (var relationshipType : relationshipTypes) {
                var typeId = ktx.tokenRead().relationshipType(relationshipType.name());
                if (typeId == TokenConstants.NO_TOKEN) {
                    continue;
                }
                var nodeIds = LongSets.mutable.empty();
                try (var tokenIndexReader = blockDb.getDependencyResolver()
                                .resolveDependency(IndexingService.class)
                                .getIndexProxy(index)
                                .newTokenReader();
                        var client = new SimpleEntityTokenClient(); ) {
                    tokenIndexReader.query(
                            client,
                            IndexQueryConstraints.ordered(IndexOrder.ASCENDING),
                            new TokenPredicate(typeId),
                            NULL_CONTEXT);
                    while (client.next()) {
                        nodeIds.add(client.reference);
                    }
                }
                indexDataBeforeRebuild.put(typeId, nodeIds);
            }
        }
        return indexDataBeforeRebuild;
    }
}
