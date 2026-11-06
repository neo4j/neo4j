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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createAndApplyTransaction;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.creations;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.relationship;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.util.Arrays;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStorageEngine;
import org.neo4j.internal.blockformat.BlockStorageEngineForTest;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
@ExtendWith({LifeExtension.class, RandomExtension.class})
class RelationshipDeletionsTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private LifeSupport life;

    @Inject
    private RandomSupport random;

    private BlockStorageEngine storageEngine;

    @BeforeEach
    void start() throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        storageEngine = life.add(new BlockStorageEngineForTest.Builder(fs, layout, pageCache).build());
    }

    @Test
    void shouldSeeBothSidesOfAllDeletedRelationships() throws Exception {
        // given some data with relationships
        RelationshipData[] relationships = new RelationshipData[100];
        createAndApplyTransaction(storageEngine, (target, context, storeCursors) -> {
            long[] nodes = new long[10];
            for (int i = 0; i < nodes.length; i++) {
                long nodeId = context.reserveNode();
                target.visitCreatedNode(nodeId);
                nodes[i] = nodeId;
            }

            for (int i = 0; i < relationships.length; i++) {
                long startNodeId = random.among(nodes);
                long endNodeId = random.among(nodes);
                int type = random.nextInt(4);
                long relationshipId = context.reserveRelationship(startNodeId, endNodeId, type, true, true);
                relationships[i] = relationship(relationshipId, type, startNodeId, endNodeId);
            }
            target.visitRelationshipModifications(creations(relationships));
        });

        // when picking a couple of random relationships to delete
        RelationshipData[] relationshipsToDelete = random.selection(relationships, 10, relationships.length / 2, false);
        try (var deletions = new RelationshipDeletions(storageEngine.stores(), NULL_CONTEXT_FACTORY, INSTANCE)) {
            var relationshipBatch =
                    deletions.asRelationshipBatch(LongSets.immutable.of(Arrays.stream(relationshipsToDelete)
                            .mapToLong(RelationshipData::id)
                            .toArray()));

            // then
            MutableLongObjectMap<Observation> observations = LongObjectMaps.mutable.empty();
            Arrays.stream(relationshipsToDelete)
                    .forEach(relationship -> observations.put(relationship.id(), new Observation()));
            while (relationshipBatch.nextNode()) {
                var current = relationshipBatch.relationships();
                while (current.next()) {
                    observe(current, observations);
                }
            }
            assertThat(observations.size()).isZero();
        }
    }

    private void observe(
            BatchCollector.RelationshipIterator relationship, MutableLongObjectMap<Observation> observations) {
        var observation = observations.get(relationship.relationshipId());
        assertThat(observation).isNotNull();
        if (relationship.outgoing()) {
            assertThat(observation.observedAsOutgoing).isFalse();
            observation.observedAsOutgoing = true;
        }
        if (!relationship.outgoing() || relationship.nodeId() == relationship.otherNodeId()) {
            assertThat(observation.observedAsIncoming).isFalse();
            observation.observedAsIncoming = true;
        }
        if (observation.observedAsOutgoing && observation.observedAsIncoming) {
            observations.remove(relationship.relationshipId());
        }
    }

    private static class Observation {
        private boolean observedAsOutgoing;
        private boolean observedAsIncoming;
    }
}
