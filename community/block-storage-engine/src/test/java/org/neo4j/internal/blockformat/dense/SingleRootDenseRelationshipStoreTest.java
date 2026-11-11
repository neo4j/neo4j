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
package org.neo4j.internal.blockformat.dense;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.test.utils.PageCacheConfig.config;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.neo4j.annotations.documented.ReporterFactories;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@RandomSupportExtension
class SingleRootDenseRelationshipStoreTest {
    private static final int TYPES = 4;
    private static final BlockFormatVersion VERSION =
            BlockLayoutVersion_V1.INSTANCE.latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);

    @RegisterExtension
    static PageCacheSupportExtension pageCacheExtension = new PageCacheSupportExtension(config().withPageSize(512));

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private SingleRootDenseRelationshipStore store;
    private List<Rel> relationships;
    private List<Rel> deleted;

    @BeforeEach
    void createStore() throws IOException {
        store = new SingleRootDenseRelationshipStore(
                "db",
                pageCache,
                directory.getFileSystem(),
                new StoreFile(directory.file("dense")),
                immediate(),
                false,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                Config.defaults(),
                CursorAccessPatternTracer.NO_TRACING,
                Sets.immutable.empty(),
                BlockLayoutVersion_V1.INSTANCE,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                false);
        var all = randomRelationships();
        deleted = all.subList(0, all.size() / 5);
        relationships = all.subList(deleted.size(), all.size());
        insert(all);
        delete(deleted);
    }

    @AfterEach
    void closeStore() throws IOException {
        store.close();
    }

    @Test
    void shouldNotHavePrefetchableRoots() {
        assertThat(store.prefetchableRoots()).isFalse();
    }

    @Test
    void shouldGetRelationshipsOfEachTypeAndDirection() throws IOException {
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            relationshipsByNode().forEach((nodeId, nodeRels) -> {
                for (int type = ANY_RELATIONSHIP_TYPE; type < TYPES; type++) {
                    for (var direction : Direction.values()) {
                        assertGetRelationships(cursor, nodeId, nodeRels, type, direction, NULL);
                    }
                }
            });
        }
    }

    @Test
    void shouldGetRelationshipsToEachNeighbour() throws IOException {
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            relationshipsByNode().forEach((nodeId, nodeRels) -> {
                for (var rel : nodeRels) {
                    for (var direction : Direction.values()) {
                        // BOTH to the node itself returns each loop twice, fixed separately
                        if (direction != Direction.BOTH || rel.neighbourNodeId != nodeId) {
                            assertGetRelationships(cursor, nodeId, nodeRels, rel.type, direction, rel.neighbourNodeId);
                        }
                    }
                }
            });
        }
    }

    @Test
    void shouldGetEachRelationship() throws IOException {
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            for (var rel : relationships) {
                assertThat(getRelationship(cursor, rel)).containsExactly(rel);
            }
            for (var rel : deleted) {
                assertThat(getRelationship(cursor, rel)).isEmpty();
            }
        }
    }

    @Test
    void shouldVisitRelationshipsOfEachNodeAndAll() {
        relationshipsByNode()
                .forEach((nodeId, nodeRels) ->
                        assertThat(visit(nodeId)).as("node %d", nodeId).containsExactlyInAnyOrderElementsOf(nodeRels));
        assertThat(visitAll()).containsExactlyInAnyOrderElementsOf(relationships);
    }

    @Test
    void shouldPassConsistencyCheck() {
        assertThat(store.consistencyCheck(ReporterFactories.throwingReporterFactory(), NULL_CONTEXT_FACTORY, 1))
                .isTrue();
    }

    private List<Rel> randomRelationships() {
        var rels = new ArrayList<Rel>();
        for (int i = 0; i < 400; i++) {
            long nodeId = random.nextLong(1L << 36);
            int degree = i % 20 == 0 ? random.nextInt(50, 150) : random.nextInt(1, 4);
            for (int j = 0; j < degree; j++) {
                rels.add(randomRelationship(nodeId, rels.size()));
            }
        }
        Collections.shuffle(rels, random.random());
        return rels;
    }

    private Rel randomRelationship(long nodeId, long relationshipId) {
        var direction = random.among(RelationshipDirection.values());
        long neighbourNodeId = direction == RelationshipDirection.LOOP ? nodeId : random.nextLong(1L << 36);
        return new Rel(nodeId, random.nextInt(TYPES), direction, neighbourNodeId, relationshipId);
    }

    private void insert(List<Rel> rels) throws IOException {
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            for (var rel : rels) {
                updater.insertRelationship(
                        rel.compactRelationshipId(),
                        rel.nodeId,
                        rel.type,
                        rel.neighbourNodeId,
                        rel.outgoing(),
                        VERSION,
                        BlockByteBuffer.allocate(32),
                        false);
            }
        }
    }

    private void delete(List<Rel> rels) throws IOException {
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            for (var rel : rels) {
                updater.deleteRelationship(
                        rel.compactRelationshipId(), rel.nodeId, rel.type, rel.neighbourNodeId, rel.outgoing());
            }
        }
    }

    private Map<Long, List<Rel>> relationshipsByNode() {
        return relationships.stream().collect(Collectors.groupingBy(Rel::nodeId));
    }

    private void assertGetRelationships(
            DenseRelationshipCursor cursor,
            long nodeId,
            List<Rel> nodeRels,
            int type,
            Direction direction,
            long neighbourNodeId) {
        store.getRelationships(cursor, nodeId, type, direction, neighbourNodeId, false, true);
        assertThat(read(cursor))
                .as("node %d type %d %s neighbour %d", nodeId, type, direction, neighbourNodeId)
                .containsExactlyInAnyOrderElementsOf(nodeRels.stream()
                        .filter(rel -> rel.matches(type, direction, neighbourNodeId))
                        .toList());
    }

    private List<Rel> getRelationship(DenseRelationshipCursor cursor, Rel rel) {
        var direction = rel.outgoing() ? Direction.OUTGOING : Direction.INCOMING;
        store.getRelationship(cursor, rel.nodeId, rel.type, direction, rel.neighbourNodeId, rel.relationshipId, true);
        return read(cursor);
    }

    private List<Rel> visit(long nodeId) {
        var visited = new ArrayList<Rel>();
        store.visitAllRelationships(nodeId, NULL_CONTEXT, collectingVisitor(visited));
        return visited;
    }

    private List<Rel> visitAll() {
        var visited = new ArrayList<Rel>();
        store.visitAllRelationships(NULL_CONTEXT, collectingVisitor(visited));
        return visited;
    }

    private static List<Rel> read(DenseRelationshipCursor cursor) {
        var result = new ArrayList<Rel>();
        while (cursor.next()) {
            result.add(new Rel(
                    cursor.originNodeId(),
                    cursor.type(),
                    cursor.direction(),
                    cursor.neighbourNodeId(),
                    cursor.relationshipId()));
        }
        return result;
    }

    private static DenseRelationshipStore.DenseRelationshipVisitor collectingVisitor(List<Rel> visited) {
        return (relationshipId, nodeId, type, neighbourId, direction, properties, offloaded, keySize, valueSize) ->
                !visited.add(new Rel(nodeId, type, direction, neighbourId, relationshipId));
    }

    private record Rel(
            long nodeId, int type, RelationshipDirection direction, long neighbourNodeId, long relationshipId) {
        boolean matches(int type, Direction direction, long neighbourNodeId) {
            return (type == ANY_RELATIONSHIP_TYPE || this.type == type)
                    && this.direction.matches(direction)
                    && (neighbourNodeId == NULL || this.neighbourNodeId == neighbourNodeId);
        }

        boolean outgoing() {
            return direction != RelationshipDirection.INCOMING;
        }

        long compactRelationshipId() {
            return RelationshipId.toCompact(relationshipId);
        }
    }
}
