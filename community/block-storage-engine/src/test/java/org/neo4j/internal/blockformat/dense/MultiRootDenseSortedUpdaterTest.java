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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
@ExtendWith(RandomExtension.class)
class MultiRootDenseSortedUpdaterTest {
    private static final KernelVersion KERNEL_VERSION = LatestVersions.LATEST_KERNEL_VERSION;
    private static final int NODES = 60;
    private static final long NODE = 42;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldReadBackTheSameAsTheOrdinaryUpdater(boolean singleThreadedApply) throws Exception {
        List<Node> nodes = randomNodes();
        List<String> loaded = write("loaded", nodes, true, true, singleThreadedApply);
        List<String> notLoaded = write("not-loaded", nodes, true, false, singleThreadedApply);
        List<String> ordinary = write("ordinary", nodes, false, true, singleThreadedApply);
        assertThat(loaded).containsExactlyElementsOf(ordinary);
        assertThat(notLoaded).containsExactlyElementsOf(ordinary);
    }

    @Test
    void shouldRefuseAKeyBelowTheLastOneOfACreatedNode() throws Exception {
        assertRefused(
                (updater, version) -> {
                    insert(updater, version, 2, 500);
                    insert(updater, version, 1, 501);
                },
                IllegalArgumentException.class,
                "A sorted load requires keys in ascending order, but got Relationship{type:1,OUTGOING,501,id:112} after "
                        + "Relationship{type:2,OUTGOING,500,id:112}");
    }

    @Test
    void shouldRefuseADeleteFromACreatedNode() throws Exception {
        assertRefused(
                (updater, version) -> {
                    insert(updater, version, 1, 500);
                    updater.deleteRelationship(RelationshipId.toCompact(7), NODE, 1, 500, true);
                },
                UnsupportedOperationException.class,
                "A sorted load only adds entries");
    }

    private void assertRefused(Writes writes, Class<? extends Throwable> type, String message) throws Exception {
        var life = new LifeSupport();
        try {
            Stores stores = blockStoresForLatestKernelVersion(
                            directory.getFileSystem(), BlockDatabaseLayout.ofFlat(directory.homePath()), pageCache)
                    .with(Config.defaults(GraphDatabaseInternalSettings.dense_relationships_store_sorted_load, true))
                    .build();
            life.add(stores);
            life.start();
            BlockFormatVersion version = stores.layoutVersion().latestSupportedVersion(KERNEL_VERSION);
            try (var updater = stores.denseStore.newSortedUpdater(NULL_CONTEXT)) {
                updater.createDenseNode(NODE);
                assertThatThrownBy(() -> writes.write(updater, version))
                        .isInstanceOf(type)
                        .hasMessageContaining(message);
            }
        } finally {
            life.shutdown();
        }
    }

    private static void insert(DenseRelationshipUpdater updater, BlockFormatVersion version, int type, long other)
            throws IOException {
        updater.insertRelationship(
                RelationshipId.toCompact(7),
                NODE,
                type,
                other,
                true,
                version,
                BlockByteBuffer.wrap(new byte[0]),
                false);
    }

    private interface Writes {
        void write(DenseRelationshipUpdater updater, BlockFormatVersion version) throws Exception;
    }

    private List<String> write(
            String name, List<Node> nodes, boolean sortedUpdater, boolean sortedLoad, boolean singleThreadedApply)
            throws Exception {
        var life = new LifeSupport();
        try {
            Config config =
                    Config.defaults(GraphDatabaseInternalSettings.dense_relationships_store_sorted_load, sortedLoad);
            Stores stores = blockStoresForLatestKernelVersion(
                            directory.getFileSystem(),
                            BlockDatabaseLayout.ofFlat(directory.homePath().resolve(name)),
                            pageCache)
                    .with(config)
                    .withSingleThreadedApply(singleThreadedApply)
                    .build();
            life.add(stores);
            life.start();
            DenseRelationshipStore store = stores.denseStore;
            BlockFormatVersion version = stores.layoutVersion().latestSupportedVersion(KERNEL_VERSION);

            // Some nodes exist before, and are written to by an updater which did not create them
            try (var updater = store.newUpdater(NULL_CONTEXT)) {
                for (Node node : nodes) {
                    if (node.createdBefore) {
                        updater.createDenseNode(node.id);
                    }
                }
            }

            int threads = singleThreadedApply ? 1 : 4;
            AtomicInteger next = new AtomicInteger();
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    futures.add(executor.submit(() -> {
                        // one updater per thread, as the import has, each writing a number of nodes one after another
                        try (var updater =
                                sortedUpdater ? store.newSortedUpdater(NULL_CONTEXT) : store.newUpdater(NULL_CONTEXT)) {
                            int i;
                            while ((i = next.getAndIncrement()) < nodes.size()) {
                                Node node = nodes.get(i);
                                if (!node.createdBefore) {
                                    updater.createDenseNode(node.id);
                                }
                                for (Rel rel : node.rels) {
                                    if (rel.delete) {
                                        updater.deleteRelationship(
                                                RelationshipId.toCompact(rel.id),
                                                node.id,
                                                rel.type,
                                                rel.other,
                                                rel.outgoing);
                                    } else {
                                        updater.insertRelationship(
                                                RelationshipId.toCompact(rel.id),
                                                node.id,
                                                rel.type,
                                                rel.other,
                                                rel.outgoing,
                                                version,
                                                BlockByteBuffer.wrap(rel.data),
                                                false);
                                    }
                                }
                            }
                        }
                        return null;
                    }));
                }
                for (Future<?> future : futures) {
                    future.get();
                }
            } finally {
                executor.shutdown();
            }

            List<String> problems = new CopyOnWriteArrayList<>();
            boolean consistent = store.consistencyCheck(
                    new ReporterFactory((proxy, method, args) -> {
                        problems.add(method.getName() + " " + Arrays.toString(args));
                        return null;
                    }),
                    NULL_CONTEXT_FACTORY,
                    4,
                    ProgressMonitorFactory.NONE);
            assertThat(problems).isEmpty();
            assertThat(consistent).isTrue();

            List<String> contents = new ArrayList<>();
            for (Node node : nodes) {
                store.visitAllRelationships(
                        node.id,
                        NULL_CONTEXT,
                        (id, nodeId, type, other, direction, data, offloaded, keySize, valueSize) -> {
                            byte[] bytes = new byte[data.remaining()];
                            data.get(bytes);
                            contents.add(nodeId + " " + type + " " + direction + " " + other + " " + id + " "
                                    + Arrays.toString(bytes));
                            return false;
                        });
            }
            return contents;
        } finally {
            life.shutdown();
        }
    }

    private List<Node> randomNodes() {
        DenseLayout layout = new DenseLayout(BlockLayoutVersion_V1.INSTANCE);
        List<Node> nodes = new ArrayList<>();
        long relationshipId = 0;
        for (int n = 0; n < NODES; n++) {
            long nodeId = 1_000 + n * 7L;
            int count = n % 4 == 0 ? random.nextInt(2_000, 6_000) : random.nextInt(0, 200);
            List<Rel> rels = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long other = random.nextInt(10) == 0 ? nodeId : random.nextLong(0, 1_000_000);
                byte[] data = new byte[random.nextInt(0, 60)];
                random.nextBytes(data);
                rels.add(new Rel(relationshipId++, random.nextInt(0, 5), other, random.nextBoolean(), data, false));
            }
            Random order = new Random(random.nextLong());
            rels.sort((a, b) -> layout.compare(a.key(nodeId), b.key(nodeId)));
            boolean createdBefore = n % 3 == 1;
            Node node = new Node(nodeId, rels, createdBefore);
            // a sorted load takes a node's keys in order, and a key equal to the last one overwrites it
            int shape = createdBefore ? n % 4 : n % 5 == 0 ? 3 : 0;
            switch (shape) {
                case 1 -> {
                    // one relationship out of order
                    if (rels.size() > 2) {
                        Collections.swap(rels, order.nextInt(rels.size() / 2), rels.size() - 1);
                    }
                }
                case 2 -> {
                    // a relationship deleted after it was inserted
                    if (!rels.isEmpty()) {
                        int victim = order.nextInt(rels.size());
                        rels.add(
                                order.nextInt(victim + 1, rels.size() + 1),
                                rels.get(victim).deleted());
                    }
                }
                case 3 -> {
                    // the same relationship twice
                    if (!rels.isEmpty()) {
                        int at = order.nextInt(rels.size());
                        rels.add(at, rels.get(at));
                    }
                }
                default -> {}
            }
            nodes.add(node);
        }
        Collections.shuffle(nodes, random.random());
        return nodes;
    }

    record Node(long id, List<Rel> rels, boolean createdBefore) {}

    record Rel(long id, int type, long other, boolean outgoing, byte[] data, boolean delete) {
        DenseKey key(long nodeId) {
            return new DenseKey()
                    .initialize(
                            nodeId,
                            type,
                            outgoing ? Direction.OUTGOING : Direction.INCOMING,
                            other,
                            RelationshipId.toCompact(id));
        }

        Rel deleted() {
            return new Rel(id, type, other, outgoing, data, true);
        }
    }
}
