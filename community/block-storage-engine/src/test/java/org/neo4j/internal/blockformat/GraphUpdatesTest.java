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

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.MinimalTestBlockTransactionApplier.NO_MONITOR;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdGeneratorSupplier;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.EmptyLogTailMetadata;

@EphemeralPageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
class GraphUpdatesTest {
    private static final int DENSE_TYPE = 0;
    private static final int SPARSE_TYPE = MutableRelationshipsTest.getFilterTrueNegativeFor(DENSE_TYPE);

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private RandomSupport random;

    @Inject
    private LifeSupport life;

    private Stores stores;
    private BlockCachedStoreCursors storeCursors;
    private IdGeneratorSupplier idGeneratorSupplier;
    private LogMetadataProvider logMetadataProvider;
    private RelationshipIdCache relationshipIdCache;

    @BeforeEach
    void startStore() throws IOException {
        final var config = Config.defaults();
        final var logTailMetadata = new EmptyLogTailMetadata(config);
        logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        stores = life.add(blockStoresForLatestKernelVersion(
                        fs, BlockDatabaseLayout.ofFlat(directory.directory("db")), pageCache, logMetadataProvider)
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .build());
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(),
                                stores.getLogMetadataProvider().kernelVersion())
                        .build())
                .reset();
        storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        life.add(new LifecycleAdapter() {
            @Override
            public void shutdown() throws Exception {
                storeCursors.close();
                super.shutdown();
            }
        });
        idGeneratorSupplier = stores.idGeneratorSupplier;
        relationshipIdCache =
                new RelationshipIdCache(stores, NO_TRACING, TimestampTombstonesFormat.forTesting(0L, 1L), INSTANCE);
        relationshipIdCache.initialize(NULL_CONTEXT, storeCursors);
    }

    @AfterEach
    void closeRelationshipIdCache() {
        relationshipIdCache.close();
    }

    // TODO: Move to MutableNodeDataTest
    @Test
    void shouldCreateAndDeleteNodeProperties() throws ConstraintViolationTransactionFailureException {
        long nodeId = 0;
        {
            GraphUpdates updates = newGraphUpdates();
            updates.create(nodeId);
            extractAndApplyUpdates(updates, NO_MONITOR);
        }

        int maxPropertyKeys = 20;
        Integer[] propertyKeys = new Integer[maxPropertyKeys];
        for (int i = 0; i < propertyKeys.length; i++) {
            propertyKeys[i] = 1 << i;
        }
        BitSet existing = new BitSet();
        for (int i = 0; i < 1_000; i++) {
            GraphUpdates updates = newGraphUpdates();
            int numChanges = random.nextInt(1, 10);
            List<StorageProperty> added = new ArrayList<>();
            MutableIntSet removed = IntSets.mutable.empty();
            for (int propertyKey : random.selection(propertyKeys, numChanges, numChanges, false)) {
                if (existing.get(propertyKey)) {
                    removed.add(propertyKey);
                    existing.clear(propertyKey);
                } else {
                    added.add(randomPropertyValue(propertyKey));
                    existing.set(propertyKey);
                }
            }
            updates.updateNodeProperties(nodeId, added, removed);
            extractAndApplyUpdates(updates, NO_MONITOR);
        }
    }

    @Test
    void shouldGhostWriteX1OfBothDenseNodes() throws ConstraintViolationTransactionFailureException {
        long denseA = denseNode();
        long denseB = denseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(denseA, denseB);
        updates.lockNodesIfBothDense(denseB, denseA);
        createRelationship(updates, denseA, DENSE_TYPE, denseB);
        assertThat(ghostWritePages(extractUpdates(updates))).containsExactlyInAnyOrder(x1Page(denseA), x1Page(denseB));
    }

    @Test
    void shouldGhostWriteX1OfSingleDenseNode() throws ConstraintViolationTransactionFailureException {
        long dense = denseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(dense, dense);
        createRelationship(updates, dense, DENSE_TYPE, createNode(updates));
        assertThat(ghostWritePages(extractUpdates(updates))).containsExactly(x1Page(dense));
    }

    @Test
    void shouldGhostWriteX1WithoutRelationshipChange() throws ConstraintViolationTransactionFailureException {
        long denseA = denseNode();
        long denseB = denseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(denseA, denseB);
        createNode(updates);
        assertThat(ghostWritePages(extractUpdates(updates))).containsExactlyInAnyOrder(x1Page(denseA), x1Page(denseB));
    }

    @Test
    void shouldGhostWriteSharedX1PageOnce() throws ConstraintViolationTransactionFailureException {
        long[] dense = denseNodes(2);
        assertThat(x1Page(dense[0])).isEqualTo(x1Page(dense[1]));
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(dense[0], dense[1]);
        assertThat(ghostWritePages(extractUpdates(updates))).containsExactly(x1Page(dense[0]));
    }

    @Test
    void shouldNotGhostWriteX1IfOtherNodeIsSparse() throws ConstraintViolationTransactionFailureException {
        long dense = denseNode();
        long sparse = sparseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(dense, sparse);
        createRelationship(updates, dense, DENSE_TYPE, sparse);
        assertThat(ghostWritePages(extractUpdates(updates))).isEmpty();
    }

    @Test
    void shouldNotGhostWriteX1IfOtherNodeIsCreated() throws ConstraintViolationTransactionFailureException {
        long dense = denseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        long created = createNode(updates);
        updates.lockNodesIfBothDense(dense, created);
        createRelationship(updates, dense, DENSE_TYPE, created);
        assertThat(ghostWritePages(extractUpdates(updates))).isEmpty();
    }

    @Test
    void shouldNotGhostWriteX1ThatIsWritten() throws ConstraintViolationTransactionFailureException {
        long denseA = denseNode();
        long denseB = denseNode();
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.lockNodesIfBothDense(denseA, denseB);
        createRelationship(updates, denseA, SPARSE_TYPE, denseB);
        assertThat(ghostWritePages(extractUpdates(updates))).isEmpty();
    }

    @Test
    void shouldGhostWriteX1OfNodeWithHugeOnlyUpdate() throws ConstraintViolationTransactionFailureException {
        long node = nodeWithProperties(3_000);
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.updateNodeProperties(node, List.of(intProperty(0, 1)), IntSets.immutable.empty());
        List<StorageCommand> commands = extractUpdates(updates);
        assertThat(nodeCommand(commands).hasHugeProperties).isTrue();
        assertThat(nodeCommand(commands).x1).isNull();
        assertThat(commands).hasExactlyElementsOfTypes(BlockCommand.GhostWrite.class, NodeCommand.class);
        assertThat(ghostWritePages(commands)).containsExactly(x1Page(node));
    }

    @Test
    void shouldGhostWriteX1OfNodeWithXdOnlyUpdate() throws ConstraintViolationTransactionFailureException {
        long node = nodeWithProperties(20);
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.updateNodeProperties(node, List.of(intProperty(0, 0xFE000000)), IntSets.immutable.empty());
        List<StorageCommand> commands = extractUpdates(updates);
        assertThat(nodeCommand(commands).hasHugeProperties).isFalse();
        assertThat(nodeCommand(commands).xd).isNotNull();
        assertThat(nodeCommand(commands).x1).isNull();
        assertThat(commands).hasExactlyElementsOfTypes(BlockCommand.GhostWrite.class, NodeCommand.class);
        assertThat(ghostWritePages(commands)).containsExactly(x1Page(node));
    }

    @Test
    void shouldNotGhostWriteX1OfNodeUpdateThatWritesX1() throws ConstraintViolationTransactionFailureException {
        long node = nodeWithProperties(1);
        GraphUpdates updates = newMultiVersionGraphUpdates();
        updates.updateNodeProperties(node, List.of(intProperty(0, 1)), IntSets.immutable.empty());
        List<StorageCommand> commands = extractUpdates(updates);
        assertThat(nodeCommand(commands).x1).isNotNull();
        assertThat(ghostWritePages(commands)).isEmpty();
    }

    private static List<StorageCommand> extractUpdates(GraphUpdates updates)
            throws ConstraintViolationTransactionFailureException {
        List<StorageCommand> commands = new ArrayList<>();
        updates.extractUpdates(commands::add);
        return commands;
    }

    private static long[] ghostWritePages(List<StorageCommand> commands) {
        return commands.stream()
                .filter(BlockCommand.GhostWrite.class::isInstance)
                .mapToLong(command -> ((BlockCommand.GhostWrite) command).pageId)
                .toArray();
    }

    private static NodeCommand nodeCommand(List<StorageCommand> commands) {
        return commands.stream()
                .filter(NodeCommand.class::isInstance)
                .map(NodeCommand.class::cast)
                .findFirst()
                .orElseThrow();
    }

    private long x1Page(long nodeId) {
        return stores.x1Store.idPage(nodeId);
    }

    private static StorageProperty intProperty(int key, int value) {
        return new PropertyKeyValue(key, Values.intValue(value));
    }

    private long nodeWithProperties(int count) throws ConstraintViolationTransactionFailureException {
        GraphUpdates updates = newGraphUpdates();
        long nodeId = createNode(updates);
        List<StorageProperty> properties = new ArrayList<>();
        for (int key = 0; key < count; key++) {
            properties.add(intProperty(key, 0xFF000000 + key));
        }
        updates.updateNodeProperties(nodeId, properties, IntSets.immutable.empty());
        extractAndApplyUpdates(updates, NO_MONITOR);
        return nodeId;
    }

    private long denseNode() throws ConstraintViolationTransactionFailureException {
        return denseNodes(1)[0];
    }

    private long[] denseNodes(int count) throws ConstraintViolationTransactionFailureException {
        return nodesWithRelationships(count, MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 10);
    }

    private long sparseNode() throws ConstraintViolationTransactionFailureException {
        return nodesWithRelationships(1, 1)[0];
    }

    private long[] nodesWithRelationships(int count, int relationshipsPerNode)
            throws ConstraintViolationTransactionFailureException {
        GraphUpdates updates = newGraphUpdates();
        long[] nodeIds = new long[count];
        for (int i = 0; i < count; i++) {
            nodeIds[i] = createNode(updates);
        }
        for (long nodeId : nodeIds) {
            for (int i = 0; i < relationshipsPerNode; i++) {
                createRelationship(updates, nodeId, DENSE_TYPE, createNode(updates));
            }
        }
        extractAndApplyUpdates(updates, NO_MONITOR);
        return nodeIds;
    }

    private long createNode(GraphUpdates updates) {
        long nodeId = stores.x1Store.idGenerator().nextId(NULL_CONTEXT);
        updates.create(nodeId);
        return nodeId;
    }

    private void createRelationship(GraphUpdates updates, long startNode, int type, long endNode) {
        long relationshipId = stores.relationshipIdGenerator()
                .reserveId(
                        startNode,
                        endNode,
                        type,
                        ResourceLocker.IGNORE,
                        LockTracer.NONE,
                        relationshipIdCache,
                        !stores.x1Store.exists(storeCursors, startNode),
                        !stores.x1Store.exists(storeCursors, endNode),
                        NULL_CONTEXT);
        updates.createRelationship(relationshipId, type, startNode, endNode, emptyList());
    }

    private StorageProperty randomPropertyValue(int propertyKey) {
        return new PropertyKeyValue(propertyKey, random.nextValue());
    }

    private GraphUpdates newGraphUpdates() {
        return newGraphUpdates(false);
    }

    private GraphUpdates newMultiVersionGraphUpdates() {
        return newGraphUpdates(true);
    }

    private GraphUpdates newGraphUpdates(boolean multiversion) {
        var tombstones = TimestampTombstonesFormat.forTesting(0L, 1L);
        return BlockCommandReaderFactory.INSTANCE
                .get(logMetadataProvider.kernelVersion())
                .instantiateGraphUpdates(
                        stores,
                        new CommitSerializationBuffers(stores),
                        tombstones,
                        INSTANCE,
                        NULL_CONTEXT,
                        storeCursors,
                        new BlockTransactionIdSequenceProvider(idGeneratorSupplier),
                        multiversion);
    }

    private void extractAndApplyUpdates(GraphUpdates updates, BlockCommand.Dispatcher monitor)
            throws ConstraintViolationTransactionFailureException {
        try (MinimalTestBlockTransactionApplier applier =
                new MinimalTestBlockTransactionApplier(stores, monitor, storeCursors, logMetadataProvider)) {
            updates.extractUpdates(applier);
        }
    }
}
