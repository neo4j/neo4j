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

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createAndApplyTransactions;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.mutable.MutableLong;
import org.assertj.core.data.Percentage;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.ReadBehaviour;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipScanCursor;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStorageEngineForTest;
import org.neo4j.internal.blockformat.BlockStorageEngineForTest.Builder;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.SharedStore;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.LogTailMetadata;

@EphemeralPageCacheExtension
@RandomSupportExtension
class BlockBatchInputTest {
    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    // TODO: Should use pure page caches to avoid sporadic error
    @Inject
    PageCache setupPageCache;

    @Inject
    PageCache inputPageCache;

    @Inject
    RandomSupport random;

    private Config config;
    private LogTailMetadata logTailCapture;

    @BeforeEach
    void setup() {
        config = Config.defaults(GraphDatabaseSettings.neo4j_home, directory.homePath());
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(), KernelVersion.getLatestVersion(config))
                        .build())
                .reset();
    }

    @Test
    void nodes() throws Exception {
        // given
        var expectedNodes = List.of(
                NodeInput.id(1).label("one").property("a", 1),
                NodeInput.id(7),
                NodeInput.id(19).label("one").label("nine"));
        build(expectedNodes, List.of());

        // when
        var actualNodes = new ArrayList<InputEntity>();
        processInput(ReadBehaviour.INCLUSIVE_STRICT, false, Collector.STRICT, actualNodes, null);

        // then
        assertNodes(expectedNodes, actualNodes);
    }

    @Test
    void nodesFilteredOnLabels() throws Exception {
        // given
        var allNodes = List.of(
                NodeInput.id(1).label("one").label("two").property("a", 1),
                NodeInput.id(7).label("two"),
                NodeInput.id(19).label("one").label("nine"));
        build(allNodes, List.of());

        // when
        var expectedNodes = List.of(
                NodeInput.id(1).label("one").label("two").property("a", 1),
                NodeInput.id(7).label("two"));
        var actualNodes = new ArrayList<InputEntity>();
        processInput(filterOnNodeLabels("two"), false, Collector.STRICT, actualNodes, null);

        // then
        assertNodes(expectedNodes, actualNodes);
    }

    @Test
    void nodesFilteredOnProperties() throws Exception {
        // given
        var allNodes = List.of(
                NodeInput.id(1).label("one").label("two").property("a", 1),
                NodeInput.id(7).label("two").property("a", 2),
                NodeInput.id(19).label("one").label("nine"));
        build(allNodes, List.of());

        // when
        var expectedNodes = List.of(
                NodeInput.id(1).label("one").label("two").property("a", 1),
                NodeInput.id(7).label("two"),
                NodeInput.id(19).label("one").label("nine"));
        var actualNodes = new ArrayList<InputEntity>();
        processInput(filterOnNodeProperties("one", "a"), false, Collector.STRICT, actualNodes, null);

        // then
        assertNodes(expectedNodes, actualNodes);
    }

    @Test
    void relationships() throws Exception {
        // given
        var expectedRels = List.of(
                RelInput.start(1).end(2).type("out"),
                RelInput.start(2).end(1).type("in"),
                RelInput.start(2).end(3).type("another"),
                RelInput.start(7).end(7).type("loop"));
        build(List.of(), expectedRels);

        // when
        var actualRels = new ArrayList<InputEntity>();
        processInput(ReadBehaviour.INCLUSIVE_STRICT, false, Collector.STRICT, new ArrayList<>(), actualRels);

        // then
        assertRels(expectedRels, actualRels);
    }

    @Test
    void relationshipsFilteredOnType() throws Exception {
        // given
        var allRels = List.of(
                RelInput.start(1).end(2).type("a"),
                RelInput.start(2).end(1).type("b"),
                RelInput.start(2).end(3).type("a"),
                RelInput.start(7).end(7).type("c"));
        build(List.of(), allRels);

        // when
        var expectedRels = List.of(
                RelInput.start(1).end(2).type("a"), RelInput.start(2).end(3).type("a"));
        var actualRels = new ArrayList<InputEntity>();
        processInput(filteredOnRelationshipType("a"), false, Collector.STRICT, new ArrayList<>(), actualRels);

        // then
        assertRels(expectedRels, actualRels);
    }

    @Test
    void relationshipsFilteredOnProperties() throws Exception {
        // given
        var allRels = List.<RelInput>of(
                RelInput.start(1).end(2).type("a").property("p", 1),
                RelInput.start(2).end(3).type("a").property("q", 3),
                RelInput.start(2).end(1).type("b").property("p", 2),
                RelInput.start(7).end(7).type("c").property("r", 4));
        build(List.of(), allRels);

        // when
        var expectedRels = List.of(
                RelInput.start(1).end(2).type("a").property("p", 1),
                RelInput.start(2).end(3).type("a"),
                RelInput.start(2).end(1).type("b"),
                RelInput.start(7).end(7).type("c"));
        var actualRels = new ArrayList<InputEntity>();
        processInput(
                filteredOnRelationshipProperties("a", "p"), false, Collector.STRICT, new ArrayList<>(), actualRels);

        // then
        assertRels(expectedRels, actualRels);
    }

    @Test
    void shouldCalculateReasonableEstimates() throws Exception {
        // given
        var allNodes = List.of(
                NodeInput.id(0).label("L1").property("a", 10),
                NodeInput.id(1).label("L1").label("L2").property("a", 11).property("b", "value"),
                NodeInput.id(2).label("L2"));
        var allRels = List.<RelInput>of(
                RelInput.start(0).end(1).type("a").property("p", 1),
                RelInput.start(1).end(2).type("a").property("q", 3),
                RelInput.start(2).end(0).type("b").property("p", 2),
                RelInput.start(0).end(2).type("c").property("r", 4));
        build(allNodes, allRels);

        // when
        try (var input = createInput(ReadBehaviour.INCLUSIVE_STRICT, false, false)) {
            var estimates = input.validateAndEstimate((values, NULL, INSTANCE) -> 1, 4);
            assertThat(estimates.numberOfNodes()).isEqualTo(allNodes.size());
            assertThat(estimates.numberOfRelationships()).isEqualTo(allRels.size());
            assertThat(estimates.numberOfNodeProperties()).isEqualTo(allNodes.size());
            assertThat(estimates.sizeOfNodeProperties()).isCloseTo(20, Percentage.withPercentage(20));
            assertThat(estimates.sizeOfRelationshipProperties()).isCloseTo(20, Percentage.withPercentage(20));
            assertThat(estimates.numberOfRelationshipProperties()).isEqualTo(allRels.size());
            assertThat(estimates.numberOfNodeLabels()).isEqualTo(4);
        }
    }

    @Test
    void shouldReadAtLeastSomethingFromRandomlyCorruptedData() throws Exception {
        // given
        List<NodeInput> allNodes = new ArrayList<>();
        var nodeIdsInExistence = LongLists.mutable.empty();
        var numberOfNodes = 1_000;
        for (int i = 0, nodeId = 0; i < numberOfNodes; i++, nodeId += random.nextInt(1, 5)) {
            var node = NodeInput.id(nodeId);
            nodeIdsInExistence.add(nodeId);
            var numLabels = random.nextInt(5);
            for (int l = 0; l < numLabels; l++) {
                node = node.label("L" + l);
            }
            var numProperties = random.nextInt(5);
            for (int p = 0; p < numProperties; p++) {
                node = node.property("p" + p, random.nextValue().asObjectCopy());
            }
            allNodes.add(node);
        }
        List<RelInput> allRels = new ArrayList<>();
        var numberOfRelationships = 1_000;
        for (int i = 0; i < numberOfRelationships; i++) {
            var relationship = RelInput.start(random.among(nodeIdsInExistence))
                    .end(random.among(nodeIdsInExistence))
                    .type("T" + random.nextInt(3));
            var numProperties = random.nextInt(5);
            for (int p = 0; p < numProperties; p++) {
                relationship = relationship.property("p" + p, random.nextValue().asObjectCopy());
            }
            allRels.add(relationship);
        }
        build(allNodes, allRels);

        // when
        var actualNodes = new ArrayList<InputEntity>();
        var actualRels = new ArrayList<InputEntity>();
        randomlyCorruptTheX1Store();
        var numberOfErrors = new AtomicInteger();
        var readBehaviour = new ReadBehaviour.Adapter() {
            @Override
            public void error(String format, Object... parameters) {
                numberOfErrors.incrementAndGet();
            }

            @Override
            public void error(Throwable e, String format, Object... parameters) {
                numberOfErrors.incrementAndGet();
            }
        };
        processInput(readBehaviour, false, Collector.STRICT, actualNodes, actualRels);

        // then
        assertThat(numberOfErrors.get()).isGreaterThan(0);
        assertThat(actualNodes.size()).isLessThanOrEqualTo(allNodes.size());
        assertThat(actualRels.size()).isLessThanOrEqualTo(allRels.size());
    }

    @Test
    void shouldReportNodePropertyValueThatDecodesToNoValue() throws Exception {
        // given
        build(List.of(NodeInput.id(1).label("L").property("p", 1)), List.of());
        var propertyKeyId = propertyKeyId("p");
        var errors = new ArrayList<String>();
        var readBehaviour = new ReadBehaviour.Adapter() {
            @Override
            public void error(String format, Object... parameters) {
                errors.add(format(format, parameters));
            }
        };

        // when
        var actualNodes = new ArrayList<InputEntity>();
        try (var input = createInput(readBehaviour, propertiesReader(() -> noValuePropertyCursor(propertyKeyId)))) {
            readNodes(input, Collector.STRICT, actualNodes);
        }

        // then
        assertNodes(List.of(NodeInput.id(1).label("L")), actualNodes);
        assertThat(errors)
                .containsExactly("Couldn't read property value for node:1 keyId:" + propertyKeyId + " key:'p'");
    }

    @Test
    void shouldReportRelationshipPropertyValueThatDecodesToNoValue() throws Exception {
        // given
        build(List.of(), List.of(RelInput.start(0).end(1).type("T").property("p", 1)));
        var propertyKeyId = propertyKeyId("p");
        var errors = new ArrayList<String>();
        var relationshipId = new MutableLong(-1);
        var readBehaviour = new ReadBehaviour.Adapter() {
            @Override
            public boolean shouldIncludeRelationship(
                    long startNodeId, long endNodeId, long id, String relationshipType) {
                relationshipId.setValue(id);
                return true;
            }

            @Override
            public void error(String format, Object... parameters) {
                errors.add(format(format, parameters));
            }
        };

        // when
        var actualRels = new ArrayList<InputEntity>();
        try (var input = createInput(readBehaviour, propertiesReader(() -> noValuePropertyCursor(propertyKeyId)))) {
            readRelationships(input, Collector.STRICT, actualRels);
        }

        // then
        assertRels(List.of(RelInput.start(0).end(1).type("T")), actualRels);
        assertThat(errors)
                .containsExactly("Couldn't read property value for relationship:" + relationshipId.longValue()
                        + " keyId:" + propertyKeyId + " key:'p'");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldIncludeActualRelationshipIdsIfToldTo(boolean actualRelationshipIds) throws Exception {
        // given
        var allNodes = List.of(
                NodeInput.id(0).label("L1").property("a", 10),
                NodeInput.id(1).label("L1").label("L2").property("a", 11).property("b", "value"),
                NodeInput.id(2).label("L2"));
        var allRels = List.<RelInput>of(
                RelInput.start(0).end(1).type("a").property("p", 1),
                RelInput.start(1).end(2).type("a").property("q", 3),
                RelInput.start(2).end(0).type("b").property("p", 2),
                RelInput.start(0).end(2).type("c").property("r", 4));
        build(allNodes, allRels);

        // when
        try (var input = createInput(ReadBehaviour.INCLUSIVE_STRICT, false, actualRelationshipIds);
                var relationships = input.relationships(Collector.STRICT).iterator();
                var chunk = relationships.newChunk()) {
            // then
            while (relationships.next(chunk)) {
                var entity = new InputEntity();
                while (chunk.next(entity)) {
                    assertThat(entity.hasLongId).isEqualTo(actualRelationshipIds);
                }
            }
        }
    }

    private void randomlyCorruptTheX1Store() throws IOException {
        var path = getLayout().sharedX1Store().baseSegment();
        var pageSize = setupPageCache.pageSize();
        try (var mappedFile = setupPageCache.map(new StoreFile(path), pageSize, "db")) {
            try (var cursor = mappedFile.io(0, PagedFile.PF_SHARED_WRITE_LOCK, NULL_CONTEXT)) {
                for (long pageId = 0, lastPageId = mappedFile.getLastPageId(); pageId <= lastPageId; pageId++) {
                    cursor.next();
                    for (var offset = 0; offset < pageSize; offset += random.nextInt(1, 100)) {
                        var value = cursor.getByte(offset);
                        cursor.putByte(offset, (byte) ~value);
                    }
                }
            }
        }
    }

    private ReadBehaviour filteredOnRelationshipProperties(String type, String key) {
        return new ReadBehaviour.Adapter() {
            @Override
            public boolean shouldIncludeRelationshipProperty(String propertyKey, String relationshipType) {
                return relationshipType.equals(type) && propertyKey.equals(key);
            }
        };
    }

    private ReadBehaviour filteredOnRelationshipType(String type) {
        return new ReadBehaviour.Adapter() {
            @Override
            public boolean shouldIncludeRelationship(
                    long startNodeId, long endNodeId, long relationshipId, String relationshipType) {
                return relationshipType.equals(type);
            }
        };
    }

    private ReadBehaviour filterOnNodeProperties(String label, String key) {
        return new ReadBehaviour.Adapter() {
            @Override
            public boolean shouldIncludeNodeProperty(String propertyKey, String[] labels, boolean completeMatch) {
                assertThat(completeMatch).isTrue();
                return ArrayUtils.contains(labels, label) && propertyKey.equals(key);
            }
        };
    }

    private ReadBehaviour filterOnNodeLabels(String label) {
        return new ReadBehaviour.Adapter() {
            @Override
            public boolean shouldIncludeNode(long nodeId, String[] labels) {
                return ArrayUtils.contains(labels, label);
            }
        };
    }

    private BlockDatabaseLayout getLayout() {
        return BlockDatabaseLayout.of(Neo4jLayout.of(config), DEFAULT_DATABASE_NAME);
    }

    private int getOrCreateType(
            HashMap<String, Integer> types, String typeName, TxStateVisitor target, CommandCreationContext context) {
        int type = types.getOrDefault(typeName, -1);
        if (type != -1) {
            return type;
        }
        type = context.reserveRelationshipTypeTokenId(typeName);
        target.visitCreatedRelationshipTypeToken(type, typeName, false);
        types.put(typeName, type);
        return type;
    }

    private void ensureNode(HashSet<Long> nodes, long nodeId, TxStateVisitor target) {
        if (!nodes.contains(nodeId)) {
            target.visitCreatedNode(nodeId);
            nodes.add(nodeId);
        }
    }

    private IntSet ensureLabels(
            HashMap<String, Integer> existingLabels,
            List<String> labelNames,
            TxStateVisitor target,
            CommandCreationContext context) {
        var labels = IntSets.mutable.empty();
        for (var labelName : labelNames) {
            int id = existingLabels.getOrDefault(labelName, -1);
            if (id == -1) {
                id = context.reserveLabelTokenId(labelName);
                target.visitCreatedLabelToken(id, labelName, false);
                existingLabels.put(labelName, id);
            }
            labels.add(id);
        }
        return labels;
    }

    private Collection<StorageProperty> ensureProperties(
            HashMap<String, Integer> existingPropertyKeys,
            Map<String, Value> propsMap,
            TxStateVisitor target,
            CommandCreationContext context) {
        var properties = new ArrayList<StorageProperty>();
        for (var key : propsMap.keySet()) {
            int id = existingPropertyKeys.getOrDefault(key, -1);
            if (id == -1) {
                id = context.reservePropertyKeyTokenId(key);
                target.visitCreatedPropertyKeyToken(id, key, false);
                existingPropertyKeys.put(key, id);
            }
            properties.add(new PropertyKeyValue(id, propsMap.get(key)));
        }
        return properties;
    }

    private void build(List<NodeInput> nodes, List<RelInput> rels) throws Exception {
        var life = new LifeSupport();
        var storageEngine =
                new Builder(fs, getLayout(), setupPageCache).with(config).build();
        life.add(storageEngine);
        life.start();
        var propsMap = new HashMap<String, Integer>();
        var labelMap = new HashMap<String, Integer>();
        var typeMap = new HashMap<String, Integer>();
        var nodeSet = new HashSet<Long>();
        try {
            createAndApplyTransactions(
                    storageEngine,
                    TransactionApplicationMode.EXTERNAL,
                    LatestVersions.LATEST_KERNEL_VERSION_PROVIDER,
                    (target, context, cursors) -> {
                        for (var node : nodes) {
                            target.visitCreatedNode(node.id);
                            if (!node.labels.isEmpty()) {
                                var labels = ensureLabels(labelMap, node.labels, target, context);
                                target.visitNodeLabelChanges(node.id, labels, IntSets.mutable.empty());
                                var properties = ensureProperties(propsMap, node.props, target, context);
                                target.visitNodePropertyChanges(node.id, properties, IntSets.immutable.empty());
                            }
                            nodeSet.add(node.id);
                        }
                        for (var rel : rels) {
                            ensureNode(nodeSet, rel.start, target);
                            ensureNode(nodeSet, rel.end, target);
                            int type = getOrCreateType(typeMap, rel.type, target, context);
                            SharedStore x1Store = storageEngine.stores().x1Store;
                            var relId = context.reserveRelationship(
                                    rel.start,
                                    rel.end,
                                    type,
                                    !x1Store.exists(cursors, rel.start),
                                    !x1Store.exists(cursors, rel.end));
                            var properties = ensureProperties(propsMap, rel.props, target, context);
                            var single = FlatRelationshipModifications.singleCreate(
                                    relId, type, rel.start, rel.end, properties);
                            target.visitRelationshipModifications(single);
                        }
                    });
            storageEngine.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            logTailCapture = BlockStorageEngineForTest.captureLogTailMetaData(storageEngine);
        } finally {
            life.shutdown();
        }
    }

    private BlockBatchInput createInput(
            ReadBehaviour readBehaviour, boolean compactNodeIdSpace, boolean actualRelationshipIds) throws IOException {
        return new BlockBatchInput(
                createStores(),
                readBehaviour,
                compactNodeIdSpace,
                EmptyMemoryTracker.INSTANCE,
                NULL_CONTEXT_FACTORY,
                0,
                false,
                actualRelationshipIds);
    }

    private BlockBatchInput createInput(ReadBehaviour readBehaviour, BlockBatchInput.PropertiesReader propertiesReader)
            throws IOException {
        return new BlockBatchInput(
                createStores(),
                readBehaviour,
                false,
                EmptyMemoryTracker.INSTANCE,
                NULL_CONTEXT_FACTORY,
                0,
                false,
                false) {
            @Override
            protected BlockBatchInput.PropertiesReader newPropertiesReader() {
                return propertiesReader;
            }
        };
    }

    private Stores createStores() throws IOException {
        // This test class first starts the storage engine and make some commits w/o actually writing tx logs
        // so in order to get into a correct state when starting the storage engine again, the second start
        // has to provide a log tail metadata that contains information equivalent to what the tx log would say
        var stores = Stores.blockStores(
                        fs,
                        getLayout(),
                        inputPageCache,
                        BlockStoreVersions.INSTANCE,
                        new LogMetadataProviderImpl(logTailCapture))
                .readOnly()
                .with(config)
                .build();
        stores.init();
        stores.start();
        return stores;
    }

    private int propertyKeyId(String name) throws Exception {
        try (var stores = createStores()) {
            return stores.loadTokens(NULL_CONTEXT).propertyKeyTokens().getIdByName(name);
        }
    }

    private static BlockBatchInput.PropertiesReader propertiesReader(Supplier<BlockPropertyCursor> cursorFactory) {
        return new BlockBatchInput.PropertiesReader() {
            @Override
            public BlockPropertyCursor properties(BlockNodeCursor node) {
                return cursorFactory.get();
            }

            @Override
            public BlockPropertyCursor properties(BlockRelationshipScanCursor relationship) {
                return cursorFactory.get();
            }

            @Override
            public void close() {}
        };
    }

    private static BlockPropertyCursor noValuePropertyCursor(int propertyKeyId) {
        var cursor = mock(BlockPropertyCursor.class);
        when(cursor.next()).thenReturn(true, false);
        when(cursor.propertyKey()).thenReturn(propertyKeyId);
        when(cursor.propertyValue()).thenReturn(Values.NO_VALUE);
        return cursor;
    }

    private void processInput(
            ReadBehaviour readBehaviour,
            boolean compactNodeIdSpace,
            Collector badCollector,
            ArrayList<InputEntity> nodes,
            ArrayList<InputEntity> relationships)
            throws IOException {
        try (var input = createInput(readBehaviour, compactNodeIdSpace, false)) {
            readNodes(input, badCollector, nodes);
            readRelationships(input, badCollector, relationships);
        }
    }

    private static void readNodes(BlockBatchInput input, Collector badCollector, Collection<InputEntity> nodes)
            throws IOException {
        var iter = input.nodes(badCollector).iterator();
        var chunk = iter.newChunk();
        while (iter.next(chunk)) {
            var node = new InputEntity();
            while (chunk.next(node)) {
                if (node.isComplete()) {
                    nodes.add(node);
                    node = new InputEntity();
                }
            }
        }
    }

    private static void readRelationships(
            BlockBatchInput input, Collector badCollector, Collection<InputEntity> relationships) throws IOException {
        var iter = input.relationships(badCollector).iterator();
        var chunk = iter.newChunk();
        while (iter.next(chunk)) {
            var rel = new InputEntity();
            while (chunk.next(rel)) {
                if (rel.isComplete()) {
                    relationships.add(rel);
                    rel = new InputEntity();
                }
            }
        }
    }

    private static class BaseInput {
        Map<String, Value> props = new HashMap<>();

        private static Map<String, Value> actualProperties(InputEntity actual) {
            return actual.propertiesAsValueMap();
        }

        <T extends BaseInput> T property(String key, Object value) {
            assert !props.containsKey(key);
            props.put(key, Values.of(value));
            return (T) this;
        }

        void assertEquals(InputEntity actual) {
            assertThat(props).isEqualTo(actualProperties(actual));
        }
    }

    private static class NodeInput extends BaseInput {
        long id;
        ArrayList<String> labels = new ArrayList<>();

        NodeInput(long id) {
            this.id = id;
        }

        static NodeInput id(long id) {
            return new NodeInput(id);
        }

        NodeInput label(String label) {
            labels.add(label);
            return this;
        }

        @Override
        void assertEquals(InputEntity actual) {
            super.assertEquals(actual);
            assertThat(id).isEqualTo(actual.id());
            assertThat(labels.toArray()).isEqualTo(actual.labels());
        }
    }

    private static class RelInput extends BaseInput {
        long start;
        long end;
        String type;

        RelInput(long start) {
            this.start = start;
        }

        static RelInput start(long id) {
            return new RelInput(id);
        }

        RelInput end(long end) {
            this.end = end;
            return this;
        }

        RelInput type(String type) {
            this.type = type;
            return this;
        }

        @Override
        void assertEquals(InputEntity actual) {
            super.assertEquals(actual);
            assertThat(type).isEqualTo(actual.stringType);
            assertThat(start).isEqualTo(actual.startId());
            assertThat(end).isEqualTo(actual.endId());
        }
    }

    private void assertNodes(List<NodeInput> expected, List<InputEntity> actual) {
        assertThat(expected).hasSize(actual.size());
        for (int i = 0; i < expected.size(); i++) {
            expected.get(i).assertEquals(actual.get(i));
        }
    }

    private void assertRels(List<RelInput> expected, List<InputEntity> actual) {
        assertThat(expected).hasSize(actual.size());
        for (int i = 0; i < expected.size(); i++) {
            expected.get(i).assertEquals(actual.get(i));
        }
    }
}
