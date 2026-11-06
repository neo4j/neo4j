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
package org.neo4j.internal.blockformat.consistency;

import static java.lang.Math.ceilDiv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.latest_kernel_version;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.use_old_token_index_location;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.configuration.GraphDatabaseSettings.initial_default_database;
import static org.neo4j.configuration.GraphDatabaseSettings.neo4j_home;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.configuration;
import static org.neo4j.internal.codec.ShortStringCodec.ALPHANUM;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.recovery.Recovery.isRecoveryRequired;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.TransactionApplicationMode.EXTERNAL;
import static org.neo4j.test.LatestVersions.LATEST_KERNEL_VERSION;
import static org.neo4j.test.LatestVersions.LATEST_KERNEL_VERSION_PROVIDER;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.mutable.MutableLong;
import org.assertj.core.api.AutoCloseableSoftAssertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.Subject;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.Config.Builder;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.schema.ConstraintCreator;
import org.neo4j.graphdb.schema.IndexCreator;
import org.neo4j.graphdb.schema.Schema;
import org.neo4j.internal.blockformat.BlockApplier;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.internal.blockformat.BlockStorageEngine;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStoreVersion;
import org.neo4j.internal.blockformat.LabelsFormat;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.NodeFormat;
import org.neo4j.internal.blockformat.NodeRelsFormat;
import org.neo4j.internal.blockformat.NonInlineStorageContext;
import org.neo4j.internal.blockformat.SparseRelationshipsFormat;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.X1Record;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.TestConsistencyChecker.Inconsistencies;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.UncloseableDelegatingFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.database.DatabaseTracers;
import org.neo4j.kernel.impl.coreapi.InternalTransaction;
import org.neo4j.kernel.impl.coreapi.schema.BaseConstraintDefinition;
import org.neo4j.kernel.impl.coreapi.schema.IndexDefinitionImpl;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.kernel.recovery.LogTailExtractor;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.Tokens;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenNotFoundException;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

@Tag("consistency-checker")
@EphemeralPageCacheExtension
@RandomSupportExtension
abstract class BlockConsistencyCheckerBaseIT {
    @Target({ElementType.ANNOTATION_TYPE, ElementType.METHOD})
    @Retention(RetentionPolicy.RUNTIME)
    @ExtendWith(AssertNoInconsistenciesExtension.class)
    @Tag("consistent-database")
    protected @interface ConsistentDatabase {}

    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @ConsistentDatabase
    @Test
    protected @interface ConsistentDatabaseTest {}

    @Target({ElementType.ANNOTATION_TYPE, ElementType.METHOD})
    @Retention(RetentionPolicy.RUNTIME)
    @Tag("consistent-database-with-warnings")
    protected @interface ConsistentDatabaseWithWarnings {}

    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @ConsistentDatabaseWithWarnings
    @Test
    protected @interface ConsistentDatabaseWithWarningsTest {}

    @Target({ElementType.ANNOTATION_TYPE, ElementType.METHOD})
    @Retention(RetentionPolicy.RUNTIME)
    @Tag("inconsistent-database")
    protected @interface InconsistentDatabase {}

    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @InconsistentDatabase
    @Test
    protected @interface InconsistentDatabaseTest {}

    private static final String DB_NAME = "block.db";

    protected final ByteArrayOutputStream logStream = new ByteArrayOutputStream();
    private final MutableLong consistencyAssertionCount = new MutableLong();

    // using random suffix of 4 bytes, to ensure uniform length tags
    protected Tokens.Suppliers.Label labelSupplier;
    protected Tokens.Suppliers.RelationshipType relTypeSupplier;
    protected Tokens.Suppliers.PropertyKey propKeySupplier;
    protected static final int PROPERTY_VALUE_LENGTH = 20; // using key as value: PropertyKey_xxxxxxxx => 11 + 1 + 4*2

    protected BlockDatabaseLayout layout;
    protected Supplier<DatabaseManagementService> dbmsSupplier;
    protected ConsistencyFlags flags = ConsistencyFlags.ALL;
    protected TestConsistencyChecker checker;
    protected TokenHolders tokenHolders;
    private Boolean triedToCheckInconsistencies;
    private Object expectedEntityStatistics;

    @Inject
    protected FileSystemAbstraction fileSystem;

    @Inject
    protected TestDirectory testDirectory;

    @Inject
    protected PageCache pageCache;

    @Inject
    protected RandomSupport random;

    protected AutoCloseableSoftAssertions softly;

    @BeforeEach
    final void setup() throws Exception {
        softly = new AutoCloseableSoftAssertions();
        softly.setAfterAssertionErrorCollected(assertionError -> consistencyAssertionCount.increment());

        final var suffix = Tokens.Suppliers.Suffixes.random(random.random(), 4);
        labelSupplier = new Tokens.Suppliers.Label(suffix);
        relTypeSupplier = new Tokens.Suppliers.RelationshipType(suffix);
        propKeySupplier = new Tokens.Suppliers.PropertyKey(suffix);

        final var configBuilder = configure(Config.newBuilder()
                .set(neo4j_home, testDirectory.homePath())
                .set(initial_default_database, DB_NAME)
                .set(use_old_token_index_location, false));

        setDbFormat(configBuilder);
        final var config = configBuilder.build();
        configureRandomSupport(config);
        layout = BlockDatabaseLayout.of(config);
        dbmsSupplier = () -> {
            triedToCheckInconsistencies = false; // initialise to indicate a check is needed
            var dbms =
                    createDatabaseManagementServiceBuilder().setConfig(config).build();
            var db = (GraphDatabaseAPI) dbms.database(DB_NAME);
            tokenHolders = db.getDependencyResolver().resolveDependency(TokenHolders.class);
            return dbms;
        };

        final var storageEngineFactory = StorageEngineFactory.selectStorageEngine(config);
        final var databaseTracers = DatabaseTracers.EMPTY;
        final var memoryTracker = INSTANCE;
        final var logTailExtractor = new LogTailExtractor(fileSystem, config, storageEngineFactory, databaseTracers);

        assertThat(isRecoveryRequired(
                        fileSystem,
                        pageCache,
                        layout,
                        config,
                        Optional.of(logTailExtractor.getTailMetadata(layout, memoryTracker)),
                        memoryTracker,
                        databaseTracers))
                .as("recovery not required ")
                .isFalse();

        checker = new TestConsistencyChecker(
                config,
                fileSystem,
                pageCache,
                databaseTracers,
                memoryTracker,
                getClass(),
                logStream,
                () -> flags,
                configuration().withParallelWorkIdsPerChunk(1));
    }

    private void configureRandomSupport(Config config) {
        Byte configuredLatestKernelVersion = config.get(latest_kernel_version);
        KernelVersion kernelVersion = configuredLatestKernelVersion != null
                ? KernelVersion.getForVersion(configuredLatestKernelVersion)
                : LATEST_KERNEL_VERSION;
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(), kernelVersion)
                        .build())
                .reset();
    }

    void setExpectedEntityStatistics(ConsistencyCheckMonitor.EntityStatistics expectedEntityStatistics) {
        this.expectedEntityStatistics = expectedEntityStatistics;
    }

    void setDbFormat(Builder config) {
        config.set(db_format, BlockStoreVersion.DEFAULT_NAME);
    }

    Config.Builder configure(Config.Builder builder) {
        return builder;
    }

    protected String token(BlockConsistencyChecker.TokenType tokenType, long id) {
        try {
            var name = tokenType
                    .tokenHolder(tokenHolders)
                    .getTokenById(Math.toIntExact(id))
                    .name();
            return tokenType.withNameAndId(name, id);
        } catch (TokenNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    protected TestDatabaseManagementServiceBuilder createDatabaseManagementServiceBuilder() {
        return new TestDatabaseManagementServiceBuilder(layout)
                .setFileSystem(new UncloseableDelegatingFileSystemAbstraction(fileSystem));
    }

    @AfterEach
    final void ensureCheckedAndPrintLog() {
        try (var s = softly) {
            if (triedToCheckInconsistencies != null) {
                assertThat(triedToCheckInconsistencies)
                        .as("tried to check %s", Inconsistencies.class.getSimpleName())
                        .isTrue();
            }

            if (consistencyAssertionCount.getValue() != 0) {
                System.err.println("At least one assertion failed; log:");
                System.err.println(logStream);
            }
        }
    }

    protected class Context implements KernelVersionProvider, AutoCloseable {
        private final DatabaseManagementService dbms;
        private final GraphDatabaseAPI db;
        private final DependencyResolver dependencyResolver;
        private final BlockStorageEngine storageEngine;
        private final KernelVersionProvider kernelVersionProvider;
        private final BlockLayoutVersion layoutVersion;
        private final BlockCommandSerialization serialization;
        private final BlockTransactionIdSequenceProvider idSequenceProvider;

        Context() {
            this.dbms = dbmsSupplier.get();
            this.db = (GraphDatabaseAPI) dbms.database(DB_NAME);
            this.dependencyResolver = db.getDependencyResolver();
            this.kernelVersionProvider = get(KernelVersionProvider.class);
            this.storageEngine = get(BlockStorageEngine.class);
            this.layoutVersion = stores().layoutVersion();
            this.serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion());
            this.idSequenceProvider = new BlockTransactionIdSequenceProvider(stores().idGeneratorSupplier);
        }

        @Override
        public void close() {
            dbms.shutdown();
        }

        GraphDatabaseAPI db() {
            return db;
        }

        <T> T get(Class<T> cls) {
            return dependencyResolver.resolveDependency(cls);
        }

        @Override
        public KernelVersion kernelVersion() {
            return kernelVersionProvider.kernelVersion();
        }

        BlockCommandSerialization serialization() {
            return serialization;
        }

        BlockFormatVersion latestSupportedVersion() {
            return layoutVersion.latestSupportedVersion(kernelVersion());
        }

        Transaction beginTx() {
            return db.beginTx();
        }

        KernelTransaction beginKtx() {
            return kernelTransaction(beginTx());
        }

        BlockStorageEngine storageEngine() {
            return storageEngine;
        }

        Stores stores() {
            return storageEngine.stores();
        }

        BlockCachedStoreCursors storeCursors() {
            return storageEngine.createStorageCursors(NULL_CONTEXT);
        }

        BlockTransactionIdSequenceProvider idSequenceProvider() {
            return idSequenceProvider;
        }

        BlockApplier directTransactionApplier(BlockCachedStoreCursors cursors) throws IOException {
            final var applier = storageEngine.createApplier(
                    NULL_CONTEXT, cursors, Subject.AUTH_DISABLED, EXTERNAL, kernelVersion(), INSTANCE);
            applier.forDirectApplication(true, true);
            return applier;
        }
    }

    protected static KernelTransaction kernelTransaction(Transaction tx) {
        return ((InternalTransaction) tx).kernelTransaction();
    }

    protected TestConsistencyChecker.Inconsistencies expectedInconsistencies() {
        return new CheckedInconsistencies(checker.expectedInconsistencies(softly));
    }

    protected TestConsistencyChecker.Inconsistencies expectedWarnings() {
        return new CheckedInconsistencies(checker.expectedWarnings(softly));
    }

    protected void assertNoInconsistencies() throws ConsistencyCheckIncompleteException {
        final var noInconsistencies = new CheckedInconsistencies(checker.expectNoInconsistencies(softly));
        noInconsistencies.assertOnSummary();
        noInconsistencies.assertOnSummary(); // ensure that the check itself did not introduce inconsistencies

        if (expectedEntityStatistics != null) {
            assertThat(checker.observedEntityStatistics()).isEqualTo(expectedEntityStatistics);
        }
    }

    private class CheckedInconsistencies extends TestConsistencyChecker.Inconsistencies.Delegate {
        CheckedInconsistencies(Inconsistencies delegate) {
            super(delegate);
        }

        @Override
        public void assertOnSummary() throws ConsistencyCheckIncompleteException {
            triedToCheckInconsistencies = true;
            super.assertOnSummary();
        }

        @Override
        public void close() throws ConsistencyCheckIncompleteException {
            assertOnSummary();
        }
    }

    private static class AssertNoInconsistenciesExtension implements AfterTestExecutionCallback {
        @Override
        public void afterTestExecution(ExtensionContext context) throws ConsistencyCheckIncompleteException {
            final var test =
                    (BlockConsistencyCheckerBaseIT) context.getTestInstance().orElseThrow();
            test.assertNoInconsistencies();
        }
    }

    protected NodeFormat.Reader getNodeReader(final long x1Id, Stores stores, BlockCachedStoreCursors cursors) {
        final var x1 = stores.x1Store.node.newRecord();
        stores.x1Store.node.read(cursors, x1, x1Id);
        x1.throwIfNotInUse();
        final var reader = new NodeFormat.Reader(x1);
        reader.ensureXdLoaded(stores.dynamicNodeStore, cursors, INSTANCE);
        return reader;
    }

    protected NodeFormat.Reader clonedDataNodeReader(final long x1Id, Stores stores, BlockCachedStoreCursors cursors) {
        final var x1 = stores.x1Store.node.newRecord();
        stores.x1Store.node.read(cursors, x1, x1Id);
        final var reader = new NodeFormat.Reader(x1.clone());
        reader.ensureXdLoaded(stores.dynamicNodeStore, cursors, INSTANCE);
        return reader;
    }

    protected NodeRelsFormat.Reader getRelationshipReader(
            final long x1Id, Stores stores, BlockCachedStoreCursors cursors) {
        final var x1 = stores.x1Store.relationships.newRecord();
        stores.x1Store.relationships.read(cursors, x1, x1Id);
        x1.throwIfNotInUse();
        final var reader = NodeRelsFormat.reader(stores.recordSizes);
        reader.initialize(x1);
        reader.ensureXdLoaded(stores.dynamicRelationshipStore, cursors, INSTANCE);
        return reader;
    }

    protected NodeRelsFormat.Reader clonedRelationshipReader(
            final long x1Id, Stores stores, BlockCachedStoreCursors cursors) {
        final var x1 = stores.x1Store.relationships.newRecord();
        stores.x1Store.relationships.read(cursors, x1, x1Id);
        final var reader = NodeRelsFormat.reader(stores.recordSizes);
        reader.initialize(x1.clone());
        reader.ensureXdLoaded(stores.dynamicRelationshipStore, cursors, INSTANCE);
        return reader;
    }

    protected long createSparseRelationshipRecordWithDynamicComponent(KernelTransaction tx, Stores stores)
            throws KernelException {
        return createRelationships(tx, numberOfRelationshipTypesEstimateForTypesOnXd(stores));
    }

    protected long createRelationships(KernelTransaction tx, int numberOfRelTypes) throws KernelException {
        var x1Id = tx.dataWrite().nodeCreate();
        var relTypes = createRelationshipTypes(tx, numberOfRelTypes);
        for (int relType : relTypes) {
            tx.dataWrite().relationshipCreate(x1Id, relType, tx.dataWrite().nodeCreate());
        }
        return x1Id;
    }

    protected int setNodeProperty(Context context, KernelTransaction tx, long nodeId, Value value)
            throws KernelException {
        return setNodeProperties(context, tx, nodeId, 1, (ctx, keyId) -> value)[0];
    }

    protected int[] setNodeProperties(
            Context context,
            KernelTransaction tx,
            long nodeId,
            int n,
            BiFunction<Context, Integer, Value> valueGenerator)
            throws KernelException {
        var keyIds = createPropertyKeys(tx, n);
        for (int keyId : keyIds) {
            tx.dataWrite().nodeSetProperty(nodeId, keyId, valueGenerator.apply(context, keyId));
        }
        return keyIds;
    }

    protected int setRelationshipProperty(Context context, KernelTransaction tx, long relationshipId, Value value)
            throws KernelException {
        return setRelationshipProperties(context, tx, relationshipId, 1, (ctx, keyId) -> value)[0];
    }

    protected int[] setRelationshipProperties(
            Context context,
            KernelTransaction tx,
            long relationshipId,
            int n,
            BiFunction<Context, Integer, Value> valueGenerator)
            throws KernelException {
        var keyIds = createPropertyKeys(tx, n);
        for (int keyId : keyIds) {
            tx.dataWrite().relationshipSetProperty(relationshipId, keyId, valueGenerator.apply(context, keyId));
        }
        return keyIds;
    }

    protected int[] createPropertyKeys(KernelTransaction tx, int n) throws KernelException {
        var keyIds = new int[n];
        tx.tokenWrite().propertyKeyGetOrCreateForNames(propKeySupplier.get(n).toArray(String[]::new), keyIds);
        return keyIds;
    }

    protected int createLabel(KernelTransaction tx) throws KernelException {
        return createLabels(tx, 1)[0];
    }

    protected int[] createLabels(KernelTransaction tx, int n) throws KernelException {
        var keyIds = new int[n];
        tx.tokenWrite()
                .labelGetOrCreateForNames(
                        labelSupplier.get(n).stream().map(Label::name).toArray(String[]::new), keyIds);
        return keyIds;
    }

    protected int createRelationshipType(KernelTransaction tx) throws KernelException {
        return createRelationshipTypes(tx, 1)[0];
    }

    protected int[] createRelationshipTypes(KernelTransaction tx, int n) throws KernelException {
        var keyIds = new int[n];
        tx.tokenWrite()
                .relationshipTypeGetOrCreateForNames(
                        relTypeSupplier.get(n).stream()
                                .map(RelationshipType::name)
                                .toArray(String[]::new),
                        keyIds);
        return keyIds;
    }

    protected final BiFunction<Context, Integer, Value> keyAsValue =
            (context, keyId) -> Values.of(context.stores().tokenNameLookup.propertyKeyGetName(keyId));

    protected static int numberOfLabelsEstimateForLabelsOnXd(Stores stores) {
        // assume whole record data is filled with the smallest size of labels
        final var estMaxBytes =
                stores.recordSizes.x1NodeDataSizeWithoutXd; // ignoring headers will be more conservative
        final var smallestMaxBitsPerLabel = 2; // smallest labels occur [0..n)
        final var estNumberOfLabels = ceilDiv(estMaxBytes * Byte.SIZE, smallestMaxBitsPerLabel);
        return ceilDiv(estNumberOfLabels * 11, 10); // +10% for good measure
    }

    protected static int numberOfRelationshipTypesEstimateForTypesOnXd(Stores stores) {
        // assume whole record data is filled with the smallest size of relationship types
        final var estMaxBytes =
                stores.recordSizes.x1RelationshipDataSizeWithoutXd; // ignoring headers will be more conservative
        final var groupHeaderBytes = SparseRelationshipsFormat.GROUP_HEADER_SIZE;
        final var smallestRelTypeDeltaBytes = 1;
        final var smallestOtherNodeBytes = 2;
        final var smallestInternalIdBytes = 1;
        final var smallestMaxBytesPerRelType =
                groupHeaderBytes + smallestRelTypeDeltaBytes + smallestOtherNodeBytes + smallestInternalIdBytes;
        final var estNumberOfRelTypes = ceilDiv(estMaxBytes, smallestMaxBytesPerRelType);
        return ceilDiv(estNumberOfRelTypes * 11, 10); // +10% for good measure
    }

    protected static int numberOfPropertyKeysEstimateForPropertyKeysOnXd(Stores stores) {
        // assume whole record data is filled with the smallest size of property keys
        final var estMaxBytes =
                stores.recordSizes.x1NodeDataSizeWithoutXd; // ignoring headers will be more conservative
        final var valueSize = 2 + ceilDiv(PROPERTY_VALUE_LENGTH * ALPHANUM.bitsPerCharacter(), Byte.SIZE);
        final var estNumberOfPropKeys = ceilDiv(estMaxBytes, valueSize);
        return ceilDiv(estNumberOfPropKeys * 11, 10); // +10% for good measure
    }

    protected interface IndexFrom extends Function<Schema, IndexCreator> {}

    protected static IndexDescriptor createAndAwaitOnIndex(Context context, IndexFrom indexBuilder) {
        return createAndAwaitOnIndexes(context, indexBuilder).get(0);
    }

    protected static List<IndexDescriptor> createAndAwaitOnIndexes(Context context, IndexFrom... indexBuilders) {
        return createAndAwaitOnIndexes(context, Arrays.asList(indexBuilders));
    }

    protected static List<IndexDescriptor> createAndAwaitOnIndexes(
            Context context, Collection<IndexFrom> indexBuilders) {
        final var indexes = new ArrayList<IndexDescriptor>();

        try (var tx = context.beginTx()) {
            final var schema = tx.schema();
            for (final var indexBuilder : indexBuilders) {
                final var index =
                        (IndexDefinitionImpl) indexBuilder.apply(schema).create();
                indexes.add(index.getIndexReference());
            }
            tx.commit();
        }

        try (var tx = context.beginTx()) {
            tx.schema().awaitIndexesOnline(indexBuilders.size(), TimeUnit.MINUTES);
        }

        return Collections.unmodifiableList(indexes);
    }

    protected interface ConstraintFrom extends Function<Schema, ConstraintCreator> {}

    protected static ConstraintDescriptor createAndAwaitOnConstraint(
            Context context, ConstraintFrom constraintBuilder) {
        return createAndAwaitOnConstraints(context, constraintBuilder).get(0);
    }

    protected static List<ConstraintDescriptor> createAndAwaitOnConstraints(
            Context context, ConstraintFrom... constraintBuilders) {
        return createAndAwaitOnConstraints(context, Arrays.asList(constraintBuilders));
    }

    protected static List<ConstraintDescriptor> createAndAwaitOnConstraints(
            Context context, Collection<ConstraintFrom> constraintsFrom) {
        final var constraints = new ArrayList<ConstraintDescriptor>();

        try (var tx = context.beginTx()) {
            final var schema = tx.schema();
            for (final var constraintFrom : constraintsFrom) {
                final var constraint =
                        (BaseConstraintDefinition) constraintFrom.apply(schema).create();
                constraints.add(constraint.getConstraintReference());
            }
            tx.commit();
        }

        try (var tx = context.beginTx()) {
            tx.schema().awaitIndexesOnline(constraintsFrom.size(), TimeUnit.MINUTES);
        }

        return Collections.unmodifiableList(constraints);
    }

    protected static BlockByteBuffer cloneToBuffer(final byte[] data) {
        return cloneToBuffer(data, data.length, false);
    }

    protected static BlockByteBuffer cloneToBuffer(final byte[] data, int length, boolean direct) {
        final var clone = direct ? BlockByteBuffer.allocateDirect(length) : BlockByteBuffer.allocate(length);
        clone.put(data, 0, length);
        return clone;
    }

    protected static BlockByteBuffer cloneToBuffer(final BlockByteBuffer buffer) {
        return cloneToBuffer(buffer, buffer.isDirect());
    }

    protected static BlockByteBuffer cloneToBuffer(final BlockByteBuffer buffer, boolean direct) {
        return cloneToBuffer(buffer.array(), buffer.limit(), direct);
    }

    static long writeNodeWith(Context context, int... labels) throws IOException {
        final var store = context.stores().x1Store;
        final var nodeId = store.idGenerator().nextId(NULL_CONTEXT);

        final var buffer = store.node.newRecord().data();
        buffer.putShort(NodeFormat.buildNodeX1DataHeader(
                LabelsFormat.calculateLabelsSize(labels), 0, false, false, labels.length > 0));
        LabelsFormat.write(labels, buffer);
        final var relsBuffer = store.relationships.newRecord().data();
        NodeRelsFormat.writeRelationshipX1DataHeader(relsBuffer, 0, false, false);

        try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
            do {
                store.node.write(
                        nodeId,
                        context.latestSupportedVersion(),
                        BlockConstants.NULL,
                        buffer.array(),
                        writeCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
                store.relationships.write(
                        nodeId,
                        context.latestSupportedVersion(),
                        BlockConstants.NULL,
                        relsBuffer.array(),
                        writeCursor,
                        IdUpdateListener.IGNORE,
                        NULL_CONTEXT);
            } while (writeCursor.shouldRetry());
            writeCursor.checkAndClearCursorException();
        }

        return nodeId;
    }

    static long writeNodeWith(Context context, int label, int property, Value value) throws IOException {
        final var nodeId = context.stores().x1Store.idGenerator().nextId(NULL_CONTEXT);
        return writeNodeWith(context, nodeId, label, property, value);
    }

    static long writeNodeWith(Context context, long nodeId, int label, int property, Value value) throws IOException {
        final var labels = new int[] {label};
        final var store = context.stores().x1Store;
        final var buffer = store.node.newRecord().data();
        LabelsFormat.write(
                labels,
                buffer.position(NodeFormat.X1_NODE_DATA_HEADER_SIZE)); // write the header after the sizes are available

        final var prePropsPos = buffer.position();
        final var properties = MutableProperties.empty(nodeId, EntityType.NODE.toPublicApi());
        properties.addOrUpdate(property, value);
        properties.create(
                buffer,
                NonInlineStorageContext.creations(
                        context.stores().bigPropertyValueStore,
                        (bigRecord) -> fail("property shouldn't be large enough: " + property),
                        context.stores().vectorStores,
                        (vectorRecord) -> fail("property shouldn't be a vector: " + property)),
                INSTANCE,
                NULL_CONTEXT,
                context.idSequenceProvider,
                context.serialization.versionCustomizations());
        final var propsSize = buffer.position() - prePropsPos;

        buffer.position(0)
                .putShort(NodeFormat.buildNodeX1DataHeader(
                        LabelsFormat.calculateLabelsSize(labels), propsSize, false, false, true));

        try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
            do {
                store.node.write(
                        nodeId,
                        context.latestSupportedVersion(),
                        BlockConstants.NULL,
                        buffer.array(),
                        writeCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            } while (writeCursor.shouldRetry());
            writeCursor.checkAndClearCursorException();
        }

        return nodeId;
    }

    private static RelationshipDirection toDirection(long sourceNode, long targetNode, boolean outgoing) {
        return sourceNode == targetNode
                ? RelationshipDirection.LOOP
                : outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING;
    }

    static void writeRelationshipWith(
            Context context, long relationshipId, long sourceNode, long targetNode, int relType, boolean outgoing)
            throws IOException {
        final var store = context.stores().x1Store;
        final var buffer = store.relationships.newRecord().data();
        final var writer = new SparseRelationshipsFormat.Writer();
        writer.initialize(buffer.position(NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE));
        writer.write(
                relType,
                toDirection(sourceNode, targetNode, outgoing),
                targetNode,
                relationshipId,
                ArrayUtils.EMPTY_BYTE_ARRAY,
                false);
        writer.done();

        final var relSize = buffer.position() - NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE;
        NodeRelsFormat.writeRelationshipX1DataHeader(buffer.position(0), relSize, false, false);

        try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
            do {
                store.relationships.write(
                        sourceNode,
                        context.latestSupportedVersion(),
                        BlockConstants.NULL,
                        buffer.array(),
                        writeCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            } while (writeCursor.shouldRetry());
            writeCursor.checkAndClearCursorException();
        }
    }

    static void writeRelationshipWith(
            Context context,
            long relationshipId,
            long sourceNode,
            long targetNode,
            int relType,
            boolean outgoing,
            StorageProperty property)
            throws IOException {
        final var store = context.stores().x1Store;

        final var propsBuffer = store.relationships.newRecord().data();
        final var properties = MutableProperties.empty(relationshipId, EntityType.RELATIONSHIP.toPublicApi());
        properties.addOrUpdate(property.propertyKeyId(), property.value());
        properties.create(
                propsBuffer,
                NonInlineStorageContext.creations(
                        context.stores().bigPropertyValueStore,
                        (bigRecord) -> fail("property shouldn't be large enough: " + property),
                        context.stores().vectorStores,
                        (vectorRecord) -> fail("property shouldn't be a vector: " + property)),
                INSTANCE,
                NULL_CONTEXT,
                context.idSequenceProvider,
                context.serialization.versionCustomizations());
        final var propsData = new byte[propsBuffer.position()];
        System.arraycopy(propsBuffer.array(), 0, propsData, 0, propsData.length);

        final var relsBuffer = store.relationships.newRecord().data();

        final var writer = new SparseRelationshipsFormat.Writer();
        writer.initialize(relsBuffer.position(NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE));
        writer.write(
                relType, toDirection(sourceNode, targetNode, outgoing), targetNode, relationshipId, propsData, false);
        writer.done();

        final var relSize = relsBuffer.position() - NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE;
        NodeRelsFormat.writeRelationshipX1DataHeader(relsBuffer.position(0), relSize, false, false);

        try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
            do {
                store.relationships.write(
                        sourceNode,
                        context.latestSupportedVersion(),
                        BlockConstants.NULL,
                        relsBuffer.array(),
                        writeCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            } while (writeCursor.shouldRetry());
            writeCursor.checkAndClearCursorException();
        }
    }

    static void initializeEmptyRelationships(Context context, long x1Id) throws IOException {
        final var x1Store = context.stores().x1Store;
        try (var cursor = x1Store.openWriteCursor(NULL_CONTEXT)) {
            if (x1Store.relationships.positionCursor(cursor, x1Id)) {
                // set it to inUse but unknown version
                cursor.putByte((byte) (X1Record.FLAG_IN_USE | context.latestSupportedVersion().versionByte));
            }
            cursor.checkAndClearCursorException();
        }
    }

    static void changeNodeCountTotal(Context context, long deltaCount) throws IOException {
        changeNodeCount(context, ANY_LABEL, deltaCount);
    }

    static void changeNodeCount(Context context, int labelId, long deltaCount) throws IOException {
        try (var updater = checkpoint(context.stores().countsStore).directUpdater(NULL_CONTEXT)) {
            updater.incrementNodeCount(labelId, deltaCount);
        }
    }

    static void changeRelationshipTypeCount(Context context, int relType, long deltaCount) throws IOException {
        changeRelationshipTypeCount(context, ANY_LABEL, relType, ANY_LABEL, deltaCount);
    }

    static void changeRelationshipTypeCount(
            Context context, int sourceLabel, int relType, int targetLabel, long deltaCount) throws IOException {
        try (var updater = checkpoint(context.stores().countsStore).directUpdater(NULL_CONTEXT)) {
            updater.incrementRelationshipCount(sourceLabel, relType, targetLabel, deltaCount);
        }
    }

    static void changeDegreeStoreCount(Context context, long nodeId, int relType, long deltaCount) throws IOException {
        try (var updater = checkpoint(context.stores().relationshipDegreesStore).directParallelUpdater(NULL_CONTEXT)) {
            updater.increment(nodeId, relType, RelationshipDirection.OUTGOING, deltaCount);
        }
    }

    static <T extends CheckpointableStore> T checkpoint(T store) throws IOException {
        store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        return store;
    }

    static long reserveRelationshipId(Context context, long startNodeId, long endNodeId, int relTypeId) {
        try (var cursors = context.storageEngine().createStorageCursors(NULL_CONTEXT);
                CommandCreationContext ctx = context.storageEngine().newCommandCreationContext(false, INSTANCE)) {
            ctx.initialize(
                    LATEST_KERNEL_VERSION_PROVIDER,
                    NULL_CONTEXT,
                    cursors,
                    CommandCreationContext.NO_TRANSACTION_SEQUENCE_NUMBER,
                    () -> 0L,
                    ResourceLocker.IGNORE,
                    () -> LockTracer.NONE);
            boolean sourceNodeAddedInTx = !context.stores().x1Store.exists(cursors, startNodeId);
            boolean targetNodeAddedInTx = !context.stores().x1Store.exists(cursors, endNodeId);
            return ctx.reserveRelationship(startNodeId, endNodeId, relTypeId, sourceNodeAddedInTx, targetNodeAddedInTx);
        }
    }
}
