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

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.neo4j.annotations.documented.DocumentedUtils;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.annotations.documented.Warning;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.checking.index.IndexAccessors;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.function.ThrowingAction;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockCursorFactory;
import org.neo4j.internal.blockformat.BlockStorageIndexingBehaviour;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.Format;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.logging.Log;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StandardConstraintRuleAccessor;
import org.neo4j.time.Stopwatch;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.token.api.TokenNotFoundException;
import org.neo4j.values.ElementIdMapper;

public class BlockConsistencyChecker implements AutoCloseable {
    private final IdGeneratorFactory idGeneratorFactory;
    private final Context context;
    private final OutputStream progressOutput;

    public BlockConsistencyChecker(
            ConsistencyFlags consistencyFlags,
            Config config,
            Stores stores,
            IdGeneratorFactory idGeneratorFactory,
            TokenHolders tokenHolders,
            ElementIdMapper elementIdMapper,
            IndexProviderMap indexProviders,
            Configuration configuration,
            Log log,
            ConsistencySummaryStatistics summary,
            ProgressMonitorFactory progressMonitorFactory,
            OutputStream progressOutput,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker,
            ConsistencyCheckMonitor monitor) {
        this.progressOutput = progressOutput;
        this.context = new Context(
                consistencyFlags,
                config,
                stores,
                tokenHolders,
                elementIdMapper,
                indexProviders,
                configuration,
                log,
                summary,
                progressMonitorFactory,
                contextFactory,
                memoryTracker,
                monitor);
        this.idGeneratorFactory = idGeneratorFactory;
    }

    @Override
    public void close() {
        context.close();
    }

    public void check() throws ConsistencyCheckIncompleteException {
        if (context.cancelled()) {
            throw new IllegalStateException("Consistency Check has been cancelled before check could start");
        }

        checkStructureConsistencyOfSmallStores();

        new SchemaConsistencyChecker(context).check();

        var flags = context.consistencyFlags;
        // In multiversion the count store is not transactional,
        // and therefore the consistency of it is not relevant
        boolean multiversioned = context.stores.openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
        // Countschecker consumes the most memory, lets create that first
        var countsChecker = flags.checkCounts() && !multiversioned ? new CountsStoreConsistencyChecker(context) : null;
        var degreesChecker = flags.checkCounts() ? new DegreesStoreConsistencyChecker(context) : null;

        // Let's leave some wiggle room
        long availableHeapForChecks = Runtime.getRuntime().freeMemory() / 2;

        long numHashBasedChecks = 4; // Graph, Id, Index and Non-Inlined value checker
        long maxMemoryPerChecker = availableHeapForChecks / numHashBasedChecks;

        var valueIndexChecker =
                flags.checkIndexes() ? new IndexValuesConsistencyChecker(context, maxMemoryPerChecker) : null;
        var graphChecker = flags.checkGraph() ? new GraphDataConsistencyChecker(context, maxMemoryPerChecker) : null;
        var idChecker = flags.checkGraph() ? new IdGeneratorConsistencyChecker(context, maxMemoryPerChecker) : null;
        var nonInlineValueStoreChecker = new NonInlineValueStoreChecker(
                context, idChecker != null ? idChecker::newVisitor : null, maxMemoryPerChecker);
        var mandatoryPropertiesChecker =
                flags.checkConstraints().propertyConstraints() ? new MandatoryPropertiesChecker(context) : null;
        var typeConstrainedPropertiesChecker =
                flags.checkConstraints().propertyConstraints() ? new PropertiesTypeConstraintChecker(context) : null;
        var relationshipEndpointConstraintChecker = flags.checkConstraints().relEndpointConstraints()
                ? new RelationshipEndpointLabelConstraintChecker(context)
                : null;
        var labelExistenceConstraintChecker = flags.checkConstraints().labelExistenceConstraints()
                ? new LabelExistenceConstraintChecker(context)
                : null;
        var storeReader = new StoreReader(context);
        storeReader.add(nonInlineValueStoreChecker);
        storeReader.add(valueIndexChecker);
        storeReader.add(graphChecker);
        storeReader.add(idChecker);
        storeReader.add(mandatoryPropertiesChecker);
        storeReader.add(typeConstrainedPropertiesChecker);
        storeReader.add(relationshipEndpointConstraintChecker);
        storeReader.add(labelExistenceConstraintChecker);
        storeReader.add(countsChecker);
        storeReader.add(degreesChecker);
        var watch = Stopwatch.start();
        storeReader.readStores();

        nonInlineValueStoreChecker.check();

        if (flags.checkIndexes()) {
            valueIndexChecker.check();
        }

        if (flags.checkGraph()) {
            graphChecker.check();
            idChecker.check();
        }

        if (flags.checkCounts()) {
            if (!multiversioned) {
                countsChecker.check();
            }
            degreesChecker.check();
        }
        if (progressOutput != null) {
            new PrintStream(progressOutput, true)
                    .println("Consistency check completed in " + Format.duration(watch.elapsed(TimeUnit.MILLISECONDS)));
        }
    }

    private void checkStructureConsistencyOfSmallStores() throws ConsistencyCheckIncompleteException {
        if (context.consistencyFlags.checkStructure()) {
            // Check all the "small" gbptree consistency checkables in parallel with each other,
            // each checked with a single thread.
            Collection<ThrowingAction<Exception>> smallStructureChecks = new ArrayList<>();
            idGeneratorFactory.visit(idGenerator -> smallStructureChecks.add(() -> checkConsistencyCheckable(
                    InconsistencyType.ID_GENERATOR, idGenerator, context, ProgressMonitorFactory.NONE, 1)));
            smallStructureChecks.add(() -> checkConsistencyCheckable(
                    InconsistencyType.METADATA_STORE,
                    context.stores.metaDataStore,
                    context,
                    ProgressMonitorFactory.NONE,
                    1));
            smallStructureChecks.add(() -> checkConsistencyCheckable(
                    InconsistencyType.LABEL_TOKEN_STORE,
                    context.stores.labelTokenStore,
                    context,
                    ProgressMonitorFactory.NONE,
                    1));
            smallStructureChecks.add(() -> checkConsistencyCheckable(
                    InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE,
                    context.stores.relationshipTypeTokenStore,
                    context,
                    ProgressMonitorFactory.NONE,
                    1));
            smallStructureChecks.add(() -> checkConsistencyCheckable(
                    InconsistencyType.PROPERTY_KEY_TOKEN_STORE,
                    context.stores.propertyKeyTokenStore,
                    context,
                    ProgressMonitorFactory.NONE,
                    1));
            context.parallelExecution.run(ContextTag.SMALL_STORE_STRUCTURE_CHECKER, smallStructureChecks);

            // note: structure checks of indexes are made by BlockIndexValuesConsistencyChecker
            // note: structure checks of counts store are made by CountsStoreConsistencyChecker
            // note: structure checks of degrees store are made by DegreesStoreConsistencyChecker
            // note: structure checks of huge store is made by BlockStoreReader before reading any other data
            // note: structure checks of dense store is made by BlockStoreReader, right before visiting
            //   all the dense relationships, to benefit from page cache hits
        }
    }

    static boolean checkConsistencyCheckable(
            InconsistencyType inconsistency,
            ConsistencyCheckable consistencyCheckable,
            Context context,
            ProgressMonitorFactory progressMonitorFactory) {
        return checkConsistencyCheckable(
                inconsistency, consistencyCheckable, context, progressMonitorFactory, context.numberOfThreads);
    }

    static boolean checkConsistencyCheckable(
            InconsistencyType inconsistency,
            ConsistencyCheckable consistencyCheckable,
            Context context,
            ProgressMonitorFactory progressMonitorFactory,
            int numberOfThreads) {
        if (!context.cancelled() && context.consistencyFlags.checkStructure()) {
            final var checkable = new ReflectiveReporterCheckable(consistencyCheckable, inconsistency);
            return checkable.check(
                    context.summary, context.log, context.contextFactory, numberOfThreads, progressMonitorFactory);
        }
        return true;
    }

    static final class Context implements AutoCloseable {
        private static final int NUM_PROGRESS_SECTIONS = 4;

        final AtomicBoolean cancelled = new AtomicBoolean(false);
        final ConsistencyFlags consistencyFlags;
        final Config config;
        final Stores stores;
        final TokenHolders tokenHolders;
        final ElementIdMapper elementIdMapper;
        final IndexProviderMap indexProviders;
        final ConsistencyCheckMonitor monitor;
        final Configuration configuration;
        final int numberOfThreads;
        final Log log;
        final ConsistencySummaryStatistics summary;
        final ProgressMonitorFactory progressMonitorFactory;
        final CursorContextFactory contextFactory;
        final MemoryTracker memoryTracker;
        final BlockCursorFactory cursorFactory;
        final SchemaCache schemaCache;
        final ParallelExecution parallelExecution;
        final long x1HighId;
        final long relationshipIdMapHighId;

        // filled by schema checker
        IndexAccessors indexAccessors;
        IndexSizes indexSizes;
        private int nextProgressSection;

        Context(
                ConsistencyFlags consistencyFlags,
                Config config,
                Stores stores,
                TokenHolders tokenHolders,
                ElementIdMapper elementIdMapper,
                IndexProviderMap indexProviders,
                Configuration configuration,
                Log log,
                ConsistencySummaryStatistics summary,
                ProgressMonitorFactory progressMonitorFactory,
                CursorContextFactory contextFactory,
                MemoryTracker memoryTracker,
                ConsistencyCheckMonitor monitor) {
            this.consistencyFlags = consistencyFlags;
            this.config = config;
            this.stores = stores;
            this.tokenHolders = tokenHolders;
            this.elementIdMapper = elementIdMapper;
            this.indexProviders = indexProviders;
            this.monitor = monitor;
            this.configuration = configuration;
            this.numberOfThreads = configuration.numberOfThreads();
            this.parallelExecution = new ParallelExecution(
                    configuration.numberOfThreads(),
                    exception -> cancel("%s: %s", InconsistencyType.UNEXPECTED_EXCEPTION, exception),
                    configuration.parallelWorkIdsPerChunk());
            this.log = log;
            this.summary = summary;
            this.progressMonitorFactory = progressMonitorFactory;
            this.contextFactory = contextFactory;
            this.memoryTracker = memoryTracker;
            this.cursorFactory =
                    new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, CursorAccessPatternTracer.NO_TRACING);
            this.schemaCache = new SchemaCache(
                    new StandardConstraintRuleAccessor(),
                    (a, b) -> a,
                    new BlockStorageIndexingBehaviour(stores.x1Store.recordUnitsPerPage()));

            this.x1HighId = stores.x1Store.idGenerator().getHighestWritten() + 1L;
            this.relationshipIdMapHighId =
                    stores.relationshipIdMapStore.idGenerator().getHighestWritten() + 1L;
        }

        boolean cancelled() {
            return cancelled.get();
        }

        void cancel() {
            cancelled.set(true);
        }

        void cancel(String reason, Object... args) {
            if (!cancelled.getAndSet(true)) {
                log.info(reason, args);
            }
        }

        ProgressListener createProgressMonitorFor(ContextTag tag, long totalCount) {
            return progressMonitorFactory.singlePart(
                    String.format("(%d/%d) %s", ++nextProgressSection, NUM_PROGRESS_SECTIONS, tag.description()),
                    totalCount);
        }

        CursorContext createCursorContextFor(ContextTag tag) {
            return contextFactory.create(tag.name());
        }

        SimpleStatistics.Map inconsistencies() {
            return new SimpleStatistics.Map(summary);
        }

        void logError(SimpleStatistics statistics, String format, Object... arguments) {
            logError(statistics, 1, format, arguments);
        }

        void logError(SimpleStatistics statistics, int numInconsistencies, String format, Object... arguments) {
            statistics.errors += numInconsistencies;
            log.error(format, arguments);
        }

        void logWarning(SimpleStatistics statistics, String format, Object... arguments) {
            logWarning(statistics, 1, format, arguments);
        }

        void logWarning(SimpleStatistics statistics, int numInconsistencies, String format, Object... arguments) {
            statistics.warnings += numInconsistencies;
            log.warn(format, arguments);
        }

        /**
         * @return when this store was created, as milliseconds since the epoch.
         */
        long storeCreationTime() {
            return stores.metaDataStore.getStoreId().getCreationTime();
        }

        /**
         * @return a string containing information about the token with the given ID, like its type and name.
         */
        String token(TokenType tokenType, int id) {
            var tokenHolder = tokenType.tokenHolder(tokenHolders);
            try {
                var tokenName = tokenHolder.getTokenById(id).name();
                return tokenType.withNameAndId(tokenName, id);
            } catch (TokenNotFoundException e) {
                return tokenType.withId(id);
            }
        }

        long x1HighId() {
            return x1HighId;
        }

        @Override
        public void close() {
            cancel();
            indexAccessors.close();
        }
    }

    static class SimpleStatistics implements AutoCloseable {
        private final ConsistencySummaryStatistics summary;
        private final InconsistencyType inconsistency;

        int errors;
        int warnings;

        SimpleStatistics(ConsistencySummaryStatistics summary, InconsistencyType inconsistency) {
            this.summary = summary;
            this.inconsistency = inconsistency;
        }

        void update() {
            summary.update(inconsistency.name(), errors, warnings);
            errors = 0;
            warnings = 0;
        }

        @Override
        public void close() {
            update();
        }

        static class Map implements AutoCloseable {
            private final ConsistencySummaryStatistics summary;
            private final java.util.Map<InconsistencyType, SimpleStatistics> map =
                    new EnumMap<>(InconsistencyType.class);

            Map(ConsistencySummaryStatistics summary) {
                this.summary = summary;
            }

            SimpleStatistics get(InconsistencyType inconsistency) {
                return map.computeIfAbsent(inconsistency, i -> new SimpleStatistics(summary, i));
            }

            void update() {
                map.values().forEach(SimpleStatistics::update);
            }

            @Override
            public void close() {
                update();
            }

            long reportedInconsistencies() {
                return map.values().stream()
                        .mapToLong(s -> s.errors + s.warnings)
                        .sum();
            }
        }
    }

    record ReflectiveReporterCheckable(ConsistencyCheckable checkable, InconsistencyType inconsistency) {
        boolean check(
                ConsistencySummaryStatistics summary,
                Log log,
                CursorContextFactory contextFactory,
                int numThreads,
                ProgressMonitorFactory progressMonitorFactory) {
            try (var inconsistencies = new SimpleStatistics(summary, inconsistency)) {
                final var reporterFactory = new ReporterFactory((proxy, method, args) -> {
                    if (Object.class.equals(method.getDeclaringClass())) {
                        // Do not report on methods from Object, e.g toString and equals
                        return null;
                    }

                    final var message = DocumentedUtils.extractFormattedMessage(method, args);
                    if (method.getAnnotation(Warning.class) == null) {
                        log.error(message);
                        inconsistencies.errors++;
                    } else {
                        log.warn(message);
                        inconsistencies.warnings++;
                    }
                    return null;
                });

                return checkable.consistencyCheck(reporterFactory, contextFactory, numThreads, progressMonitorFactory);
            }
        }
    }

    enum SchemaType {
        INDEX,
        CONSTRAINT;

        static SchemaType of(IndexDescriptor ignored) {
            return INDEX;
        }

        static SchemaType of(ConstraintDescriptor ignored) {
            return CONSTRAINT;
        }

        static SchemaType of(SchemaRule rule) throws MalformedSchemaRuleException {
            if (rule instanceof final IndexDescriptor index) {
                return of(index);
            }
            if (rule instanceof final ConstraintDescriptor constraint) {
                return of(constraint);
            }
            throw MalformedSchemaRuleException.internalError(
                    BlockConsistencyChecker.class.getSimpleName(),
                    "Cannot create " + SchemaType.class.getSimpleName() + " from " + rule);
        }

        static String toString(IndexDescriptor index) {
            return of(index).withId(index.getId());
        }

        static String toString(ConstraintDescriptor constraint) {
            return of(constraint).withId(constraint.getId());
        }

        static String toString(SchemaRule rule) throws MalformedSchemaRuleException {
            return of(rule).withId(rule.getId());
        }

        String withId(long id) {
            return this + "{id=" + id + "}";
        }
    }

    enum EntityType {
        NODE,
        RELATIONSHIP;

        String S() {
            return this + "S";
        }

        String x1() {
            return "x1 " + this;
        }

        String xd() {
            return "xd " + this;
        }

        String x1WithId(long x1Id) {
            return x1() + withIdStr(x1Id);
        }

        String xdWithId(long xdId) {
            return xd() + withIdStr(xdId);
        }

        String withId(long id) {
            return switch (this) {
                case NODE -> x1WithId(id);
                case RELATIONSHIP -> "%s (%s)".formatted(this.toString(), withIdStr(id));
            };
        }

        String withIds(long x1Id, long xdId) {
            return xdId == BlockConstants.NULL ? x1WithId(x1Id) : "%s (%s)".formatted(xdWithId(xdId), x1WithId(x1Id));
        }

        /**
         * Convenience for when this method could be used for both sparse and dense, where if x1 != NULL
         * then call {@link #withIds(long, long)} otherwise call {@link #withId(long)}.
         */
        String withIds(long x1Id, long xdId, long entityId) {
            if (x1Id != BlockConstants.NULL) {
                return withIds(x1Id, xdId);
            }
            return withId(entityId);
        }

        String withIdTypeDirection(long id, int type, RelationshipDirection direction) {
            return switch (this) {
                case NODE -> throw new IllegalStateException("Not supported for " + this);
                case RELATIONSHIP -> "%s (id:%d, type:%d, direction:%s".formatted(this.toString(), id, type, direction);
            };
        }

        org.neo4j.common.EntityType toPublicApi() {
            return switch (this) {
                case NODE -> org.neo4j.common.EntityType.NODE;
                case RELATIONSHIP -> org.neo4j.common.EntityType.RELATIONSHIP;
            };
        }

        static EntityType fromPublicApi(org.neo4j.common.EntityType type) {
            return switch (type) {
                case NODE -> NODE;
                case RELATIONSHIP -> RELATIONSHIP;
            };
        }

        private String withIdStr(long id) {
            return "{id=" + id + "}";
        }
    }

    enum TokenType {
        LABEL(InconsistencyType.LABEL, TokenHolders::labelTokens),
        RELATIONSHIP_TYPE(InconsistencyType.RELATIONSHIP_TYPE, TokenHolders::relationshipTypeTokens),
        PROPERTY_KEY(InconsistencyType.PROPERTY_KEY, TokenHolders::propertyKeyTokens);

        private final InconsistencyType inconsistencyType;
        private final Function<TokenHolders, TokenHolder> tokenRegistryFunction;

        TokenType(InconsistencyType inconsistencyType, Function<TokenHolders, TokenHolder> tokenRegistryFunction) {
            this.inconsistencyType = inconsistencyType;
            this.tokenRegistryFunction = tokenRegistryFunction;
        }

        InconsistencyType inconsistencyType() {
            return inconsistencyType;
        }

        TokenHolder tokenHolder(TokenHolders tokenHolders) {
            return tokenRegistryFunction.apply(tokenHolders);
        }

        String S() {
            return this + "S";
        }

        String withNameAndId(String name, long id) {
            return this + "{'" + name + "' id=" + id + "}";
        }

        String withId(long id) {
            return this + "{id=" + id + "}";
        }

        static TokenType of(org.neo4j.common.EntityType entityType) {
            return switch (entityType) {
                case NODE -> TokenType.LABEL;
                case RELATIONSHIP -> TokenType.RELATIONSHIP_TYPE;
            };
        }
    }

    enum StoreType {
        METADATA,
        COUNTS,
        SCHEMA,
        NODE,
        DYNAMIC_NODE,
        RELATIONSHIP,
        DYNAMIC_RELATIONSHIP,
        DENSE_RELATIONSHIP,
        DENSE_DEGREES,
        BIG_PROPERTY_VALUE,
        VECTOR,
        UNKNOWN_NON_INLINE,
        LABEL_INDEX,
        RELATIONSHIP_TYPE_INDEX,
        PROPERTY_KEY_TOKEN,
        RELATIONSHIP_DEGREES,
        HUGE_ENTITY;

        String store() {
            return this + " store";
        }
    }

    enum ContextTag {
        LOADING_SCHEMA,
        SMALL_STORE_STRUCTURE_CHECKER,
        COUNTS_STORE_STRUCTURE_CHECKER,
        RELATIONSHIP_DEGREES_STORE_STRUCTURE_CHECKER,
        DENSE_RELATIONSHIP_STORE_STRUCTURE_CHECKER,
        INDEX_STRUCTURE_CHECKER("Index structure integrity"),
        GRAPH_CHECKER,
        ID_CHECKER("ID generators"),
        NON_INLINE_STORE_CHECKER,
        STORE_READER_X1XD("Sparse data"),
        STORE_READER_DENSE("Dense data"),
        STORE_READER_MAPPED("Mapped relationships"),
        INDEX_CHECKER,
        CONSTRAINT_CHECKER,
        HUGE_ENTITY_STORE_CHECKER;

        private final String description;

        ContextTag() {
            this(null);
        }

        ContextTag(String description) {
            this.description = description;
        }

        public String description() {
            return description != null ? description : name();
        }
    }

    public enum InconsistencyType {
        METADATA_STORE,
        COUNTS_STORE,
        ID_GENERATOR,
        SCHEMA_STORE,
        LABEL_TOKEN_STORE,
        RELATIONSHIP_TYPE_TOKEN_STORE,
        PROPERTY_KEY_TOKEN_STORE,
        RELATIONSHIP_DEGREES_STORE,
        DENSE_RELATIONSHIP_STORE,
        BIG_PROPERTY_VALUE_STORE,
        VECTOR_STORE,
        UNKNOWN_NON_INLINE_STORE,
        HUGE_ENTITY_STORE,

        SCHEMA_RULE,
        CONSTRAINT_RULE,
        INDEX,
        NODE,
        RELATIONSHIP,
        LABEL,
        RELATIONSHIP_TYPE,
        PROPERTY_KEY,

        CONSTRAINT_VIOLATION, // todo: Is this a good type?

        UNEXPECTED_EXCEPTION
    }

    public record Configuration(int numberOfThreads, int parallelWorkIdsPerChunk) {
        public Configuration withNumberOfThreads(int numberOfThreads) {
            return new Configuration(numberOfThreads, parallelWorkIdsPerChunk);
        }

        public Configuration withParallelWorkIdsPerChunk(int parallelWorkIdsPerChunk) {
            return new Configuration(numberOfThreads, parallelWorkIdsPerChunk);
        }
    }

    public static Configuration configuration() {
        return new Configuration(Runtime.getRuntime().availableProcessors(), ParallelExecution.DEFAULT_IDS_PER_CHUNK);
    }
}
