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

import static org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker.readOnly;
import static org.neo4j.kernel.impl.factory.DbmsInfo.TOOL;
import static org.neo4j.kernel.impl.index.schema.SchemaIndexExtensionLoader.instantiateExtensions;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableInt;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.StringAssert;
import org.neo4j.collection.Dependencies;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModel.HostedOnMode;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Configuration;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersionProviders;
import org.neo4j.kernel.database.DatabaseTracers;
import org.neo4j.kernel.impl.scheduler.JobSchedulerFactory;
import org.neo4j.kernel.impl.transaction.state.StaticIndexProviderMapFactory;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.kernel.recovery.LogTailExtractor;
import org.neo4j.logging.internal.SimpleLogService;
import org.neo4j.logging.log4j.Log4jLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.Monitors;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.test.assertion.VerboseSoftAssertions;
import org.neo4j.test.utils.PageCacheSupport;

public class TestConsistencyChecker {
    private final Supplier<ConsistencyFlags> flags;
    private final Config config;
    private final DatabaseLayout layout;
    private final FileSystemAbstraction fileSystem;
    private final PageCache pageCache;
    private final BlockStorageEngineFactory storageEngineFactory;
    private final Configuration configuration;
    private final RecoveryCleanupWorkCollector recoveryCleanupWorkCollector;
    private final Monitors monitors;
    private final CursorContextFactory contextFactory;
    private final PageCacheTracer pageCacheTracer;
    private final DatabaseTracers databaseTracers;
    private final MemoryTracker memoryTracker;
    private final Class<?> loggingClass;
    private final OutputStream logStream;

    private ConsistencyCheckMonitor.EntityStatistics observedEntityStatistics;

    public TestConsistencyChecker(
            Config config,
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            DatabaseTracers databaseTracers,
            MemoryTracker memoryTracker,
            Class<?> loggingClass,
            OutputStream logStream,
            Supplier<ConsistencyFlags> flags,
            Configuration configuration) {
        this.config = config;
        this.fileSystem = fileSystem;
        this.pageCache = pageCache;
        this.databaseTracers = databaseTracers;
        this.memoryTracker = memoryTracker;
        this.loggingClass = loggingClass;
        this.logStream = logStream;
        this.flags = flags;
        this.layout = BlockDatabaseLayout.of(config);
        this.storageEngineFactory = (BlockStorageEngineFactory) StorageEngineFactory.selectStorageEngine(config);
        this.configuration = configuration;
        this.recoveryCleanupWorkCollector = RecoveryCleanupWorkCollector.ignore();
        this.contextFactory = CursorContextFactory.NULL_CONTEXT_FACTORY;
        this.pageCacheTracer = PageCacheTracer.NULL;
        this.monitors = new Monitors();
    }

    public ConsistencySummaryStatistics summary() throws ConsistencyCheckIncompleteException {
        final var summary = new ConsistencySummaryStatistics();

        final var tokenHolders = storageEngineFactory.loadReadOnlyTokens(
                fileSystem, layout, config, pageCache, pageCacheTracer, true, contextFactory, memoryTracker);

        final var logTailExtractor = new LogTailExtractor(fileSystem, config, storageEngineFactory, databaseTracers);

        try (var life = new Lifespan()) {
            final var logProvider = new Log4jLogProvider(logStream);
            final var logService = life.add(new SimpleLogService(logProvider));
            final var log = logProvider.getLog(loggingClass);

            final var jobScheduler = life.add(JobSchedulerFactory.createInitialisedScheduler());

            final var extensions = life.add(instantiateExtensions(
                    layout,
                    fileSystem,
                    config,
                    logService,
                    pageCache,
                    jobScheduler,
                    recoveryCleanupWorkCollector,
                    TOOL,
                    monitors,
                    tokenHolders,
                    databaseTracers.getPageCacheTracer(),
                    readOnly()));

            Dependencies dependencies = new Dependencies(extensions);
            dependencies.satisfyDependency(VersionStorage.EMPTY_STORAGE);

            final var indexProviders = life.add(StaticIndexProviderMapFactory.create(
                    life,
                    config,
                    KernelVersionProviders.latestFromConfig(config),
                    pageCache,
                    fileSystem,
                    logService,
                    monitors,
                    readOnly(),
                    HostedOnMode.SINGLE,
                    recoveryCleanupWorkCollector,
                    layout,
                    tokenHolders,
                    jobScheduler,
                    contextFactory,
                    pageCacheTracer,
                    dependencies));

            storageEngineFactory.consistencyCheck(
                    fileSystem,
                    layout,
                    config,
                    pageCache,
                    indexProviders,
                    log,
                    summary,
                    configuration,
                    null,
                    flags.get(),
                    contextFactory,
                    pageCacheTracer,
                    logTailExtractor.getTailMetadata(layout, memoryTracker),
                    memoryTracker,
                    (ConsistencyCheckMonitor) entityStatistics -> observedEntityStatistics = entityStatistics);

        } catch (IOException e) {
            throw new ConsistencyCheckIncompleteException(e);
        }

        return summary;
    }

    Inconsistencies expectedInconsistencies(SoftAssertions softAssertions) {
        return new ErrorsAndWarnings(softAssertions);
    }

    Inconsistencies expectedWarnings(SoftAssertions softAssertions) {
        return new OnlyWarnings(softAssertions);
    }

    Inconsistencies expectNoInconsistencies() {
        return new NoInconsistencies();
    }

    Inconsistencies expectNoInconsistencies(SoftAssertions softAssertions) {
        return new NoInconsistencies(softAssertions);
    }

    ConsistencyCheckMonitor.EntityStatistics observedEntityStatistics() {
        return observedEntityStatistics;
    }

    interface Inconsistencies extends AutoCloseable {
        default Inconsistencies assertInconsistency(InconsistencyType inconsistency) {
            return assertInconsistency(inconsistency, 1);
        }

        Inconsistencies assertInconsistency(InconsistencyType inconsistency, int count);

        default Inconsistencies assertWarning() {
            return assertWarnings(1);
        }

        Inconsistencies assertWarnings(int count);

        Inconsistencies assertLog(Consumer<StringAssert> logAssert);

        void assertOnSummary() throws ConsistencyCheckIncompleteException;

        @Override
        default void close() throws ConsistencyCheckIncompleteException {
            assertOnSummary();
        }

        abstract class Delegate implements Inconsistencies {
            final Inconsistencies delegate;

            Delegate(Inconsistencies delegate) {
                this.delegate = delegate;
            }

            @Override
            public Inconsistencies assertInconsistency(InconsistencyType inconsistency) {
                delegate.assertInconsistency(inconsistency);
                return this;
            }

            @Override
            public Inconsistencies assertInconsistency(InconsistencyType inconsistency, int count) {
                delegate.assertInconsistency(inconsistency, count);
                return this;
            }

            @Override
            public Inconsistencies assertWarning() {
                delegate.assertWarning();
                return this;
            }

            @Override
            public Inconsistencies assertWarnings(int count) {
                delegate.assertWarnings(count);
                return this;
            }

            @Override
            public Inconsistencies assertLog(Consumer<StringAssert> logAssert) {
                delegate.assertLog(logAssert);
                return this;
            }

            @Override
            public void assertOnSummary() throws ConsistencyCheckIncompleteException {
                delegate.assertOnSummary();
            }

            @Override
            public void close() throws ConsistencyCheckIncompleteException {
                delegate.close();
            }
        }
    }

    private abstract class BaseInconsistencies implements Inconsistencies {
        private final SoftAssertions softly;
        private final boolean internalSoftAssertions;
        private final List<Consumer<StringAssert>> logAsserts = new ArrayList<>();
        protected final Map<InconsistencyType, MutableInt> inconsistencies = new EnumMap<>(InconsistencyType.class);
        protected int warnings;

        protected BaseInconsistencies() {
            this(new VerboseSoftAssertions(), true);
        }

        protected BaseInconsistencies(SoftAssertions softAssertions) {
            this(softAssertions, false);
        }

        protected BaseInconsistencies(SoftAssertions softAssertions, boolean internalSoftAssertions) {
            this.softly = softAssertions;
            this.internalSoftAssertions = internalSoftAssertions;
        }

        @Override
        public Inconsistencies assertLog(Consumer<StringAssert> logAssert) {
            this.logAsserts.add(logAssert);
            return this;
        }

        @Override
        public void assertOnSummary() throws ConsistencyCheckIncompleteException {
            final var summary = summary();
            softly.assertThat(summary.isConsistent())
                    .as("database is consistent")
                    .isEqualTo(inconsistencies.isEmpty());

            softly.assertThat(summary.getTotalWarningCount())
                    .as("consistency warnings")
                    .isEqualTo(warnings);

            for (final var inconsistency : InconsistencyType.values()) {
                final var actual = summary.getInconsistencyCountForRecordType(inconsistency.name());
                final var expected = inconsistencies
                        .getOrDefault(inconsistency, new MutableInt())
                        .intValue();

                softly.assertThat(actual)
                        .as("number of %s inconsistencies", inconsistency)
                        .isEqualTo(expected);
            }

            if (!logAsserts.isEmpty()) {
                final var log = softly.assertThat(logStream.toString());
                for (final var logAssert : logAsserts) {
                    logAssert.accept(log);
                }
            }

            if (internalSoftAssertions) {
                try {
                    softly.assertAll();
                } catch (Throwable t) {
                    t.addSuppressed(new RuntimeException(
                            "Consistency check log:" + System.lineSeparator() + logStream.toString()));
                    throw t;
                }
            }
        }
    }

    private class NoInconsistencies extends BaseInconsistencies {
        public NoInconsistencies() {
            super();
        }

        public NoInconsistencies(SoftAssertions softAssertions) {
            super(softAssertions);
        }

        @Override
        public Inconsistencies assertWarnings(int count) {
            throw new IllegalStateException("No warnings can be added");
        }

        @Override
        public Inconsistencies assertInconsistency(InconsistencyType inconsistency, int count) {
            throw new IllegalStateException("No %s can be added".formatted(Inconsistencies.class.getSimpleName()));
        }
    }

    private class OnlyWarnings extends NoInconsistencies {
        public OnlyWarnings(SoftAssertions softAssertions) {
            super(softAssertions);
        }

        @Override
        public Inconsistencies assertWarnings(int count) {
            warnings += count;
            return this;
        }
    }

    private class ErrorsAndWarnings extends OnlyWarnings {
        public ErrorsAndWarnings(SoftAssertions softAssertions) {
            super(softAssertions);
        }

        @Override
        public Inconsistencies assertInconsistency(InconsistencyType inconsistency, int count) {
            inconsistencies
                    .computeIfAbsent(inconsistency, i -> new MutableInt())
                    .add(count);
            return this;
        }
    }

    public static void expectedAndAssertNoInconsistencies(
            Config config, FileSystemAbstraction fileSystem, Class<?> loggingClass)
            throws ConsistencyCheckIncompleteException {
        expectedAndAssertNoInconsistencies(config, fileSystem, loggingClass, BlockConsistencyChecker.configuration());
    }

    /**
     * Create and run a test consistency checker, using a {@link PageCache} that provides consistent reads. The result
     * of running the checker should be that no inconsistencies are observed.
     * @param config the database config to use
     * @param fileSystem the file system to use
     * @param loggingClass the test class to use for logging purposes
     * @param configuration the configuration to use
     */
    public static void expectedAndAssertNoInconsistencies(
            Config config, FileSystemAbstraction fileSystem, Class<?> loggingClass, Configuration configuration)
            throws ConsistencyCheckIncompleteException {
        try (var pageCache = new PageCacheSupport().getPageCache(fileSystem)) {
            final var checker = new TestConsistencyChecker(
                    config,
                    fileSystem,
                    pageCache,
                    DatabaseTracers.EMPTY,
                    EmptyMemoryTracker.INSTANCE,
                    loggingClass,
                    new ByteArrayOutputStream(),
                    () -> ConsistencyFlags.ALL,
                    configuration);
            checker.expectNoInconsistencies().assertOnSummary();
        }
    }
}
