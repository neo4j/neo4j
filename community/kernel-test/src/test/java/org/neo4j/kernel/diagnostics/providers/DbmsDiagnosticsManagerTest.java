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
package org.neo4j.kernel.diagnostics.providers;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.kernel.database.DatabaseIdFactory.from;
import static org.neo4j.logging.LogAssertions.assertThat;
import static org.neo4j.wal.files.LogFilesBuilder.readableBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.neo4j.collection.Dependencies;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.database.DatabaseContext;
import org.neo4j.dbms.database.DatabaseHosting;
import org.neo4j.dbms.database.DatabaseHostingProvider;
import org.neo4j.dbms.database.StandaloneDatabaseContext;
import org.neo4j.internal.diagnostics.DiagnosticsLogger;
import org.neo4j.internal.diagnostics.DiagnosticsProvider;
import org.neo4j.io.device.DeviceMapper;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.database.DatabaseId;
import org.neo4j.kernel.database.DatabaseIdFactory;
import org.neo4j.kernel.database.NamedDatabaseId;
import org.neo4j.kernel.impl.factory.DbmsInfo;
import org.neo4j.kernel.impl.scheduler.JobSchedulerFactory;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.internal.SimpleLogService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.Race;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.CallingThreadJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.WALService;

@TestDirectoryExtension
class DbmsDiagnosticsManagerTest {
    // DbmsDiagnosticsManager.conciseDumpThreshold default
    private static final int CONCISE_DUMP_THRESHOLD = 10;
    private static final NamedDatabaseId DEFAULT_DATABASE_ID = from(DEFAULT_DATABASE_NAME, UUID.randomUUID());

    @Inject
    private TestDirectory directory;

    private DbmsDiagnosticsManager diagnosticsManager;
    private AssertableLogProvider logProvider;
    private final SortedMap<NamedDatabaseId, DatabaseHosting> hostings = new TreeMap<>();
    private final MapHostingProvider hostingProvider = new MapHostingProvider(hostings);
    private StorageEngine storageEngine;
    private StorageEngineFactory storageEngineFactory;
    private Database defaultDatabase;
    private Dependencies dependencies;

    @BeforeEach
    void setUp() throws IOException {
        logProvider = new AssertableLogProvider();

        storageEngine = mock(StorageEngine.class);
        storageEngineFactory = mock(StorageEngineFactory.class);
        defaultDatabase = prepareDatabase();
        when(storageEngineFactory.listStorageFiles(any(), any())).thenReturn(Collections.emptyList());

        dependencies = dependenciesOf(Config.defaults(), hostingProvider, new CallingThreadJobScheduler());

        hostings.put(DEFAULT_DATABASE_ID, new StandaloneDatabaseContext(defaultDatabase));

        diagnosticsManager = new DbmsDiagnosticsManager(dependencies, new SimpleLogService(logProvider));
    }

    @Test
    void dumpSystemDiagnostics() {
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpSystemDiagnostics();

        assertContainsSystemDiagnostics();
    }

    @Test
    void dumpDatabaseDiagnostics() {
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpDatabaseDiagnostics(defaultDatabase);

        assertContainsDatabaseDiagnostics();
    }

    @Test
    void dumpDatabaseDiagnosticsNotInterleavedWithEachother() throws Throwable {
        Database secondDatabase = prepareDatabase(DatabaseIdFactory.from("second", UUID.randomUUID()));
        assertThat(logProvider).doesNotHaveAnyLogs();

        Race race = new Race();
        race.addContestant(() -> diagnosticsManager.dumpDatabaseDiagnostics(defaultDatabase));
        race.addContestant(() -> diagnosticsManager.dumpDatabaseDiagnostics(secondDatabase));
        race.go();

        // Assert that diagnostics messages from the two databases are not interleaved.
        // If they are the sequence of the diagnostics provider headers will not be ordered correctly.
        assertThat(logProvider.serialize())
                .containsSubsequence(
                        "Database: ",
                        "Version",
                        "Store files",
                        "Transaction log",
                        "Database: ",
                        "Version",
                        "Store files",
                        "Transaction log");
    }

    @Test
    void dumpDatabaseDiagnosticsNotInterleaved() throws Throwable {
        assertThat(logProvider).doesNotHaveAnyLogs();

        Race race = new Race().withRandomStartDelays();
        race.addContestant(() -> diagnosticsManager.dumpDatabaseDiagnostics(defaultDatabase));
        race.addContestant(() -> logProvider.getLog("test").info("Testlog message"));
        race.go();

        // Assert that diagnostics messages from one database is not interleaved with other log messages.
        assertThat(logProvider.serialize())
                .satisfiesAnyOf(
                        string -> assertThat(string)
                                .containsSubsequence(
                                        "Database: ", "Version", "Store files", "Transaction log", "Testlog message"),
                        string -> assertThat(string)
                                .containsSubsequence(
                                        "Testlog message", "Database: ", "Version", "Store files", "Transaction log"));
    }

    @Test
    void dumpDatabaseDiagnosticInSegments() throws Exception {
        try (JobScheduler jobScheduler = JobSchedulerFactory.createInitialisedScheduler()) {
            var dependencies = dependenciesOf(
                    Config.defaults(GraphDatabaseInternalSettings.split_diagnostics, true),
                    hostingProvider,
                    jobScheduler);
            var diagnosticsManager = new DbmsDiagnosticsManager(dependencies, new SimpleLogService(logProvider));
            diagnosticsManager.dumpDatabaseDiagnostics(defaultDatabase);

            assertThat(logProvider)
                    .containsMessagesEventually(
                            MINUTES.toMillis(1), "Database: ", "Version", "Store files", "Transaction log");
            assertThat(logProvider)
                    .messageCount("[ Database:", "[ Store files ]", "[ Transaction log ]")
                    .isEqualTo(3);
        }
    }

    @Test
    void dumpDatabaseDiagnosticInSegmentsNotInterleaved() throws Throwable {
        try (JobScheduler jobScheduler = JobSchedulerFactory.createInitialisedScheduler()) {
            var dependencies = dependenciesOf(
                    Config.defaults(GraphDatabaseInternalSettings.split_diagnostics, true),
                    hostingProvider,
                    jobScheduler);
            var diagnosticsManager = new DbmsDiagnosticsManager(dependencies, new SimpleLogService(logProvider));

            int numDbs = 5;
            List<NamedDatabaseId> dbs = new ArrayList<>();
            Race race = new Race();
            for (int i = 0; i < numDbs; i++) {
                NamedDatabaseId dbId = from("database" + i, UUID.randomUUID());
                Database database = prepareDatabase(dbId);
                dbs.add(dbId);
                race.addContestant(() -> diagnosticsManager.dumpDatabaseDiagnostics(database));
            }
            race.go();

            String[] messages = dbs.stream().map(NamedDatabaseId::logPrefix).toArray(String[]::new);
            assertThat(logProvider).containsMessagesEventually(MINUTES.toMillis(1), messages);

            // Assert that segments are not interleaved
            var logCalls = logProvider.getLogCalls().stream()
                    .map(AssertableLogProvider.LogCall::toString)
                    .map(s -> s.substring(s.indexOf('[') + 1, s.indexOf(']')))
                    .toList();
            List<String> order = new ArrayList<>();
            String prev = null;
            for (String logCall : logCalls) {
                if (!logCall.equals(prev)) {
                    prev = logCall;
                    order.add(logCall);
                }
            }
            assertThat(order).hasSize(numDbs);
        }
    }

    @Test
    void dumpDatabaseDiagnosticsContainsDbName() {
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpDatabaseDiagnostics(defaultDatabase);

        // Assert that database diagnostics contain the database name on each line
        assertThat(logProvider)
                .eachMessageContains(defaultDatabase.getNamedDatabaseId().logPrefix());
    }

    @Test
    void dumpDiagnosticsEvenOnFailure() {
        DiagnosticsProvider diagnosticsProvider = new DiagnosticsProvider() {
            @Override
            public String getDiagnosticsName() {
                return "foo";
            }

            @Override
            public void dump(DiagnosticsLogger logger) {
                throw new RuntimeException("error during dump");
            }
        };

        dependencies.satisfyDependency(diagnosticsProvider);

        diagnosticsManager.dumpAll();
        assertThat(logProvider.serialize())
                .containsSubsequence(
                        "Failure while logging diagnostics",
                        "error during dump",
                        "System diagnostics",
                        "foo",
                        "Database: ");
    }

    @Test
    void dumpDiagnosticOfStoppedDatabase() {
        when(defaultDatabase.isStarted()).thenReturn(false);
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpAll();

        assertThat(logProvider)
                .containsMessages("Database: " + DEFAULT_DATABASE_NAME.toLowerCase(), "Database is stopped.");
    }

    @Test
    void dumpHostingWithoutDatabaseAsItsStatus() {
        // the default database is started, so only the hosting can report "stopped"
        hostings.put(from("hosting", UUID.randomUUID()), new HostingWithoutDatabase(false));
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpAll();

        assertContainsDatabaseDiagnostics();
        assertThat(logProvider.serialize()).containsSubsequence("Database: hosting", "Database is stopped.");
    }

    @Test
    void dumpDiagnosticsInConciseForm() {
        hostings.clear();
        int numberOfDatabases = 1000;
        for (int i = 0; i < numberOfDatabases; i++) {
            Database database = mock(Database.class);
            NamedDatabaseId namedDatabaseId = from("database" + i, UUID.randomUUID());
            when(database.getNamedDatabaseId()).thenReturn(namedDatabaseId);
            hostings.put(namedDatabaseId, new StandaloneDatabaseContext(database));
        }
        var databaseNames =
                hostings.keySet().stream().map(NamedDatabaseId::name).toArray(String[]::new);

        diagnosticsManager.dumpAll();

        assertThat(logProvider).containsMessagesOnce(databaseNames);
    }

    @Test
    void dumpHostingWithoutDatabaseInConciseForm() {
        for (int i = 0; i < CONCISE_DUMP_THRESHOLD; i++) {
            hostings.put(from("database" + i, UUID.randomUUID()), new HostingWithoutDatabase(true));
        }
        hostings.put(from("stoppedhosting", UUID.randomUUID()), new HostingWithoutDatabase(false));
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpAll();

        assertThat(logProvider.serialize())
                .containsSubsequence("Started Databases", "database0", "Stopped Databases", "stoppedhosting");
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void dumpNativeAccessProviderOnLinux() {
        diagnosticsManager.dumpAll();
        assertThat(logProvider).containsMessages("Linux native access is available.");
        assertThat(logProvider).containsMessages("Native async IO provider: async IO provider is not available.");
    }

    @Test
    @DisabledOnOs(OS.LINUX)
    void dumpNativeAccessProviderOnNonLinux() {
        diagnosticsManager.dumpAll();
        assertThat(logProvider).containsMessages("Native access is not available for current platform.");
        assertThat(logProvider).containsMessages("Native async IO provider: async IO provider is not available.");
    }

    @Test
    void dumpAllDiagnostics() {
        assertThat(logProvider).doesNotHaveAnyLogs();

        diagnosticsManager.dumpAll();

        assertContainsSystemDiagnostics();
        assertContainsDatabaseDiagnostics();
    }

    @Test
    void dumpAdditionalDiagnosticsIfPresent() {
        diagnosticsManager.dumpAll();

        assertNoAdditionalDiagnostics();

        DiagnosticsProvider diagnosticsProvider = new DiagnosticsProvider() {
            @Override
            public String getDiagnosticsName() {
                return "foo";
            }

            @Override
            public void dump(DiagnosticsLogger logger) {}
        };
        dependencies.satisfyDependency(diagnosticsProvider);

        logProvider.clear();
        diagnosticsManager.dumpAll();
        assertContainingAdditionalDiagnostics(diagnosticsProvider);
    }

    private void assertContainsSystemDiagnostics() {
        assertThat(logProvider)
                .containsMessages(
                        "System diagnostics",
                        "System memory information",
                        "JVM memory information",
                        "(IANA) TimeZone database version",
                        "Operating system information",
                        "System properties",
                        "JVM information",
                        "Java classpath",
                        "Library path",
                        "Network information",
                        "DBMS config",
                        "Packaging");
    }

    private void assertContainingAdditionalDiagnostics(DiagnosticsProvider diagnosticsProvider) {
        assertThat(logProvider).containsMessages(diagnosticsProvider.getDiagnosticsName());
    }

    private void assertNoAdditionalDiagnostics() {
        assertThat(logProvider).doesNotContainMessage("Additional diagnostics");
    }

    private void assertContainsDatabaseDiagnostics() {
        assertThat(logProvider)
                .containsMessages(
                        "Database: " + DEFAULT_DATABASE_NAME.toLowerCase(),
                        "Version",
                        "Store files",
                        "Transaction log");
    }

    private record HostingWithoutDatabase(boolean isStarted) implements DatabaseHosting {
        @Override
        public DependencyResolver dependencies() {
            return new Dependencies();
        }

        @Override
        public Optional<DatabaseContext> databaseContext() {
            return Optional.empty();
        }
    }

    private record MapHostingProvider(SortedMap<NamedDatabaseId, DatabaseHosting> hostings)
            implements DatabaseHostingProvider<DatabaseHosting> {
        @Override
        public Optional<DatabaseHosting> hosting(NamedDatabaseId namedDatabaseId) {
            return Optional.ofNullable(hostings.get(namedDatabaseId));
        }

        @Override
        public Optional<DatabaseHosting> hosting(DatabaseId databaseId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<DatabaseHosting> hosting(String databaseName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<NamedDatabaseId> hostedDatabases() {
            return Set.copyOf(hostings.keySet());
        }
    }

    private Database prepareDatabase() throws IOException {
        return prepareDatabase(DEFAULT_DATABASE_ID);
    }

    private Database prepareDatabase(NamedDatabaseId databaseId) throws IOException {
        Database database = mock(Database.class);

        Dependencies databaseDependencies = new Dependencies();
        databaseDependencies.satisfyDependency(DbmsInfo.COMMUNITY);
        databaseDependencies.satisfyDependency(storageEngine);
        databaseDependencies.satisfyDependency(storageEngineFactory);
        databaseDependencies.satisfyDependency(new DefaultFileSystemAbstraction());
        databaseDependencies.satisfyDependency(DeviceMapper.UNKNOWN_MAPPER);
        DatabaseLayout layout = DatabaseLayout.ofFlat(directory.homePath());
        WALService walService = databaseDependencies.satisfyDependency(readableBuilder(
                        layout,
                        directory.getFileSystem(),
                        LatestVersions.LATEST_KERNEL_VERSION_PROVIDER,
                        LatestVersions.LATEST_LOG_FORMAT_PROVIDER)
                .withStorageEngineFactory(storageEngineFactory)
                .withInitializeProviders()
                .build());
        databaseDependencies.satisfyDependency(walService.logMetadataProvider());
        when(database.getDependencyResolver()).thenReturn(databaseDependencies);
        when(database.getNamedDatabaseId()).thenReturn(databaseId);
        when(database.isStarted()).thenReturn(true);
        when(database.getDatabaseLayout()).thenReturn(layout);
        when(database.getStoreId()).thenReturn(StoreId.generateNew("engine_1", "format_1", 1, 1));
        return database;
    }
}
