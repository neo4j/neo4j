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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.configuration.GraphDatabaseSettings.neo4j_home;
import static org.neo4j.internal.kernel.api.security.LoginContext.AUTH_DISABLED;
import static org.neo4j.kernel.api.KernelTransaction.Type.EXPLICIT;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.database.DbmsRuntimeVersion;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.fs.UncloseableDelegatingFileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.kernel.recovery.Recovery;
import org.neo4j.kernel.recovery.RecoveryHelpers;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
class BlockOntologyIT {
    @Inject
    private TestDirectory testDirectory;

    @Inject
    private EphemeralFileSystemAbstraction fileSystem;

    private Path home;
    Config config;

    @BeforeEach
    void setUp() {
        home = testDirectory.directory("main");
        config = Config.newBuilder()
                .set(neo4j_home, home.toAbsolutePath())
                .set(db_format, dbFormat())
                .set(GraphDatabaseSettings.keep_logical_logs, "keep_all")
                .set(GraphDatabaseInternalSettings.latest_kernel_version, KernelVersion.GLORIOUS_FUTURE.version())
                .set(
                        GraphDatabaseInternalSettings.latest_runtime_version,
                        DbmsRuntimeVersion.GLORIOUS_FUTURE.getVersion())
                .build();
    }

    String dbFormat() {
        return BlockStoreVersion.DEFAULT_NAME;
    }

    TestDatabaseManagementServiceBuilder newBuilder(Path home) {
        return new TestDatabaseManagementServiceBuilder(home);
    }

    @Test
    void shouldBeNullWhenNeverSet() {
        try (var dbms = start(config)) {
            assertThat(readOntology(db(dbms))).isNull();
        }
    }

    @Test
    void shouldReadOwnWritesWithinTransaction() throws Exception {
        try (var dbms = start(config)) {
            var db = db(dbms);
            try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
                tx.kernelTransaction().schemaWrite().setOntology("pending");
                assertThat(tx.kernelTransaction().dataRead().ontology()).isEqualTo("pending");
                tx.kernelTransaction().schemaWrite().setOntology("");
                assertThat(tx.kernelTransaction().dataRead().ontology()).isNull();
                tx.commit();
            }
            assertThat(readOntology(db)).isNull();
        }
    }

    @Test
    void shouldKeepCommittedValueOnRollback() throws Exception {
        try (var dbms = start(config)) {
            var db = db(dbms);
            setOntology(db, "committed");
            try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
                tx.kernelTransaction().schemaWrite().setOntology("rolled back");
                tx.rollback();
            }
            assertThat(readOntology(db)).isEqualTo("committed");
        }
    }

    @Test
    void shouldPersistExactBytesAcrossRestart() throws Exception {
        var value = "första ontologin ✓ 𝄞 " + "x".repeat(1024 * 1024);
        Path file;
        try (var dbms = start(config)) {
            var db = db(dbms);
            setOntology(db, value);
            file = ontologyFile(db);
        }
        try (var in = fileSystem.openAsInputStream(file)) {
            assertThat(in.readAllBytes()).isEqualTo(value.getBytes(UTF_8));
        }

        try (var dbms = start(config)) {
            assertThat(readOntology(db(dbms))).isEqualTo(value);
        }
    }

    @Test
    void shouldCommitSameValueTwiceAndClearWhenUnset() throws Exception {
        try (var dbms = start(config)) {
            var db = db(dbms);
            setOntology(db, null);
            assertThat(readOntology(db)).isNull();
            setOntology(db, "same");
            setOntology(db, "same");
            assertThat(readOntology(db)).isEqualTo("same");
            setOntology(db, null);
            assertThat(readOntology(db)).isNull();
            assertThat(fileSystem.getFileSize(ontologyFile(db))).isZero();
        }
    }

    @Test
    void shouldRecoverLostAndTornFileWithoutCheckpoint() throws Exception {
        var databaseLayout = Neo4jLayout.of(home).databaseLayout(DEFAULT_DATABASE_NAME);
        Path file;
        try (var dbms = start(config)) {
            var db = db(dbms);
            setOntology(db, "first");
            setOntology(db, "second ✓");
            file = ontologyFile(db);
        }

        RecoveryHelpers.removeLastCheckpointRecordFromLogFile(databaseLayout, fileSystem, config);
        assertThat(Recovery.isRecoveryRequired(fileSystem, databaseLayout, config, EmptyMemoryTracker.INSTANCE))
                .isTrue();
        fileSystem.deleteFile(file);

        try (var dbms = start(config)) {
            var db = db(dbms);
            assertThat(readOntology(db)).isEqualTo("second ✓");
            setOntology(db, "third ✓");
        }

        // The intermediate shutdown checkpoints "third ✓", so drop that checkpoint too: otherwise the
        // torn file below would sit after the last replayed checkpoint and never get recovered.
        RecoveryHelpers.removeLastCheckpointRecordFromLogFile(databaseLayout, fileSystem, config);
        assertThat(Recovery.isRecoveryRequired(fileSystem, databaseLayout, config, EmptyMemoryTracker.INSTANCE))
                .isTrue();
        try (var channel = fileSystem.write(file)) {
            channel.truncate(0);
            channel.writeAll(ByteBuffer.wrap(new byte[] {'t', (byte) 0xC3}));
        }

        try (var dbms = start(config)) {
            assertThat(readOntology(db(dbms))).isEqualTo("third ✓");
        }
    }

    @Test
    void shouldRecoverClearWithoutCheckpoint() throws Exception {
        var databaseLayout = Neo4jLayout.of(home).databaseLayout(DEFAULT_DATABASE_NAME);
        try (var dbms = start(config)) {
            setOntology(db(dbms), "value");
        }
        Path file;
        try (var dbms = start(config)) {
            var db = db(dbms);
            setOntology(db, null);
            file = ontologyFile(db);
        }

        RecoveryHelpers.removeLastCheckpointRecordFromLogFile(databaseLayout, fileSystem, config);
        try (var channel = fileSystem.write(file)) {
            channel.truncate(0);
            channel.writeAll(ByteBuffer.wrap("value".getBytes(UTF_8)));
        }

        try (var dbms = start(config)) {
            assertThat(readOntology(db(dbms))).isNull();
        }
    }

    @Test
    void shouldSerialiseConcurrentSetters() throws Exception {
        try (var dbms = start(config)) {
            var db = db(dbms);
            try (var tx1 = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
                tx1.kernelTransaction().schemaWrite().setOntology("first");

                var second = CompletableFuture.runAsync(() -> {
                    try {
                        setOntology(db, "second");
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                assertThatThrownBy(() -> second.get(500, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

                tx1.commit();
                second.get(1, TimeUnit.MINUTES);
            }
            assertThat(readOntology(db)).isEqualTo("second");
        }
    }

    @Test
    void shouldListFileAsReplayableStoreFileOnlyWhenPresent() throws Exception {
        try (var dbms = start(config)) {
            var db = db(dbms);
            var engine = db.getDependencyResolver().resolveDependency(StorageEngine.class);
            var replayable = new StorageFileSelection(false, true, false);

            assertThat(engine.listStorageFiles(replayable)).doesNotContain(ontologyFile(db));
            setOntology(db, "value");
            assertThat(engine.listStorageFiles(replayable)).contains(ontologyFile(db));
        }
    }

    @Test
    void shouldRejectSetBeforeOntologyKernelVersion() {
        var previous = KernelVersion.getLatestVersion(Config.defaults());
        assertThat(previous.isLessThan(KernelVersion.VERSION_ONTOLOGY_STORE)).isTrue();
        var oldConfig = Config.newBuilder()
                .fromConfig(config)
                .set(GraphDatabaseInternalSettings.latest_kernel_version, previous.version())
                .set(
                        GraphDatabaseInternalSettings.latest_runtime_version,
                        DbmsRuntimeVersion.fromKernelVersion(previous).getVersion())
                .build();
        try (var dbms = start(oldConfig)) {
            var db = db(dbms);
            assertThatThrownBy(() -> setOntology(db, "value")).hasMessageContaining("Setting the ontology");
            assertThat(readOntology(db)).isNull();
        }
    }

    DatabaseManagementService start(Config config) {
        return newBuilder(home)
                .setFileSystem(new UncloseableDelegatingFileSystemAbstraction(fileSystem))
                .setConfig(config)
                .build();
    }

    static GraphDatabaseAPI db(DatabaseManagementService dbms) {
        return (GraphDatabaseAPI) dbms.database(DEFAULT_DATABASE_NAME);
    }

    static void setOntology(GraphDatabaseAPI db, String value) throws Exception {
        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            tx.kernelTransaction().schemaWrite().setOntology(value);
            tx.commit();
        }
    }

    static String readOntology(GraphDatabaseAPI db) {
        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            return tx.kernelTransaction().dataRead().ontology();
        }
    }

    private static Path ontologyFile(GraphDatabaseAPI db) {
        var engine = (BlockStorageEngine) db.getDependencyResolver().resolveDependency(StorageEngine.class);
        var file = engine.stores().databaseLayout.ontologyStore().baseSegment();
        assertThat(file.getFileName().toString()).endsWith("block.ontology.db");
        return file;
    }
}
