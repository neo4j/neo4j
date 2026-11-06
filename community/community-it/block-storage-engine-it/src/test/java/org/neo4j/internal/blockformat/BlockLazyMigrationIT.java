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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.internal.kernel.api.security.LoginContext.AUTH_DISABLED;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.api.KernelTransaction.Type.EXPLICIT;

import java.io.IOException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.database.DbmsRuntimeVersion;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.internal.kernel.api.exceptions.InvalidTransactionTypeKernelException;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StoreVersionIdentifier;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.UpgradeTestUtil;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.Neo4jLayoutExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@Neo4jLayoutExtension
public class BlockLazyMigrationIT {

    @Inject
    TestDirectory directory;

    @Inject
    protected Neo4jLayout layout;

    @Inject
    protected FileSystemAbstraction fileSystem;

    private GraphDatabaseAPI db;

    private DatabaseManagementService dbms;

    @BeforeEach
    void setUp() {
        setupNewDbms(false);
    }

    @AfterEach
    void tearDown() {
        if (dbms != null) {
            dbms.shutdown();
        }
    }

    @Test
    void writesOnBlockFormatVersionMatchingKernelVersion() throws InvalidTransactionTypeKernelException {
        long id;
        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            id = tx.kernelTransaction().dataWrite().nodeCreate();
            tx.commit();
        }

        BlockStorageEngine blockStorageEngine = db.getDependencyResolver().resolveDependency(BlockStorageEngine.class);
        BlockFormatVersion expectedStartVersion = blockStorageEngine
                .stores()
                .layoutVersion()
                .latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        SharedStore x1Store = blockStorageEngine.stores().x1Store;
        X1Record x1Record = x1Store.node.newRecord();
        try (BlockCachedStoreCursors storageCursors = blockStorageEngine.createStorageCursors(NULL_CONTEXT)) {
            x1Store.node.read(storageCursors, x1Record, id);
            assertThat(x1Record.version()).isEqualTo(expectedStartVersion);
        }
        setupNewDbms(true);

        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            id = tx.kernelTransaction().dataWrite().nodeCreate();
            tx.commit();
        }

        blockStorageEngine = db.getDependencyResolver().resolveDependency(BlockStorageEngine.class);
        x1Store = blockStorageEngine.stores().x1Store;
        x1Record = x1Store.node.newRecord();
        try (BlockCachedStoreCursors storageCursors = blockStorageEngine.createStorageCursors(NULL_CONTEXT)) {
            x1Store.node.read(storageCursors, x1Record, id);
        }
        assertThat(x1Record.version()).isEqualTo(BlockFormatVersion.GLORIOUS_FUTURE);
    }

    @Test
    void updatesBlockFormatVersionOnUpdate() throws KernelException {
        long id;
        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            id = tx.kernelTransaction().dataWrite().nodeCreate();
            tx.commit();
        }

        BlockStorageEngine blockStorageEngine = db.getDependencyResolver().resolveDependency(BlockStorageEngine.class);
        BlockFormatVersion expectedStartVersion = blockStorageEngine
                .stores()
                .layoutVersion()
                .latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        SharedStore x1Store = blockStorageEngine.stores().x1Store;
        X1Record x1Record = x1Store.node.newRecord();
        try (BlockCachedStoreCursors storageCursors = blockStorageEngine.createStorageCursors(NULL_CONTEXT)) {
            x1Store.node.read(storageCursors, x1Record, id);
            assertThat(x1Record.version()).isEqualTo(expectedStartVersion);
        }
        setupNewDbms(true);

        try (var tx = db.beginTransaction(EXPLICIT, AUTH_DISABLED)) {
            int labelId = tx.kernelTransaction().tokenWrite().labelGetOrCreateForName("Label");
            tx.kernelTransaction().dataWrite().nodeAddLabel(id, labelId);
            tx.commit();
        }

        blockStorageEngine = db.getDependencyResolver().resolveDependency(BlockStorageEngine.class);
        x1Store = blockStorageEngine.stores().x1Store;
        x1Record = x1Store.node.newRecord();
        try (BlockCachedStoreCursors storageCursors = blockStorageEngine.createStorageCursors(NULL_CONTEXT)) {
            x1Store.node.read(storageCursors, x1Record, id);
        }
        assertThat(x1Record.version()).isEqualTo(BlockFormatVersion.GLORIOUS_FUTURE);
    }

    private void verifyStoreFormat(GraphDatabaseService db, StoreVersionIdentifier expectedFormat) throws IOException {
        GraphDatabaseAPI database = (GraphDatabaseAPI) db;
        DependencyResolver dependencyResolver = database.getDependencyResolver();
        PageCache pageCache = dependencyResolver.resolveDependency(PageCache.class);
        StorageEngineFactory storageEngineFactory = dependencyResolver.resolveDependency(StorageEngineFactory.class);
        var storeId = storageEngineFactory.retrieveStoreId(
                directory.getFileSystem(), database.databaseLayout(), pageCache, CursorContext.NULL_CONTEXT);
        assertEquals(expectedFormat.getFormatName(), storeId.getFormatName());
        assertEquals(expectedFormat.getMajorVersion(), storeId.getMajorVersion());
        assertEquals(expectedFormat.getMinorVersion(), storeId.getMinorVersion());
    }

    void setupNewDbms(boolean withFutureVersion) {
        if (dbms != null) {
            dbms.shutdown();
            dbms = null;
        }
        TestDatabaseManagementServiceBuilder builder = new TestDatabaseManagementServiceBuilder(layout)
                .setConfig(db_format, BlockStorageEngineFactoryForTest.FORMAT);
        if (withFutureVersion) {
            builder.setConfig(
                    GraphDatabaseInternalSettings.latest_kernel_version, KernelVersion.GLORIOUS_FUTURE.version());
            builder.setConfig(
                    GraphDatabaseInternalSettings.latest_runtime_version,
                    DbmsRuntimeVersion.GLORIOUS_FUTURE.getVersion());
            // Let us do the triggering of upgrade to know when it happens.
            builder.setConfig(GraphDatabaseInternalSettings.automatic_upgrade_enabled, false);
        }
        dbms = builder.build();
        UpgradeTestUtil.upgradeDbms(dbms);
        db = (GraphDatabaseAPI) dbms.database(DEFAULT_DATABASE_NAME);
    }
}
