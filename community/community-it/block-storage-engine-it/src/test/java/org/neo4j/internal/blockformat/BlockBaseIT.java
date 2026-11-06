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
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.configuration.GraphDatabaseSettings.initial_default_database;
import static org.neo4j.configuration.GraphDatabaseSettings.neo4j_home;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.graphdb.Entity;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker;
import org.neo4j.internal.blockformat.consistency.TestConsistencyChecker;
import org.neo4j.internal.kernel.api.RelationshipTraversalCursor;
import org.neo4j.internal.kernel.api.security.LoginContext;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.impl.coreapi.InternalTransaction;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@RandomSupportExtension
@TestDirectoryExtension
abstract class BlockBaseIT {
    protected static final String DB_NAME = "block.db";

    @Inject
    protected FileSystemAbstraction fileSystem;

    @Inject
    protected TestDirectory testDirectory;

    @Inject
    protected RandomSupport random;

    protected Config config;
    protected BlockDatabaseLayout layout;
    protected DatabaseManagementService dbms;
    protected GraphDatabaseAPI blockDb;
    protected DependencyResolver dependencies;
    private boolean performConsistencyCheckOnTearDown = true;

    @BeforeEach
    void setUp() {
        config = Config.defaults(settings());
        layout = BlockDatabaseLayout.of(config);
        TestDatabaseManagementServiceBuilder builder = newDbmsBuilder(layout).setConfig(config);
        configure(builder);
        dbms = builder.build();
        blockDb = (GraphDatabaseAPI) dbms.database(DB_NAME);
        dependencies = blockDb.getDependencyResolver();
        StorageEngineFactory storageEngineFactory = dependencies.resolveDependency(StorageEngineFactory.class);
        assertThat(storageEngineFactory).isInstanceOf(BlockStorageEngineFactory.class);
    }

    protected Map<Setting<?>, Object> settings() {
        var settings = new HashMap<Setting<?>, Object>();
        settings.put(neo4j_home, testDirectory.homePath());
        settings.put(initial_default_database, DB_NAME);
        settings.put(db_format, BlockStoreVersion.DEFAULT_NAME);
        settings.put(GraphDatabaseInternalSettings.envelope_log_format_on_future, true);
        return settings;
    }

    protected TestDatabaseManagementServiceBuilder newDbmsBuilder(DatabaseLayout layout) {
        return new TestDatabaseManagementServiceBuilder(layout);
    }

    protected void configure(TestDatabaseManagementServiceBuilder builder) {}

    @AfterEach
    void tearDown() {
        shutdownDbms(true);
    }

    protected void skipConsistencyCheckOnTearDown() {
        performConsistencyCheckOnTearDown = false;
    }

    protected void restartDbms() {
        shutdownDbms(true);
        setUp();
    }

    protected void shutdownDbms(boolean doConsistencyCheck) {
        if (dbms != null) {
            dbms.shutdown();
            dbms = null;
            blockDb = null;
            dependencies = null;
        }
        if (doConsistencyCheck && performConsistencyCheckOnTearDown) {
            consistencyCheck();
        }
    }

    private void consistencyCheck() {
        try {
            TestConsistencyChecker.expectedAndAssertNoInconsistencies(
                    config,
                    fileSystem,
                    getClass(),
                    BlockConsistencyChecker.configuration().withParallelWorkIdsPerChunk(100));
        } catch (Throwable t) {
            RandomExtension.decorateAndThrow(random, t);
        }
    }

    protected BlockStorageEngine storageEngine() {
        return dependencies.resolveDependency(BlockStorageEngine.class);
    }

    protected final InternalTransaction beginTx() {
        return blockDb.beginTransaction(KernelTransaction.Type.EXPLICIT, LoginContext.AUTH_DISABLED);
    }

    protected final KernelTransaction beginKtx() {
        return beginTx().kernelTransaction();
    }

    protected <T> T execute(Function<Transaction, T> fn) {
        try (var tx = beginTx()) {
            var result = fn.apply(tx);
            tx.commit();
            return result;
        }
    }

    protected void run(Consumer<Transaction> fn) {
        try (var tx = beginTx()) {
            fn.accept(tx);
            tx.commit();
        }
    }

    protected static Node createNode(Transaction tx, Label... labels) {
        return labels.length > 0 ? tx.createNode(labels) : tx.createNode();
    }

    protected static void createRelationshipsBetween(Node source, Node target, int count) {
        createRelationshipsBetween(source, target, RelationshipType.withName("relType"), count);
    }

    protected static void createRelationshipsBetween(Node source, Node target, RelationshipType relType, int count) {
        for (int i = 0; i < count; i++) {
            source.createRelationshipTo(target, relType);
        }
    }

    protected static <E extends Entity> E setProperty(E entity, String key, Object value) {
        entity.setProperty(key, value);
        return entity;
    }

    protected static void addProperties(Entity entity, int count) {
        for (int prop = 0; prop < count; prop++) {
            entity.setProperty(String.valueOf(prop), prop);
        }
    }

    protected static RelationshipTraversalCursor relationships(
            KernelTransaction kernelTransaction, long nodeId, RelationshipSelection selection) {
        var nodeCursor = kernelTransaction.ambientNodeCursor();
        kernelTransaction.dataRead().singleNode(nodeId, nodeCursor);
        if (!nodeCursor.next()) {
            throw new IllegalStateException("Node " + nodeId + " not found");
        }
        var relationshipCursor =
                kernelTransaction.cursors().allocateRelationshipTraversalCursor(CursorContext.NULL_CONTEXT);
        nodeCursor.relationships(relationshipCursor, selection);
        return relationshipCursor;
    }

    protected static int countRelationships(RelationshipTraversalCursor relationshipCursor) {
        int count = 0;
        while (relationshipCursor.next()) {
            count++;
        }
        return count;
    }

    protected static int countRelationships(
            KernelTransaction kernelTransaction, long nodeId, RelationshipSelection selection) {
        try (var relationships = relationships(kernelTransaction, nodeId, selection)) {
            return countRelationships(relationships);
        }
    }
}
