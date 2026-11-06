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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.database.DbmsRuntimeVersion;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.UpgradeTestUtil;

public class BlockIdenticalPropertyUpdateIndexIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("Label");
    private static final RelationshipType TYPE = RelationshipType.withName("Type");
    private static final String KEY = "name";
    private final boolean onMergeLogs = Config.defaults().get(GraphDatabaseInternalSettings.merged_log);
    private DbmsRuntimeVersion dbmsVersion = onMergeLogs
            ? DbmsRuntimeVersion.fromKernelVersion(KernelVersion.VERSION_MERGED_LOG_INFO_IN_START_ENTRIES)
            : DbmsRuntimeVersion.V2025_11;

    @Override
    protected Map<Setting<?>, Object> settings() {
        Map<Setting<?>, Object> settings = super.settings();
        settings.put(
                GraphDatabaseInternalSettings.latest_kernel_version,
                dbmsVersion.kernelVersion().version());
        settings.put(GraphDatabaseInternalSettings.latest_runtime_version, dbmsVersion.getVersion());
        settings.put(GraphDatabaseInternalSettings.automatic_upgrade_enabled, false);
        return settings;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void noIndexUpdateForIdenticalPropertiesOnNode(boolean big) {
        // Given
        run(tx -> tx.createNode(LABEL));
        run(tx -> tx.schema().indexFor(LABEL).on(KEY).create());
        run(tx -> tx.schema().awaitIndexesOnline(10, TimeUnit.SECONDS));

        String value = big ? "foo".repeat(100) : "foo";
        Consumer<Transaction> setNodePropertyTx =
                tx -> tx.findNodes(LABEL).forEachRemaining(n -> n.setProperty(KEY, value));

        // When/Then
        checkIndexUpdatesOnIdenticalPropertyUpdateAndUpgrade(setNodePropertyTx);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void noIndexUpdateForIdenticalPropertiesOnRelationship(boolean big) {
        // Given
        run(tx -> tx.createNode().createRelationshipTo(tx.createNode(), TYPE));
        run(tx -> tx.schema().indexFor(TYPE).on(KEY).create());
        run(tx -> tx.schema().awaitIndexesOnline(10, TimeUnit.SECONDS));

        String value = big ? "foo".repeat(100) : "foo";
        Consumer<Transaction> setRelationshipPropertyTx =
                tx -> tx.findRelationships(TYPE).forEachRemaining(r -> r.setProperty(KEY, value));

        // When/Then
        checkIndexUpdatesOnIdenticalPropertyUpdateAndUpgrade(setRelationshipPropertyTx);
    }

    private void checkIndexUpdatesOnIdenticalPropertyUpdateAndUpgrade(Consumer<Transaction> setPropertyTx) {
        // Given
        run(setPropertyTx);
        // Then - Mergelogs starts on a version that already has the fix
        doTxAndCheckIndexUpdate(!onMergeLogs, setPropertyTx);
        // When
        upgradeToLatest();
        // Then
        doTxAndCheckIndexUpdate(false, setPropertyTx);
    }

    private void doTxAndCheckIndexUpdate(boolean expectIndexUpdate, Consumer<Transaction> tx) {
        long txId = getLastCommitted();
        // When
        RecordingIndexUpdateListener indexUpdateListener = new RecordingIndexUpdateListener();
        // Note that this overrides the original listener, causing the real index to not be updated.
        storageEngine().addIndexUpdateListener(indexUpdateListener);
        run(tx);

        // Then
        assertThat(indexUpdateListener.indexUpdates).hasSize(expectIndexUpdate ? 1 : 0);
        assertThat(getLastCommitted()).isEqualTo(txId + 1); // Not a NO-OP tx
    }

    long getLastCommitted() {
        return dependencies.resolveDependency(TransactionIdStore.class).getLastCommittedTransactionId();
    }

    static class RecordingIndexUpdateListener extends IndexUpdateListener.Adapter {
        List<IndexEntryUpdate> indexUpdates = new ArrayList<>();

        @Override
        public void applyUpdates(Iterator<IndexEntryUpdate> updates, CursorContext cursorContext, boolean parallel) {
            updates.forEachRemaining(indexUpdates::add);
        }
    }

    private void upgradeToLatest() {
        dbmsVersion = LatestVersions.LATEST_RUNTIME_VERSION;
        restartDbms();
        UpgradeTestUtil.upgradeDbms(dbms);
        run(tx -> tx.createNode().delete()); // no-op tx to trigger upgrade
    }
}
