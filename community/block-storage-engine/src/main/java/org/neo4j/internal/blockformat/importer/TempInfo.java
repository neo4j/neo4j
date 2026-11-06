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

import java.io.Closeable;
import java.io.IOException;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.neo4j.internal.batchimport.IncrementalBatchImportUtil.ImportState;
import org.neo4j.internal.batchimport.TemporaryIncrementalImportInformation;
import org.neo4j.internal.batchimport.TemporaryIncrementalImportInformation.Entry;
import org.neo4j.internal.batchimport.TemporaryIncrementalImportInformation.EntryType;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.kernel.KernelVersion;

class TempInfo implements Closeable {
    private static final String KEY_PROGRESS = "progress";
    // Which kernel version the "prepare" was made in, so that we can guard for temp-state format changes
    // between the stages of incremental import
    private static final String KEY_KERNEL_VERSION = "kernelVersion";
    private static final String KEY_FIRST_INCREMENTAL_NODE_ID = "firstIncrementalNodeId";
    private static final String KEY_FIRST_INCREMENTAL_MAPPED_REL_ID = "firstIncrementalMappedRelId";
    private static final String KEY_LAST_COMMITTED_TX_ID = "lastCommittedTxId";
    private static final String KEY_X1_RECORDS_PER_PAGE = "x1RecordsPerPage";
    private static final String KEY_ID_MAPPER_INDEX_IDS = "idMapperIndexIds";
    private static final String KEY_AFFECTED_RELATIONSHIP_INDEXES = "affectedRelationshipIndexes";
    private static final String KEY_AFFECTED_NODE_INDEXES = "affectedNodeIndexes";
    private static final String KEY_INC_LAST_COMMITTED_TX_ID = "incLastCommittedTxId";
    private static final String KEY_FORMAT_NAME = "formatName";

    private final TemporaryIncrementalImportInformation store;

    TempInfo(FileSystemAbstraction fs, BlockDatabaseLayout layout) throws IOException {
        this.store = new TemporaryIncrementalImportInformation(
                fs,
                layout.path("tempinfo"),
                new Entry(KEY_PROGRESS, EntryType.INT, ImportState.PREPARE_STARTED.ordinal()),
                new Entry(KEY_KERNEL_VERSION, EntryType.INT),
                new Entry(KEY_FIRST_INCREMENTAL_NODE_ID, EntryType.LONG),
                new Entry(KEY_FIRST_INCREMENTAL_MAPPED_REL_ID, EntryType.LONG),
                new Entry(KEY_LAST_COMMITTED_TX_ID, EntryType.LONG),
                new Entry(KEY_AFFECTED_RELATIONSHIP_INDEXES, EntryType.LONG_SET),
                new Entry(KEY_AFFECTED_NODE_INDEXES, EntryType.LONG_SET),
                new Entry(KEY_X1_RECORDS_PER_PAGE, EntryType.INT),
                new Entry(KEY_ID_MAPPER_INDEX_IDS, EntryType.LONG_SET),
                new Entry(KEY_INC_LAST_COMMITTED_TX_ID, EntryType.LONG),
                new Entry(KEY_FORMAT_NAME, EntryType.STRING));
    }

    ImportState progress() {
        int ordinal = store.get(KEY_PROGRESS);
        return ImportState.values()[ordinal];
    }

    void progress(ImportState state) throws IOException {
        store.put(KEY_PROGRESS, state.ordinal());
        store.write();
    }

    void kernelVersion(KernelVersion kernelVersion) {
        store.put(KEY_KERNEL_VERSION, (int) kernelVersion.version());
    }

    KernelVersion kernelVersion() {
        int versionId = store.get(KEY_KERNEL_VERSION);
        return KernelVersion.getForVersion((byte) versionId);
    }

    public LongSet getAffectedNodeIndexes() {
        return store.get(KEY_AFFECTED_NODE_INDEXES);
    }

    public void setAffectedNodeIndexes(LongSet affectedNodeIndexes) {
        store.put(KEY_AFFECTED_NODE_INDEXES, affectedNodeIndexes);
    }

    public LongSet getAffectedRelationshipIndexes() {
        return store.get(KEY_AFFECTED_RELATIONSHIP_INDEXES);
    }

    public void setAffectedRelationshipIndexes(LongSet affectedRelationshipIndexes) {
        store.put(KEY_AFFECTED_RELATIONSHIP_INDEXES, affectedRelationshipIndexes);
    }

    long firstIncrementalNodeId() {
        return store.get(KEY_FIRST_INCREMENTAL_NODE_ID);
    }

    void firstIncrementalNodeId(long id) {
        store.put(KEY_FIRST_INCREMENTAL_NODE_ID, id);
    }

    void firstIncrementalMappedRelationshipId(long id) {
        store.put(KEY_FIRST_INCREMENTAL_MAPPED_REL_ID, id);
    }

    long firstIncrementalMappedRelationshipId() {
        return store.get(KEY_FIRST_INCREMENTAL_MAPPED_REL_ID);
    }

    long lastCommittedTxId() {
        return store.get(KEY_LAST_COMMITTED_TX_ID);
    }

    void lastCommittedTxId(long txId) {
        store.put(KEY_LAST_COMMITTED_TX_ID, txId);
    }

    void x1RecordsPerPage(int x1RecordsPerPage) {
        store.put(KEY_X1_RECORDS_PER_PAGE, x1RecordsPerPage);
    }

    void idMapperIndexes(long[] idMapperIndexIds) {
        store.put(KEY_ID_MAPPER_INDEX_IDS, LongSets.immutable.of(idMapperIndexIds));
    }

    long[] idMapperIndexes() {
        LongSet ids = store.get(KEY_ID_MAPPER_INDEX_IDS);
        return ids.toArray();
    }

    void incrementalStoreLastCommittedTxId(long lastCommittedTransactionId) {
        store.put(KEY_INC_LAST_COMMITTED_TX_ID, lastCommittedTransactionId);
    }

    long incrementalStoreLastCommittedTxId() {
        return store.get(KEY_INC_LAST_COMMITTED_TX_ID);
    }

    public void setFormatName(String formatName) {
        store.put(KEY_FORMAT_NAME, formatName);
    }

    public String formatName() {
        return store.get(KEY_FORMAT_NAME);
    }

    void write() throws IOException {
        store.write();
    }

    @Override
    public void close() throws IOException {
        store.close();
    }
}
