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

import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.util.function.LongSupplier;
import org.neo4j.configuration.Config;
import org.neo4j.counts.CountsStore;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.counts.nontx.NonTransactionalCountsStore;
import org.neo4j.internal.counts.CountsBuilder;
import org.neo4j.internal.counts.GBPTreeCountsStore;
import org.neo4j.internal.counts.GBPTreeGenericCountsStore;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.internal.id.IdType;
import org.neo4j.internal.id.indexed.IndexedIdGenerator;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemUtils;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StoreFormatLimits;
import org.neo4j.token.api.TokenConstants;

/**
 * A list of limitations for sizes of various things like IDs, offsets, number of things etc. gathered into one place.
 * Code that write/read these things should at least make assertions using these constants. It's good to, at a glance, know
 * exactly what sort of limitations are by design or temporarily present in the Block storage engine.
 *
 * Only hard limitations which imposes stricter limits than Neo4j/kernel as a whole should be listed here,
 * not internal limits/thresholds where e.g. a small representation crosses over to a larger a.s.o.
 */
public class BlockLimitations {
    // === Entity ID limitations ===

    // The most limiting factor here is the X1 <-- XD back-pointer which is 6B
    public static final long MAX_NODE_ID = 0xFFFF_FFFFFFFFL;
    // Limited by VByte long implementation when writing compact relationship ids in sparse format and dense keys
    // This is currently lower than RelationshipId.maxMapped()
    public static final long MAX_MAPPED_RELATIONSHIP_ID = VByte.MAX_LONG >> RelationshipId.NUM_SCHEMA_BITS;
    // X1 --> XD forward-pointer is only 6B
    public static final long MAX_DYNAMIC_ID = 0xFFFF_FFFFFFFFL;

    // === Data part size limitations ===

    // Temporary limitation w/ no fallback to "externalizing" the relationship property data to another store,
    // which btw probably should happen at an even lower threshold. Currently this is a hard limitation on relationships
    public static final int MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE = 0x1FF;

    // Limited to signed because token ids are generally kept as ints and so they become negative and unsigned isn't
    // handled correctly
    public static final int MAX_LABEL_TOKEN_ID = Integer.MAX_VALUE;
    public static final int MAX_PROPERTY_KEY_TOKEN_ID = Integer.MAX_VALUE;
    // Limited by number of bits available for storing type in mapped relationship ids
    public static final int MAX_RELATIONSHIP_TYPE_TOKEN_ID = 0x3FFF_FFFF;

    public static final StoreFormatLimits LIMITS = new StoreFormatLimits(
            MAX_LABEL_TOKEN_ID, MAX_RELATIONSHIP_TYPE_TOKEN_ID, MAX_PROPERTY_KEY_TOKEN_ID, MAX_NODE_ID, Long.MAX_VALUE);

    static boolean checkWithinStoreFormatLimits(
            StoreFormatLimits formatLimits,
            DatabaseLayout databaseLayout,
            FileSystemAbstraction fs,
            PageCache pageCache,
            Config config,
            boolean multiVersioned)
            throws IOException {
        assert !FileSystemUtils.isEmptyOrNonExistingDirectory(fs, databaseLayout.databaseDirectory());
        assert StorageEngineFactory.selectStorageEngine(fs, databaseLayout).orElseThrow()
                instanceof BlockStorageEngineFactory;

        BlockDatabaseLayout blockDatabaseLayout = BlockDatabaseLayout.convert(databaseLayout);
        try (CountsStore counts = openCountsStore(fs, pageCache, multiVersioned, blockDatabaseLayout)) {
            long relCount = counts.relationshipCount(
                    TokenConstants.ANY_LABEL,
                    TokenConstants.ANY_RELATIONSHIP_TYPE,
                    TokenConstants.ANY_LABEL,
                    CursorContext.NULL_CONTEXT);
            // -1 since id 0 is usable as well
            if ((relCount - 1) > formatLimits.maxRelationshipId()) {
                return false;
            }
        }

        var relTypeIdStore = blockDatabaseLayout
                .idFile(BlockDatabaseFile.RELATIONSHIP_TYPE_TOKEN_STORE)
                .orElseThrow();
        try (IndexedIdGenerator relTypeId = openExistingIdGeneratorOnlyForHighId(
                fs, pageCache, config, blockDatabaseLayout, relTypeIdStore, BlockStoreIdType.RELATIONSHIP_TYPE_TOKEN)) {
            if (relTypeId.getHighId() > formatLimits.maxRelationshipTypeId()) {
                return false;
            }
        }

        var nodeIdStore =
                blockDatabaseLayout.idFile(BlockDatabaseFile.SHARED_X1_STORE).orElseThrow();
        try (IndexedIdGenerator nodeId = openExistingIdGeneratorOnlyForHighId(
                fs, pageCache, config, blockDatabaseLayout, nodeIdStore, BlockStoreIdType.X1)) {
            // Checking nodes by their ids and not count since the migration can keep the ids
            if (nodeId.getHighId() > formatLimits.maxNodeId()) {
                return false;
            }
        }

        var labelIdStore =
                blockDatabaseLayout.idFile(BlockDatabaseFile.LABEL_TOKEN_STORE).orElseThrow();
        try (IndexedIdGenerator labelId = openExistingIdGeneratorOnlyForHighId(
                fs, pageCache, config, blockDatabaseLayout, labelIdStore, BlockStoreIdType.LABEL_TOKEN)) {
            if (labelId.getHighId() > formatLimits.maxLabelId()) {
                return false;
            }
        }

        var propKeyIdStore = blockDatabaseLayout
                .idFile(BlockDatabaseFile.PROPERTY_KEY_TOKEN_STORE)
                .orElseThrow();
        try (IndexedIdGenerator propKeyId = openExistingIdGeneratorOnlyForHighId(
                fs, pageCache, config, blockDatabaseLayout, propKeyIdStore, BlockStoreIdType.PROPERTY_KEY_TOKEN)) {
            if (propKeyId.getHighId() > formatLimits.maxPropertyKeyId()) {
                return false;
            }
        }
        return true;
    }

    private static CountsStore openCountsStore(
            FileSystemAbstraction fs,
            PageCache pageCache,
            boolean multiVersioned,
            BlockDatabaseLayout blockDatabaseLayout)
            throws IOException {
        if (multiVersioned) {
            return new NonTransactionalCountsStore(
                    pageCache,
                    fs,
                    blockDatabaseLayout.countStore(),
                    RecoveryCleanupWorkCollector.ignore(),
                    true,
                    NULL_CONTEXT_FACTORY,
                    PageCacheTracer.NULL,
                    blockDatabaseLayout.getDatabaseName(),
                    NullLogProvider.getInstance(),
                    BlockOpenOptions.DEFAULT_OPEN_OPTIONS,
                    () -> 0,
                    null,
                    Integer.MAX_VALUE);
        }
        return new GBPTreeCountsStore(
                pageCache,
                blockDatabaseLayout.countStore(),
                fs,
                RecoveryCleanupWorkCollector.ignore(),
                CountsBuilder.EMPTY,
                true,
                GBPTreeGenericCountsStore.NO_MONITOR,
                blockDatabaseLayout.getDatabaseName(),
                10,
                NullLogProvider.getInstance(),
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                BlockOpenOptions.DEFAULT_OPEN_OPTIONS,
                RecoveryStartupChecker.EMPTY_CHECKER);
    }

    private static IndexedIdGenerator openExistingIdGeneratorOnlyForHighId(
            FileSystemAbstraction fs,
            PageCache pageCache,
            Config config,
            BlockDatabaseLayout blockDatabaseLayout,
            StoreFile storeFile,
            IdType idType) {
        LongSupplier noHighIdScanning = () -> {
            throw new UnsupportedOperationException();
        };
        return new IndexedIdGenerator(
                pageCache,
                fs,
                storeFile,
                RecoveryCleanupWorkCollector.ignore(),
                idType,
                false,
                noHighIdScanning,
                Long.MAX_VALUE,
                true,
                config,
                blockDatabaseLayout.getDatabaseName(),
                NULL_CONTEXT_FACTORY,
                IndexedIdGenerator.NO_MONITOR,
                BlockOpenOptions.DEFAULT_OPEN_OPTIONS,
                IdSlotDistribution.SINGLE_IDS,
                PageCacheTracer.NULL,
                false,
                false);
    }
}
