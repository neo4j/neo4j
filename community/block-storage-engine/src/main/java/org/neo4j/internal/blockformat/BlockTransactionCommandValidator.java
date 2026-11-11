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

import static org.neo4j.configuration.GraphDatabaseInternalSettings.multi_version_dump_transaction_validation_page_locks;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.multi_version_transaction_validation_fail_fast;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.BIG_PROPERTY_STORE;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.DENSE_RELATIONSHIP_STORE;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.DYNAMIC_NODE_STORE;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.DYNAMIC_RELATIONSHIP_STORE;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.RELATIONSHIP_ID_MAP_STORE;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.SHARED_X1_STORE;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.jfrevent.DenseConflictEvent.DELETED_NODE_DEGREES;
import static org.neo4j.internal.jfrevent.DenseConflictEvent.OTHER_NODE;
import static org.neo4j.internal.jfrevent.DenseConflictEvent.OWNER_NODE;
import static org.neo4j.internal.jfrevent.DenseConflictEvent.RELATIONSHIP;
import static org.neo4j.internal.jfrevent.PageConflictEvent.LOCK_BUSY;
import static org.neo4j.internal.jfrevent.PageConflictEvent.NEWER_VERSION;
import static org.neo4j.io.pagecache.PagedFile.PF_NO_CHAIN_FOLLOW;
import static org.neo4j.lock.ResourceType.DENSE_VALIDATION;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.TransactionTerminatedException;
import org.neo4j.internal.blockformat.RelationshipsCommand.DenseRelationship;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.blockformat.indexcommand.TokenIndexUpdateCommand;
import org.neo4j.internal.blockformat.indexcommand.ValueIndexUpdateCommand;
import org.neo4j.internal.jfrevent.DenseConflictEvent;
import org.neo4j.internal.jfrevent.PageConflictEvent;
import org.neo4j.internal.jfrevent.ValidationErrorEvent;
import org.neo4j.io.layout.DatabaseFile;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.VersionContext;
import org.neo4j.kernel.impl.locking.LockManager;
import org.neo4j.kernel.impl.monitoring.TransactionMonitor;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.txstate.validation.TransactionConflictException;
import org.neo4j.storageengine.api.txstate.validation.TransactionValidator;
import org.neo4j.storageengine.api.txstate.validation.ValidationLockDumper;

public class BlockTransactionCommandValidator implements TransactionValidator, BlockCommand.Dispatcher {
    // A page lock id keeps the page id in the low 48 bits and the store id in the high 16 bits.
    private static final int PAGE_ID_BITS = 48;
    static final long PAGE_ID_MASK = (1L << PAGE_ID_BITS) - 1;
    private static final long MAX_STORE_ID = (1L << (Long.SIZE - PAGE_ID_BITS)) - 1;

    private final Stores stores;
    private final Config config;
    private final TransactionMonitor transactionMonitor;
    private final MemoryTracker memoryTracker;
    private final Boolean failFast;
    private final IntObjectHashMap<MutableLongSet> checkedPages;

    private BlockCachedStoreCursors storeCursors;
    private boolean dumpLocks;
    private ValidationLockDumper validationLockDumper;
    private CursorContext cursorContext;
    private LockManager.Client validationLockClient;
    private LockTracer lockTracer;
    private DenseRelationshipCursor denseCursor;

    public BlockTransactionCommandValidator(
            Stores stores, Config config, TransactionMonitor transactionMonitor, MemoryTracker memoryTracker) {
        this.stores = stores;
        this.config = config;
        this.transactionMonitor = transactionMonitor;
        this.memoryTracker = memoryTracker;
        this.checkedPages = new IntObjectHashMap<>(BlockCursorTypes.count());
        this.failFast = config.get(multi_version_transaction_validation_fail_fast);
        this.storeCursors = new BlockCachedStoreCursors(stores, CursorContext.NULL_CONTEXT, PF_NO_CHAIN_FOLLOW);
    }

    @Override
    public void validate(
            Collection<StorageCommand> commands,
            CursorContext cursorContext,
            LockManager.Client validationLockClient,
            LockTracer lockTracer,
            ValidationLockDumper lockDumper) {
        if (commands.isEmpty()) {
            return;
        }
        try {
            initValidation(lockDumper, cursorContext, validationLockClient, lockTracer);

            cursorContext.getVersionContext().resetObsoleteHeadState();
            // Exclusive page locks first. Dense validation takes shared x1 page locks, and upgrading one of those
            // later in the same validation fails fast whenever a concurrent validator shares it too.
            boolean hasDenseRelationships = false;
            for (StorageCommand command : commands) {
                if (command instanceof BlockCommand blockCommand) {
                    blockCommand.accept(this);
                    hasDenseRelationships |= hasDenseRelationships(blockCommand);
                }
            }
            if (hasDenseRelationships) {
                for (StorageCommand command : commands) {
                    if (command instanceof RelationshipsCommand relationships) {
                        validateDense(relationships);
                    }
                }
            }
        } catch (TransactionConflictException | TransactionTerminatedException te) {
            throw te;
        } catch (Exception e) {
            ValidationErrorEvent.record(e.getClass());
            throw TransactionConflictException.transactionConflict(e);
        } finally {
            reset();
        }
    }

    private static boolean hasDenseRelationships(BlockCommand blockCommand) {
        return blockCommand instanceof RelationshipsCommand relationships
                && relationships.denseRelationships != null
                && !relationships.denseRelationships.isEmpty();
    }

    static int storeId(BlockCursorTypes type) {
        return type.value();
    }

    static int storeId(VectorStoreIdType type) {
        return BlockCursorTypes.count() + type.uniqueId();
    }

    public static long lockPageId(long pageId, long storeId) {
        assert pageId <= PAGE_ID_MASK;
        assert storeId <= MAX_STORE_ID;
        return pageId | (storeId << PAGE_ID_BITS);
    }

    private void initValidation(
            ValidationLockDumper lockDumper,
            CursorContext cursorContext,
            LockManager.Client validationLockClient,
            LockTracer lockTracer) {
        this.cursorContext = cursorContext;
        this.validationLockClient = validationLockClient;
        this.validationLockDumper = lockDumper;
        this.lockTracer = lockTracer;
        this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext, PF_NO_CHAIN_FOLLOW);
        this.dumpLocks = config.get(multi_version_dump_transaction_validation_page_locks);
    }

    @Override
    public void handle(NodeCommand node) throws IOException {
        if (node.x1 != null || node.x1Before != null) {
            checkStore(node.nodeId, node, BlockCursorTypes.X1_CURSOR, stores.x1Store, SHARED_X1_STORE);
        }
        if (node.xd != null) {
            checkStore(node.xd.id, node, BlockCursorTypes.XD_NODE_CURSOR, stores.dynamicNodeStore, DYNAMIC_NODE_STORE);
        }
        if (node.xdBefore != null && (node.xd == null || node.xd.id != node.xdBefore.id)) {
            checkStore(
                    node.xdBefore.id,
                    node,
                    BlockCursorTypes.XD_NODE_CURSOR,
                    stores.dynamicNodeStore,
                    DYNAMIC_NODE_STORE);
        }

        if (node.mode == BlockCommand.Mode.DELETE && isDenseNode(node)) {
            validationLockDumper.denseNodeValidation(node.nodeId);
            TotalDegreeCounter totalWithCurrentContext = new TotalDegreeCounter();
            TotalDegreeCounter totalUnbounded = new TotalDegreeCounter();
            stores.relationshipDegreesStore.degrees(node.nodeId, totalWithCurrentContext, cursorContext);
            stores.relationshipDegreesStore.degrees(node.nodeId, totalUnbounded, CursorContext.NULL_CONTEXT);
            if (totalWithCurrentContext.getTotal() != totalUnbounded.getTotal()) {
                long pageId = stores.x1Store.idPage(node.nodeId);
                transactionMonitor.transactionValidationFailure(SHARED_X1_STORE);
                DenseConflictEvent.record(
                        DELETED_NODE_DEGREES, NEWER_VERSION, node.nodeId, pageId, -1, node.mode.name());
                throw TransactionConflictException.transactionConflict(SHARED_X1_STORE, pageId);
            }
        }

        checkStoreFromBigValueRecords(node.deletedBigValueRecords, node);
        checkStoreFromBigValueRecords(node.createdBigValueRecords, node);
        checkStoreFromVectorRecords(node.deletedVectorValueRecords, node);
        checkStoreFromVectorRecords(node.createdVectorValueRecords, node);
    }

    private boolean isDenseNode(NodeCommand node) throws IOException {
        PageCursor denseCursor = storeCursors.readCursor(BlockCursorTypes.X1_CURSOR, true);
        if (!stores.x1Store.relationships.positionCursor(denseCursor, node.nodeId)) {
            return false;
        }
        BlockLayoutVersion blockLayoutVersion = stores.layoutVersion();
        denseCursor.mark();
        boolean mayBeDense;
        do {
            denseCursor.setOffsetToMark();
            mayBeDense = false;
            byte header = denseCursor.getByte();
            boolean inUse = X1Record.inUse(header);
            if (inUse) {
                var version = blockLayoutVersion.versionOrUnknown(header);
                if (blockLayoutVersion.validVersion(version)) {
                    if (X1Record.hasXd(header)) {
                        X1Record.readDynamicId(denseCursor);
                    }
                    byte x1DataHeader = readRelationshipX1DataHeader(denseCursor);
                    mayBeDense = NodeRelsFormat.relationshipX1DataHeaderMayHaveDense(x1DataHeader);
                } else {
                    denseCursor.setCursorException(version + " is not a valid version. Id: " + node.nodeId
                            + ", offset: " + denseCursor.getOffset());
                }
            }
        } while (denseCursor.shouldRetry());
        checkPageCursorAfterInteraction(denseCursor, node.nodeId);
        return mayBeDense;
    }

    private void checkStoreFromBigValueRecords(
            HeapTrackingArrayList<BigPropertyValueRecord> bigValueRecords, X1XdCommand command) throws IOException {
        if (bigValueRecords == null || !bigValueRecords.notEmpty()) {
            return;
        }
        for (BigPropertyValueRecord bigPropertyValueRecord : bigValueRecords) {
            checkStore(
                    bigPropertyValueRecord.id(),
                    command,
                    BlockCursorTypes.BIG_PROPERTY_CURSOR,
                    stores.bigPropertyValueStore,
                    BIG_PROPERTY_STORE);
        }
    }

    private void checkStoreFromVectorRecords(
            HeapTrackingArrayList<VectorPropertyValueRecord> vectorRecords, X1XdCommand command) throws IOException {
        if (vectorRecords == null || !vectorRecords.notEmpty()) {
            return;
        }
        for (VectorPropertyValueRecord vectorRecord : vectorRecords) {
            VectorStoreIdType storeType = vectorRecord.idType();
            checkVectorStore(
                    vectorRecord.id(),
                    command,
                    new VectorCursorType(storeType),
                    stores.vectorStores.get(storeType.coordinate(), storeType.dimensions()),
                    stores.databaseLayout.vectorFile(storeType.coordinate(), storeType.dimensions()));
        }
    }

    @Override
    public void handle(RelationshipsCommand relationships) throws IOException {
        if (relationships.x1 != null) {
            checkStore(
                    relationships.nodeId, relationships, BlockCursorTypes.X1_CURSOR, stores.x1Store, SHARED_X1_STORE);
        }
        if (relationships.xd != null) {
            checkStore(
                    relationships.xd.id,
                    relationships,
                    BlockCursorTypes.XD_RELATIONSHIPS_CURSOR,
                    stores.dynamicRelationshipStore,
                    DYNAMIC_RELATIONSHIP_STORE);
        }
        if (relationships.xdBefore != null
                && (relationships.xd == null || relationships.xd.id != relationships.xdBefore.id)) {
            checkStore(
                    relationships.xdBefore.id,
                    relationships,
                    BlockCursorTypes.XD_RELATIONSHIPS_CURSOR,
                    stores.dynamicRelationshipStore,
                    DYNAMIC_RELATIONSHIP_STORE);
        }

        checkStoreFromBigValueRecords(relationships.deletedBigValueRecords, relationships);
        checkStoreFromBigValueRecords(relationships.createdBigValueRecords, relationships);
        checkStoreFromVectorRecords(relationships.deletedVectorValueRecords, relationships);
        checkStoreFromVectorRecords(relationships.createdVectorValueRecords, relationships);
        if (relationships.denseRelationships != null) {
            for (DenseRelationship denseRelationship : relationships.denseRelationships) {
                // If there are RelationshipMapIdStore mutations check that store!
                if (RelationshipId.isMapped(denseRelationship.relationshipId(relationships.nodeId))) {
                    checkStore(
                            denseRelationship.relationshipId(relationships.nodeId),
                            relationships,
                            BlockCursorTypes.RELATIONSHIP_ID_CURSOR,
                            stores.relationshipIdMapStore,
                            RELATIONSHIP_ID_MAP_STORE);
                }
            }
        }
    }

    private void validateDense(RelationshipsCommand relationships) {
        if (relationships.denseRelationships != null && !relationships.denseRelationships.isEmpty()) {
            for (DenseRelationship denseRelationship : relationships.denseRelationships) {
                validateDense(
                        validationLockClient, relationships, denseRelationship, cursorContext.getVersionContext());
            }
        }
    }

    @Override
    public void handle(BlockCommand.GhostWrite ghostWrite) throws IOException {
        checkPage(ghostWrite.pageId, null, BlockCursorTypes.X1_CURSOR, stores.x1Store, SHARED_X1_STORE);
    }

    private void checkStore(
            long commandEntityId,
            X1XdCommand command,
            BlockCursorTypes cursorType,
            BareBoneSingleFileStore store,
            BlockDatabaseFile databaseFile)
            throws IOException {
        checkPage(store.idPage(commandEntityId), command, cursorType, store, databaseFile);
    }

    private void checkPage(
            long pageId,
            X1XdCommand command,
            BlockCursorTypes cursorType,
            BareBoneSingleFileStore store,
            BlockDatabaseFile databaseFile)
            throws IOException {
        int storeId = storeId(cursorType);
        MutableLongSet checkedStorePages = checkedPages.getIfAbsentPut(storeId, LongSets.mutable::empty);

        if (checkedStorePages.contains(pageId)) {
            return;
        }
        validatePageVersion(databaseFile, pageId, storeCursors.readCursor(cursorType), storeId, command);
        checkedStorePages.add(pageId);

        if (dumpLocks) {
            storePageInfo(pageId, store.recordUnitsPerPage, databaseFile, cursorContext.getVersionContext());
        }
    }

    private void checkVectorStore(
            long recordId,
            X1XdCommand command,
            VectorCursorType cursorType,
            VectorStore store,
            DatabaseFile databaseFile)
            throws IOException {
        int storeId = storeId(cursorType.idType());
        MutableLongSet checkedStorePages = checkedPages.getIfAbsentPut(storeId, LongSets.mutable::empty);

        long startPageId = store.idPage(recordId);
        int numPages = store.numberOfPagesForId(recordId);
        for (int i = 0; i < numPages; i++) {
            long pageId = startPageId + i;
            if (checkedStorePages.contains(pageId)) {
                continue;
            }
            validatePageVersion(databaseFile, pageId, storeCursors.readCursor(cursorType), storeId, command);
            checkedStorePages.add(pageId);

            if (dumpLocks) {
                storePageInfo(pageId, store.recordUnitsPerPage(), databaseFile, cursorContext.getVersionContext());
            }
        }
    }

    private void validatePageVersion(
            DatabaseFile databaseFile, long pageId, PageCursor pageCursor, int storeId, X1XdCommand command)
            throws IOException {
        long lockId = lockPageId(pageId, storeId);
        if (failFast) {
            if (!validationLockClient.tryExclusiveLock(ResourceType.PAGE, lockId)) {
                transactionMonitor.transactionValidationFailure(databaseFile);
                PageConflictEvent.record(
                        databaseFile,
                        pageId,
                        LOCK_BUSY,
                        command != null ? command.nodeId : -1,
                        command != null ? command.mode.name() : null);
                throw TransactionConflictException.transactionConflict(databaseFile, pageId);
            }
        } else {
            validationLockClient.acquireExclusive(lockTracer, ResourceType.PAGE, lockId);
        }

        VersionContext versionContext = cursorContext.getVersionContext();
        if (pageCursor.next(pageId) && versionContext.invisibleHeadObserved()) {
            transactionMonitor.transactionValidationFailure(databaseFile);
            PageConflictEvent.record(
                    databaseFile,
                    pageId,
                    NEWER_VERSION,
                    command != null ? command.nodeId : -1,
                    command != null ? command.mode.name() : null);
            throw TransactionConflictException.transactionConflict(databaseFile, versionContext, pageId);
        }
    }

    // This is a special validation pass that is more fine-grained than page level, we can do this thanks to the
    // dense store tracking versions of each relationship individually
    private void validateDense(
            ResourceLocker validationLockClient,
            RelationshipsCommand relationships,
            DenseRelationship denseRelationship,
            VersionContext versionContext) {
        long nodeId = relationships.nodeId;
        BlockCommand.Mode mode = relationships.mode;
        long id = RelationshipId.fromCompact(
                denseRelationship.compactRelationshipId,
                nodeId,
                denseRelationship.otherNodeId,
                denseRelationship.type,
                denseRelationship.outgoing);
        int storeId = storeId(BlockCursorTypes.X1_CURSOR);
        checkNode(validationLockClient, nodeId, versionContext, storeId, id, OWNER_NODE, mode);
        checkNode(validationLockClient, denseRelationship.otherNodeId, versionContext, storeId, id, OTHER_NODE, mode);

        if (BlockCommand.Mode.CREATE == denseRelationship.mode) {
            return;
        }

        if (failFast) {
            if (!validationLockClient.tryExclusiveLock(DENSE_VALIDATION, id)) {
                transactionMonitor.transactionValidationFailure(DENSE_RELATIONSHIP_STORE);
                DenseConflictEvent.record(RELATIONSHIP, LOCK_BUSY, nodeId, -1, id, mode.name());
                throw TransactionConflictException.denseRelationshipTransactionConflict(
                        DENSE_RELATIONSHIP_STORE, cursorContext.getVersionContext(), id);
            }
        } else {
            validationLockClient.acquireExclusive(lockTracer, DENSE_VALIDATION, id);
        }

        if (denseCursor == null) {
            denseCursor = stores.denseStore.allocateCursor(cursorContext, memoryTracker);
        }
        stores.denseStore.getRelationship(
                denseCursor,
                nodeId,
                denseRelationship.type,
                denseRelationship.outgoing ? Direction.OUTGOING : Direction.INCOMING,
                denseRelationship.otherNodeId,
                id,
                false);
        if (denseCursor.next()) {
            if (versionContext.invisibleHeadObserved()) {
                transactionMonitor.transactionValidationFailure(DENSE_RELATIONSHIP_STORE);
                DenseConflictEvent.record(RELATIONSHIP, NEWER_VERSION, nodeId, -1, id, mode.name());
                throw TransactionConflictException.denseRelationshipTransactionConflict(
                        DENSE_RELATIONSHIP_STORE, cursorContext.getVersionContext(), id);
            }
        }
        versionContext.resetObsoleteHeadState();
    }

    private void checkNode(
            ResourceLocker validationLockClient,
            long nodeId,
            VersionContext versionContext,
            int storeId,
            long relationshipId,
            String check,
            BlockCommand.Mode mode) {
        long pageId = stores.x1Store.idPage(nodeId);
        long nodePageId = lockPageId(pageId, storeId);
        if (failFast) {
            if (!validationLockClient.trySharedLock(ResourceType.PAGE, nodePageId)) {
                transactionMonitor.transactionValidationFailure(SHARED_X1_STORE);
                DenseConflictEvent.record(check, LOCK_BUSY, nodeId, pageId, relationshipId, mode.name());
                throw TransactionConflictException.transactionConflict(SHARED_X1_STORE, pageId);
            }
        } else {
            validationLockClient.acquireShared(lockTracer, ResourceType.PAGE, nodePageId);
        }
        if (dumpLocks) {
            storePageInfo(pageId, stores.x1Store.recordUnitsPerPage, SHARED_X1_STORE, versionContext);
        }
        if (isObsolete(nodeId, versionContext)) {
            transactionMonitor.transactionValidationFailure(SHARED_X1_STORE);
            DenseConflictEvent.record(check, NEWER_VERSION, nodeId, pageId, relationshipId, mode.name());
            throw TransactionConflictException.transactionConflict(SHARED_X1_STORE, versionContext, pageId);
        }
    }

    private boolean isObsolete(long nodeId, VersionContext versionContext) {
        versionContext.resetObsoleteHeadState();
        stores.x1Store.exists(storeCursors, nodeId);
        return versionContext.invisibleHeadObserved();
    }

    private void storePageInfo(long pageId, int unitPerPage, DatabaseFile databaseFile, VersionContext versionContext) {
        long chainHead = versionContext.chainHeadVersion();
        validationLockDumper.add(pageId, unitPerPage, databaseFile.getName(), chainHead);
    }

    @Override
    public void handle(BlockCommand.LabelToken token) {}

    @Override
    public void handle(BlockCommand.RelationshipTypeToken token) {}

    @Override
    public void handle(BlockCommand.PropertyKeyToken token) {}

    @Override
    public void handle(BlockCommand.Schema schema) {}

    @Override
    public void handle(BlockCommand.NodeCount count) {}

    @Override
    public void handle(BlockCommand.RelationshipCount count) {}

    @Override
    public void handle(BlockCommand.UpgradeCommand upgrade) {}

    @Override
    public void handle(ValueIndexUpdateCommand node) throws IOException {}

    @Override
    public void handle(TokenIndexUpdateCommand tokenIndexUpdateCommand) throws IOException {
        if (EntityType.RELATIONSHIP == tokenIndexUpdateCommand.getEntityType()) {
            checkStore(
                    tokenIndexUpdateCommand.getEntityId(),
                    null,
                    BlockCursorTypes.X1_CURSOR,
                    stores.x1Store,
                    SHARED_X1_STORE);
        }
    }

    @Override
    public void handle(BlockCommand.VectorStoreCreateCommand vectorStoreCreateCommand) {
        // VectorStoreCreateCommand mutates the Stores.vectorStores store, which is a GBP-Tree.
        // Since we only ever add to this tree as well (except in reverse recovery), and since the values
        // are always null, there can not really be any MVCC relevant conflict in the tree either. The tree
        // is therefore not checked here.
    }

    @Override
    public void handle(BlockCommand.OntologyCommand ontologyCommand) {
        // The ontology is not a page cache store and writers are serialised by an exclusive lock,
        // so there is no MVCC conflict to detect.
    }

    @Override
    public void handle(BlockEnrichmentCommand enrichment) {}

    public void reset() {
        storeCursors.close();
        checkedPages.clear();
        try {
            if (denseCursor != null) {
                denseCursor.close();
                denseCursor = null;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static class TotalDegreeCounter implements Degrees.Mutator {
        private long total;

        @Override
        public boolean add(int type, long outgoing, long incoming, long loop) {
            total += outgoing + incoming + loop;
            return false;
        }

        @Override
        public boolean isSplit() {
            return false;
        }

        public long getTotal() {
            return total;
        }
    }
}
