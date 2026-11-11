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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.BlockCursorTypes.BIG_PROPERTY_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.RELATIONSHIP_ID_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.X1_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_NODE_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_RELATIONSHIPS_CURSOR;
import static org.neo4j.internal.blockformat.MutableProperties.NO_PROPERTIES;
import static org.neo4j.internal.blockformat.MutableProperties.extractPropertyChanges;
import static org.neo4j.internal.blockformat.MutableProperties.iterateProperties;
import static org.neo4j.internal.blockformat.PropertyValueFormat.ensureEagerlyRead;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR;
import static org.neo4j.internal.schema.SchemaPatternMatchingType.PARTIAL_ANY_TOKEN;
import static org.neo4j.storageengine.api.LazyValueIndexEntryUpdate.ValueSupplier.NULL_SUPPLIER;
import static org.neo4j.storageengine.api.TokenIndexEntryUpdate.tokenChange;
import static org.neo4j.storageengine.util.IdUpdateListener.IGNORE;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.common.Subject;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.exceptions.KernelException;
import org.neo4j.function.ThrowingAction;
import org.neo4j.function.ThrowingIntSupplier;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.DataTreeAlreadyExistsException;
import org.neo4j.index.internal.gbptree.DataTreeNotEmptyException;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.blockformat.MutableProperties.HugeEntityPropertiesIterator;
import org.neo4j.internal.blockformat.MutableProperties.PropertyChanges;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.internal.blockformat.X1XdCommand.HugeEntityProperty;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.blockformat.dense.DenseRelationshipUpdater;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.kernel.api.exceptions.InternalKernelRuntimeException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.SchemaState;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.database.MetadataCache;
import org.neo4j.logging.InternalLog;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.LazyEntityUpdates;
import org.neo4j.storageengine.api.LazyValueIndexEntryUpdate;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.storageengine.util.SingleDegree;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.util.Preconditions;

public class BlockTransactionApplier extends BlockCommand.Dispatcher.Adapter implements BlockApplier {
    private final Stores stores;
    private final SchemaState schemaState;
    private final IndexUpdateListener indexUpdateListener;
    private final TokenHolders tokenHolders;
    private final TransactionApplicationMode mode;
    private final Function<CursorContext, IndexUpdatesListener> indexUpdateListenerFactory;
    private final CursorContext cursorContext;
    private final StoreCursors readCursors;
    private final ZeroRelationshipDegreesLatches zeroDegreesNodeLatches;
    private final MetadataCache metadataCache;
    private final boolean multiVersion;
    private final BlockLayoutVersion layoutVersion;
    private List<IndexDescriptor> createdIndexes;
    private final IdUpdateListener idUpdates;
    private IndexUpdatesListener indexUpdates;
    private IndexDescriptor relationshipTypeLookupIndex;
    private IndexDescriptor nodeTypeLookupIndex;
    private final RelationshipIdMapRecord idMapRecord = new RelationshipIdMapRecord();
    private CountsUpdater countsApplier;
    private BlockDegreeUpdater relationshipDegreesApplier;
    private final Subject subject;
    private DenseRelationshipUpdater denseStoreUpdater;
    private long trackedHighestWrittenNodeId = -1;
    private final NodeRelsFormat.Reader relsReader;
    private final LabelsFormat.Reader labelsReader = new LabelsFormat.Reader();
    private final TrackedReusableBlockByteBuffer reusedBigValueBuffer;
    private final BlockFormatVersion version;
    private final MemoryTracker memoryTracker;
    private final InternalLog log;

    // Cached cursors
    private final BlockCachedStoreCursors cachedWriteCursors;

    public BlockTransactionApplier(
            Stores stores,
            KernelVersion kernelVersion,
            SchemaState schemaState,
            IndexUpdateListener indexUpdateListener,
            TokenHolders tokenHolders,
            TransactionApplicationMode mode,
            Function<CursorContext, IdUpdateListener> idUpdateListenerFactory,
            Function<CursorContext, IndexUpdatesListener> indexUpdateListenerFactory,
            CursorContext cursorContext,
            StoreCursors readCursors,
            MemoryTracker memoryTracker,
            ZeroRelationshipDegreesLatches zeroDegreesNodeLatches,
            MetadataCache metadataCache,
            Subject subject,
            boolean multiVersion) {
        this.stores = stores;
        this.schemaState = schemaState;
        this.indexUpdateListener = indexUpdateListener;
        this.tokenHolders = tokenHolders;
        this.mode = mode;
        this.indexUpdateListenerFactory = indexUpdateListenerFactory;
        this.cursorContext = cursorContext;
        this.readCursors = readCursors;
        this.zeroDegreesNodeLatches = zeroDegreesNodeLatches;
        this.metadataCache = metadataCache;
        this.multiVersion = multiVersion;
        this.idUpdates = mode.needsAuxiliaryStores() ? idUpdateListenerFactory.apply(cursorContext) : IGNORE;
        this.indexUpdates = newIndexUpdatesBatch(mode);
        this.relsReader = NodeRelsFormat.reader(stores.recordSizes);
        this.memoryTracker = memoryTracker;
        this.reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(memoryTracker);
        this.subject = subject;
        this.layoutVersion = stores.layoutVersion();
        this.version = layoutVersion.latestSupportedVersion(kernelVersion);
        this.log = stores.getLogProvider().getLog(getClass());
        // BlockCachedStoreCursors caches either read or write cursors based on the boolean argument
        this.cachedWriteCursors = new BlockCachedStoreCursors(stores, cursorContext, /* useWriteCursors = */ true);
        layoutVersion.assertValidVersion(version);
        fetchRelationshipTypeLookupIndex();
    }

    private IndexUpdatesListener newIndexUpdatesBatch(TransactionApplicationMode mode) {
        return mode.needsAuxiliaryStores() && indexUpdateListenerFactory != null
                ? indexUpdateListenerFactory.apply(cursorContext)
                : null;
    }

    @Override
    public void beginTx(long transactionId, long appendIndex, boolean isLast) {
        countsApplier = instantiateCountsApplier(transactionId, appendIndex, isLast);
        relationshipDegreesApplier = instantiateRelationshipDegreesApplier(transactionId, isLast);
    }

    private CountsUpdater instantiateCountsApplier(long transactionId, long appendIndex, boolean isLast) {
        if (multiVersion) {
            return instantiateMultiVersionCountsApplier(transactionId, appendIndex, isLast);
        }
        if (mode.needsAuxiliaryStores()) {
            return stores.countsStore.updater(transactionId, isLast, cursorContext);
        }
        return CountsUpdater.NO_OP_UPDATER;
    }

    private CountsUpdater instantiateMultiVersionCountsApplier(long transactionId, long appendIndex, boolean isLast) {
        return switch (mode) {
            case MVCC_ROLLBACK -> stores.countsStore.rollbackUpdater(transactionId, cursorContext);
            case REVERSE_RECOVERY -> stores.countsStore.reverseRecoveryUpdater(transactionId, cursorContext);
            case MVCC_INCOMPLETE_REVERSE_RECOVERY ->
                stores.countsStore.incompleteReverseRecoveryUpdater(transactionId, appendIndex, cursorContext);
            case RECOVERY -> stores.countsStore.recoveryUpdater(transactionId, appendIndex, isLast, cursorContext);
            default -> stores.countsStore.updater(transactionId, isLast, cursorContext);
        };
    }

    private BlockDegreeUpdater instantiateRelationshipDegreesApplier(long transactionId, boolean isLast) {
        if (multiVersion) {
            return instantiateMultiVersionDegreeApplier(transactionId, isLast);
        }
        if (!mode.needsAuxiliaryStores()) {
            return BlockDegreeUpdater.NO_OP_UPDATER;
        }
        var relationshipDegreesApplier = stores.relationshipDegreesStore.updater(transactionId, isLast, cursorContext);
        if (relationshipDegreesApplier == BlockDegreeUpdater.NO_OP_UPDATER) {
            assert mode == TransactionApplicationMode.RECOVERY || mode == TransactionApplicationMode.REVERSE_RECOVERY
                    : mode;
            return new RecoveryDegreeUpdater();
        }
        return relationshipDegreesApplier;
    }

    private BlockDegreeUpdater instantiateMultiVersionDegreeApplier(long transactionId, boolean isLast) {
        return switch (mode) {
            case MVCC_ROLLBACK -> stores.relationshipDegreesStore.rollbackUpdater(transactionId, cursorContext);
            case REVERSE_RECOVERY, MVCC_INCOMPLETE_REVERSE_RECOVERY ->
                stores.relationshipDegreesStore.reverseRecoveryUpdater(transactionId, cursorContext);
            case RECOVERY -> stores.relationshipDegreesStore.recoveryUpdater(transactionId, isLast, cursorContext);
            default -> stores.relationshipDegreesStore.updater(transactionId, isLast, cursorContext);
        };
    }

    @Override
    public void forDirectApplication(boolean counts, boolean degrees) {
        assert relationshipDegreesApplier == null && countsApplier == null;

        countsApplier = counts && mode.needsAuxiliaryStores()
                ? stores.countsStore.directParallelUpdater(cursorContext)
                : CountsUpdater.NO_OP_UPDATER;
        relationshipDegreesApplier = degrees && mode.needsAuxiliaryStores()
                ? stores.relationshipDegreesStore.directParallelUpdater(cursorContext)
                : BlockDegreeUpdater.NO_OP_UPDATER;
    }

    private void closeCountsStoreApplier() {
        var relationshipDegreesApplier = this.relationshipDegreesApplier;
        var countsApplier = this.countsApplier;
        try (relationshipDegreesApplier;
                countsApplier) {
        } finally {
            this.relationshipDegreesApplier = null;
            this.countsApplier = null;
        }
    }

    @Override
    public boolean visit(StorageCommand command) throws IOException {
        return ((BlockCommand) command).accept(this);
    }

    private void applyX1Xd(
            SharedStore.Accessor x1Accessor,
            DynamicStore xdStore,
            Supplier<PageCursor> xdCursorSupplier,
            IdUpdateListener x1IdUpdates,
            IdUpdateListener xdIdUpdates,
            X1XdCommand command,
            boolean defendAgainstReadTearing)
            throws IOException {
        // Order of applying X1 vs XD is case-specific to help reads observing either consistent pre-state
        // or consistent post-state within one shouldRetry cycle between X1 and XD cursors
        //
        //  - Create X1:                        write X1
        //  - Create X1->XD(A):                 write XD(A), X1
        //  - Update X1 ==> X1->XD(A):          write XD(A), X1
        //  - Update X1->XD(B*) ==> X1->XD(A*): write XD(A), X1                 * XD IDs are the same for (A) and (B)
        //  - Update X1->XD(B) ==> X1->XD(A):   write XD(A), X1, -XD(B)
        //  - Update X1->XD(B) ==> X1:          write X1, -XD(B)
        //  - Delete X1->XD:                    write -X1, -XD(B)
        //  - Delete X1:                        write -X1
        //
        // General rules drawn from the above:
        //  - Write XD(A), if present
        //  - Write X1
        //  - Write XD(B), if present
        //
        PageCursor xdCursor = command.deletedXdId >= 0 || command.xd != null ? xdCursorSupplier.get() : null;
        PageCursor x1Cursor = command.mode == Mode.DELETE || command.x1 != null ? x1Cursor() : null;
        var created = command.mode == Mode.CREATE;
        if (created || command.mode == BlockCommand.Mode.UPDATE) {
            // If we need to take extra care for read-tearing problems then make sure X1 cursor is positioned
            // before making the XD update, to let read-path naturally handle this case
            if (defendAgainstReadTearing
                    && command.x1 != null
                    && (command.xd != null || command.deletedXdId != BlockConstants.NULL)) {
                x1Accessor.positionCursor(x1Cursor, command.nodeId);
            }

            if (command.xd != null) {
                var idChanges = !command.xd.inUse || command.xdCreated;
                xdStore.write(xdCursor, command.xd, idChanges ? xdIdUpdates : IGNORE, cursorContext);
            }
            if (command.x1 != null) {
                x1Accessor.write(
                        command.nodeId,
                        version,
                        command.xdId(),
                        command.x1,
                        x1Cursor,
                        created ? x1IdUpdates : IGNORE,
                        cursorContext);
            }
        } else {
            // Delete
            x1Accessor.delete(command.nodeId, version, x1Cursor, x1IdUpdates, cursorContext);
        }
        if (command.deletedXdId != BlockConstants.NULL) {
            var deletion = new DynamicRecord(command.deletedXdId, command.deletedXdSize, false, null);
            xdStore.write(xdCursor, deletion, xdIdUpdates, cursorContext);
        }

        if (x1Cursor != null) {
            x1Cursor.unpin();
        }
        if (xdCursor != null) {
            xdCursor.unpin();
        }
    }

    private void applyX1XdReverse(
            SharedStore.Accessor x1Accessor,
            DynamicStore xdStore,
            Supplier<PageCursor> xdCursorSupplier,
            IdUpdateListener x1IdUpdates,
            IdUpdateListener xdIdUpdates,
            X1XdCommand command)
            throws IOException {
        if (!multiVersion) {
            return;
        }
        byte[] x1Before = command.x1Before;
        DynamicRecord xdBefore = command.xdBefore;
        var xdToDelete = deletedXdIdInReverse(command);
        PageCursor xdCursor = xdToDelete != null || xdBefore != null ? xdCursorSupplier.get() : null;
        PageCursor x1Cursor = command.mode == Mode.CREATE || x1Before != null ? x1Cursor() : null;
        var created = command.mode == Mode.DELETE;
        if (created || command.mode == BlockCommand.Mode.UPDATE) {
            if (xdBefore != null) {
                var idChanges = !xdBefore.inUse || xdIdCreatedInReverse(command);
                xdStore.write(xdCursor, xdBefore, idChanges ? xdIdUpdates : IGNORE, cursorContext);
            }

            if (x1Before != null) {
                x1Accessor.write(
                        command.nodeId,
                        version,
                        xdBefore != null ? xdBefore.id : command.unchangedXdId,
                        x1Before,
                        x1Cursor,
                        created ? x1IdUpdates : IGNORE,
                        cursorContext);
            }
        } else {
            // Delete
            x1Accessor.delete(command.nodeId, version, x1Cursor, x1IdUpdates, cursorContext);
        }

        if (xdToDelete != null) {
            var deletion = new DynamicRecord(xdToDelete.id, xdToDelete.idSize, false, null);
            xdStore.write(xdCursor, deletion, xdIdUpdates, cursorContext);
        }

        if (x1Cursor != null) {
            x1Cursor.unpin();
        }
        if (xdCursor != null) {
            xdCursor.unpin();
        }
    }

    private static boolean xdIdCreatedInReverse(X1XdCommand command) {
        var after = command.xdBefore;
        var before = command.xd;
        if (after == null) {
            return false;
        }
        if (before == null || after.id != before.id) {
            return true;
        }
        return after.idSize > before.idSize;
    }

    record IdWithSize(long id, int idSize) {}

    private static IdWithSize deletedXdIdInReverse(X1XdCommand command) {
        var after = command.xdBefore;
        var before = command.xd;
        if (before == null) {
            return null;
        }
        if (after == null || before.id != after.id) {
            return new IdWithSize(before.id, before.idSize);
        }
        if (after.idSize < before.idSize) {
            var size = before.idSize - after.idSize;
            return new IdWithSize(before.id + after.idSize, size);
        }
        return null;
    }

    @Override
    public void handle(NodeCommand node) throws IOException {
        if (mode.isReverseStep()) {
            handleNodeCommandInReverse(node);
            return;
        }
        // Apply created non-inline properties before updating the node to make sure that correct values
        // are available when reading the node.
        applyCreatedBigRecords(node.createdBigValueRecords);
        applyCreatedVectorRecords(node.createdVectorValueRecords);
        if (!node.hadHugeProperties && node.hasHugeProperties) {
            recoverySafeMultiRootOperation(
                    () -> stores.hugeEntityStore.createHugeProperties(node.nodeId, EntityType.NODE, cursorContext));
        }
        if (!node.hadHugeLabels && node.hasHugeLabels) {
            recoverySafeMultiRootOperation(
                    () -> stores.hugeEntityStore.createHugeNodeLabels(node.nodeId, cursorContext));
        }
        applyHugeEntityData(
                node.nodeId,
                EntityType.NODE,
                node.hugeEntityProperties(),
                node.addedHugeLabels,
                node.removedHugeLabels,
                false);
        applyX1Xd(stores.x1Store.node, stores.dynamicNodeStore, this::xDNodeCursor, idUpdates, idUpdates, node, true);
        checkExtractIndexUpdates(node);
        if (node.mode == Mode.DELETE) {
            if (node.hadHugeProperties) {
                recoverySafeMultiRootOperation(
                        () -> stores.hugeEntityStore.deleteHugeProperties(node.nodeId, EntityType.NODE, cursorContext));
            }
            if (node.hadHugeLabels) {
                recoverySafeMultiRootOperation(
                        () -> stores.hugeEntityStore.deleteHugeNodeLabels(node.nodeId, cursorContext));
            }
        }
        // Apply deleted non-inline properties after updates to make it possible to read the stale old data
        // as long as anyone references it.
        applyDeletedBigRecords(node.deletedBigValueRecords);
        applyDeletedVectorRecords(node.deletedVectorValueRecords);
        if (mode.needsHighIdTracking()) {
            trackedHighestWrittenNodeId = Long.max(trackedHighestWrittenNodeId, node.nodeId);
        }
    }

    private void handleNodeCommandInReverse(NodeCommand node) throws IOException {
        // Reverse big properties and vectors by restoring deleted records and deleting created ones
        applyCreatedBigRecords(node.deletedBigValueRecords);
        applyUndeletedVectorRecords(node.deletedVectorValueRecords);
        applyDeletedBigRecords(node.createdBigValueRecords);
        applyDeletedVectorRecords(node.createdVectorValueRecords);

        // Reverse huge entity data
        if (node.mode == Mode.DELETE) {
            if (node.hadHugeLabels) {
                recoverySafeMultiRootOperation(
                        () -> stores.hugeEntityStore.createHugeNodeLabels(node.nodeId, cursorContext));
            }
            if (node.hadHugeProperties) {
                recoverySafeMultiRootOperation(
                        () -> stores.hugeEntityStore.createHugeProperties(node.nodeId, EntityType.NODE, cursorContext));
            }
        }
        applyX1XdReverse(stores.x1Store.node, stores.dynamicNodeStore, this::xDNodeCursor, idUpdates, idUpdates, node);
        applyHugeEntityData(
                node.nodeId,
                EntityType.NODE,
                node.hugeEntityProperties(),
                node.addedHugeLabels,
                node.removedHugeLabels,
                true);
        if (!node.hadHugeLabels && node.hasHugeLabels) {
            recoverySafeMultiRootOperation(
                    () -> stores.hugeEntityStore.deleteHugeNodeLabels(node.nodeId, cursorContext));
        }
        if (!node.hadHugeProperties && node.hasHugeProperties) {
            recoverySafeMultiRootOperation(
                    () -> stores.hugeEntityStore.deleteHugeProperties(node.nodeId, EntityType.NODE, cursorContext));
        }
    }

    private void applyHugeEntityData(
            long nodeId,
            EntityType entityType,
            List<HugeEntityProperty> properties,
            int[] addedHugeLabels,
            int[] removedHugeLabels,
            boolean reverse)
            throws IOException {
        if (properties != null || addedHugeLabels != null || removedHugeLabels != null) {
            recoverySafeMultiRootOperation(() -> {
                try (var updater = stores.hugeEntityStore.updater(version, cursorContext)) {
                    if (properties != null) {
                        for (var property : properties) {
                            var value = reverse ? property.beforeValue() : property.afterValue();
                            if (value != null) {
                                updater.setProperty(
                                        property.entityId(), entityType, property.key(), BlockByteBuffer.wrap(value));
                            } else {
                                updater.removeProperty(property.entityId(), entityType, property.key());
                            }
                        }
                    }
                    var add = reverse ? removedHugeLabels : addedHugeLabels;
                    var remove = reverse ? addedHugeLabels : removedHugeLabels;
                    if (add != null) {
                        for (int label : add) {
                            updater.addNodeLabel(nodeId, label);
                        }
                    }
                    if (remove != null) {
                        for (int label : remove) {
                            updater.removeNodeLabel(nodeId, label);
                        }
                    }
                }
            });
        }
    }

    void applyCreatedBigRecords(List<BigPropertyValueRecord> records) throws IOException {
        if (records == null || records.isEmpty()) {
            return;
        }
        PageCursor cursor = bigPropertyCursor();
        stores.bigPropertyValueStore.write(cursor, records, layoutVersion, version, idUpdates, cursorContext);
        cursor.unpin();
    }

    void applyDeletedBigRecords(List<BigPropertyValueRecord> records) throws IOException {
        if (records == null || records.isEmpty()) {
            return;
        }
        PageCursor cursor = bigPropertyCursor();
        stores.bigPropertyValueStore.delete(cursor, records, idUpdates, cursorContext);
        cursor.unpin();
    }

    @FunctionalInterface
    private interface VectorWriteAction {
        void apply(VectorValueWriters.VectorValueWriter writer, PageCursor cursor, VectorPropertyValueRecord record)
                throws IOException;
    }

    private void applyCreatedVectorRecords(List<VectorPropertyValueRecord> records) throws IOException {
        applyVectorRecords(
                records,
                (writer, cursor, record) ->
                        writer.write(cursor, record, layoutVersion, version, idUpdates, cursorContext, memoryTracker));
    }

    private void applyDeletedVectorRecords(List<VectorPropertyValueRecord> records) throws IOException {
        applyVectorRecords(
                records, (writer, cursor, record) -> writer.delete(record.id(), idUpdates, cursorContext, cursor));
    }

    private void applyUndeletedVectorRecords(List<VectorPropertyValueRecord> records) throws IOException {
        applyVectorRecords(
                records, (writer, cursor, record) -> writer.undelete(record.id(), idUpdates, cursorContext, cursor));
    }

    private void applyVectorRecords(List<VectorPropertyValueRecord> records, VectorWriteAction action)
            throws IOException {
        if (records == null) {
            return;
        }

        for (var record : records) {
            if (record != null) {
                var cursor = vectorStoreCursor(new VectorCursorType(record.idType()));
                if (cursor == null) {
                    continue;
                }
                action.apply(stores.vectorStores.writerFor(record.idType()), cursor, record);
                cursor.unpin();
            }
        }
    }

    @Override
    public void handle(RelationshipsCommand command) throws IOException {
        if (mode.isReverseStep()) {
            handleRelationshipCommandInReverse(command);
            return;
        }
        applyCreatedBigRecords(command.createdBigValueRecords);
        applyCreatedVectorRecords(command.createdVectorValueRecords);
        createHugeRelationships(command);
        applyHugeEntityData(command.nodeId, EntityType.RELATIONSHIP, command.hugeEntityProperties(), null, null, false);
        // Important to apply dense changes before applying the bloom filter in x1 otherwise
        // there might be invalid accesses to the dense tree in the time slot between applying
        // x1 and the actual dense changes.
        if (command.hasDenseChanges()) {
            applyDenseChanges(command);
        }
        // Sparse changes
        applyCreatedSparseIdMappings(command.nodeId, command.createdSparseIdMaps);
        if (command.hasForwardSparseChanges()) {
            applySparseChanges(command);
        }
        deleteHugeRelationships(command);
        applyDeletedSparseIdMappings(command.deletedSparseIdMaps);
        applyDeletedBigRecords(command.deletedBigValueRecords);
        applyDeletedVectorRecords(command.deletedVectorValueRecords);
        // Delete dense after x1 has been marked for deletion
        if (command.denseEdge && command.mode == Mode.DELETE) {
            recoverySafeMultiRootOperation(() -> getDenseStoreUpdater().deleteDenseNode(command.nodeId));
        }
    }

    private void applySparseChanges(RelationshipsCommand command) throws IOException {
        // Ignore id updates on x1 create/delete since that is handled by node command
        applyX1Xd(
                stores.x1Store.relationships,
                stores.dynamicRelationshipStore,
                this::xDRelsCursor,
                IGNORE,
                idUpdates,
                command,
                command.hasDenseChanges());
        if (indexUpdates != null) {
            if (relationshipTypeLookupIndex != null) {
                extractRelationshipTypeLookupIndexUpdates(command);
            }
            extractSparseRelationshipIndexUpdates(command);
        }
    }

    private void applyDenseChanges(RelationshipsCommand command) throws IOException {
        var denseUpdater = getDenseStoreUpdater();
        if (command.denseEdge && command.mode != Mode.DELETE) {
            recoverySafeMultiRootOperation(() -> denseUpdater.createDenseNode(command.nodeId));
        }
        int currentType = -1;
        int outgoingDelta = 0;
        int incomingDelta = 0;
        int loopDelta = 0;
        if (command.denseRelationships != null) {
            for (var denseRelationship : command.denseRelationships) {
                assert denseRelationship.type >= currentType;
                if (currentType != denseRelationship.type) {
                    applyDenseDegrees(command.nodeId, currentType, outgoingDelta, incomingDelta, loopDelta);
                    currentType = denseRelationship.type;
                    outgoingDelta = 0;
                    incomingDelta = 0;
                    loopDelta = 0;
                }
                int delta = applySingleDenseRelationship(command.nodeId, denseRelationship, command, denseUpdater);
                if (denseRelationship.outgoing) {
                    if (denseRelationship.otherNodeId != command.nodeId) {
                        outgoingDelta += delta;
                    } else {
                        loopDelta += delta;
                    }
                } else {
                    incomingDelta += delta;
                }
            }
        }
        denseUpdater.yield();
        applyDenseDegrees(command.nodeId, currentType, outgoingDelta, incomingDelta, loopDelta);
    }

    private int applySingleDenseRelationship(
            long nodeId,
            RelationshipsCommand.DenseRelationship denseRelationship,
            RelationshipsCommand command,
            DenseRelationshipUpdater denseUpdater)
            throws IOException {
        try {
            return switch (denseRelationship.mode) {
                // Either a new relationship or a relationship moved from sparse to dense.
                case CREATE -> {
                    createOrUpdateDenseRelationship(
                            nodeId,
                            version,
                            denseRelationship,
                            denseRelationship.data,
                            denseRelationship.propertiesOffloaded,
                            true,
                            command,
                            denseUpdater);
                    yield 1;
                }
                case UPDATE -> {
                    createOrUpdateDenseRelationship(
                            nodeId,
                            version,
                            denseRelationship,
                            denseRelationship.data,
                            denseRelationship.propertiesOffloaded,
                            false,
                            command,
                            denseUpdater);
                    yield 0;
                }
                case DELETE -> {
                    deleteDenseRelationship(nodeId, denseRelationship, denseUpdater);
                    yield -1;
                }
            };
        } catch (DataTreeNotFoundException e) {
            // See explanation above as to why not throw in recovery
            if (mode != TransactionApplicationMode.RECOVERY) {
                throw e;
            }
            return 0;
        }
    }

    private void handleRelationshipCommandInReverse(RelationshipsCommand command) throws IOException {
        // When recovering commands like this that has dense changes we can encounter scenarios
        // where either the commands wants to create or delete a dense data tree - and fail doing so.
        // Here's why it can happen and why it's OK:
        // - Checkpoint starts, lastTxId gets noted
        // - A transaction T makes node N dense for the first time or deletes a dense node
        // - Checkpoint goes on to checkpoint the dense relationships store
        // - Checkpoint completes, db stops or crashes and then starts again
        // - T will be re-applied and at this point the dense relationships store is already in the
        //   state that this command want to take it to.

        // Reverse big properties and vectors by restoring deleted records and deleting created ones
        applyCreatedBigRecords(command.deletedBigValueRecords);
        applyUndeletedVectorRecords(command.deletedVectorValueRecords);
        applyDeletedBigRecords(command.createdBigValueRecords);
        applyDeletedVectorRecords(command.createdVectorValueRecords);

        // Reverse huge entity data
        if (command.deletedHugeRelationships != null) {
            for (var iterator = command.deletedHugeRelationships.longIterator(); iterator.hasNext(); ) {
                recoverySafeMultiRootOperation(() -> stores.hugeEntityStore.createHugeProperties(
                        iterator.next(), EntityType.RELATIONSHIP, cursorContext));
            }
        }
        if (command.hasReverseSparseChanges()) {
            applyX1XdReverse(
                    stores.x1Store.relationships,
                    stores.dynamicRelationshipStore,
                    this::xDRelsCursor,
                    IGNORE,
                    idUpdates,
                    command);
        }
        if (multiVersion) {
            applyDeletedSparseIdMappings(command.createdSparseIdMaps);
            applyCreatedSparseIdMappings(command.nodeId, command.deletedSparseIdMaps);
        }
        applyHugeEntityData(command.nodeId, EntityType.RELATIONSHIP, command.hugeEntityProperties, null, null, true);
        if (command.createdHugeRelationships != null) {
            for (var iterator = command.createdHugeRelationships.longIterator(); iterator.hasNext(); ) {
                recoverySafeMultiRootOperation(() -> stores.hugeEntityStore.deleteHugeProperties(
                        iterator.next(), EntityType.RELATIONSHIP, cursorContext));
            }
        }

        if (command.hasDenseChanges()) {
            applyDenseChangesInReverse(command);
        }
    }

    private void applyDenseChangesInReverse(RelationshipsCommand command) throws IOException {
        var denseUpdater = getDenseStoreUpdater();
        if (command.denseEdge && command.mode == Mode.DELETE) {
            recoverySafeMultiRootOperation(() -> denseUpdater.createDenseNode(command.nodeId));
        }
        int currentType = -1;
        int outgoingDelta = 0;
        int incomingDelta = 0;
        int loopDelta = 0;
        if (command.denseRelationships != null) {
            for (var denseRelationship : command.denseRelationships) {
                assert denseRelationship.type >= currentType;
                if (currentType != denseRelationship.type) {
                    applyDenseDegrees(command.nodeId, currentType, outgoingDelta, incomingDelta, loopDelta);
                    currentType = denseRelationship.type;
                    outgoingDelta = 0;
                    incomingDelta = 0;
                    loopDelta = 0;
                }
                int delta = applySingleDenseRelationshipInReverse(command, denseRelationship, denseUpdater);
                if (denseRelationship.outgoing) {
                    if (denseRelationship.otherNodeId != command.nodeId) {
                        outgoingDelta += delta;
                    } else {
                        loopDelta += delta;
                    }
                } else {
                    incomingDelta += delta;
                }
            }
        }
        denseUpdater.yield();
        applyDenseDegrees(command.nodeId, currentType, outgoingDelta, incomingDelta, loopDelta);
        if (command.denseEdge && command.mode != Mode.DELETE) {
            recoverySafeMultiRootOperation(() -> denseUpdater.deleteDenseNode(command.nodeId));
        }
    }

    private int applySingleDenseRelationshipInReverse(
            RelationshipsCommand command,
            RelationshipsCommand.DenseRelationship denseRelationship,
            DenseRelationshipUpdater denseUpdater)
            throws IOException {
        return recoverySafeMultiRootOperation(() -> switch (denseRelationship.mode) {
            case CREATE -> {
                deleteDenseRelationship(command.nodeId, denseRelationship, denseUpdater);
                yield 1;
            }
            case UPDATE -> {
                createOrUpdateDenseRelationship(
                        command.nodeId,
                        version,
                        denseRelationship,
                        denseRelationship.beforeData,
                        denseRelationship.beforePropertiesOffloaded,
                        false,
                        command,
                        denseUpdater);
                yield 0;
            }
            case DELETE -> {
                createOrUpdateDenseRelationship(
                        command.nodeId,
                        version,
                        denseRelationship,
                        denseRelationship.data,
                        denseRelationship.propertiesOffloaded,
                        true,
                        command,
                        denseUpdater);
                yield -1;
            }
        });
    }

    private DenseRelationshipUpdater getDenseStoreUpdater() {
        if (denseStoreUpdater == null) {
            denseStoreUpdater = stores.denseStore.newUpdater(cursorContext);
        }
        return denseStoreUpdater;
    }

    private void recoverySafeMultiRootOperation(ThrowingAction<IOException> operation) throws IOException {
        // When recovering commands like this that has dense changes we can encounter scenarios
        // where either the commands wants to create or delete a dense data tree - and fail doing so.
        // Here's why it can happen and why it's OK:
        // - Checkpoint starts, lastTxId gets noted
        // - A transaction T makes node N dense for the first time or deletes a dense node
        // - Checkpoint goes on to checkpoint the dense relationships store
        // - Checkpoint completes, db stops or crashes and then starts again
        // - T will be re-applied and at this point the dense relationships store is already in the
        //   state that this command want to take it to.

        try {
            operation.apply();
        } catch (DataTreeNotFoundException | DataTreeAlreadyExistsException | DataTreeNotEmptyException e) {
            if (mode == TransactionApplicationMode.RECOVERY || mode == TransactionApplicationMode.REVERSE_RECOVERY) {
                return;
            }
            throw e;
        }
    }

    /*
     * See the comment in {@link #recoverySafeMultiRootOperation(ThrowingAction)}
     */
    private int recoverySafeMultiRootOperation(ThrowingIntSupplier<IOException> operation) throws IOException {
        try {
            return operation.getAsInt();
        } catch (DataTreeNotFoundException | DataTreeAlreadyExistsException | DataTreeNotEmptyException e) {
            if (mode == TransactionApplicationMode.RECOVERY || mode == TransactionApplicationMode.REVERSE_RECOVERY) {
                return 0;
            }
            throw e;
        }
    }

    private void createHugeRelationships(RelationshipsCommand command) throws IOException {
        if (command.createdHugeRelationships != null) {
            var iterator = command.createdHugeRelationships.longIterator();
            while (iterator.hasNext()) {
                recoverySafeMultiRootOperation(() -> stores.hugeEntityStore.createHugeProperties(
                        iterator.next(), EntityType.RELATIONSHIP, cursorContext));
            }
        }
    }

    private void deleteHugeRelationships(RelationshipsCommand command) throws IOException {
        if (command.deletedHugeRelationships != null) {
            var iterator = command.deletedHugeRelationships.longIterator();
            while (iterator.hasNext()) {
                recoverySafeMultiRootOperation(() -> stores.hugeEntityStore.deleteHugeProperties(
                        iterator.next(), EntityType.RELATIONSHIP, cursorContext));
            }
        }
    }

    private void applyCreatedSparseIdMappings(long nodeId, Iterable<IdMap> createdSparseIdMaps) throws IOException {
        if (createdSparseIdMaps == null) {
            return;
        }
        for (var id : createdSparseIdMaps) {
            idMapRecord.init(id.relationshipId(), true, nodeId, id.otherNodeId(), id.type());
            stores.relationshipIdMapStore.write(relationshipIdMapCursor(), idMapRecord, idUpdates, cursorContext);
        }
    }

    private void applyDeletedSparseIdMappings(Iterable<IdMap> deletedSparseIdMaps) throws IOException {
        if (deletedSparseIdMaps == null) {
            return;
        }
        for (var id : deletedSparseIdMaps) {
            stores.relationshipIdMapStore.delete(
                    relationshipIdMapCursor(), id.relationshipId(), idUpdates, cursorContext);
        }
    }

    private void deleteDenseRelationship(
            long nodeId,
            RelationshipsCommand.DenseRelationship denseRelationship,
            DenseRelationshipUpdater denseUpdater)
            throws IOException {
        // Retrieve "external" relationship id
        var relationshipId = denseRelationship.relationshipId(nodeId);
        // Delete the mapped id before removing the actual relationship to make sure that readers
        // dont happen to pick up a reference that will be broken.
        if (!denseRelationship.movedFromSparse
                && denseRelationship.outgoing
                && RelationshipId.isMapped(relationshipId)) {
            stores.relationshipIdMapStore.delete(relationshipIdMapCursor(), relationshipId, idUpdates, cursorContext);
        }
        // Delete the relationship from the store
        denseUpdater.deleteRelationship(
                denseRelationship.compactRelationshipId,
                nodeId,
                denseRelationship.type,
                denseRelationship.otherNodeId,
                denseRelationship.outgoing);
        // Maintain indexes
        var indexData = denseRelationship.getIndexData();
        if (indexUpdates != null && indexData != null) {
            var indexes = stores.schemaCache.indexesForRelationshipType(denseRelationship.type);
            deleteRelationshipFromIndexes(relationshipId, indexes, BlockByteBuffer.wrap(indexData.beforeValues()));
        }
    }

    private void createOrUpdateDenseRelationship(
            long nodeId,
            BlockFormatVersion version,
            RelationshipsCommand.DenseRelationship denseRelationship,
            byte[] properties,
            boolean propertiesOffloaded,
            boolean create,
            RelationshipsCommand command,
            DenseRelationshipUpdater denseUpdater)
            throws IOException {
        // Creare or update the relationship
        var data = properties != null ? BlockByteBuffer.wrap(properties) : BlockByteBuffer.EMPTY;
        denseUpdater.insertRelationship(
                denseRelationship.compactRelationshipId,
                nodeId,
                denseRelationship.type,
                denseRelationship.otherNodeId,
                denseRelationship.outgoing,
                version,
                data,
                propertiesOffloaded);
        // Retrieve "external" relationship id
        var relationshipId = denseRelationship.relationshipId(nodeId);
        // Maintain mapped relationship ids
        if (create
                && !denseRelationship.movedFromSparse
                && denseRelationship.outgoing
                && RelationshipId.isMapped(relationshipId)) {
            idMapRecord.init(relationshipId, true, nodeId, denseRelationship.otherNodeId, denseRelationship.type);
            stores.relationshipIdMapStore.write(relationshipIdMapCursor(), idMapRecord, idUpdates, cursorContext);
        }
        var indexData = denseRelationship.getIndexData();
        if (indexUpdates != null && indexData != null) {
            updateDenseRelationshipIndexes(denseRelationship, command, indexData, relationshipId, data);
        }
    }

    private void updateDenseRelationshipIndexes(
            RelationshipsCommand.DenseRelationship denseRelationship,
            RelationshipsCommand command,
            RelationshipsCommand.DenseRelationship.IndexData indexData,
            long relationshipId,
            BlockByteBuffer data) {
        var propertyFilter = MutableRelationships.getPropertyFilterForIndexes(
                stores.schemaCache, denseRelationship.type, memoryTracker);
        var indexes = stores.schemaCache.indexesForRelationshipType(denseRelationship.type);
        var properties = denseRelationship.propertiesOffloaded
                ? hugeProperties(command, indexData.unchangedKeys(), relationshipId)
                : iterateProperties(data);
        if (indexData.isAdding()) {
            addRelationshipToIndexes(relationshipId, propertyFilter, indexes, properties);
        } else {
            updateRelationshipToIndexes(
                    relationshipId,
                    propertyFilter,
                    indexes,
                    properties,
                    iterateProperties(
                            indexData.beforeValues() != null ? BlockByteBuffer.wrap(indexData.beforeValues()) : null),
                    indexData.unchangedKeys());
        }
    }

    private static int[] toIntArray(HeapTrackingIntArrayList ints) {
        if (ints == null) {
            return EMPTY_INT_ARRAY;
        }
        return ints.toArray();
    }

    private void extractRelationshipTypeLookupIndexUpdates(RelationshipsCommand command) {
        var created = command.createdSparseOutgoingTypes;
        var deleted = command.deletedSparseOutgoingTypes;
        if ((created != null && !created.isEmpty()) || (deleted != null && !deleted.isEmpty())) {
            indexUpdates.indexUpdate(
                    tokenChange(command.nodeId, relationshipTypeLookupIndex, toIntArray(deleted), toIntArray(created)));
        }
    }

    private void extractSparseRelationshipIndexUpdates(RelationshipsCommand command) {
        var indexData = command.sparseIndexData;
        if (indexData == null) {
            return;
        }

        var changeSize = indexData.changes.size();
        if (changeSize > 0) {
            var x1Record =
                    command.x1 != null ? X1Record.fromData(command.nodeId, version, command.x1, command.xd) : null;
            relsReader.initialize(x1Record, command.xd);
            var sparseBuffer = relsReader.getSparseTypesBufferFromLoaded();
            var reader = new SparseRelationshipsFormat.Reader();
            reader.initialize(sparseBuffer, command.nodeId, sparseBuffer.remaining());
            int index = 0;
            var changeIndex = 0;
            var change = indexData.changes.get(changeIndex);
            while (reader.nextGroup() && changeIndex < changeSize) {
                IntSet propertyFilter = null;
                while (reader.nextRelationship() && changeIndex < changeSize) {
                    if (change.index() == index) {
                        // Found the relationship that needs to be handled
                        if (propertyFilter == null) {
                            propertyFilter = MutableRelationships.getPropertyFilterForIndexes(
                                    stores.schemaCache, reader.currentType(), memoryTracker);
                        }
                        var indexes = stores.schemaCache.indexesForRelationshipType(reader.currentType());
                        var properties = reader.currentPropertiesOffloaded()
                                ? hugeProperties(command, change.unchangedKeys(), reader.relationshipId)
                                : iterateProperties(reader.currentPropertiesBuffer());
                        if (change.isAdding()) {
                            addRelationshipToIndexes(reader.relationshipId, propertyFilter, indexes, properties);
                        } else {
                            updateRelationshipToIndexes(
                                    reader.relationshipId,
                                    propertyFilter,
                                    indexes,
                                    properties,
                                    iterateProperties(
                                            change.values() != null ? BlockByteBuffer.wrap(change.values()) : null),
                                    change.unchangedKeys());
                        }
                        changeIndex++;
                        change = changeIndex < changeSize ? indexData.changes.get(changeIndex) : null;
                    }
                    index++;
                }
            }

            // Do an assertion here instead of a real check. The reason is that there could be databases out there
            // that has this problem in their transaction logs and where applying it (e.g. recovery) would cause
            // kernel panic. Later on this should be converted to a real runtime check.
            assert changeIndex == changeSize
                    : "Not all relationship index updates could be applied for relationships for node "
                            + command.nodeId;
        }

        if (!indexData.deletes.isEmpty()) {
            for (var delete : indexData.deletes) {
                var indexes = stores.schemaCache.indexesForRelationshipType(delete.type());
                var relationshipId = RelationshipId.fromCompact(
                        delete.compactRelationshipId(), command.nodeId, delete.otherNodeId(), delete.type(), true);
                deleteRelationshipFromIndexes(relationshipId, indexes, BlockByteBuffer.wrap(delete.values()));
            }
        }
    }

    private MutableIntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> relationshipProperties(
            long relationshipId, IntSet propertyFilter, MutableProperties.PropertiesIterator propertiesIterator) {
        MutableIntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> properties =
                HeapTrackingCollections.newIntObjectHashMap(memoryTracker);
        while (propertiesIterator.next()) {
            var key = propertiesIterator.key();
            if (propertyFilter == null || propertyFilter.contains(key)) {
                // We need to retrieve this buffer eagerly.
                // We cannot do it after having called next on the iterator again.
                BlockByteBuffer valueBuffer = propertiesIterator.valueBuffer();
                properties.put(
                        key,
                        new LazyValueIndexEntryUpdate.ValueSupplier(() -> ensureEagerlyRead(
                                PropertyValueFormat.read(
                                        relationshipId,
                                        EntityType.RELATIONSHIP,
                                        valueBuffer,
                                        stores.bigPropertyValueStore,
                                        stores.vectorStores,
                                        readCursors,
                                        reusedBigValueBuffer),
                                memoryTracker)));
            }
        }
        return properties;
    }

    private void addRelationshipToIndexes(
            long relationshipId,
            IntSet propertyFilter,
            Iterator<IndexDescriptor> indexes,
            MutableProperties.PropertiesIterator propertiesIterator) {
        // Collect all added property values
        IntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> properties =
                relationshipProperties(relationshipId, propertyFilter, propertiesIterator);
        // Go through all indexes and generate add entry
        while (indexes.hasNext()) {
            IndexDescriptor index = indexes.next();
            int[] propertyKeys = index.schema().getPropertyIds();
            var values = new LazyValueIndexEntryUpdate.ValueSupplier[propertyKeys.length];
            int nbrValues = 0;
            for (int i = 0; i < propertyKeys.length; i++) {
                LazyValueIndexEntryUpdate.ValueSupplier valueSupplier = properties.get(propertyKeys[i]);
                if (valueSupplier != null) {
                    values[i] = valueSupplier;
                    nbrValues++;
                } else {
                    values[i] = NULL_SUPPLIER;
                }
            }
            if (nbrValues == propertyKeys.length
                    || (index.schema().schemaPatternMatchingType() == PARTIAL_ANY_TOKEN && nbrValues > 0)) {
                indexUpdates.indexUpdate(LazyValueIndexEntryUpdate.add(relationshipId, index, values));
            }
        }
    }

    private void deleteRelationshipFromIndexes(long relId, Iterator<IndexDescriptor> indexes, BlockByteBuffer buffer) {
        // Collect all property values
        IntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> properties =
                relationshipProperties(relId, null, iterateProperties(buffer));
        // Go through all indexes and generate delete entry
        while (indexes.hasNext()) {
            IndexDescriptor index = indexes.next();
            int[] propertyKeys = index.schema().getPropertyIds();
            var values = new LazyValueIndexEntryUpdate.ValueSupplier[propertyKeys.length];
            int nbrValues = 0;
            for (int i = 0; i < propertyKeys.length; i++) {
                LazyValueIndexEntryUpdate.ValueSupplier valueSupplier = properties.get(propertyKeys[i]);
                if (valueSupplier != null) {
                    values[i] = valueSupplier;
                    nbrValues++;
                } else {
                    values[i] = NULL_SUPPLIER;
                }
            }
            if (nbrValues == propertyKeys.length
                    || (index.schema().schemaPatternMatchingType() == PARTIAL_ANY_TOKEN && nbrValues > 0)) {
                indexUpdates.indexUpdate(LazyValueIndexEntryUpdate.remove(relId, index, values));
            }
        }
    }

    private void updateRelationshipToIndexes(
            long relId,
            IntSet propertyFilter,
            Iterator<IndexDescriptor> indexes,
            MutableProperties.PropertiesIterator afterPropertiesIterator,
            MutableProperties.PropertiesIterator beforePropertiesIterator,
            int[] unchangedKeys) {
        IntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> beforeProperties =
                relationshipProperties(relId, propertyFilter, beforePropertiesIterator);
        IntObjectMap<LazyValueIndexEntryUpdate.ValueSupplier> afterProperties =
                relationshipProperties(relId, propertyFilter, afterPropertiesIterator);
        // Go through all indexes and generate add entry
        IntSet unchangedKeysSet = null;
        while (indexes.hasNext()) {
            if (unchangedKeysSet == null) {
                unchangedKeysSet =
                        unchangedKeys != null ? IntSets.immutable.of(unchangedKeys) : IntSets.immutable.empty();
            }
            IndexDescriptor index = indexes.next();
            int[] propertyKeys = index.schema().getPropertyIds();
            var beforeValues = new LazyValueIndexEntryUpdate.ValueSupplier[propertyKeys.length];
            var afterValues = new LazyValueIndexEntryUpdate.ValueSupplier[propertyKeys.length];
            int nbrBeforeValue = 0;
            int nbrAfterValue = 0;
            int nbrChanged = 0;
            for (int i = 0; i < propertyKeys.length; i++) {
                final var key = propertyKeys[i];
                final var isUnchanged = unchangedKeysSet.contains(key);
                LazyValueIndexEntryUpdate.ValueSupplier afterValueSupplier = afterProperties.get(key);
                LazyValueIndexEntryUpdate.ValueSupplier beforeValueSupplier = beforeProperties.getIfAbsent(key, () -> {
                    // If this key is unchanged we should pick it up from the after values otherwise it should be null
                    return isUnchanged ? afterValueSupplier : null;
                });
                beforeValues[i] = beforeValueSupplier != null ? beforeValueSupplier : NULL_SUPPLIER;
                afterValues[i] = afterValueSupplier != null ? afterValueSupplier : NULL_SUPPLIER;
                boolean hasBefore = beforeValueSupplier != null;
                if (hasBefore) {
                    nbrBeforeValue++;
                }
                boolean hasAfter = afterValueSupplier != null;
                if (hasAfter) {
                    nbrAfterValue++;
                }
                if ((hasBefore || hasAfter) && !isUnchanged) {
                    nbrChanged++;
                }
            }
            if (nbrChanged == 0) {
                continue;
            }
            boolean relevantBefore = nbrBeforeValue == propertyKeys.length
                    || (index.schema().schemaPatternMatchingType() == PARTIAL_ANY_TOKEN && nbrBeforeValue > 0);
            boolean relevantAfter = nbrAfterValue == propertyKeys.length
                    || (index.schema().schemaPatternMatchingType() == PARTIAL_ANY_TOKEN && nbrAfterValue > 0);
            if (relevantBefore && !relevantAfter) {
                indexUpdates.indexUpdate(LazyValueIndexEntryUpdate.remove(relId, index, beforeValues));
            } else if (!relevantBefore && relevantAfter) {
                indexUpdates.indexUpdate(LazyValueIndexEntryUpdate.add(relId, index, afterValues));
            } else if (relevantBefore && relevantAfter) {
                indexUpdates.indexUpdate(LazyValueIndexEntryUpdate.change(relId, index, beforeValues, afterValues));
            }
        }
    }

    private void checkExtractIndexUpdates(NodeCommand command) {
        if (command.indexData == null || indexUpdates == null) {
            return;
        }
        var x1Record = command.x1 != null ? X1Record.fromData(command.nodeId, version, command.x1, command.xd) : null;
        var x1XdReader = new NodeFormat.Reader(x1Record, command.xd);
        LazyEntityUpdates.Builder builder = LazyEntityUpdates.forEntity(command.nodeId, false);

        configureBuilderWithLabels(command, x1XdReader, builder);

        MutableProperties.PropertiesIterator propertiesBefore;
        if (command.hadHugeProperties) {
            propertiesBefore = command.hugeEntityProperties != null
                    ? new HugeEntityPropertiesIterator(command.hugeEntityProperties, HugeEntityProperty::beforeValue)
                    : NO_PROPERTIES;
        } else {
            var beforeValuesBuffer = command.indexData.valuesBefore != null
                    ? BlockByteBuffer.wrap(command.indexData.valuesBefore)
                    : null;
            propertiesBefore = iterateProperties(beforeValuesBuffer);
        }
        var propertiesAfter =
                !command.hasHugeProperties ? iterateProperties(x1XdReader.propertiesBuffer()) : hugeProperties(command);
        var changedPropertyKeyIds = command.propertiesChanged()
                ? detectPropertyKeyChanges(command, propertiesBefore, propertiesAfter)
                : EMPTY_INT_ARRAY;

        LazyEntityUpdates entityUpdates = builder.build();
        Set<IndexDescriptor> relatedIndexes = stores.schemaCache.getValueIndexesRelatedTo(
                entityUpdates.entityTokensChanged(),
                entityUpdates.entityTokensUnchanged(),
                changedPropertyKeyIds,
                entityUpdates.isPropertyListComplete(),
                EntityType.NODE);
        if (!relatedIndexes.isEmpty()) {
            configureBuilderWithProperties(
                    command,
                    command.indexData,
                    propertyKeyIds(relatedIndexes, memoryTracker),
                    builder,
                    propertiesBefore,
                    propertiesAfter);
            builder.build().consumeValueUpdatesForIndexKeys(indexUpdates::indexUpdate, relatedIndexes);
        }

        // Generate token index updates (the new label scan store, basically)
        entityUpdates.tokenUpdateForIndexKey(getNodeTypeLookupIndex()).ifPresent(indexUpdates::indexUpdate);
    }

    private IndexDescriptor getNodeTypeLookupIndex() {
        if (nodeTypeLookupIndex != null) {
            return nodeTypeLookupIndex;
        }
        nodeTypeLookupIndex =
                stores.schemaCache.indexForSchemaAndType(ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR, IndexType.LOOKUP);
        return nodeTypeLookupIndex;
    }

    private static int[] propertyKeyIds(Set<IndexDescriptor> relatedIndexes, MemoryTracker memoryTracker) {
        var propertyKeyIds = HeapTrackingCollections.newIntSet(memoryTracker);
        relatedIndexes.forEach(index -> propertyKeyIds.addAll(index.schema().getPropertyIds()));
        return propertyKeyIds.toSortedArray();
    }

    private int[] detectPropertyKeyChanges(
            NodeCommand command,
            MutableProperties.PropertiesIterator before,
            MutableProperties.PropertiesIterator after) {
        // TODO this one often produces a too large set of keys if properties were changed in this tx.
        //  It will compare the "relevant before-values" to all after-values.
        var changedPropertyKeyIds = HeapTrackingIntArrayList.newIntArrayList(memoryTracker);
        extractPropertyChanges(before, after, command.indexData.unchangedProperties, new PropertyChanges() {
            @Override
            boolean added(int key) {
                changedPropertyKeyIds.add(key);
                return true;
            }

            @Override
            boolean removed(int key) {
                changedPropertyKeyIds.add(key);
                return true;
            }

            @Override
            boolean changed(int key) {
                changedPropertyKeyIds.add(key);
                return true;
            }

            @Override
            boolean unchanged(int key) {
                return true;
            }
        });
        return changedPropertyKeyIds.toArray();
    }

    private void configureBuilderWithLabels(
            NodeCommand command, NodeFormat.Reader x1XdReader, LazyEntityUpdates.Builder builder) {
        // Configure builder with how the labels looked like before.
        int[] labelsBefore;
        if (command.hadHugeLabels) {
            // We've already applied the huge label changes before getting here so read them from the store
            // and reverse the changes in this command to get to the before state.
            var labels = HeapTrackingCollections.newIntSet(memoryTracker);
            labels.addAll(stores.hugeEntityStore.readNodeLabels(command.nodeId, cursorContext));
            if (command.addedHugeLabels != null) {
                for (int label : command.addedHugeLabels) {
                    labels.remove(label);
                }
            }
            if (command.removedHugeLabels != null) {
                for (int label : command.removedHugeLabels) {
                    labels.add(label);
                }
            }
            labelsBefore = labels.toSortedArray();
        } else {
            var indexData = command.indexData;
            var labelsBeforeBuffer =
                    indexData.labelsBefore != null ? BlockByteBuffer.wrap(indexData.labelsBefore) : null;
            if (labelsBeforeBuffer == null && !command.labelsChanged()) {
                labelsBeforeBuffer = x1XdReader.labelsBuffer();
            }
            labelsBefore = readLabels(labelsBeforeBuffer);
        }

        // Configure builder with updated labels or same as before
        int[] labelsAfter;
        if (command.hasHugeLabels) {
            if (command.addedHugeLabels != null || command.removedHugeLabels != null) {
                var labelsAfterSet = HeapTrackingCollections.newIntSet(memoryTracker, IntSets.mutable.of(labelsBefore));
                if (command.addedHugeLabels != null) {
                    for (int label : command.addedHugeLabels) {
                        labelsAfterSet.add(label);
                    }
                }
                if (command.removedHugeLabels != null) {
                    for (int label : command.removedHugeLabels) {
                        labelsAfterSet.remove(label);
                    }
                }
                labelsAfter = labelsAfterSet.toSortedArray();
            } else {
                labelsAfter = labelsBefore;
            }
        } else {
            labelsAfter = command.labelsChanged() ? readLabels(x1XdReader.labelsBuffer()) : labelsBefore;
        }

        builder.withTokensBefore(labelsBefore);
        builder.withTokensAfter(labelsAfter);
    }

    private int[] readLabels(BlockByteBuffer buffer) {
        return buffer != null ? labelsReader.labels(buffer) : EMPTY_INT_ARRAY;
    }

    private void configureBuilderWithProperties(
            NodeCommand node,
            NodeCommand.IndexData indexData,
            int[] relevantKeys,
            LazyEntityUpdates.Builder builder,
            MutableProperties.PropertiesIterator propertiesBefore,
            MutableProperties.PropertiesIterator propertiesAfter) {
        var bigValueReader = node.localBigValueReader(stores.bigPropertyValueStore);
        var vectorValueReaders = node.localVectorValueReaders(stores.vectorStores);
        propertiesBefore.reset();
        propertiesAfter.reset();
        if (!node.propertiesChanged()) {
            // Properties hasn't changed, so we either have the values in the before buffer
            // or more probably in the after buffer.
            while (propertiesBefore.next()) {
                builder.existing(
                        propertiesBefore.key(),
                        readNodePropertyValue(
                                node.nodeId, propertiesBefore.valueBuffer(), bigValueReader, vectorValueReaders));
            }

            // We also need to include the unchanged values that can be read from the after-properties
            if (node.indexData != null && node.indexData.unchangedProperties != null) {
                var unchangedIndex = 0;
                while (propertiesAfter.next() && unchangedIndex < node.indexData.unchangedProperties.length) {
                    var key = propertiesAfter.key();
                    while (node.indexData.unchangedProperties[unchangedIndex] < key) {
                        unchangedIndex++;
                    }
                    if (node.indexData.unchangedProperties[unchangedIndex] == key) {
                        builder.existing(
                                propertiesAfter.key(),
                                readNodePropertyValue(
                                        node.nodeId,
                                        propertiesAfter.valueBuffer(),
                                        bigValueReader,
                                        vectorValueReaders));
                        unchangedIndex++;
                    }
                }
            }
            return;
        }

        extractPropertyChanges(propertiesBefore, propertiesAfter, indexData.unchangedProperties, new PropertyChanges() {
            private int relevantKeysIndex;

            @Override
            boolean added(int key) {
                if (keyIsRelevant(key)) {
                    var value = readNodePropertyValue(
                            node.nodeId, propertiesAfter.valueBuffer(), bigValueReader, vectorValueReaders);
                    builder.added(key, value);
                }
                return hasMoreRelevantKeys();
            }

            @Override
            boolean removed(int key) {
                if (keyIsRelevant(key)) {
                    builder.removed(
                            key,
                            readNodePropertyValue(
                                    node.nodeId, propertiesBefore.valueBuffer(), bigValueReader, vectorValueReaders));
                }
                return hasMoreRelevantKeys();
            }

            @Override
            boolean changed(int key) {
                if (keyIsRelevant(key)) {
                    LazyValueIndexEntryUpdate.ValueSupplier beforeValue = readNodePropertyValue(
                            node.nodeId, propertiesBefore.valueBuffer(), bigValueReader, vectorValueReaders);
                    LazyValueIndexEntryUpdate.ValueSupplier afterValue = readNodePropertyValue(
                            node.nodeId, propertiesAfter.valueBuffer(), bigValueReader, vectorValueReaders);
                    builder.changed(key, beforeValue, afterValue);
                }
                return hasMoreRelevantKeys();
            }

            @Override
            boolean unchanged(int key) {
                if (keyIsRelevant(key)) {
                    builder.existing(
                            key,
                            readNodePropertyValue(
                                    node.nodeId, propertiesAfter.valueBuffer(), bigValueReader, vectorValueReaders));
                }
                return hasMoreRelevantKeys();
            }

            private boolean keyIsRelevant(int key) {
                int candidate = -1;
                while (relevantKeysIndex < relevantKeys.length && relevantKeys[relevantKeysIndex] <= key) {
                    candidate = relevantKeys[relevantKeysIndex++];
                }
                return candidate == key;
            }

            private boolean hasMoreRelevantKeys() {
                return relevantKeysIndex < relevantKeys.length;
            }
        });
    }

    private MutableProperties.PropertiesIterator hugeProperties(NodeCommand node) {
        return new HugeEntityPropertiesIterator(
                hugeProperties(
                        node.indexData.unchangedProperties, node.nodeId, EntityType.NODE, node.hugeEntityProperties),
                HugeEntityProperty::afterValue);
    }

    private MutableProperties.PropertiesIterator hugeProperties(
            RelationshipsCommand relationships, int[] unchangedKeys, long relationshipId) {
        var txProperties = relationships.hugeEntityProperties != null
                ? relationships.hugeEntityProperties.stream()
                        .filter(r -> r.entityId() == relationshipId)
                        .toList()
                : null;
        return new HugeEntityPropertiesIterator(
                hugeProperties(unchangedKeys, relationshipId, EntityType.RELATIONSHIP, txProperties),
                HugeEntityProperty::afterValue);
    }

    private List<HugeEntityProperty> hugeProperties(
            int[] unchangedKeys, long entityId, EntityType entityType, List<HugeEntityProperty> txProperties) {
        if (txProperties == null || txProperties.isEmpty()) {
            txProperties = new FastList<>();
            var allProperties = stores.hugeEntityStore.readProperties(
                    entityId,
                    entityType,
                    PropertySelection.ALL_PROPERTY_KEYS,
                    readCursors,
                    cursorContext,
                    true,
                    reusedBigValueBuffer);
            for (int i = 0; i < allProperties.keys().length; i++) {
                txProperties.add(new HugeEntityProperty(
                        entityId, allProperties.keys()[i], null, allProperties.rawValues()[i].array()));
            }
        }

        if (unchangedKeys != null && unchangedKeys.length > 0) {
            var mixed = new FastList<HugeEntityProperty>();
            var removedKeys = HeapTrackingCollections.newIntSet(memoryTracker);
            txProperties.forEach(p -> {
                if (p.afterValue() == null) {
                    removedKeys.add(p.key());
                }
            });
            var unchangedProperties = stores.hugeEntityStore.readProperties(
                    entityId,
                    entityType,
                    PropertySelection.onlyKeysSelection(unchangedKeys),
                    readCursors,
                    cursorContext,
                    true,
                    reusedBigValueBuffer);
            for (var i = 0; i < unchangedProperties.keys().length; i++) {
                var key = unchangedProperties.keys()[i];
                if (!removedKeys.contains(key)) {
                    mixed.add(new HugeEntityProperty(entityId, key, null, unchangedProperties.rawValues()[i].array()));
                }
            }
            for (var txProperty : txProperties) {
                if (txProperty.afterValue() != null) {
                    mixed.add(txProperty);
                }
            }
            mixed.sortThis();
            removedKeys.close();
            return mixed;
        }
        return txProperties;
    }

    private LazyValueIndexEntryUpdate.ValueSupplier readNodePropertyValue(
            long ownerId,
            BlockByteBuffer valueBuffer,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders) {
        return new LazyValueIndexEntryUpdate.ValueSupplier(() -> ensureEagerlyRead(
                PropertyValueFormat.read(
                        ownerId,
                        EntityType.NODE,
                        valueBuffer,
                        bigValueReader,
                        vectorValueReaders,
                        readCursors,
                        reusedBigValueBuffer),
                memoryTracker));
    }

    private void applyDenseDegrees(long nodeId, int type, int outgoingDelta, int incomingDelta, int loopDelta)
            throws IOException {
        if (indexUpdateListenerFactory == null || relationshipTypeLookupIndex == null) {
            relationshipDegreesApplier.incrementAll(nodeId, type, outgoingDelta, incomingDelta, loopDelta);
            return;
        }
        // in the presence of token index each crossing of zero must be tested separately to keep index correct
        if (outgoingDelta != 0) {
            applyDenseDegree(nodeId, type, RelationshipDirection.OUTGOING, outgoingDelta);
        }
        if (incomingDelta != 0) {
            applyDenseDegree(nodeId, type, RelationshipDirection.INCOMING, incomingDelta);
        }
        if (loopDelta != 0) {
            applyDenseDegree(nodeId, type, RelationshipDirection.LOOP, loopDelta);
        }
    }

    private void applyDenseDegree(long nodeId, int type, RelationshipDirection direction, int delta)
            throws IOException {
        boolean isOrWasZero = relationshipDegreesApplier.increment(nodeId, type, direction, delta);
        if (isOrWasZero && direction.matches(Direction.OUTGOING)) {
            zeroDegreesNodeLatches.withLatch(nodeId, type, () -> {
                try (var batch = indexUpdateListenerFactory.apply(cursorContext)) {
                    var outDegreeAfterLocked = new SingleDegree();
                    stores.relationshipDegreesStore.degrees(
                            nodeId,
                            outDegreeAfterLocked,
                            RelationshipSelection.selection(type, Direction.OUTGOING),
                            cursorContext);
                    if (delta < 0 && outDegreeAfterLocked.getTotal() == 0) {
                        batch.indexUpdate(
                                tokenChange(nodeId, relationshipTypeLookupIndex, new int[] {type}, EMPTY_INT_ARRAY));
                    } else if (delta > 0 && outDegreeAfterLocked.getTotal() > 0) {
                        batch.indexUpdate(
                                tokenChange(nodeId, relationshipTypeLookupIndex, EMPTY_INT_ARRAY, new int[] {type}));
                    }
                }
            });
        }
    }

    @Override
    public void handle(BlockCommand.LabelToken token) throws IOException {
        handleToken(stores.labelTokenStore, tokenHolders.labelTokens(), token);
    }

    @Override
    public void handle(BlockCommand.RelationshipTypeToken token) throws IOException {
        handleToken(stores.relationshipTypeTokenStore, tokenHolders.relationshipTypeTokens(), token);
    }

    @Override
    public void handle(BlockCommand.PropertyKeyToken token) throws IOException {
        handleToken(stores.propertyKeyTokenStore, tokenHolders.propertyKeyTokens(), token);
    }

    private void handleToken(GBPTreeTokenStore store, TokenHolder tokenHolder, BlockCommand.Token token)
            throws IOException {
        if (mode.isReverseStep()) {
            store.removeToken(token.token, cursorContext);
        } else {
            store.writeToken(token.token, cursorContext);
            tokenHolder.addToken(token.token, mode != TransactionApplicationMode.RECOVERY);
        }
    }

    @Override
    public void handle(BlockCommand.Schema schema) throws IOException {
        // (copied from RecordStorageEngine):
        // closing the counts store here resolves an otherwise deadlocking scenario between check pointer,
        // this applier and an index population thread wanting to apply index sampling to the counts store.
        closeCountsStoreApplier();

        // TODO what do we do with indexUpdateListener on RECOVERY & REVERSE_RECOVERY?
        boolean create = !mode.isReverseStep() && schema.mode == Mode.CREATE
                || mode.isReverseStep() && schema.mode == Mode.DELETE;
        SchemaRule rule = schema.descriptor;
        if (rule instanceof IndexDescriptor) {
            // We also must flush all pending index updates so that the index population will see
            // all these updates during population/activation.
            flushPendingIndexUpdates();
        }

        if (create || schema.mode == Mode.UPDATE) {
            stores.schemaStore.writeRule(rule, schema.serialization.kernelVersion(), cursorContext);
            if (rule instanceof IndexDescriptor descriptor) {
                if (create) {
                    createdIndexes = createdIndexes != null
                            ? createdIndexes
                            : HeapTrackingCollections.newArrayList(memoryTracker);
                    createdIndexes.add(descriptor);
                } else {
                    // an update to an IndexDescriptor currently always means that it's an index
                    // backing a uniqueness constraint, and it's about the activation of the constraint
                    if (denseStoreUpdater != null) {
                        denseStoreUpdater.close();
                        denseStoreUpdater = null;
                    }
                    try {
                        indexUpdateListener.activateIndex(descriptor);
                    } catch (KernelException | InternalKernelRuntimeException e) {
                        throw new IllegalStateException(e);
                    }
                }
            }
            stores.schemaCache.addSchemaRule(rule);
            if (rule instanceof ConstraintDescriptor) {
                schemaState.clear();
            }
        } else {
            if (stores.schemaStore.deleteRule(rule.getId(), cursorContext)) {
                if (rule instanceof IndexDescriptor descriptor) {
                    indexUpdateListener.dropIndex(descriptor);
                    if (createdIndexes != null) {
                        createdIndexes.remove(descriptor);
                    }
                }
                stores.schemaCache.removeSchemaRule(rule);
                schemaState.clear();
                resetCachedIndexDescriptors();
            }
        }
    }

    private void flushPendingIndexUpdates() throws IOException {
        if (indexUpdates != null) {
            indexUpdates.close();
            indexUpdates = newIndexUpdatesBatch(mode);
        }
    }

    @Override
    public void handle(BlockCommand.NodeCount count) {
        countsApplier.incrementNodeCount(count.labelId, count.count);
    }

    @Override
    public void handle(BlockCommand.RelationshipCount count) {
        countsApplier.incrementRelationshipCount(count.startLabelId, count.typeId, count.endLabelId, count.count);
    }

    @Override
    public void handle(BlockCommand.UpgradeCommand upgrade) throws IOException {
        log.info("Applying upgrade command: " + upgrade + " previous KernelVersion " + metadataCache.kernelVersion()
                + " previous LogFormat " + metadataCache.getCurrentLogFormat());
        metadataCache.setKernelVersion(upgrade.to);
        metadataCache.setCurrentLogFormat(upgrade.logFormatTo);
        final var needsToCreateVectorStores = upgrade.from.isLessThan(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED)
                && upgrade.to.isAtLeast(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        if (needsToCreateVectorStores) {
            final boolean enabled = stores.vectorStores.enabled();
            switch (mode) {
                case TransactionApplicationMode ignored
                when mode.isReverseStep() && enabled ->
                    stores.resetVectorStores(VectorStoreHolderFactory.Method.DISABLE);
                case RECOVERY -> {
                    if (!enabled) {
                        stores.resetVectorStores(VectorStoreHolderFactory.Method.ENABLE_VIA_UPGRADE);
                    }
                }
                default -> {
                    Preconditions.checkState(!enabled, "VectorStores already exist");
                    stores.resetVectorStores(VectorStoreHolderFactory.Method.ENABLE_VIA_UPGRADE);
                }
            }
        }
    }

    @Override
    public void handle(BlockCommand.VectorStoreCreateCommand vectorStoreCreateCommand) throws IOException {
        final VectorStoreHolderMutator holder = stores.vectorStores;
        if (mode.isReverseStep()) {
            holder.removeVectorStore(vectorStoreCreateCommand.coordinate, vectorStoreCreateCommand.dimensions, mode);
        } else {
            holder.createAndAddVectorStore(vectorStoreCreateCommand.coordinate, vectorStoreCreateCommand.dimensions);
        }
    }

    @Override
    public void handle(BlockCommand.OntologyCommand ontologyCommand) throws IOException {
        stores.ontology.write(mode.isReverseStep() ? ontologyCommand.before : ontologyCommand.after);
    }

    @Override
    public void handle(BlockCommand.GhostWrite ghostWrite) throws IOException {
        if (mode.isReverseStep()) {
            return;
        }
        PageCursor x1Cursor = x1Cursor();
        assert x1Cursor.isWriteLocked() : "X1 cursor must be write cursor to apply ghost write";
        try {
            if (!x1Cursor.next(ghostWrite.pageId)) {
                throw new IOException("X1 page " + ghostWrite.pageId + " does not exist");
            }
        } finally {
            x1Cursor.unpin();
        }
    }

    /*
       Caching write cursors during the duration of the transaction to reduce the amount of garbage.
       We unpin the cursor after each use to release write locks.
       Any exception during will cause the cursors to being unpinned, but the transaction will close shortly after and close any open cursor.
    */
    private PageCursor x1Cursor() {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(X1_CURSOR);
    }

    private PageCursor xDNodeCursor() {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(XD_NODE_CURSOR);
    }

    private PageCursor xDRelsCursor() {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(XD_RELATIONSHIPS_CURSOR);
    }

    private PageCursor bigPropertyCursor() {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(BIG_PROPERTY_CURSOR);
    }

    private PageCursor relationshipIdMapCursor() {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(RELATIONSHIP_ID_CURSOR);
    }

    private PageCursor vectorStoreCursor(VectorCursorType cursorType) {
        // "readCursor" actually creates a write cursor, since we constructed the cached cursors with write cursor mode
        return cachedWriteCursors.readCursor(cursorType);
    }

    @Override
    public void close() throws Exception {
        if (multiVersion && mode == TransactionApplicationMode.MVCC_ROLLBACK) {
            stores.idGeneratorSupplier.notifyTransactionRollback(
                    cursorContext.getVersionContext().committingTransactionId());
        }
        AutoCloseable indexesCloser = () -> {
            flushIndexCreations();
            if (indexUpdates != null) {
                indexUpdates.applyAsync();
            }
            idUpdates.close();
            if (indexUpdates != null) {
                indexUpdates.close();
            }
        };
        AutoCloseable countsStoreApplierCloser = this::closeCountsStoreApplier;

        var cachedWriteCursors = this.cachedWriteCursors;
        var denseStoreUpdater = this.denseStoreUpdater;

        try (cachedWriteCursors;
                denseStoreUpdater;
                countsStoreApplierCloser;
                indexesCloser) {}
    }

    private void flushIndexCreations() {
        if (createdIndexes != null) {
            if (mode.needsHighIdTracking()) {
                stores.x1Store.idGenerator().setHighId(trackedHighestWrittenNodeId + 1);
            }
            indexUpdateListener.createIndexes(subject, cursorContext, createdIndexes.toArray(new IndexDescriptor[0]));
            createdIndexes = null;
            resetCachedIndexDescriptors();
        }
    }

    private void resetCachedIndexDescriptors() {
        nodeTypeLookupIndex = null;
        fetchRelationshipTypeLookupIndex();
    }

    private void fetchRelationshipTypeLookupIndex() {
        relationshipTypeLookupIndex =
                stores.schemaCache.indexForSchemaAndType(ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR, IndexType.LOOKUP);
    }

    /*
         In the recovery case we may encounter transactions which the degrees store has already had applied
         Since we rely on this store to tell us when to update the relationship type lookup index,
         for dense relationship changes, we still need to give correct results from the "increment"
         method call, i.e. err on the safe side and always update the lookup index for outgoing changes.
    */
    private static class RecoveryDegreeUpdater implements BlockDegreeUpdater {
        @Override
        public void close() {}

        @Override
        public boolean increment(long nodeId, int relationshipType, RelationshipDirection direction, long delta) {
            return direction.matches(Direction.OUTGOING);
        }
    }
}
