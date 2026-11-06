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

import static org.neo4j.io.pagecache.prefetch.PrefetchSource.CATCHUP;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.prefetch.PagePrefetcher;
import org.neo4j.io.pagecache.prefetch.PagesSupplier;
import org.neo4j.storageengine.api.StorageCommand;

public class BlockPrefetchingTransactionApplier extends BlockCommand.Dispatcher.Adapter implements BlockApplier {
    private final PagePrefetcher pagePrefetcher;
    private final Stores stores;

    private MutableLongSet x1Pages;
    private MutableLongSet dynamicNodePages;
    private MutableLongSet dynamicRelationshipPages;
    private MutableLongSet bigPropertyValuePages;
    private MutableLongSet relationshipIdMapPages;
    private final Map<StoreFile, MutableLongSet> vectorPages = new HashMap<>();
    private MutableLongSet denseNodes;

    public BlockPrefetchingTransactionApplier(PagePrefetcher pagePrefetcher, Stores stores) {
        this.pagePrefetcher = pagePrefetcher;
        this.stores = stores;
    }

    @Override
    public void close() throws IOException {
        submit(stores.x1Store.storeFile, x1Pages);
        submit(stores.dynamicRelationshipStore.storeFile, dynamicRelationshipPages);
        submit(stores.dynamicNodeStore.storeFile, dynamicNodePages);
        submit(stores.bigPropertyValueStore.storeFile, bigPropertyValuePages);
        submit(stores.relationshipIdMapStore.storeFile, relationshipIdMapPages);
        vectorPages.forEach(this::submit);

        if (denseNodes != null && stores.denseStore.prefetchableRoots()) {
            pagePrefetcher.submit(CATCHUP, stores.denseStore.storeFile(), new PagesSupplier() {
                @Override
                public long[] pageIds(CursorContext context) {
                    MutableLongList pageIds = LongLists.mutable.withInitialCapacity(denseNodes.size());
                    denseNodes.forEach(nodeId ->
                            stores.denseStore.rootPageId(nodeId, context).ifPresent(pageIds::add));
                    return pageIds.toSortedArray();
                }

                @Override
                public boolean canCausePageFault() {
                    return true;
                }
            });
        }
    }

    private void submit(StoreFile storeFile, MutableLongSet pages) {
        if (pages != null) {
            pagePrefetcher.submit(CATCHUP, storeFile, pages.toSortedArray());
        }
    }

    @Override
    public boolean visit(StorageCommand command) throws IOException {
        if (command instanceof BlockCommand blockCommand) {
            return blockCommand.accept(this);
        }
        return false;
    }

    @Override
    public void handle(NodeCommand command) throws IOException {
        if (command.x1 != null || command.mode == Mode.DELETE) {
            x1Pages().add(stores.x1Store.idPage(command.nodeId));
        }
        if (command.xd != null) {
            dynamicNodePages().add(stores.dynamicNodeStore.idPage(command.xd.id));
        }
        if (command.deletedXdId != BlockConstants.NULL) {
            dynamicNodePages().add(stores.dynamicNodeStore.idPage(command.deletedXdId));
        }
        processBigValueRecords(command.createdBigValueRecords);
        processBigValueRecords(command.deletedBigValueRecords);
        processVectorValueRecords(command.createdVectorValueRecords);
        processVectorValueRecords(command.deletedVectorValueRecords);
    }

    @Override
    public void handle(RelationshipsCommand command) throws IOException {
        if (command.x1 != null || command.mode == Mode.DELETE) {
            x1Pages().add(stores.x1Store.idPage(command.nodeId));
        }
        if (command.xd != null) {
            dynamicRelationshipPages().add(stores.dynamicRelationshipStore.idPage(command.xd.id));
        }
        if (command.deletedXdId != BlockConstants.NULL) {
            dynamicRelationshipPages().add(stores.dynamicRelationshipStore.idPage(command.deletedXdId));
        }
        processBigValueRecords(command.createdBigValueRecords);
        processBigValueRecords(command.deletedBigValueRecords);
        processVectorValueRecords(command.createdVectorValueRecords);
        processVectorValueRecords(command.deletedVectorValueRecords);
        applyCreatedSparseIdMappings(command.createdSparseIdMaps);
        applyDeletedSparseIdMappings(command.deletedSparseIdMaps);
        processDenseRelationships(command);
    }

    @Override
    public void handle(BlockCommand.GhostWrite ghostWrite) {
        x1Pages().add(ghostWrite.pageId);
    }

    private void processDenseRelationships(RelationshipsCommand command) {
        boolean hasDenseChanges = command.denseRelationships != null && !command.denseRelationships.isEmpty();
        boolean nodeJustNowTurningDense = command.isDenseEdge() && command.mode != Mode.DELETE;
        boolean deletingDenseNode = command.mode == Mode.DELETE && command.isDenseEdge();
        if ((hasDenseChanges && !nodeJustNowTurningDense) || deletingDenseNode) {
            // All dense relationships in this command will end up in the same data tree.
            // Its root page is the most important page of this data tree and also the only one that
            // is basically at arm's length distance from where we are.
            // Then additionally, if even more internal relevant pages could be prefetched it would be a bonus.
            // Since looking up the data tree root ID may involve reading from the root tree we're
            // deferring this lookup to the prefetcher task that gets submitted.
            denseNodes().add(command.nodeId);
        }
    }

    private void processBigValueRecords(HeapTrackingArrayList<BigPropertyValueRecord> valueRecords) {
        if (valueRecords == null) {
            return;
        }
        var pages = bigPropertyValuePages();
        for (var record : valueRecords) {
            pages.add(stores.bigPropertyValueStore.idPage(record.id()));
        }
    }

    private void processVectorValueRecords(HeapTrackingArrayList<VectorPropertyValueRecord> valueRecords) {
        if (valueRecords == null) {
            return;
        }
        // Do only 1 volatile read
        var theVectorStores = stores.vectorStores;
        for (var record : valueRecords) {
            var idType = record.idType();
            var maybeStore = theVectorStores.maybeGet(idType.coordinate(), idType.dimensions());
            if (maybeStore != null) {
                vectorPages(maybeStore.storeFile()).add(maybeStore.idPage(record.id()));
            }
        }
    }

    private void applyCreatedSparseIdMappings(List<IdMap> createdSparseIdMaps) {
        if (createdSparseIdMaps == null || createdSparseIdMaps.isEmpty()) {
            return;
        }

        var pages = relationshipIdMapPages();
        for (var id : createdSparseIdMaps) {
            pages.add(stores.relationshipIdMapStore.idPage(id.relationshipId()));
        }
    }

    private void applyDeletedSparseIdMappings(HeapTrackingLongArrayList deletedSparseIdMaps) {
        if (deletedSparseIdMaps == null || deletedSparseIdMaps.isEmpty()) {
            return;
        }
        var pages = relationshipIdMapPages();
        var iter = deletedSparseIdMaps.longIterator();
        while (iter.hasNext()) {
            pages.add(stores.relationshipIdMapStore.idPage(iter.next()));
        }
    }

    private MutableLongSet x1Pages() {
        if (x1Pages == null) {
            x1Pages = new LongHashSet();
        }
        return x1Pages;
    }

    private MutableLongSet dynamicNodePages() {
        if (dynamicNodePages == null) {
            dynamicNodePages = new LongHashSet();
        }
        return dynamicNodePages;
    }

    private MutableLongSet dynamicRelationshipPages() {
        if (dynamicRelationshipPages == null) {
            dynamicRelationshipPages = new LongHashSet();
        }
        return dynamicRelationshipPages;
    }

    private MutableLongSet bigPropertyValuePages() {
        if (bigPropertyValuePages == null) {
            bigPropertyValuePages = new LongHashSet();
        }
        return bigPropertyValuePages;
    }

    private MutableLongSet vectorPages(StoreFile storeFile) {
        return vectorPages.computeIfAbsent(storeFile, ignored -> new LongHashSet());
    }

    private MutableLongSet relationshipIdMapPages() {
        if (relationshipIdMapPages == null) {
            relationshipIdMapPages = new LongHashSet();
        }
        return relationshipIdMapPages;
    }

    private MutableLongSet denseNodes() {
        if (denseNodes == null) {
            denseNodes = new LongHashSet();
        }
        return denseNodes;
    }

    @Override
    public void beginTx(long transactionId, long appendIndex, boolean isLast) {
        throw new UnsupportedOperationException("Can not be called on a prefetching applier");
    }

    @Override
    public void forDirectApplication(boolean counts, boolean degrees) {
        throw new UnsupportedOperationException("Can not be called on a prefetching applier");
    }
}
