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
package org.neo4j.internal.blockformat.counts;

import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_ID;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongUnaryOperator;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCursorFactory;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.counts.CountsBuilder;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class BlockCountsBuilder implements CountsBuilder {
    private final Stores stores;
    private final LogMetadataProvider logMetadataProvider;
    private final ProgressMonitorFactory progressMonitor;
    private final InternalLog log;

    public BlockCountsBuilder(
            Stores stores,
            LogMetadataProvider logMetadataProvider,
            ProgressMonitorFactory progressMonitor,
            InternalLogProvider logProvider) {
        this.stores = stores;
        this.logMetadataProvider = logMetadataProvider;
        this.progressMonitor = progressMonitor;
        this.log = logProvider.getLog(getClass());
    }

    public static CountsData createCountsData(
            Stores stores, CursorContext cursorContext, MemoryTracker memoryTracker, ProgressListener progress) {
        BlockCursorFactory cursorFactory =
                new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, CursorAccessPatternTracer.NO_TRACING);
        try (StoreCursors storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
                StorageNodeCursor nodeCursor =
                        cursorFactory.allocateNodeCursor(cursorContext, storeCursors, memoryTracker);
                var relCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(cursorContext, storeCursors, memoryTracker);
                progress) {
            int highLabelId = stores.labelTokenStore.getHighId();
            int highRelationshipTypeId = stores.relationshipTypeTokenStore.getHighId();
            var countsData = new CountsData(highLabelId, highRelationshipTypeId);

            nodeCursor.scan();
            while (nodeCursor.next()) {
                int[] nodeLabels = nodeCursor.labels();
                countsData.addNodeCount(nodeLabels, 1);

                nodeCursor.relationships(relCursor, RelationshipSelection.ALL_RELATIONSHIPS);
                int currentType = ANY_RELATIONSHIP_TYPE;
                long out = 0;
                long in = 0;
                while (relCursor.next()) {
                    var type = relCursor.type();
                    if (type != currentType) {
                        addRelationshipCounts(countsData, nodeLabels, currentType, out, in);
                        currentType = type;
                        out = 0;
                        in = 0;
                    }

                    if (relCursor.currentDirection().matches(Direction.OUTGOING)) {
                        out++;
                    }
                    if (relCursor.currentDirection().matches(Direction.INCOMING)) {
                        in++;
                    }
                }
                addRelationshipCounts(countsData, nodeLabels, currentType, out, in);
                progress.add(1);
            }

            return countsData;
        }
    }

    private static void addRelationshipCounts(CountsData countsData, int[] nodeLabels, int type, long out, long in) {
        if (out > 0) {
            countsData.addRelationshipCount(nodeLabels, type, null, out);
        }
        if (in > 0) {
            countsData.addRelationshipCount(null, type, nodeLabels, in);
        }
    }

    @Override
    public void initialize(CountsUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
        boolean rebuild = logMetadataProvider.getHighestGapFreeClosedTransactionId() > BASE_TX_ID;
        if (rebuild) {
            log.warn("Missing counts store, rebuilding it.");
        }
        final var progressListener = progressMonitor.singlePart("Building counts store", stores.x1Store.getHighId());
        final var countsData = createCountsData(stores, cursorContext, memoryTracker, progressListener);
        countsData.visit(new CountsVisitor() {
            @Override
            public void visitNodeCount(int labelId, long count) {
                updater.incrementNodeCount(labelId, count);
            }

            @Override
            public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                updater.incrementRelationshipCount(startLabelId, typeId, endLabelId, count);
            }
        });
        if (rebuild) {
            log.warn("Counts store rebuild completed.");
        }
    }

    @Override
    public long lastCommittedTxId() {
        return logMetadataProvider.getHighestGapFreeClosedTransactionId();
    }

    public static class RelationshipCountsData {
        private final int highLabelId;
        private final int highRelationshipTypeId;
        private final AtomicLongArray forType;
        private final TwoDimensionalAtomicLongArray forStart;
        private final TwoDimensionalAtomicLongArray forEnd;

        RelationshipCountsData(int highLabelId, int highRelationshipTypeId) {
            this.highLabelId = highLabelId;
            this.highRelationshipTypeId = highRelationshipTypeId;
            this.forType = new AtomicLongArray(highRelationshipTypeId + 1);
            this.forStart = new TwoDimensionalAtomicLongArray(highLabelId + 1, highRelationshipTypeId + 1);
            this.forEnd = new TwoDimensionalAtomicLongArray(highLabelId + 1, highRelationshipTypeId + 1);
        }

        /**
         * Adds count(s) for the label,type,label combination. This method also supports e.g.
         * L,T,ANY and ANY,T,L where only one side will be updated (and the global counts only for L,T,ANY.
         */
        void add(int[] startLabelIds, int typeId, int[] endLabelIds, long count) {
            assert startLabelIds != null || endLabelIds != null;
            assert typeId != ANY_RELATIONSHIP_TYPE;

            // If adding counts for the start side then also include the "global" relationship counts
            if (startLabelIds != null) {
                // ANY,ANY,ANY
                addSpecific(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, count);
                // ANY,T,ANY
                addSpecific(ANY_LABEL, typeId, ANY_LABEL, count);
                for (int startLabelId : startLabelIds) {
                    // L,ANY,ANY
                    addSpecific(startLabelId, ANY_RELATIONSHIP_TYPE, ANY_LABEL, count);
                    // L,T,ANY
                    addSpecific(startLabelId, typeId, ANY_LABEL, count);
                }
            }
            if (endLabelIds != null) {
                for (int endLabelId : endLabelIds) {
                    // ANY,ANY,L
                    addSpecific(ANY_LABEL, ANY_RELATIONSHIP_TYPE, endLabelId, count);
                    // ANY,T,L
                    addSpecific(ANY_LABEL, typeId, endLabelId, count);
                }
            }
        }

        private long getAndUpdateSpecific(int startLabelId, int typeId, int endLabelId, LongUnaryOperator modifier) {
            assert startLabelId == ANY_LABEL || endLabelId == ANY_LABEL; // both cannot be specified
            if (startLabelId == ANY_LABEL && endLabelId == ANY_LABEL) {
                return forType.getAndUpdate(relationshipTypeIndex(typeId), modifier);
            } else if (startLabelId != ANY_LABEL) {
                return forStart.getAndUpdate(labelIndex(startLabelId), relationshipTypeIndex(typeId), modifier);
            } else {
                return forEnd.getAndUpdate(labelIndex(endLabelId), relationshipTypeIndex(typeId), modifier);
            }
        }

        private void addSpecific(int startLabelId, int typeId, int endLabelId, long count) {
            assert startLabelId == ANY_LABEL || endLabelId == ANY_LABEL; // both cannot be specified
            if (startLabelId == ANY_LABEL && endLabelId == ANY_LABEL) {
                forType.addAndGet(relationshipTypeIndex(typeId), count);
            } else if (startLabelId != ANY_LABEL) {
                forStart.addAndGet(labelIndex(startLabelId), relationshipTypeIndex(typeId), count);
            } else {
                forEnd.addAndGet(labelIndex(endLabelId), relationshipTypeIndex(typeId), count);
            }
        }

        void visit(CountsVisitor visitor) {
            // ANY,ANY,ANY and ANY,T,ANY
            for (int i = 0; i < forType.length(); i++) {
                var count = forType.get(i);
                if (count > 0) {
                    visitor.visitRelationshipCount(ANY_LABEL, token(i, highRelationshipTypeId), ANY_LABEL, count);
                }
            }

            // L,ANY,ANY and L,T,ANY
            for (int l = 0; l <= highLabelId; l++) {
                for (int t = 0; t <= highRelationshipTypeId; t++) {
                    var count = forStart.get(l, t);
                    if (count > 0) {
                        visitor.visitRelationshipCount(
                                token(l, highLabelId), token(t, highRelationshipTypeId), ANY_LABEL, count);
                    }
                }
            }

            // ANY,ANY,L and ANY,T,L
            for (int l = 0; l <= highLabelId; l++) {
                for (int t = 0; t <= highRelationshipTypeId; t++) {
                    var count = forEnd.get(l, t);
                    if (count > 0) {
                        visitor.visitRelationshipCount(
                                ANY_LABEL, token(t, highRelationshipTypeId), token(l, highLabelId), count);
                    }
                }
            }
        }

        private int relationshipTypeIndex(int typeId) {
            return index(typeId, highRelationshipTypeId);
        }

        private int labelIndex(int startLabelId) {
            return index(startLabelId, highLabelId);
        }

        private int index(int tokenId, int highTokenId) {
            return tokenId == NO_TOKEN ? highTokenId : tokenId;
        }

        private int token(int index, int highTokenId) {
            return index == highTokenId ? NO_TOKEN : index;
        }

        public long memoryConsumption() {
            return (long) forType.length() * Long.BYTES
                    + (long) forStart.length() * Long.BYTES
                    + (long) forEnd.length() * Long.BYTES;
        }
    }

    public static class CountsData {
        private final AtomicLongArray labelCounts;
        private final RelationshipCountsData relationshipCounts;
        private final int highLabelId;

        public CountsData(int highLabelId, int highRelationshipTypeId) {
            this.highLabelId = highLabelId;
            this.labelCounts = new AtomicLongArray(highLabelId + 1);
            this.relationshipCounts = new RelationshipCountsData(highLabelId, highRelationshipTypeId);
        }

        private int labelId(int label) {
            return label == highLabelId ? ANY_LABEL : label;
        }

        private int labelIndex(int label) {
            return label == ANY_LABEL ? highLabelId : label;
        }

        public void addNodeCount(int[] labelIds, long count) {
            addNodeCount(ANY_LABEL, count);
            for (int labelId : labelIds) {
                addNodeCount(labelId, count);
            }
        }

        private void addNodeCount(int labelId, long count) {
            labelCounts.addAndGet(labelIndex(labelId), count);
        }

        public void addRelationshipCount(int[] startLabelIds, int type, int[] endLabelIds, long count) {
            relationshipCounts.add(startLabelIds, type, endLabelIds, count);
        }

        /**
         * @param labelId the label to clear
         * @return the previously stored count value for the provided label ID
         */
        public long clearLabelCount(int labelId) {
            final var index = labelIndex(labelId);
            long count;
            do {
                count = labelCounts.get(index);
            } while (!labelCounts.compareAndSet(index, count, Long.MIN_VALUE));
            return count;
        }

        /**
         * @param startLabelId the specific start label ID to clear
         * @param typeId the specific relationship ID to clear
         * @param endLabelId the specific end label ID to clear
         * @return the previously stored count value for the provided label and relationship IDs
         */
        public long clearRelationshipCount(int startLabelId, int typeId, int endLabelId) {
            return relationshipCounts.getAndUpdateSpecific(startLabelId, typeId, endLabelId, c -> Long.MIN_VALUE);
        }

        public void visit(CountsVisitor visitor) {
            for (int i = 0; i < labelCounts.length(); i++) {
                var count = labelCounts.get(i);
                if (count > 0) {
                    visitor.visitNodeCount(labelId(i), count);
                }
            }
            relationshipCounts.visit(visitor);
        }

        public void mergeFrom(CountsData other) {
            other.visit(new CountsVisitor() {
                @Override
                public void visitNodeCount(int labelId, long count) {
                    addNodeCount(labelId, count);
                }

                @Override
                public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                    relationshipCounts.addSpecific(startLabelId, typeId, endLabelId, count);
                }
            });
        }

        public long memoryConsumption() {
            return (long) labelCounts.length() * Long.BYTES + relationshipCounts.memoryConsumption();
        }
    }

    private static class TwoDimensionalAtomicLongArray {
        private final int lengthY;
        private final AtomicLongArray array;

        TwoDimensionalAtomicLongArray(int lengthX, int lengthY) {
            this.lengthY = lengthY;
            this.array = new AtomicLongArray(lengthX * lengthY);
        }

        long getAndUpdate(int x, int y, LongUnaryOperator modifier) {
            return array.getAndUpdate(oneDimensionalIndex(x, y), modifier);
        }

        long addAndGet(int x, int y, long delta) {
            return array.addAndGet(oneDimensionalIndex(x, y), delta);
        }

        long get(int x, int y) {
            return array.get(oneDimensionalIndex(x, y));
        }

        int length() {
            return array.length();
        }

        private int oneDimensionalIndex(int x, int y) {
            return x * lengthY + y;
        }
    }
}
