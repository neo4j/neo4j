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
package org.neo4j.internal.blockformat.id;

import static org.neo4j.internal.id.IdGenerator.NO_ID;

import java.util.ArrayDeque;
import java.util.Arrays;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.neo4j.internal.blockformat.BlockIdType;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorSupplier;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.id.range.PageIdRange;
import org.neo4j.io.pagecache.context.CursorContext;

/**
 * Id sequence provider that performs id reservations in batches (range of ids that cover the whole page).
 * Sequence provided by this provider instead of allocating individual ids on each #nextId calls
 * will use underlying range. On close of batch sequence any leftovers will be released back to id generator.
 * Token ids are not stored in pages and a token can need several consecutive ids, so they come directly
 * from the id generator.
 */
public class BlockBatchedTransactionIdSequenceProvider implements IdSequenceProvider<BlockStoreIdType> {
    private final IdGeneratorSupplier idGeneratorSupplier;
    private final Stores stores;
    private final BatchedIdSequence[] transactionSequences = new BatchedIdSequence[BlockStoreIdType.count()];

    public BlockBatchedTransactionIdSequenceProvider(IdGeneratorSupplier idGeneratorSupplier, Stores stores) {
        this.idGeneratorSupplier = idGeneratorSupplier;
        this.stores = stores;
    }

    @Override
    public IdSequence getIdSequence(BlockStoreIdType idType) {
        return switch (idType) {
            case LABEL_TOKEN, RELATIONSHIP_TYPE_TOKEN, PROPERTY_KEY_TOKEN -> idGeneratorSupplier.get(idType);
            default -> getOrCreateSequence(idType);
        };
    }

    private IdSequence getOrCreateSequence(BlockStoreIdType idType) {
        int index = idType.ordinal();

        BatchedIdSequence sequence = transactionSequences[index];
        if (sequence != null) {
            return sequence;
        }

        sequence = new BatchedIdSequence(idType);
        transactionSequences[index] = sequence;
        return sequence;
    }

    @Override
    public void release(CursorContext cursorContext) {
        for (BatchedIdSequence batchedIdSequence : transactionSequences) {
            if (batchedIdSequence != null) {
                batchedIdSequence.close(cursorContext);
            }
        }
        Arrays.fill(transactionSequences, null);
    }

    @Override
    public boolean reset() {
        for (BatchedIdSequence batchedIdSequence : transactionSequences) {
            if (batchedIdSequence != null) {
                if (!batchedIdSequence.isPossibleToReset()) {
                    return false;
                }
            }
        }

        for (BatchedIdSequence batchedIdSequence : transactionSequences) {
            if (batchedIdSequence != null) {
                batchedIdSequence.reset();
            }
        }

        return true;
    }

    private class BatchedIdSequence implements IdSequence {
        private PageIdRange currentRange = PageIdRange.EMPTY;
        private final ReusableRanges reusableRanges;
        private final int recordsPerPage;
        private final IdGenerator idGenerator;
        private boolean possibleToReset;
        private final MutableLongSet pageIdsToRelease = LongSets.mutable.empty();

        public BatchedIdSequence(BlockIdType idType) {
            this.idGenerator = idGeneratorSupplier.get(idType);
            this.recordsPerPage = stores.recordsPerPage(idType);
            this.reusableRanges = new ReusableRanges();
            this.possibleToReset = true;
        }

        @Override
        public long nextId(CursorContext cursorContext) {
            if (!currentRange.hasNext()) {
                allocateNewRange(cursorContext);
            }
            return currentRange.nextId();
        }

        @Override
        public ConsecutiveId nextConsecutiveIdRange(int numberOfIds, int flags, CursorContext cursorContext) {
            if (!currentRange.hasNext()) {
                allocateNewRange(cursorContext);
            }

            long id = currentRange.consecutiveIds(numberOfIds);
            if (id != NO_ID) {
                return new ConsecutiveId(id, numberOfIds);
            }

            id = reusableRanges.hasCoveringRange(numberOfIds);
            if (id != NO_ID) {
                return new ConsecutiveId(id, numberOfIds);
            }

            possibleToReset = false;
            reusableRanges.pushRange(currentRange);

            if (numberOfIds > recordsPerPage) {
                throw new IllegalStateException(String.format(
                        "Expected range of %s consecutive ids but the the maximal number of ids per page is %s.",
                        numberOfIds, recordsPerPage));
            }
            // We were unlucky, the current range did not have enough consecutive ids, so we need to allocate new ranges
            // High id in generator can have incorrect offset, so we can fail to allocate range with the requested
            // number of ids from the first time.
            // So we will do a couple of allocation iterations. However, if that will fail to do so in 10 runs something
            // is wrong, and we need to stop allocating ranges and fail.
            for (int i = 0; i < 10; i++) {
                replaceWithContinuousRange(cursorContext);
                id = currentRange.consecutiveIds(numberOfIds);
                if (id != NO_ID) {
                    return new ConsecutiveId(id, numberOfIds);
                }
                reusableRanges.pushRange(currentRange);
            }
            throw new IllegalStateException(String.format(
                    "Allocation of %s consecutive ids failed. Last attempted range %s, high id: %s.",
                    numberOfIds, currentRange, idGenerator.getHighId()));
        }

        private void replaceWithContinuousRange(CursorContext cursorContext) {
            currentRange = idGenerator.nextContinuousPageRange(recordsPerPage, cursorContext);
            currentRange.mark();
        }

        private void allocateNewRange(CursorContext cursorContext) {
            closeRange();

            PageIdRange candidate = reusableRanges.reuseRange();
            while (candidate != null) {
                if (!candidate.hasNext()) {
                    closeRange();
                } else {
                    currentRange = candidate;
                    return;
                }
                candidate = reusableRanges.reuseRange();
            }

            currentRange = idGenerator.nextPageRange(cursorContext, recordsPerPage);
            currentRange.mark();
        }

        public boolean isPossibleToReset() {
            return possibleToReset;
        }

        public void reset() {
            currentRange.resetToMark();
        }

        public void closeRange() {
            if (currentRange == PageIdRange.EMPTY) {
                return;
            }
            possibleToReset = false;
            assert !currentRange.hasNext();
            // defer releasing page lock
            pageIdsToRelease.add(currentRange.pageId());
            currentRange = PageIdRange.EMPTY;
        }

        public void close(CursorContext cursorContext) {
            reusableRanges.close(cursorContext);
            idGenerator.releasePageRange(currentRange, cursorContext);
            currentRange = PageIdRange.EMPTY;
            idGenerator.releasePageRangesLocks(pageIdsToRelease, cursorContext);
        }

        @Override
        public String toString() {
            return "BlockBatchedIdSequence{recordsPerPage=" + recordsPerPage + ", range=" + currentRange + '}';
        }

        private class ReusableRanges {
            private ArrayDeque<PageIdRange> reusableRanges;

            void pushRange(PageIdRange range) {
                if (reusableRanges == null) {
                    reusableRanges = new ArrayDeque<>();
                }
                reusableRanges.add(range);
            }

            PageIdRange reuseRange() {
                if (reusableRanges != null) {
                    return reusableRanges.poll();
                }
                return null;
            }

            long hasCoveringRange(int numberOfIds) {
                if (reusableRanges != null) {
                    for (PageIdRange reusableRange : reusableRanges) {
                        long id = reusableRange.consecutiveIds(numberOfIds);
                        if (id != NO_ID) {
                            // range is found
                            return id;
                        }
                    }
                }
                return NO_ID;
            }

            public void close(CursorContext cursorContext) {
                if (reusableRanges != null) {
                    for (PageIdRange reusableRange : reusableRanges) {
                        idGenerator.releasePageRange(reusableRange, cursorContext);
                    }
                    reusableRanges = null;
                }
            }
        }
    }
}
