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
package org.neo4j.kernel.api.impl.index.lucene.v10;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.function.IntToDoubleFunction;
import java.util.function.LongPredicate;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.eclipse.collections.api.block.procedure.primitive.LongFloatProcedure;
import org.eclipse.collections.impl.block.factory.primitive.LongPredicates;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.IndexQueryConstraints;
import org.neo4j.kernel.api.impl.index.lucene.v10.Lucene10ScoredEntityResultCollector.ScoredEntityPriorityQueue;
import org.neo4j.kernel.api.impl.index.lucene.v10.Lucene10ScoredEntityResultCollector.ScoredEntityResultsMaxQueueIterator;
import org.neo4j.kernel.api.impl.index.lucene.v10.Lucene10ScoredEntityResultCollector.ScoredEntityResultsMinQueueIterator;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class Lucene10ScoredEntityResultCollectorTest {
    private static final LongPredicate ALWAYS_FALSE = LongPredicates.alwaysFalse();

    @Inject
    RandomSupport random;

    @Nested
    class PriorityQueueTest {
        @Test
        void queueMustCollectAndOrderResultsByScore() {
            ScoredEntityPriorityQueue pq = new ScoredEntityPriorityQueue(true);
            assertThat(pq.isEmpty()).isTrue();
            pq.insert(1, 3.0f);
            assertThat(pq.isEmpty()).isFalse();
            pq.insert(2, 1.0f);
            pq.insert(3, 4.0f);
            pq.insert(4, 2.0f);
            pq.insert(5, 7.0f);
            pq.insert(6, 5.0f);
            pq.insert(7, 6.0f);

            List<Integer> ids = new ArrayList<>(7);
            LongFloatProcedure receiver = (id, score) -> ids.add((int) id);
            assertThat(pq.size()).isEqualTo(7);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(6);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(5);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(4);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(3);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(2);
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(1);
            assertThat(pq.isEmpty()).isFalse();
            pq.removeTop(receiver);
            assertThat(pq.size()).isEqualTo(0);
            assertThat(pq.isEmpty()).isTrue();
            assertThat(ids).containsExactly(5, 7, 6, 3, 1, 4, 2);
        }

        @Test
        void queueMustCollectAndMinOrderResultsByScore() {
            ScoredEntityPriorityQueue pq = new ScoredEntityPriorityQueue(false);
            assertThat(pq.isEmpty()).isTrue();
            pq.insert(1, 3.0f);
            assertThat(pq.isEmpty()).isFalse();
            pq.insert(2, 1.0f);
            pq.insert(3, 4.0f);
            pq.insert(4, 2.0f);
            pq.insert(5, 7.0f);
            pq.insert(6, 5.0f);
            pq.insert(7, 6.0f);

            List<Integer> ids = new ArrayList<>(7);
            LongFloatProcedure receiver = (id, score) -> ids.add((int) id);
            while (!pq.isEmpty()) {
                pq.removeTop(receiver);
            }

            assertThat(ids).containsExactly(2, 4, 1, 3, 6, 7, 5);
        }

        @RepeatedTest(200)
        void randomizedMaxPriorityQueueTest() {
            int count = random.nextInt(5, 100);

            ScoredEntityPriorityQueue actualQueue = new ScoredEntityPriorityQueue(true);
            PriorityQueue<ScoredEntity> expectedQueue = new PriorityQueue<>();
            for (int i = 0; i < count; i++) {
                float score = random.nextFloat();
                expectedQueue.add(new ScoredEntity(i, score));
                actualQueue.insert(i, score);
            }

            assertThat(actualQueue.size()).isEqualTo(expectedQueue.size());

            ScoredEntity scoredEntity = new ScoredEntity(0, 0.0f);
            while (!actualQueue.isEmpty()) {
                actualQueue.removeTop(scoredEntity);
                assertThat(scoredEntity).isEqualTo(expectedQueue.remove());
            }
            assertThat(expectedQueue).isEmpty();
        }

        @RepeatedTest(200)
        void randomizedMinPriorityQueueTest() {
            int count = random.nextInt(5, 100);

            ScoredEntityPriorityQueue actualQueue = new ScoredEntityPriorityQueue(false);
            PriorityQueue<ScoredEntity> expectedQueue = new PriorityQueue<>(Comparator.reverseOrder());
            for (int i = 0; i < count; i++) {
                float score = random.nextFloat();
                expectedQueue.add(new ScoredEntity(i, score));
                actualQueue.insert(i, score);
            }

            assertThat(actualQueue.size()).isEqualTo(expectedQueue.size());

            ScoredEntity scoredEntity = new ScoredEntity(0, 0.0f);
            while (!actualQueue.isEmpty()) {
                actualQueue.removeTop(scoredEntity);
                assertThat(scoredEntity).isEqualTo(expectedQueue.remove());
            }
            assertThat(expectedQueue).isEmpty();
        }
    }

    @Nested
    class ScoredEntityResultsMaxQueueIteratorTest {
        @RepeatedTest(200)
        void randomizedPriorityQueueTest() {
            int count = random.nextInt(50, 100);
            ScoredEntityPriorityQueue actualQueue = new ScoredEntityPriorityQueue(true);
            PriorityQueue<ScoredEntity> expectedQueue = new PriorityQueue<>(count);
            for (int i = 0, j = 1; i < count; i++, j++) {
                float score = random.nextFloat();
                expectedQueue.add(new ScoredEntity(i, score));
                actualQueue.insert(i, score);
            }
            ScoredEntityResultsMaxQueueIterator iterator = new ScoredEntityResultsMaxQueueIterator(actualQueue);

            ScoredEntity scoredEntity = new ScoredEntity(0, 0.0f);
            int i = 0;
            while (iterator.hasNext()) {
                iterator.next();
                scoredEntity.value(iterator.current(), iterator.currentScore());
                assertThat(scoredEntity).as("iteration %s", i++).isEqualTo(expectedQueue.remove());
            }
            assertThat(expectedQueue).isEmpty();
        }
    }

    @Nested
    class ScoredEntityResultsMinQueueIteratorTest {
        @Test
        void mustReturnEntriesFromMinQueueInDescendingOrder() {
            ScoredEntityPriorityQueue pq = new ScoredEntityPriorityQueue(false);
            pq.insert(1, 2.0f);
            pq.insert(2, 3.0f);
            pq.insert(3, 1.0f);

            ScoredEntityResultsMinQueueIterator iterator = new ScoredEntityResultsMinQueueIterator(pq);
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(2);
            assertThat(iterator.current()).isEqualTo(2);
            assertThat(iterator.currentScore()).isEqualTo(3.0f);
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(1);
            assertThat(iterator.current()).isEqualTo(1);
            assertThat(iterator.currentScore()).isEqualTo(2.0f);
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(3);
            assertThat(iterator.current()).isEqualTo(3);
            assertThat(iterator.currentScore()).isEqualTo(1.0f);
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Nested
    class MinCompetitiveScoreTest {
        private static final String ID = "id";
        private static final int NUM_DOCS = 2000;
        private static final int PRUNING_HITS_THRESHOLD = 1000;

        @Test
        void mustNotPruneWithoutLimit() throws IOException {
            TestCollector collector = new TestCollector(IndexQueryConstraints.unconstrained(), ALWAYS_FALSE);
            assertThat(collector.scoreMode()).isEqualTo(ScoreMode.COMPLETE);
            assertThat(minCompetitiveScoreUpdates(collector, doc -> NUM_DOCS - doc))
                    .isEmpty();
        }

        @Test
        void mustStartPruningAtThresholdWhenQueueDoesNotChange() throws IOException {
            TestCollector collector = new TestCollector(limit(10), ALWAYS_FALSE);
            assertThat(minCompetitiveScoreUpdates(collector, doc -> NUM_DOCS - doc))
                    .containsExactly(PRUNING_HITS_THRESHOLD - 1);
        }

        @Test
        void mustStartPruningAtThresholdWhenQueueChanges() throws IOException {
            TestCollector collector = new TestCollector(limit(10), ALWAYS_FALSE);
            assertThat(minCompetitiveScoreUpdates(collector, doc -> doc + 1))
                    .first()
                    .isEqualTo(PRUNING_HITS_THRESHOLD - 1);
        }

        @Test
        void mustNotCountExcludedHitsTowardsThreshold() throws IOException {
            int excluded = 500;
            TestCollector collector = new TestCollector(limit(10), entityId -> entityId < excluded);
            assertThat(minCompetitiveScoreUpdates(collector, doc -> NUM_DOCS - doc))
                    .containsExactly(excluded + PRUNING_HITS_THRESHOLD - 1);
        }

        @Test
        void mustStartPruningWhenQueueIsFullForLimitAboveThreshold() throws IOException {
            int limit = PRUNING_HITS_THRESHOLD + 500;
            TestCollector collector = new TestCollector(limit(limit), ALWAYS_FALSE);
            assertThat(minCompetitiveScoreUpdates(collector, doc -> NUM_DOCS - doc))
                    .containsExactly(limit - 1);
        }

        private static IndexQueryConstraints limit(long limit) {
            return IndexQueryConstraints.unconstrained().limit(limit);
        }

        /**
         * Collects {@link #NUM_DOCS} documents, where the entity id of each document is its doc id, and returns the doc
         * ids at which the collector set a minimum competitive score on the scorer.
         */
        private static List<Integer> minCompetitiveScoreUpdates(TestCollector collector, IntToDoubleFunction scores)
                throws IOException {
            try (Directory dir = new ByteBuffersDirectory()) {
                try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                    for (int i = 0; i < NUM_DOCS; i++) {
                        Document document = new Document();
                        document.add(new NumericDocValuesField(ID, i));
                        writer.addDocument(document);
                    }
                    writer.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    LeafCollector leafCollector =
                            collector.getLeafCollector(reader.leaves().get(0));
                    RecordingScorable scorer = new RecordingScorable();
                    leafCollector.setScorer(scorer);
                    for (int doc = 0; doc < NUM_DOCS; doc++) {
                        scorer.doc = doc;
                        scorer.score = (float) scores.applyAsDouble(doc);
                        leafCollector.collect(doc);
                    }
                    return scorer.minCompetitiveScoreUpdates;
                }
            }
        }

        private static final class TestCollector extends Lucene10ScoredEntityResultCollector {
            TestCollector(IndexQueryConstraints constraints, LongPredicate exclusionFilter) {
                super(constraints, exclusionFilter);
            }

            @Override
            protected String entityIdFieldKey() {
                return ID;
            }
        }

        private static final class RecordingScorable extends Scorable {
            private final List<Integer> minCompetitiveScoreUpdates = new ArrayList<>();
            private int doc;
            private float score;

            @Override
            public float score() {
                return score;
            }

            @Override
            public void setMinCompetitiveScore(float minScore) {
                minCompetitiveScoreUpdates.add(doc);
            }
        }
    }

    static final class ScoredEntity implements Comparable<ScoredEntity>, LongFloatProcedure {
        private long entity;
        private float score;

        ScoredEntity(long entity, float score) {
            this.entity = entity;
            this.score = score;
        }

        @Override
        public void value(long entity, float score) {
            this.entity = entity;
            this.score = score;
        }

        @Override
        public int compareTo(ScoredEntity scoredEntity) {
            return Float.compare(scoredEntity.score, score);
        }

        @Override
        public boolean equals(Object obj) {
            if (obj == this) {
                return true;
            }
            if (obj == null || obj.getClass() != this.getClass()) {
                return false;
            }
            ScoredEntity that = (ScoredEntity) obj;
            return this.entity == that.entity && Float.floatToIntBits(this.score) == Float.floatToIntBits(that.score);
        }

        @Override
        public int hashCode() {
            return Objects.hash(entity, score);
        }

        @Override
        public String toString() {
            return "ScoredEntity[" + "entity=" + entity + ", " + "score=" + score + ']';
        }
    }
}
