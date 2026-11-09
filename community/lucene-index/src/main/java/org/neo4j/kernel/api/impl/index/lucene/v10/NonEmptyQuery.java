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

import java.io.IOException;
import java.util.Objects;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FilterDocIdSetIterator;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;

final class NonEmptyQuery extends Query {

    private final Query delegate;

    NonEmptyQuery(Query delegate) {
        this.delegate = delegate;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        return new NonEmptyWeight(searcher.createWeight(delegate, scoreMode, boost));
    }

    @Override
    public Query rewrite(IndexSearcher indexSearcher) throws IOException {
        Query inner = delegate.rewrite(indexSearcher);
        return inner != delegate ? new NonEmptyQuery(inner) : this;
    }

    @Override
    public String toString(String field) {
        return delegate.toString(field);
    }

    @Override
    public void visit(QueryVisitor visitor) {
        delegate.visit(visitor);
    }

    @Override
    public boolean equals(Object obj) {
        return (obj instanceof NonEmptyQuery that && this.delegate.equals(that.delegate));
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), delegate);
    }

    private static final class NonEmptyWeight extends FilterWeight {

        NonEmptyWeight(Weight delegate) {
            super(delegate);
        }

        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
            ScorerSupplier inner = in.scorerSupplier(context);
            return inner == null
                    ? new DefaultScorerSupplier(new FakeEntryScorer(context.docBase))
                    : new NonEmptyScorerSupplier(inner, context.docBase);
        }
    }

    private static final class NonEmptyScorerSupplier extends ScorerSupplier {

        private final ScorerSupplier delegate;
        private final int docIdBase;

        NonEmptyScorerSupplier(ScorerSupplier delegate, int docIdBase) {
            this.delegate = delegate;
            this.docIdBase = docIdBase;
        }

        @Override
        public Scorer get(long leadCost) throws IOException {
            return new NonEmptyScorer(delegate.get(leadCost), docIdBase);
        }

        @Override
        public long cost() {
            return delegate.cost();
        }

        @Override
        public BulkScorer bulkScorer() throws IOException {
            return delegate.bulkScorer();
        }

        @Override
        public void setTopLevelScoringClause() throws IOException {
            delegate.setTopLevelScoringClause();
        }
    }

    private static final class NonEmptyScorer extends Scorer {

        private final DocIdSetIterator iterator;

        NonEmptyScorer(Scorer delegate, int docIdBase) {
            iterator = new NonEmptyDocIdSetIterator(delegate.iterator(), docIdBase);
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float getMaxScore(int upTo) {
            return 0.0f;
        }

        @Override
        public float score() {
            return 0.0f;
        }
    }

    private static final class FakeEntryScorer extends Scorer {

        private final DocIdSetIterator iterator;

        FakeEntryScorer(int docIdBase) {
            int fake = Lucene10QueryContext.FAKE_DOC - docIdBase;
            iterator = DocIdSetIterator.range(fake, fake + 1);
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float getMaxScore(int upTo) {
            return 0.0f;
        }

        @Override
        public float score() {
            return 0.0f;
        }
    }

    private static final class NonEmptyDocIdSetIterator extends FilterDocIdSetIterator {

        private static final int NOT_STARTED = -1;

        private final DocIdSetIterator delegate;
        private final int docIdBase;

        private int doc = NOT_STARTED;

        NonEmptyDocIdSetIterator(DocIdSetIterator delegate, int docIdBase) {
            super(delegate);
            this.delegate = delegate;
            this.docIdBase = docIdBase;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            // guard against calling inner again after it's been exhausted
            if (this.doc == NO_MORE_DOCS) {
                return NO_MORE_DOCS;
            }

            int doc = delegate.nextDoc();
            // inner returns a value
            if (doc != NO_MORE_DOCS) {
                return (this.doc = doc);
            }

            // we had set at least one doc before, so it's already non-empty
            if (this.doc != NOT_STARTED) {
                return (this.doc = NO_MORE_DOCS);
            }

            // make up fake doc
            this.doc = NO_MORE_DOCS;
            return Lucene10QueryContext.FAKE_DOC - docIdBase;
        }
    }
}
