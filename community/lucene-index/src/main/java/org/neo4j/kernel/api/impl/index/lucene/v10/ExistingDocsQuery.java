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

class ExistingDocsQuery extends Query {
    private final Query delegate;

    ExistingDocsQuery(Query delegate) {
        this.delegate = delegate;
    }

    @Override
    public Query rewrite(IndexSearcher indexSearcher) throws IOException {
        Query inner = delegate.rewrite(indexSearcher);
        return inner != delegate ? new ExistingDocsQuery(inner) : this;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        return new ExistingDocsWeight(searcher.createWeight(delegate, scoreMode, boost));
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
        return obj instanceof ExistingDocsQuery that && this.delegate.equals(that.delegate);
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), delegate);
    }

    private static final class ExistingDocsWeight extends FilterWeight {

        ExistingDocsWeight(Weight delegate) {
            super(delegate);
        }

        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
            ScorerSupplier inner = in.scorerSupplier(context);
            return inner == null
                    ? null
                    : new ExistingDocsScorerSupplier(inner, context.reader().maxDoc());
        }
    }

    private static final class ExistingDocsScorerSupplier extends ScorerSupplier {
        private final ScorerSupplier delegate;
        private final int maxDoc;

        ExistingDocsScorerSupplier(ScorerSupplier delegate, int maxDoc) {
            this.delegate = delegate;
            this.maxDoc = maxDoc;
        }

        @Override
        public Scorer get(long leadCost) throws IOException {
            return new ExistingDocsScorer(delegate.get(leadCost), maxDoc);
        }

        @Override
        public long cost() {
            return delegate.cost();
        }
    }

    private static final class ExistingDocsScorer extends Scorer {
        private final Scorer delegate;
        private final DocIdSetIterator iterator;

        ExistingDocsScorer(Scorer delegate, int maxDoc) {
            this.delegate = delegate;
            this.iterator = new ExistingDocsIterator(delegate.iterator(), maxDoc);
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
        public float getMaxScore(int upTo) throws IOException {
            return delegate.getMaxScore(upTo);
        }

        @Override
        public float score() throws IOException {
            return delegate.score();
        }
    }

    private static final class ExistingDocsIterator extends FilterDocIdSetIterator {
        private final int maxDoc;

        ExistingDocsIterator(DocIdSetIterator delegate, int maxDoc) {
            super(delegate);
            this.maxDoc = maxDoc;
        }

        /// The replayed hits are sorted by doc id, so the first one at or past [maxDoc] is also the
        /// last of the leaf -- the hits beyond it do not exist. [NO_MORE_DOCS] is itself past
        /// [maxDoc], so it maps to itself.
        private int filter(int doc) {
            return doc < maxDoc ? doc : NO_MORE_DOCS;
        }

        @Override
        public int nextDoc() throws IOException {
            return filter(in.nextDoc());
        }

        @Override
        public int advance(int target) throws IOException {
            return filter(in.advance(target));
        }
    }
}
