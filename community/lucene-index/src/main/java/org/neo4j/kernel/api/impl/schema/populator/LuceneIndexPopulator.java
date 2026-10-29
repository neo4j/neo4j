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
package org.neo4j.kernel.api.impl.schema.populator;

import static org.neo4j.kernel.impl.index.schema.IndexUsageTracking.NO_USAGE_TRACKING;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.kernel.api.exceptions.schema.IndexNotFoundKernelException;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.impl.index.DatabaseIndex;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocument;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocumentsFactory;
import org.neo4j.kernel.api.impl.schema.writer.LucenePartitionIndexWriter;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.kernel.api.index.IndexSample;
import org.neo4j.kernel.api.index.IndexSampler;
import org.neo4j.kernel.api.index.ValueIndexReader;
import org.neo4j.kernel.impl.index.schema.IndexUpdateIgnoreStrategy;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.ValueIndexEntryUpdate;

/**
 * An {@link IndexPopulator} used to create, populate and mark as online a Lucene schema index.
 */
public abstract class LuceneIndexPopulator<INDEX extends DatabaseIndex<?>> implements IndexPopulator {
    protected final IndexUpdateIgnoreStrategy ignoreStrategy;
    protected final INDEX luceneIndex;
    protected LucenePartitionIndexWriter writer;
    protected LuceneDocumentsFactory documentsFactory;

    protected LuceneIndexPopulator(INDEX luceneIndex, IndexUpdateIgnoreStrategy ignoreStrategy) {
        this.luceneIndex = luceneIndex;
        this.ignoreStrategy = ignoreStrategy;
    }

    @Override
    public void create() {
        try {
            luceneIndex.create();
            luceneIndex.open();
            writer = luceneIndex.getIndexWriter();
            documentsFactory = documentsFactoryFor(writer);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void drop() {
        luceneIndex.drop();
    }

    @Override
    public ResourceIterator<Path> snapshotFiles() throws IOException {
        return luceneIndex.snapshotFiles();
    }

    @Override
    public void add(Collection<? extends IndexEntryUpdate> updates, CursorContext cursorContext) {
        assert updatesForCorrectIndex(updates);

        try {
            if (usesSeparateDocuments()) {
                var luceneDocuments = updates.stream()
                        .map(ValueIndexEntryUpdate.class::cast)
                        .filter(Predicate.not(ignoreStrategy::ignore))
                        .map(this::updateAsDocument)
                        .filter(Objects::nonNull)
                        .iterator();
                writer.addDocuments(updates.size(), () -> luceneDocuments);
                return;
            }

            // we reuse the same document stored in thread local, and because since lucene 10.5 there is additional
            // has next call while iterating documents we can't produce next document on the hasNext call
            // and need to do that only on next (as a side effects we can't produce null documents there anymore atp)
            Iterator<ValueIndexEntryUpdate> relevantUpdates = updates.stream()
                    .map(ValueIndexEntryUpdate.class::cast)
                    .filter(Predicate.not(ignoreStrategy::ignore))
                    .iterator();
            writer.addDocuments(updates.size(), () -> Iterators.map(this::updateAsDocument, relevantUpdates));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    protected LuceneDocumentsFactory documentsFactoryFor(LucenePartitionIndexWriter indexWriter) {
        return indexWriter.documentsFactory();
    }

    protected boolean usesSeparateDocuments() {
        return false;
    }

    protected abstract LuceneDocument updateAsDocument(ValueIndexEntryUpdate update);

    @Override
    public void close(boolean populationCompletedSuccessfully, CursorContext cursorContext) {
        try {
            if (populationCompletedSuccessfully) {
                luceneIndex.markAsOnline();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            IOUtils.closeAllSilently(luceneIndex);
        }
    }

    @Override
    public void markAsFailed(String failure) {
        try {
            luceneIndex.markAsFailed(failure);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void includeSample(IndexEntryUpdate update) {
        // no-op
    }

    @Override
    public IndexSample sample(CursorContext cursorContext) {
        try {
            luceneIndex.maybeRefreshBlocking();
            try (ValueIndexReader reader = luceneIndex.getIndexReader(NO_USAGE_TRACKING);
                    IndexSampler sampler = reader.createSampler()) {
                return sampler.sampleIndex(cursorContext, new AtomicBoolean());
            }
        } catch (IOException | IndexNotFoundKernelException e) {
            throw new RuntimeException(e);
        }
    }

    private boolean updatesForCorrectIndex(Iterable<? extends IndexEntryUpdate> updates) {
        for (IndexEntryUpdate update : updates) {
            if (!update.indexKey().schema().equals(luceneIndex.getDescriptor().schema())) {
                return false;
            }
        }
        return true;
    }
}
