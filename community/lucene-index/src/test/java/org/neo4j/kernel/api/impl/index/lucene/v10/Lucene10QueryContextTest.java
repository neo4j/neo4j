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
import java.util.List;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.PropertyIndexQuery;

class Lucene10QueryContextTest {
    private static final String ID = "entityId";
    private static final String TEXT = "text";

    private final StandardAnalyzer analyzer = new StandardAnalyzer();
    private Directory directory;

    @BeforeEach
    void setUp() throws IOException {
        directory = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
            addDoc(writer, 1, "alice");
            addDoc(writer, 2, "bob");
            addDoc(writer, 3, "carol");
        }
    }

    @Test
    void textQueryWithEntityFilterOnlyReturnsEntitiesMatchingBoth() throws Exception {
        assertThat(search("alice", 1, 2, 3)).containsExactly(1L);
        assertThat(search("bob", 1, 2)).containsExactly(2L);
        assertThat(search("alice", 2, 3)).isEmpty();
    }

    @Test
    void textQueryWithEmptyEntityFilterReturnsNothing() throws Exception {
        assertThat(search("alice")).isEmpty();
    }

    @Test
    void textQueryWithoutEntityFilterReturnsAllMatches() throws Exception {
        Lucene10QueryContext context = new Lucene10QueryContext();
        context.addMustQueryText("alice bob", new String[] {TEXT}, analyzer);
        assertThat(execute(context.build())).containsExactlyInAnyOrder(1L, 2L);
    }

    private List<Long> search(String text, long... entityFilter) throws Exception {
        Lucene10QueryContext context = new Lucene10QueryContext();
        context.addMustQueryText(text, new String[] {TEXT}, analyzer);
        context.addEntityFilter(ID, PropertyIndexQuery.entityFilter(LongSets.immutable.of(entityFilter)));
        return execute(context.build());
    }

    private List<Long> execute(Query query) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(directory)) {
            IndexSearcher searcher = new IndexSearcher(reader);
            List<Long> ids = new ArrayList<>();
            for (ScoreDoc hit : searcher.search(query, 10).scoreDocs) {
                ids.add(reader.storedFields()
                        .document(hit.doc)
                        .getField(ID)
                        .numericValue()
                        .longValue());
            }
            return ids;
        }
    }

    private static void addDoc(IndexWriter writer, long id, String text) throws IOException {
        Document document = new Document();
        document.add(new NumericDocValuesField(ID, id));
        document.add(new StoredField(ID, id));
        document.add(new TextField(TEXT, text, Field.Store.NO));
        writer.addDocument(document);
    }
}
