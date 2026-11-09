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

import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.BytesRef;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocument;
import org.neo4j.kernel.api.impl.schema.vector.Neo4jVectorSimilarityFunction;

class Lucene10DocumentBlock implements LuceneDocument {
    private static final StringField PARENT =
            new StringField(Lucene10DocumentsFactory.KIND_KEY, Lucene10DocumentsFactory.KIND_PARENT, Field.Store.NO);
    private static final StringField CHILD =
            new StringField(Lucene10DocumentsFactory.KIND_KEY, Lucene10DocumentsFactory.KIND_CHILD, Field.Store.NO);

    final Lucene10Document parent;
    final List<Document> children = new ArrayList<>();

    Lucene10DocumentBlock(Lucene10Document parent) {
        this.parent = parent;
        parent.document.add(PARENT);
    }

    @Override
    public void addNumericDocValuesField(String key, long value) {
        this.parent.addNumericDocValuesField(key, value);
    }

    @Override
    public void addStringField(String key, String string, boolean store) {
        this.parent.addStringField(key, string, store);
    }

    @Override
    public void addTextField(String key, String textValue, boolean store) {
        this.parent.addTextField(key, textValue, store);
    }

    public void addStringField(String key, BytesRef bytesRef, boolean store) {
        this.parent.addStringField(key, bytesRef, store);
    }

    @Override
    public String get(String key) {
        return this.parent.get(key);
    }

    @Override
    public void addKnnFloatVectorField(String key, float[] vector, Neo4jVectorSimilarityFunction similarityFunction) {
        VectorSimilarityFunction luceneSimilarityFunction = Lucene10Document.toLucene(similarityFunction);
        Document childDoc = childDoc(key, vector, luceneSimilarityFunction);
        this.children.add(childDoc);
    }

    void addManyKnnFloatVectorFields(String key, float[][] vectors, Neo4jVectorSimilarityFunction similarityFunction) {
        VectorSimilarityFunction luceneSimilarityFunction = Lucene10Document.toLucene(similarityFunction);
        for (float[] vector : vectors) {
            Document childDoc = childDoc(key, vector, luceneSimilarityFunction);
            this.children.add(childDoc);
        }
    }

    private Document childDoc(String key, float[] vector, VectorSimilarityFunction similarityFunction) {
        Document childDoc = new Document();
        childDoc.add(CHILD);
        childDoc.add(new KnnFloatVectorField(key, vector, similarityFunction));
        return childDoc;
    }
}
