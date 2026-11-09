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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.function.ThrowingFunction;
import org.neo4j.internal.kernel.api.IndexQueryConstraints;
import org.neo4j.internal.kernel.api.PropertyIndexQuery;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.kernel.api.impl.index.collector.ValuesIterator;
import org.neo4j.kernel.api.impl.index.lucene.LuceneContext;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDirectory;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDirectoryFactory;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDirectoryReader;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocument;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocumentsFactory;
import org.neo4j.kernel.api.impl.index.lucene.LuceneIndexSearcher;
import org.neo4j.kernel.api.impl.index.lucene.LuceneIndexWriter;
import org.neo4j.kernel.api.impl.index.lucene.LuceneIndexWriterConfig;
import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricReporter;
import org.neo4j.kernel.api.impl.index.lucene.LuceneQueryContext;
import org.neo4j.kernel.api.impl.schema.LuceneQueryFactory;
import org.neo4j.kernel.api.impl.schema.vector.Neo4jVectorSimilarityFunction;
import org.neo4j.kernel.api.impl.schema.vector.VectorDocumentStructure;
import org.neo4j.kernel.api.impl.schema.vector.VectorIndexConfig;
import org.neo4j.kernel.api.impl.schema.vector.VectorListScoreAggregation;
import org.neo4j.kernel.api.impl.schema.vector.VectorQuantizationType;
import org.neo4j.kernel.api.index.IndexProgressor;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;

public class Lucene10VectorListTest {

    private static final int NUM_DOCS = 5;
    private static final int NUM_VECTORS = 3;

    VectorDocumentStructure vds = mock(VectorDocumentStructure.class);

    {
        when(vds.vectorValueKeyFor(anyInt())).thenReturn("emb");
        when(vds.textValueKeyFor(anyInt())).thenReturn("name");
        when(vds.integralValueKeyFor(anyInt())).thenReturn("age");
        when(vds.floatingValueKeyFor(anyInt())).thenReturn("age");
    }

    // horizontal=true -> top 3 embeddings are all in 1 or 2 docs, but we want 3
    // horizontal=false -> top 3 should be evenly distributed
    @ParameterizedTest(name = "horizontal={0}")
    @ValueSource(booleans = {true, false})
    void testDirectVectorListSearch(boolean horizontal) throws IOException {
        var results = runSearch(horizontal, indexSearcher -> {
            LuceneQueryFactory.VectorQueryFactory queryFactory = vectorQueryFactory(VectorQuantizationType.NONE);

            var predicate = PropertyIndexQuery.nearestNeighbors(
                    3, new float[] {1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f});

            return queryFactory.createQuery(
                    indexSearcher, IndexQueryConstraints.unconstrained(), IndexDescriptor.NO_INDEX, predicate);
        });

        if (horizontal) {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            3L, // ~ [0.9, 1.0, 1.1] -> 1.0 is closest
                            2L, // ~ [0.6. 0.7, 0.8] -> 0.8 is 2nd because we add 0.01 to values
                            4L // ~ [1.2, 1.3, 1.4] -> 1.2 is 3rd
                            );
        } else {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            0L, // ~ [0.0, 0.5, 1.0] -> 1.0 is closest
                            4L, // ~ [0.4. 0.9, 1.4] -> 0.9 is 2nd because we add 0.01 to values
                            1L // ~ [0.1, 0.6, 1.1] -> 1.1 is 3rd
                            );
        }
    }

    @ParameterizedTest(name = "horizontal={0}")
    @ValueSource(booleans = {true, false})
    void testFilteredVectorListSearch(boolean horizontal) throws IOException {
        var results = runSearch(horizontal, indexSearcher -> {
            LuceneQueryFactory.VectorQueryFactory queryFactory = vectorQueryFactory(VectorQuantizationType.NONE);

            var annPredicate = PropertyIndexQuery.nearestNeighbors(
                    3, new float[] {1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f});
            var agePredicate = PropertyIndexQuery.range(0, 20, true, 40, true);

            return queryFactory.createQuery(
                    indexSearcher,
                    IndexQueryConstraints.unconstrained(),
                    IndexDescriptor.NO_INDEX,
                    annPredicate,
                    agePredicate);
        });

        // filter only matches docs 0,3,4
        if (horizontal) {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            3L, // ~ [0.9, 1.0, 1.1] -> 1.0 is closest
                            4L, // ~ [1.2, 1.3, 1.4] -> 1.2 is 2nd
                            0L // ~ [0.0,, 0.1, 0.2] -> furthest, but makes the op 3 because of the filter
                            );
        } else {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            0L, // ~ [0.0, 0.5, 1.0] -> 1.0 is closest
                            4L, // ~ [0.4. 0.9, 1.4] -> 0.9 is 2nd because we add 0.01 to values
                            3L // ~ [0.3, 0.8, 1.3] -> 0.8 is 3rd
                            );
        }
    }

    @ParameterizedTest(name = "horizontal={0}")
    @ValueSource(booleans = {true, false})
    void testHighFidelityVectorListSearch(boolean horizontal) throws IOException {
        var results = runSearch(horizontal, indexSearcher -> {
            LuceneQueryFactory.VectorQueryFactory queryFactory = vectorQueryFactory(VectorQuantizationType.BINARY);

            var annPredicate = PropertyIndexQuery.nearestNeighbors(
                    3, new float[] {1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f});

            return queryFactory.createQuery(
                    indexSearcher, IndexQueryConstraints.unconstrained(), IndexDescriptor.NO_INDEX, annPredicate);
        });

        // same results as with NONE
        if (horizontal) {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            3L, // ~ [0.9, 1.0, 1.1] -> 1.0 is closest
                            2L, // ~ [0.6. 0.7, 0.8] -> 0.8 is 2nd because we add 0.01 to values
                            4L // ~ [1.2, 1.3, 1.4] -> 1.2 is 3rd
                            );
        } else {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            0L, // ~ [0.0, 0.5, 1.0] -> 1.0 is closest
                            4L, // ~ [0.4. 0.9, 1.4] -> 0.9 is 2nd because we add 0.01 to values
                            1L // ~ [0.1, 0.6, 1.1] -> 1.1 is 3rd
                            );
        }
    }

    @ParameterizedTest(name = "horizontal={0}")
    @ValueSource(booleans = {true, false})
    void testFilteredAndRescoredVectorListSearch(boolean horizontal) throws IOException {
        var results = runSearch(horizontal, indexSearcher -> {
            LuceneQueryFactory.VectorQueryFactory queryFactory = vectorQueryFactory(VectorQuantizationType.BINARY);

            var annPredicate = PropertyIndexQuery.nearestNeighbors(
                    3, new float[] {1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f, 1.0f});
            var agePredicate = PropertyIndexQuery.range(0, 20, true, 40, true);

            return queryFactory.createQuery(
                    indexSearcher,
                    IndexQueryConstraints.unconstrained(),
                    IndexDescriptor.NO_INDEX,
                    annPredicate,
                    agePredicate);
        });

        // filter only matches docs 0,3,4
        // expect same results as with NONE
        if (horizontal) {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            3L, // ~ [0.9, 1.0, 1.1] -> 1.0 is closest
                            4L, // ~ [1.2, 1.3, 1.4] -> 1.2 is 2nd
                            0L // ~ [0.0,, 0.1, 0.2] -> furthest, but makes the op 3 because of the filter
                            );
        } else {
            assertThat(results)
                    .extracting("nodeId")
                    .containsExactly(
                            0L, // ~ [0.0, 0.5, 1.0] -> 1.0 is closest
                            4L, // ~ [0.4. 0.9, 1.4] -> 0.9 is 2nd because we add 0.01 to values
                            3L // ~ [0.3, 0.8, 1.3] -> 0.8 is 3rd
                            );
        }
    }

    @ParameterizedTest(name = "horizontal={0}")
    @ValueSource(booleans = {true, false})
    void testAllEntriesOnlyMatchesEntities(boolean horizontal) throws IOException {
        List<Long> entityIds = withIndexSearcher(horizontal, indexSearcher -> {
            LuceneQueryFactory.VectorQueryFactory queryFactory = vectorQueryFactory(VectorQuantizationType.NONE);
            LuceneQueryContext query = queryFactory.createQuery(
                    indexSearcher,
                    IndexQueryConstraints.unconstrained(),
                    IndexDescriptor.NO_INDEX,
                    PropertyIndexQuery.allEntries());

            List<Long> results = new ArrayList<>();
            try (IndexProgressor progressor = indexSearcher.searchDocValues(
                    query, LuceneDocumentsFactory.ENTITY_ID_KEY, (reference, score, values) -> {
                        results.add(reference);
                        return true;
                    })) {
                while (progressor.next()) {}
            }
            return results;
        });

        assertThat(entityIds).containsExactlyInAnyOrder(0L, 1L, 2L, 3L, 4L);
    }

    private LuceneQueryFactory.VectorQueryFactory vectorQueryFactory(VectorQuantizationType quantizationType) {
        return LuceneQueryFactory.VectorQueryFactory.withListEnabled(
                vds,
                quantizationType,
                quantizationType == VectorQuantizationType.BINARY ? 2.0 : 1.0,
                10_000,
                false,
                VectorListScoreAggregation.SINGLE_BEST_MATCH);
    }

    private record Result(long nodeId, float score) {}

    List<Result> runSearch(
            boolean horizontal, ThrowingFunction<LuceneIndexSearcher, LuceneQueryContext, IOException> createQuery)
            throws IOException {
        return withIndexSearcher(horizontal, indexSearcher -> {
            LuceneQueryContext query = createQuery.apply(indexSearcher);
            ValuesIterator valuesIterator = indexSearcher.searchVectors(query, IndexQueryConstraints.unconstrained());

            List<Result> results = new ArrayList<>();
            while (valuesIterator.hasNext()) {
                long nodeId = valuesIterator.next();
                float score = valuesIterator.currentScore();
                results.add(new Result(nodeId, score));
            }
            return results;
        });
    }

    <T> T withIndexSearcher(boolean horizontal, ThrowingFunction<LuceneIndexSearcher, T, IOException> search)
            throws IOException {
        LuceneContext context = LuceneContext.LUCENE_10;
        LuceneDirectoryFactory directoryFactory = context.directoryFactory();
        try (LuceneDirectory directory = directoryFactory.inMemoryDirectory()) {
            indexVectorList(context, directory, horizontal);

            try (LuceneDirectoryReader indexReader = directory.open();
                    LuceneIndexSearcher indexSearcher = indexReader.newDirectSearcher()) {
                return search.apply(indexSearcher);
            }
        }
    }

    void indexVectorList(LuceneContext context, LuceneDirectory directory, boolean horizontal) throws IOException {
        LuceneIndexWriterConfig indexWriterConfig =
                new LuceneIndexWriterConfig(new KeywordAnalyzer(), LuceneMetricReporter.NO_OP);
        indexWriterConfig.setMergingParameters(
                1.0, 1.0, LuceneIndexWriterConfig.MergePolicyOption.LOG_BYTE_SIZED, 32, 32, 1024, 8.0, 10);

        List<Value[]> entities = createEntities(horizontal);

        try (LuceneIndexWriter indexWriter = directory.newWriter(indexWriterConfig)) {
            VectorIndexConfig indexConfig = mock(VectorIndexConfig.class);
            when(indexConfig.listOfVectorsEnabled()).thenReturn(true);
            LuceneDocumentsFactory documentsFactory = context.vectorDocumentsFactory(indexConfig);

            for (int nodeId = 0; nodeId < NUM_DOCS; nodeId++) {
                Value[] properties = entities.get(nodeId);
                LuceneDocument doc = documentsFactory.createVectorDocument(
                        vds, nodeId, Neo4jVectorSimilarityFunction.EUCLIDEAN, properties);
                indexWriter.addDocument(doc);
            }

            indexWriter.commit();
        }
    }

    List<Value[]> createEntities(boolean horizontal) {
        List<VectorArray> vectors = createVectors(horizontal);
        List<String> names = List.of("Alice", "Bob", "Carol", "Dan", "Eve");
        List<Integer> ages = List.of(23, 18, 45, 27, 39);

        List<Value[]> entities = new ArrayList<>();
        for (int i = 0; i < NUM_DOCS; i++) {
            entities.add(new Value[] {vectors.get(i), Values.stringValue(names.get(i)), Values.intValue(ages.get(i))});
        }
        return entities;
    }

    private List<VectorArray> createVectors(boolean horizontal) {
        Iterator<? extends VectorValue> vectorValues = IntStream.iterate(0, x -> x + 1)
                .mapToObj(this::nextVector)
                .map(Values::float32Vector)
                .iterator();

        List<VectorValue[]> vectorDocs = new ArrayList<>();
        for (int i = 0; i < NUM_DOCS; i++) {
            vectorDocs.add(new VectorValue[NUM_VECTORS]);
        }

        if (horizontal) {
            for (VectorValue[] vectorDoc : vectorDocs) {
                for (int i = 0; i < NUM_VECTORS; i++) {
                    vectorDoc[i] = vectorValues.next();
                }
            }
        } else {
            for (int i = 0; i < NUM_VECTORS; i++) {
                for (VectorValue[] vectorDoc : vectorDocs) {
                    vectorDoc[i] = vectorValues.next();
                }
            }
        }

        return vectorDocs.stream().map(Values::vectorArray).toList();
    }

    float[] nextVector(int index) {
        float[] vector = {0.01f, 0.02f, 0.03f, 0.04f, 0.05f, 0.06f, 0.07f, 0.08f};
        float offset = 0.1f * index;

        for (int i = 0; i < vector.length; i++) {
            vector[i] += offset;
        }

        return vector;
    }
}
