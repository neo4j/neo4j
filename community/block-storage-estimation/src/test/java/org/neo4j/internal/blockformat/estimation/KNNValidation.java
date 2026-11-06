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
package org.neo4j.internal.blockformat.estimation;

import static org.neo4j.internal.blockformat.estimation.HardwareKNN.BLOCK_DB_CSV_HEADERS;
import static org.neo4j.internal.blockformat.estimation.HardwareKNN.K;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;

/**
 * Utility class for printing out predictions based off the training data and calculating an accuracy score using
 * leave-one-out cross validation
 */
class KNNValidation {

    private static final int FUDGE = 666;

    public static void main(String[] args) throws IOException {
        var rows = data();
        var option = args.length > 0 ? args[0] : null;
        if (option == null || option.equals("dump")) {
            var random = ThreadLocalRandom.current();
            System.out.println(runPredictions(rows, vector -> {
                var fudged = new long[vector.length];
                for (int i = 0; i < fudged.length; i++) {
                    fudged[i] += random.nextLong(-FUDGE, FUDGE);
                }
                return fudged;
            }));
        } else if (option.equals("check")) {
            // 05/06/26 run gave the accuracy results:
            // accuracy = 83.37
            crossValidation(rows);
        } else {
            System.err.println("Unrecognised option: " + option);
        }
    }

    private static void crossValidation(MutableList<Row> rows) throws IOException {
        // using leave-one-out
        int run = 0;
        double errors = 0;
        double matched = 0;
        for (var row : rows) {
            var actual = row.tier;

            var training = Lists.mutable.ofAll(rows);
            training.remove(row);

            try (var directory = createIndex(training)) {
                var reader = DirectoryReader.open(directory);
                var searcher = new IndexSearcher(reader);

                var predicted = runPrediction(searcher, toFloats(row.vector));
                if (actual == predicted) {
                    matched++;
                } else {
                    errors++;
                }

                System.out.printf(">> RUN %d: %s vs. %s [matched=%s]%n", ++run, actual, predicted, actual == predicted);
            }
        }

        double accuracy = matched / (errors + matched);
        System.out.printf("accuracy = %f%%%n", accuracy * 100);
    }

    private static Results runPredictions(List<Row> rows, Function<long[], long[]> transformer) throws IOException {
        try (var directory = createIndex(rows)) {
            var reader = DirectoryReader.open(directory);
            var searcher = new IndexSearcher(reader);

            var below = 0;
            var exact = 0;
            var above = 0;

            for (var row : rows) {
                var actual = row.tier;

                var predicted = runPrediction(searcher, toFloats(transformer.apply(row.vector)));
                String symbol;
                if (actual.ordinal() < predicted.ordinal()) {
                    symbol = "👍";
                    below++;
                } else if (actual.ordinal() > predicted.ordinal()) {
                    symbol = "👎";
                    above++;
                } else {
                    symbol = "✅";
                    exact++;
                }

                System.out.printf("%s %s vs. %s%n", symbol, actual, predicted);
            }

            return new Results(above, exact, below);
        }
    }

    private static HardwareTier runPrediction(IndexSearcher searcher, float[] vector) throws IOException {
        var query = new KnnFloatVectorQuery("size_vector", vector, K);
        var hit = searcher.search(query, 1).scoreDocs[0];
        return HardwareTier.valueOf(searcher.storedFields().document(hit.doc).get("size"));
    }

    private static Directory createIndex(List<Row> rows) throws IOException {
        var directory = new ByteBuffersDirectory();
        try (var writer = new IndexWriter(directory, new IndexWriterConfig())) {
            for (var row : rows) {
                var doc = new Document();
                doc.add(new StringField("size", row.tier.name(), Field.Store.YES));
                doc.add(new KnnFloatVectorField(
                        "size_vector", toFloats(row.vector), VectorSimilarityFunction.EUCLIDEAN));
                writer.addDocument(doc);
            }

            writer.commit();
        }

        return directory;
    }

    private static float[] toFloats(long[] longs) {
        var floats = new float[longs.length];
        for (int i = 0; i < floats.length; i++) {
            floats[i] = longs[i];
        }
        return floats;
    }

    private static MutableList<Row> data() throws IOException {
        var rows = Lists.mutable.<Row>empty();
        try (var resource =
                new BufferedReader(new InputStreamReader(HardwareKNN.class.getResourceAsStream("block.db.csv")))) {
            // skip the header
            var line = resource.readLine();
            assert line.equals(BLOCK_DB_CSV_HEADERS)
                    : "Must have the columns '%s' but was '%s'".formatted(BLOCK_DB_CSV_HEADERS, line);
            // now read the data into the index
            while ((line = resource.readLine()) != null) {
                var fields = line.split(",");

                var hardwareSpec = HardwareTier.valueOf(fields[0]);
                var vector = new long[] {
                    Long.parseLong(fields[1]),
                    Long.parseLong(fields[2]),
                    Long.parseLong(fields[3]),
                    Long.parseLong(fields[4]),
                    Long.parseLong(fields[5])
                };

                rows.add(new Row(hardwareSpec, vector));
            }
        }
        return rows;
    }

    private record Row(HardwareTier tier, long[] vector) {
        @Override
        public String toString() {
            return "%s,%d,%d,%d,%d,%d".formatted(tier.name(), vector[0], vector[1], vector[2], vector[3], vector[4]);
        }
    }

    private record Results(int above, int exact, int below) {
        @Override
        public String toString() {
            return "👎=%d, ✅=%d, 👍=%d".formatted(above, exact, below);
        }
    }
}
