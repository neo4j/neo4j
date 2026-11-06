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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.function.Predicate;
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
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.common.EntityType;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand;

public interface HardwareKNN extends AutoCloseable {

    /**
     * The estimate headers in the CSV used to populate the vector index representing standard Block DBs
     */
    String BLOCK_DB_CSV_HEADERS = "tier,indexValue,nodeCount,nodePropsSize,relCount,relPropsSize";
    /**
     * The field used to record the actual store size, used to predict the hardware using a KNN query
     */
    String SIZE = "size";
    /**
     * The field used to record the vector embedding of a store (it's import estimates), used to predict the hardware using a KNN query
     */
    String SIZE_VECTOR = "size_vector";
    /**
     * The number of neighbours/documents to find as part of the vector search
     */
    int K = 3;

    /**
     * Predict the {@link HardwareTier} requirements for a given {@link Input} based upon its {@link SchemaCommand}s and
     * {@link Estimates}
     * @param schemaCommands the schema commands used to generate indexes and constraints during the import
     * @param estimates the estimated content sizes/numbers
     * @return the suggested hardware required for an import, based upon the predicted size
     * @throws IOException if in unable to perform the prediction
     */
    HardwareTier predict(List<SchemaCommand> schemaCommands, Estimates estimates) throws IOException;

    @Override
    void close() throws IOException;

    static HardwareKNN create() throws IOException {
        var index = createIndex();
        var reader = DirectoryReader.open(index);
        return new HardwareKNN() {
            @Override
            public HardwareTier predict(List<SchemaCommand> schemaCommands, Estimates estimates) throws IOException {
                var searcher = new IndexSearcher(reader);
                var query = blockDbVectorQuery(schemaCommands, estimates);
                var hit = searcher.search(query, 1).scoreDocs[0];
                return HardwareTier.valueOf(
                        searcher.storedFields().document(hit.doc).get(SIZE));
            }

            @Override
            public void close() throws IOException {
                try (index) {
                    reader.close();
                }
            }

            private static KnnFloatVectorQuery blockDbVectorQuery(
                    List<SchemaCommand> schemaCommands, Estimates estimates) {
                return new KnnFloatVectorQuery(
                        SIZE_VECTOR,
                        new float[] {
                            indexScalar(schemaCommands, estimates),
                            (float) estimates.numberOfNodes(),
                            (float) estimates.sizeOfNodeProperties(),
                            (float) estimates.numberOfRelationships(),
                            (float) estimates.sizeOfRelationshipProperties()
                        },
                        K);
            }

            private static float indexScalar(List<SchemaCommand> schemaCommands, Estimates estimates) {
                return (float) (estimates.numberOfNodes() * count(schemaCommands, indexes(EntityType.NODE)))
                        + (estimates.numberOfRelationships() * count(schemaCommands, indexes(EntityType.RELATIONSHIP)));
            }

            private static long count(List<SchemaCommand> commands, Predicate<SchemaCommand> filter) {
                return commands.stream().filter(filter).count();
            }

            private static Predicate<SchemaCommand> indexes(EntityType type) {
                return command -> {
                    if (command instanceof IndexCommand.Create create) {
                        return create.entityType() == type;
                    } else if (command instanceof ConstraintCommand.Create constraint) {
                        return constraint.entityType() == type && constraint.hasBackingIndex();
                    }
                    return false;
                };
            }
        };
    }

    private static Directory createIndex() throws IOException {
        var directory = new ByteBuffersDirectory();
        try (var writer = new IndexWriter(directory, new IndexWriterConfig())) {
            loadBlockDbData(writer);
            writer.commit();
        }

        return directory;
    }

    private static void loadBlockDbData(IndexWriter writer) throws IOException {
        try (var resource =
                new BufferedReader(new InputStreamReader(HardwareKNN.class.getResourceAsStream("block.db.csv")))) {
            // skip the header
            var line = resource.readLine();
            assert line.equals(BLOCK_DB_CSV_HEADERS)
                    : "Must have the columns '%s' but was '%s'".formatted(BLOCK_DB_CSV_HEADERS, line);
            // now read the data into the index
            while ((line = resource.readLine()) != null) {
                var fields = line.split(",");

                var hardwareSpec = fields[0];
                var vector = new float[] {
                    Float.parseFloat(fields[1]),
                    Float.parseFloat(fields[2]),
                    Float.parseFloat(fields[3]),
                    Float.parseFloat(fields[4]),
                    Float.parseFloat(fields[5])
                };

                var doc = new Document();
                doc.add(new StringField(SIZE, hardwareSpec, Field.Store.YES));
                doc.add(new KnnFloatVectorField(SIZE_VECTOR, vector, VectorSimilarityFunction.EUCLIDEAN));
                writer.addDocument(doc);
            }
        }
    }
}
