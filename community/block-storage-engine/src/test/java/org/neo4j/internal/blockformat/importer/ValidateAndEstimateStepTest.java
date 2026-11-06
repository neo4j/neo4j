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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mockConstruction;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.data;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.nodeAndRelInput;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.nodeInput;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.relFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.singleFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.writeLines;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.internal.batchimport.input.HeaderException;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@TestDirectoryExtension
@ExtendWith(PageCacheSupportExtension.class)
class ValidateAndEstimateStepTest {

    private static final Charset ENCODING = StandardCharsets.UTF_8;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Test
    void shouldCalculateCorrectEstimates() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL,name:int,monkeys:int,age:int", "1,Person,1,1,1", "2,Person,2,2,2");
        Path relFile = directory.file("rels.csv");
        writeLines(relFile, ":START_ID,:END_ID,:TYPE,since:int", "1,2,KNOWS,2020");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            var result = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput)
                    .validateAndEstimate();
            var e = result.estimates();
            assertThat(e.numberOfNodes()).isEqualTo(2);
            assertThat(e.numberOfRelationships()).isEqualTo(1);
            assertThat(e.numberOfNodeLabels()).isEqualTo(2);
            // Property counts and sizes derive from BlockPropertySizeCalculator (best/worst-case average per value,
            // plus 2 bytes of overhead and 3 bytes per value) with propertyPreAllocateRounding/2 added to each size.
            assertThat(e.numberOfNodeProperties()).isEqualTo(6);
            assertThat(e.numberOfRelationshipProperties()).isEqualTo(1);
            var sizeCalculator = new BlockPropertySizeCalculator();
            long nodeRowPropertySize =
                    sizeCalculator.calculateSize(List.of(Values.intValue(1), Values.intValue(1), Values.intValue(1)));
            long relRowPropertySize = sizeCalculator.calculateSize(List.of(Values.intValue(2020)));
            assertThat(e.sizeOfNodeProperties()).isEqualTo(2 * nodeRowPropertySize);
            assertThat(e.sizeOfRelationshipProperties()).isEqualTo(relRowPropertySize);
        }
    }

    @Test
    void shouldReturnHeadersByPathForAllInputFiles() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL,name", "1,Person,Alice");
        Path relFile = directory.file("rels.csv");
        writeLines(relFile, ":START_ID,:END_ID,:TYPE", "1,2,KNOWS");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            var result = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput)
                    .validateAndEstimate();
            assertThat(result.headersByPath())
                    .as("headers are returned for every node and relationship input file")
                    .containsKeys(nodeFile, relFile);
        }
    }

    @Test
    void shouldAutoDetectIntegerIdType() throws IOException {
        // This case cannot distinguish detection from the input's INTEGER default; shouldAutoDetectStringIdType can.
        Path intIdFile = directory.file("nodes-int.csv");
        writeLines(intIdFile, ":ID,name", "1,Alice", "2,Bob");
        try (CsvInput csvInput = nodeInput(data(intIdFile))) {
            var result = step(singleFileGroup(intIdFile), Map.of(), csvInput).validateAndEstimate();
            assertThat(result.validatedHeaders().idType())
                    .as("a single long-castable :ID column is detected as INTEGER")
                    .isEqualTo(IdType.INTEGER);
        }
    }

    @Test
    void shouldAutoDetectStringIdType() throws IOException {
        // A :ID column declaring a string id-type is detected as STRING, overriding the input's INTEGER default.
        Path stringIdFile = directory.file("nodes-string.csv");
        writeLines(stringIdFile, ":ID{id-type:string},name", "alice,Alice", "bob,Bob");
        try (CsvInput csvInput = nodeInput(data(stringIdFile))) {
            var result = step(singleFileGroup(stringIdFile), Map.of(), csvInput).validateAndEstimate();
            assertThat(result.validatedHeaders().idType())
                    .as("a non-long-castable :ID column is detected as STRING despite the INTEGER default")
                    .isEqualTo(IdType.STRING);
        }
    }

    @Test
    void shouldDelimitIdsWhenCompositeIdsAreReferredToByMultipleColumns() throws IOException {
        Path nodeFile = directory.file("nodes-composite-multi-ref.csv");
        writeLines(nodeFile, "id1:ID(g1),id2:ID(g1),:LABEL", "a,b,Person", "c,d,Person");
        Path relFile = directory.file("rels-composite-multi-ref.csv");
        writeLines(relFile, ":START_ID(g1),:START_ID(g1),:END_ID(g1),:END_ID(g1),:TYPE", "a,b,c,d,KNOWS");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.STRING)) {
            var result = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput)
                    .validateAndEstimate();
            assertThat(result.validatedHeaders().delimitIds())
                    .as(
                            "composite :ID columns referred to by matching multiple :START_ID/:END_ID columns require delimiting")
                    .isTrue();
        }
    }

    @Test
    void shouldNotDelimitIdsWhenCompositeIdsAreReferredToBySingleColumn() throws IOException {
        Path nodeFile = directory.file("nodes-composite-single-ref.csv");
        writeLines(nodeFile, "id1:ID(g1),id2:ID(g1),:LABEL", "a,b,Person", "c,d,Person");
        Path relFile = directory.file("rels-composite-single-ref.csv");
        writeLines(relFile, ":START_ID(g1),:END_ID(g1),:TYPE", "a+b,c+d,KNOWS");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.STRING)) {
            var result = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput)
                    .validateAndEstimate();
            assertThat(result.validatedHeaders().delimitIds())
                    .as("a single :START_ID/:END_ID column already carries the delimited composite id")
                    .isFalse();
        }
    }

    @Test
    void shouldNotDelimitIdsWithSingleIdColumn() throws IOException {
        Path nodeFile = directory.file("nodes-single-id.csv");
        writeLines(nodeFile, ":ID,:LABEL,name", "1,Person,Alice", "2,Person,Bob");
        Path relFile = directory.file("rels-single-id.csv");
        writeLines(relFile, ":START_ID,:END_ID,:TYPE", "1,2,KNOWS");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            var result = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput)
                    .validateAndEstimate();
            assertThat(result.validatedHeaders().delimitIds())
                    .as("a single :ID column never needs delimiting")
                    .isFalse();
        }
    }

    @Test
    void shouldFailOnInvalidHeader() throws IOException {
        // A relationship header without a :END_ID column fails header validation.
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,name", "1,Alice");
        Path relFile = directory.file("rels.csv");
        writeLines(relFile, ":START_ID,:TYPE", "1,KNOWS");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            var step = step(singleFileGroup(nodeFile), relFileGroup(relFile), csvInput);
            assertThatThrownBy(step::validateAndEstimate)
                    .as("a relationship header missing a :END_ID column must fail header validation")
                    .isInstanceOf(HeaderException.class)
                    .hasMessageContaining("Missing header of type END_ID");
        }
    }

    @Test
    void shouldSampleDataFilesWithSamplingReadsEnabled() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL,name", "1,Person,Alice", "2,Person,Bob");
        var estimatorConfig = new AtomicReference<org.neo4j.csv.reader.Configuration>();
        try (CsvInput csvInput = nodeInput(data(nodeFile));
                var estimators = mockConstruction(
                        ImportEstimator.class,
                        (mock, context) -> estimatorConfig.set((org.neo4j.csv.reader.Configuration)
                                context.arguments().get(3)))) {
            new ValidateAndEstimateStep(
                            fs,
                            org.neo4j.batchimport.api.Configuration.DEFAULT,
                            ENCODING,
                            singleFileGroup(nodeFile),
                            Map.of(),
                            csvInput.headerExtractor())
                    .validateAndEstimate();
        }

        assertThat(estimatorConfig.get().readIsForSampling())
                .as("the estimator must sample data files with sampling reads enabled")
                .isTrue();
    }

    private ValidateAndEstimateStep step(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            CsvInput csvInput) {
        return new ValidateAndEstimateStep(
                fs,
                org.neo4j.batchimport.api.Configuration.DEFAULT,
                ENCODING,
                nodeFileGroups,
                relationshipFileGroups,
                csvInput.headerExtractor());
    }
}
