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
import static org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatNodeFileHeader;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatRelationshipFileHeader;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.data;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.nodeAndRelInput;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.nodeInput;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.relFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.singleFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.writeLargeNodeFile;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.writeLines;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntityDecorators;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@TestDirectoryExtension
@ExtendWith(PageCacheSupportExtension.class)
class ImportEstimatorTest {

    private static final Charset ENCODING = StandardCharsets.UTF_8;
    private static final int WORKER_THREADS = 2;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Test
    void shouldExcludeBadRowsFromSample() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,name,age:int", "1,a,1", "2,b,notAnInt", "3,c,3", "4,d\"\"e,4");
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            Estimates estimates = estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput);
            // only the two fully-parseable rows are sampled: the bad-int row and the illegal-quote row are excluded
            assertThat(estimates.numberOfNodes()).isEqualTo(2);
            // Two good rows, two sampled properties each (name and age); the unnamed :ID column is not a property, and
            // the aborted rows' partially-visited properties are discarded.
            assertThat(estimates.numberOfNodeProperties()).isEqualTo(4);
        }
    }

    @Test
    void shouldCalculateCorrectEstimates() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL,name:int, monkeys:int,age:int", "1,Person,1,1,1", "2,Person,2,2,2");
        Path relFile = directory.file("rels.csv");
        writeLines(relFile, ":START_ID,:END_ID,:TYPE,since:int", "1,2,KNOWS,2020");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            Estimates e = estimate(singleFileGroup(nodeFile), relFileGroup(relFile), WORKER_THREADS, csvInput);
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
    void shouldSumSamplesAcrossMultipleFilesInGroup() throws IOException {
        Path nodeFile1 = directory.file("nodes-1.csv");
        writeLines(nodeFile1, ":ID,:LABEL,name", "1,Person,Alice", "2,Person,Bob");
        Path nodeFile2 = directory.file("nodes-2.csv");
        writeLines(nodeFile2, "3,Person,Carol", "4,Person,Dave");

        FileGroup fileGroup = new FileGroup(new NumberedFile(0, nodeFile1), new NumberedFile(1, nodeFile2));
        Map<Set<String>, List<FileGroup>> nodeFileGroups = Map.of(Set.of(), List.of(fileGroup));

        try (CsvInput csvInput = new CsvInput(
                Iterables.iterable(
                        DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, nodeFile1, nodeFile2)),
                defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                defaultFormatRelationshipFileHeader(),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            Estimates estimates = estimate(nodeFileGroups, Map.of(), WORKER_THREADS, csvInput);
            assertThat(estimates.numberOfNodes())
                    .as("node count is the sum of rows across both files in the group")
                    .isEqualTo(4);
            assertThat(estimates.numberOfNodeProperties())
                    .as("name is sampled as a property for every row, in both files")
                    .isEqualTo(4);
        }
    }

    @Test
    void shouldReturnEmptyEstimatesForEmptyInput() throws IOException {
        try (CsvInput csvInput = nodeInput(Iterables.iterable())) {
            Estimates estimates = estimate(Map.of(), Map.of(), WORKER_THREADS, csvInput);
            assertThat(estimates.numberOfNodes()).isZero();
            assertThat(estimates.numberOfRelationships()).isZero();
            assertThat(estimates.numberOfNodeProperties()).isZero();
            assertThat(estimates.numberOfRelationshipProperties()).isZero();
            assertThat(estimates.sizeOfNodeProperties()).isZero();
            assertThat(estimates.sizeOfRelationshipProperties()).isZero();
            assertThat(estimates.numberOfNodeLabels()).isZero();
        }
    }

    @Test
    void shouldCalculateRelationshipEstimatesWithZeroLabels() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL,name", "1,Person,Alice", "2,Person,Bob");
        Path relFile = directory.file("rels.csv");
        writeLines(relFile, ":START_ID,:END_ID,:TYPE", "1,2,KNOWS");

        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            Estimates estimates = estimate(singleFileGroup(nodeFile), relFileGroup(relFile), WORKER_THREADS, csvInput);
            assertThat(estimates.numberOfRelationships()).isEqualTo(1);
            assertThat(estimates.numberOfRelationshipProperties()).isZero();
            assertThat(estimates.numberOfNodeLabels())
                    .as("only node labels are counted; relationship rows contribute no labels (types)")
                    .isEqualTo(2);
        }
    }

    @Test
    void shouldCalculateSameEstimatesUsingMultipleThreads() throws IOException {
        // Sampling is split into one task per file and run on a worker pool sized by maxNumberOfWorkerThreads. More
        // workers must not change the reduced estimates, so the same files are sampled with 1 and with 4 threads.
        List<Path> nodeFiles = new ArrayList<>();
        List<FileGroup> nodeGroups = new ArrayList<>();
        for (int f = 0; f < 4; f++) {
            StringBuilder csv = new StringBuilder(":ID,:LABEL,name,age:int\n");
            for (int i = 0; i < 500; i++) {
                csv.append(f * 500 + i)
                        .append(",Person,node")
                        .append(i)
                        .append(',')
                        .append(i)
                        .append('\n');
            }
            Path nodeFile = Files.writeString(directory.file("nodes-" + f + ".csv"), csv.toString());
            nodeFiles.add(nodeFile);
            nodeGroups.add(new FileGroup(new NumberedFile(f, nodeFile)));
        }
        List<Path> relFiles = new ArrayList<>();
        List<FileGroup> relGroups = new ArrayList<>();
        for (int f = 0; f < 2; f++) {
            StringBuilder csv = new StringBuilder(":START_ID,:END_ID,:TYPE,since:int\n");
            for (int i = 0; i < 500; i++) {
                csv.append(f * 500 + i)
                        .append(',')
                        .append(f * 500 + (i + 1) % 500)
                        .append(",KNOWS,")
                        .append(2000 + i)
                        .append('\n');
            }
            Path relFile = Files.writeString(directory.file("rels-" + f + ".csv"), csv.toString());
            relFiles.add(relFile);
            relGroups.add(new FileGroup(new NumberedFile(f, relFile)));
        }
        Map<Set<String>, List<FileGroup>> nodeFileGroups = Map.of(Set.of(), nodeGroups);
        Map<String, List<FileGroup>> relationshipFileGroups = Map.of("KNOWS", relGroups);

        Estimates singleThreaded = estimates(nodeFileGroups, relationshipFileGroups, 1, nodeFiles, relFiles);
        Estimates multiThreaded = estimates(nodeFileGroups, relationshipFileGroups, 4, nodeFiles, relFiles);

        assertThat(multiThreaded)
                .as("estimates must not depend on the number of sampling worker threads")
                .isEqualTo(singleThreaded);
    }

    @Test
    void shouldExtrapolateEstimatesForLargeFile() throws IOException {
        // The sampler reads at most CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE (~1 MiB) per file; a file far larger than
        // that must be scaled up to the whole file size rather than reported as the raw sample. writeLargeNodeFile
        // generates rows at a fixed byte width, so byte-based extrapolation is near-exact here (real CSV rows vary in
        // width, which is why this is only an estimate in production).
        var largeNodeFile = writeLargeNodeFile(directory.file("large-nodes.csv"));
        Path nodeFile = largeNodeFile.file();

        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            Estimates estimates = estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput);
            // The read position advances a whole buffer chunk at a time, so at most one extra chunk past the sample
            // budget can be read; that bounds the number of rows actually sampled.
            long sampledRowsUpperBound = (CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE + DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                    / largeNodeFile.rowBytes();
            assertThat(estimates.numberOfNodes())
                    .as("estimate is extrapolated beyond the ~1 MiB sampled portion")
                    .isGreaterThan(sampledRowsUpperBound);
            assertWithinOnePercent(
                    estimates.numberOfNodes(),
                    largeNodeFile.rowCount(),
                    "uniform rows extrapolate to within 1% of the true row count");
        }
    }

    @ParameterizedTest
    @EnumSource(Compression.class)
    void shouldEstimateCompressedFileLikeLegacyInput(Compression compression) throws IOException {
        int rowCount = 10_000;
        StringBuilder csv = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < rowCount; i++) {
            csv.append(i).append(",Person,Alice\n");
        }
        Path nodeFile = writeCompressed(compression, "nodes.csv", csv.toString());

        long legacyEstimate;
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            legacyEstimate = csvInput.validateAndEstimate(new BlockPropertySizeCalculator(), WORKER_THREADS)
                    .numberOfNodes();
        }

        Estimates estimates;
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            estimates = estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput);
        }

        assertWithinOnePercent(
                legacyEstimate,
                rowCount,
                "the legacy sampler estimates the nodes in a " + compression + " compressed file");
        assertWithinOnePercent(
                estimates.numberOfNodes(),
                rowCount,
                "the estimate for a " + compression
                        + " compressed file must be within 1 % of the legacy sampler estimate");
    }

    @ParameterizedTest
    @EnumSource(Compression.class)
    void shouldExtrapolateCompressedFileLargerThanSample(Compression compression) throws IOException {
        // Once decompressed, the file is larger than the ~1 MiB sampling budget, so its decompressed size is
        // unknown when sampling stops and must be derived from the observed compression ratio.
        String rowFormat = "%07d,Person,node%07d";
        int rowBytes = rowFormat.formatted(0, 0).getBytes(ENCODING).length + 1;
        int rowCount = Math.round(CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE * 1.2f / rowBytes);
        StringBuilder csv = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < rowCount; i++) {
            csv.append(rowFormat.formatted(i, i)).append('\n');
        }
        Path nodeFile = writeCompressed(compression, "large-nodes.csv", csv.toString());

        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            Estimates estimates = estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput);
            assertWithinOnePercent(
                    estimates.numberOfNodes(),
                    rowCount,
                    "a compressed file whose decompressed size is not yet known must still be extrapolated");
        }
    }

    @Test
    void shouldExtrapolateConcatenatedGzipFileLargerThanSample() throws IOException {
        // Concatenated gzip members, e.g. `cat part*.gz > all.csv.gz`, reset the inflater at every member
        // boundary; the observed compression ratio must cover the whole sampled prefix, not only the last member.
        String rowFormat = "%07d,Person,node%07d";
        int rowsPerMember = 11_000;
        int memberCount = 6;
        Path nodeFile = directory.file("concatenated-nodes.csv.gz");
        try (var out = fs.openAsOutputStream(nodeFile, false)) {
            for (int member = 0; member < memberCount; member++) {
                var memberBytes = new ByteArrayOutputStream();
                try (var gzip = new GZIPOutputStream(memberBytes)) {
                    if (member == 0) {
                        gzip.write(":ID,:LABEL,name\n".getBytes(ENCODING));
                    }
                    for (int i = 0; i < rowsPerMember; i++) {
                        int id = member * rowsPerMember + i;
                        gzip.write((rowFormat.formatted(id, id) + "\n").getBytes(ENCODING));
                    }
                }
                out.write(memberBytes.toByteArray());
            }
        }

        int rowCount = rowsPerMember * memberCount;
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            Estimates estimates = estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput);
            assertWithinOnePercent(
                    estimates.numberOfNodes(),
                    rowCount,
                    "a concatenated gzip file must be extrapolated over all its members");
        }
    }

    /**
     * Asserts that {@code actual} is within 1% of {@code expected}: every estimate here is either exact (the whole
     * file was sampled) or extrapolated from uniform rows by an observed compression ratio, and 1% covers both.
     */
    private static void assertWithinOnePercent(long actual, long expected, String description) {
        long tolerance = expected / 100;
        assertThat(actual).as(description).isBetween(expected - tolerance, expected + tolerance);
    }

    private Path writeCompressed(Compression compression, String fileName, String content) throws IOException {
        Path file = directory.file(fileName + "." + compression.extension());
        byte[] bytes = content.getBytes(ENCODING);
        switch (compression) {
            case GZIP -> {
                try (var out = new GZIPOutputStream(fs.openAsOutputStream(file, false))) {
                    out.write(bytes);
                }
            }
            case ZIP -> {
                try (var out = new ZipOutputStream(fs.openAsOutputStream(file, false))) {
                    out.putNextEntry(new ZipEntry("data.csv"));
                    out.write(bytes);
                    out.closeEntry();
                }
            }
        }
        return file;
    }

    private enum Compression {
        GZIP("gz"),
        ZIP("zip");

        private final String extension;

        Compression(String extension) {
            this.extension = extension;
        }

        String extension() {
            return extension;
        }
    }

    @Test
    void shouldFailOnMissingFile() throws IOException {
        Path missingNodeFile = directory.file("missing-nodes.csv");
        try (CsvInput csvInput = nodeInput(data(missingNodeFile))) {
            assertThatThrownBy(() -> estimate(singleFileGroup(missingNodeFile), Map.of(), WORKER_THREADS, csvInput))
                    .as("a file group pointing at a nonexistent file must fail with an IOException")
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void shouldFailOnUnclosedQuoteAtEndOfFile() throws IOException {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), ":ID,name\n1,\"unclosed");
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            assertThatThrownBy(() -> estimate(singleFileGroup(nodeFile), Map.of(), WORKER_THREADS, csvInput))
                    .as("an unterminated quoted field must surface the CsvStream validation failure as-is")
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void shouldFailOnMissingRelationshipFile() throws IOException {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), ":ID,name\n1,Alice");
        Path missingRelFile = directory.file("missing-rels.csv");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, missingRelFile, IdType.INTEGER)) {
            assertThatThrownBy(() ->
                            estimate(singleFileGroup(nodeFile), relFileGroup(missingRelFile), WORKER_THREADS, csvInput))
                    .as("a relationship file group pointing at a nonexistent file must fail with an IOException")
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void shouldFailOnUnclosedQuoteAtEndOfRelationshipFile() throws IOException {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), ":ID,name\n1,Alice");
        Path relFile = Files.writeString(directory.file("rels.csv"), ":START_ID,:END_ID,:TYPE\n1,2,\"unclosed");
        try (CsvInput csvInput = nodeAndRelInput(nodeFile, relFile, IdType.INTEGER)) {
            assertThatThrownBy(
                            () -> estimate(singleFileGroup(nodeFile), relFileGroup(relFile), WORKER_THREADS, csvInput))
                    .as("an unterminated quoted field in a relationship file must surface the CsvStream validation "
                            + "failure as-is")
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void shouldNotCountRowLabelsDuplicatedWithFileGroupLabels() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        writeLines(nodeFile, ":ID,:LABEL", "1,Person", "2,Person");

        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            Estimates estimates = estimate(
                    Map.of(Set.of("Person"), List.of(new FileGroup(new NumberedFile(0, nodeFile)))),
                    Map.of(),
                    WORKER_THREADS,
                    csvInput);
            assertThat(estimates.numberOfNodeLabels())
                    .as("a row label equal to its file group's label counts once")
                    .isEqualTo(2);
        }
    }

    private Estimates estimate(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            int workerThreads,
            CsvInput csvInput)
            throws IOException {
        var validatedHeaders = csvInput.headerExtractor().extractHeadersAndValidate();
        return new ImportEstimator(
                        fs, workerThreads, ENCODING, csvInput.headerExtractor().samplingConfig())
                .estimate(validatedHeaders, nodeFileGroups, relationshipFileGroups);
    }

    private Estimates estimates(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            int workerThreads,
            List<Path> nodeFiles,
            List<Path> relationshipFiles)
            throws IOException {
        try (CsvInput csvInput = new CsvInput(
                data(nodeFiles),
                defaultFormatNodeFileHeader(),
                data(relationshipFiles),
                defaultFormatRelationshipFileHeader(),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            return estimate(nodeFileGroups, relationshipFileGroups, workerThreads, csvInput);
        }
    }
}
