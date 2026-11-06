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
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.NO_INDICATOR_LISTENER;

import java.io.DataInputStream;
import java.io.EOFException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.scheduler.JobSchedulerExtension;
import org.neo4j.test.extension.Inject;

/**
 * End-to-end test that {@link NodeIdMappingStep} (producer) and {@link CsvNodePropertyColumnReader#processFromNodeMarker}
 * (consumer) agree on the byte/separator/line state encoded in each {@link RelationshipsToImportLater.NodeMarker} —
 * including across stitched chunk boundaries and across multiple files in a {@link FileGroup}.
 */
@ExtendWith(JobSchedulerExtension.class)
class CsvPropertyColumnReaderIT extends AbstractCsvReaderTestBase {

    private static final Charset ENCODING = StandardCharsets.UTF_8;
    private static final int CHUNK_SIZE = 36;

    @Inject
    private JobScheduler jobScheduler;

    @Test
    void shouldRoundTripNodeMarkersAcrossStitchedChunksAndMultipleFiles() throws Exception {
        // GIVEN a FileGroup of three CSV files. Only file 0 has the header. Row widths are chosen so each file
        // sees a different stitching width with chunkSize=36:
        //   file 0 — header + 20 rows of 5 bytes ("01,A\n" .. "20,T\n"); chunks 1+ leave 1-byte leftover.
        //   file 1 — 12 rows of 8 bytes ("01,AAAA\n" .. "12,LLLL\n"); chunks 0–1 leave 4-byte leftover.
        //   file 2 — 8 rows of 10 bytes ("01,AAAAAA\n" .. "08,HHHHHH\n"); chunks 0–1 leave 6-byte leftover.
        // 40 nodes total, split into 4 ranges of 10 nodes.
        FileSystemAbstraction fs = directory.getFileSystem();
        Path file0 = Files.writeString(directory.file("file0.csv"), generateFile0(), ENCODING);
        Path file1 = Files.writeString(directory.file("file1.csv"), generateFile1(), ENCODING);
        Path file2 = Files.writeString(directory.file("file2.csv"), generateFile2(), ENCODING);

        Configuration csvConfig =
                Configuration.newBuilder().withBufferSize(CHUNK_SIZE).build();
        NodeIdMappingStepTest.CsvSetup setup =
                NodeIdMappingStepTest.buildCsvInput(directory, csvConfig, IdType.STRING, file0, file1, file2);
        NodeIdRange nodeIdRange = NodeIdRange.fromNumRanges(40, 4);

        try (NodeIdMappingStep step = NodeIdMappingStepTest.buildStep(
                        jobScheduler,
                        setup,
                        Collector.EMPTY,
                        ProgressMonitorFactory.NONE,
                        nodeIdRange.numNodesPerRange());
                var ignored = step.doIdMapping(NO_INDICATOR_LISTENER)) {

            // Collect markers in emission order: walk range files 0..3 and read each file's markers (which are
            // appended by the producer in emission order).
            List<RelationshipsToImportLater.NodeMarker> markers = new ArrayList<>();
            for (int rangeIdx = 0; rangeIdx < nodeIdRange.numRanges(); rangeIdx++) {
                @SuppressWarnings("resource")
                var rangePath = setup.filesDataManager().nodeMarker(rangeIdx);
                try (DataInputStream in = new DataInputStream(fs.openAsInputStream(rangePath))) {
                    while (true) {
                        try {
                            markers.add(RelationshipsToImportLater.NodeMarker.read(in));
                        } catch (EOFException eof) {
                            break;
                        }
                    }
                }
            }
            // 5 markers in emission order: file 0 row 1, file 0 row 11, file 1 row 1, file 1 row 11, file 2 row 1.
            assertThat(markers).hasSize(5);

            // WHEN replaying each marker through CsvPropertyColumnReader with the same chunk size. The reader resumes
            // at the marker and reads until shouldStop returns true or EOF. To mimic the intended production
            // interaction, we bound each replay with a shouldStop predicate that stops once we've read the rows
            // between this marker and the next same-file marker (based on their lineNumber gap). When the next marker
            // is in a different file (or there is none) the read runs to EOF.
            CsvNodePropertyColumnReader reader = CsvNodePropertyColumnReader.create(
                    fs,
                    true,
                    ENCODING,
                    setup.csvInput().headersByPath(),
                    Collections.emptyMap(),
                    csvConfig,
                    IdType.STRING,
                    Collector.EMPTY);
            FileGroup.NumberedFile[] files = setup.fileGroup().files();

            record Slice(int fileIdx, int firstRow, int lastRow) {}
            List<Slice> expectedSlices = List.of(
                    new Slice(0, 1, 10), //  M1 -> M2: rows 1–10 of file 0
                    new Slice(0, 11, 20), // M2 -> M3 (diff file): rest of file 0
                    new Slice(1, 1, 10), //  M3 -> M4: rows 1–10 of file 1 (crosses stitched chunk boundaries)
                    new Slice(1, 11, 12), // M4 -> M5 (diff file): rest of file 1, starting at stitched chunk 2
                    new Slice(2, 1, 8)); //  M5 -> EOF (diff file): all of file 2

            // THEN every replay visits the expected rows.
            for (int i = 0; i < markers.size(); i++) {
                RelationshipsToImportLater.NodeMarker nodeMarker = markers.get(i);
                RelationshipsToImportLater.NodeMarker nextNodeMarker =
                        i + 1 < markers.size() ? markers.get(i + 1) : null;
                boolean stopAtNextMarker = nextNodeMarker != null && nextNodeMarker.fileId() == nodeMarker.fileId();
                long rowsUntilNextMarker = stopAtNextMarker ? nextNodeMarker.lineNumber() - nodeMarker.lineNumber() : 0;
                NodeRowCollectingVisitor visitor = new NodeRowCollectingVisitor();
                reader.processFromNodeMarker(
                        files[nodeMarker.fileId()],
                        nodeMarker,
                        visitor,
                        () -> stopAtNextMarker && visitor.rowProps.size() >= rowsUntilNextMarker);

                Slice slice = expectedSlices.get(i);
                int expectedSize = slice.lastRow() - slice.firstRow() + 1;
                assertThat(visitor.rowProps).as("replay %d visited rows", i).hasSize(expectedSize);
                for (int r = 0; r < expectedSize; r++) {
                    int rowNumber = slice.firstRow() + r;
                    assertRowHasKeyValues(visitor.rowProps.get(r))
                            .as("replay %d row %d (file %d row %d)", i, r, slice.fileIdx(), rowNumber)
                            .containsEntry("id", String.format("%02d", rowNumber))
                            .containsEntry("name", expectedName(slice.fileIdx(), rowNumber));
                }
            }
        }
    }

    private static String generateFile0() {
        StringBuilder sb = new StringBuilder("id:ID,name\n");
        for (int i = 1; i <= 20; i++) {
            sb.append(String.format("%02d,%c\n", i, 'A' + i - 1));
        }
        return sb.toString();
    }

    private static String generateFile1() {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= 12; i++) {
            char c = (char) ('A' + i - 1);
            sb.append(String.format("%02d,%s\n", i, String.valueOf(c).repeat(4)));
        }
        return sb.toString();
    }

    private static String generateFile2() {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= 8; i++) {
            char c = (char) ('A' + i - 1);
            sb.append(String.format("%02d,%s\n", i, String.valueOf(c).repeat(6)));
        }
        return sb.toString();
    }

    private static String expectedName(int fileIdx, int rowNumber) {
        char c = (char) ('A' + rowNumber - 1);
        int repeat =
                switch (fileIdx) {
                    case 0 -> 1;
                    case 1 -> 4;
                    case 2 -> 6;
                    default -> throw new IllegalStateException("Unexpected file index " + fileIdx);
                };
        return String.valueOf(c).repeat(repeat);
    }
}
