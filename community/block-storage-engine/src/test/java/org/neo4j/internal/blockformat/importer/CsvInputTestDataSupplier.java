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

import static org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatNodeFileHeader;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatRelationshipFileHeader;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntityDecorators;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.batchimport.input.csv.DataFactory;
import org.neo4j.internal.helpers.collection.Iterables;

/**
 * Shared CSV-input fixtures (files, data factories, {@link CsvInput} and file-group maps) for importer tests,
 * all using resumable buffer sizes and no monitors, so tests only vary their data and assertions.
 */
final class CsvInputTestDataSupplier {
    static final Charset ENCODING = StandardCharsets.UTF_8;

    private CsvInputTestDataSupplier() {}

    static Path writeLines(Path path, String... lines) throws IOException {
        StringBuilder content = new StringBuilder();
        for (String line : lines) {
            content.append(line).append('\n');
        }
        return Files.writeString(path, content.toString());
    }

    static Iterable<DataFactory> data(Path path) {
        return Iterables.iterable(DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, path));
    }

    static Iterable<DataFactory> data(List<Path> paths) {
        List<DataFactory> factories = new ArrayList<>(paths.size());
        for (Path path : paths) {
            factories.add(DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, path));
        }
        return factories;
    }

    static CsvInput nodeInput(Iterable<DataFactory> nodeData) {
        return nodeInput(nodeData, IdType.INTEGER);
    }

    static CsvInput nodeInput(Iterable<DataFactory> nodeData, IdType idType) {
        return new CsvInput(
                nodeData,
                defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                defaultFormatRelationshipFileHeader(),
                idType,
                resumableCommasConfig(),
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE);
    }

    static CsvInput nodeAndRelInput(Path nodeFile, Path relFile, IdType idType) {
        return new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                idType,
                resumableCommasConfig(),
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE);
    }

    static Map<Set<String>, List<FileGroup>> singleFileGroup(Path nodeFile) {
        return Map.of(Set.of(), List.of(new FileGroup(new NumberedFile(0, nodeFile))));
    }

    static Map<String, List<FileGroup>> relFileGroup(Path relFile) {
        return Map.of("KNOWS", List.of(new FileGroup(new NumberedFile(0, relFile))));
    }

    record LargeNodeFile(Path file, int rowCount, int rowBytes) {}

    /**
     * Writes a ~1.2 MiB node CSV of uniform fixed-width rows, past the ~1 MiB sampling budget, so the sampler
     * extrapolates; the uniform row width keeps the extrapolated estimate exact.
     */
    static LargeNodeFile writeLargeNodeFile(Path file) throws IOException {
        String rowFormat = "%07d,Range%06d,node%07d%n";
        int rowBytes = rowFormat.formatted(0, 0, 0).getBytes(ENCODING).length;
        int rowCount = Math.round(CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE * 1.2f / rowBytes);
        StringBuilder csv = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < rowCount; i++) {
            csv.append(rowFormat.formatted(i, i / 4, i));
        }
        Files.writeString(file, csv.toString());
        return new LargeNodeFile(file, rowCount, rowBytes);
    }

    private static Configuration resumableCommasConfig() {
        return Configuration.COMMAS.toBuilder()
                .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                .build();
    }
}
