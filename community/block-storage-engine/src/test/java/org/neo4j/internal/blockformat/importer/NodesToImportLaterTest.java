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
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.importer.RelationshipsToImportLaterTest.asInputProperties;
import static org.neo4j.io.ByteUnit.kibiBytes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@EphemeralTestDirectoryExtension
@RandomSupportExtension
class NodesToImportLaterTest {

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    @ParameterizedTest
    @MethodSource("nodeProperties")
    void shouldWriteAndReadNodes(List<InputProperty> properties) throws IOException {
        int maxNodeId = 10_000;
        int numRanges = 10;
        var groups = new Groups();
        var group = groups.getOrCreate("g");
        try (var store = new NodesToImportLater(
                fs,
                directory.file("nodes"),
                SUPPORT_EVERYTHING,
                NodeIdRange.fromNumRangesUnchecked(maxNodeId, numRanges),
                groups,
                (int) kibiBytes(100),
                EmptyMemoryTracker.INSTANCE)) {
            // given
            Set<NodeData> expectedNodeData = new HashSet<>();
            int writeCount = 1_000;

            // when
            try (var writer = store.newWriter()) {
                for (int i = 0; i < writeCount; i++) {
                    Object inputId = inputId(i);
                    var inputGroup = inputId != null ? group : null;
                    long nodeId = random.nextBoolean() ? random.nextLong(maxNodeId) : BlockConstants.NULL;
                    var addedLabels = randomLabels();
                    var removedLabels = randomLabels();
                    var nodeData = write(
                            writer,
                            ApplicationMode.CREATE,
                            inputId,
                            inputGroup,
                            nodeId,
                            properties,
                            addedLabels,
                            removedLabels);
                    expectedNodeData.add(nodeData);
                }
            }

            // then
            try (var reader = store.readAll();
                    var chunk = reader.newChunk()) {
                Set<NodeData> readNodeData = new HashSet<>();
                while (reader.next(chunk)) {
                    var entity = new InputEntity();
                    while (chunk.next(entity)) {
                        readNodeData.add(asNodeData(entity));
                    }
                }
                assertThat(readNodeData).isEqualTo(expectedNodeData);
            }
        }
    }

    @Test
    void shouldEncodeLargerVolumeOfData() throws IOException {
        // given
        var groups = new Groups();
        List<InputProperty> properties = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            properties.add(new InputProperty(i, random.nextAlphaNumericTextValue(10, 100), random.nextBoolean()));
        }
        var addedLabels = IntSets.mutable.empty();
        var removedLabels = IntSets.mutable.empty();
        for (int i = 0; i < 10_000; i++) {
            addedLabels.add(i * 1_000);
            removedLabels.add(i * 1_000 + 1);
        }
        try (var store = new NodesToImportLater(
                fs,
                directory.file("nodes"),
                SUPPORT_EVERYTHING,
                NodeIdRange.singleRange(10),
                groups,
                (int) kibiBytes(100),
                EmptyMemoryTracker.INSTANCE)) {
            NodeData nodeData;
            var inputId = inputId(0);
            var group = inputId != null ? groups.getOrCreate("g") : null;
            try (var writer = store.newWriter()) {
                nodeData = write(
                        writer, ApplicationMode.CREATE, inputId, group, 0, properties, addedLabels, removedLabels);
            }
            try (var reader = store.readAll();
                    var chunk = reader.newChunk()) {
                assertThat(reader.next(chunk)).isTrue();
                var entity = new InputEntity();
                assertThat(chunk.next(entity)).isTrue();
                assertThat(asNodeData(entity)).isEqualTo(nodeData);
                assertThat(chunk.next(entity)).isFalse();
            }
        }
    }

    @Test
    void shouldEncodeVeryLargeValues() throws IOException {
        // given
        var groups = new Groups();
        var properties = List.of(new InputProperty(0, Values.of(new byte[1_000_000]), false));
        try (var store = new NodesToImportLater(
                fs,
                directory.file("nodes"),
                SUPPORT_EVERYTHING,
                NodeIdRange.singleRange(10),
                groups,
                (int) kibiBytes(100),
                EmptyMemoryTracker.INSTANCE)) {
            // when
            NodeData expected;
            try (var writer = store.newWriter()) {
                expected = write(
                        writer,
                        ApplicationMode.CREATE,
                        null,
                        null,
                        5,
                        properties,
                        IntSets.immutable.empty(),
                        IntSets.immutable.empty());
            }

            // then
            try (var reader = store.readAll();
                    var chunk = reader.newChunk()) {
                assertThat(reader.next(chunk)).isTrue();
                var entity = new InputEntity();
                assertThat(chunk.next(entity)).isTrue();
                assertThat(asNodeData(entity)).isEqualTo(expected);
                assertThat(chunk.next(entity)).isFalse();
            }
        }
    }

    static Stream<List<InputProperty>> nodeProperties() {
        return Stream.of(
                List.of(new InputProperty(1, Values.of("abc"), false), new InputProperty(2, Values.of(101), true)),
                List.of(
                        new InputProperty(1, Values.int8Vector((byte) 3), true),
                        new InputProperty(2, Values.int16Vector((short) 42, (short) -2), true),
                        new InputProperty(3, Values.int32Vector(3, 2, 1), true),
                        new InputProperty(4, Values.int64Vector(3, 2, 1, (long) (Integer.MAX_VALUE) + 1), true),
                        new InputProperty(5, Values.float32Vector(3, 2, 1.5f), true),
                        new InputProperty(6, Values.float64Vector(3, 2, 1.5), true)));
    }

    private NodeData write(
            NodesToImportLater.Writer writer,
            ApplicationMode mode,
            Object inputId,
            Group inputGroup,
            long nodeId,
            List<InputProperty> properties,
            IntSet addedLabels,
            IntSet removedLabels)
            throws IOException {
        writer.write(mode, inputId, inputGroup, nodeId, properties, addedLabels, removedLabels);
        return new NodeData(mode, inputId, inputGroup, nodeId, properties, addedLabels, removedLabels);
    }

    private static NodeData asNodeData(InputEntity entity) {
        return new NodeData(
                entity.applicationMode(),
                entity.objectId,
                entity.idGroup,
                entity.longId,
                asInputProperties(entity.properties),
                entity.intLabels.toSet(),
                entity.intRemovedLabels.toSet());
    }

    private Object inputId(long id) {
        return switch (random.nextInt(3)) {
            case 0 -> id;
            case 1 -> String.valueOf(id);
            default -> null;
        };
    }

    private IntSet randomLabels() {
        var labels = IntSets.mutable.empty();
        int count = random.nextInt(10);
        for (int i = 0; i < count; i++) {
            labels.add(random.nextInt(1_000));
        }
        return labels;
    }

    private record NodeData(
            ApplicationMode applicationMode,
            Object inputId,
            Group group,
            long nodeId,
            List<InputProperty> properties,
            IntSet addedLabels,
            IntSet removedLabels) {}
}
