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
package org.neo4j.internal.blockformat;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.VectorValue;

public class BlockCommandSerializationGloriousFuture extends BlockCommandSerializationV2026_11 {
    static final BlockCommandSerializationGloriousFuture INSTANCE =
            new BlockCommandSerializationGloriousFuture(KernelVersion.GLORIOUS_FUTURE);

    private static final int NULL_STRING_LENGTH = -1;

    protected BlockCommandSerializationGloriousFuture(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    public GraphUpdates.VersionCustomizations versionCustomizations() {
        return GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
    }

    @Override
    protected byte vectorCoordinateTypeCode(Vector.CoordinateType coordinateType) {
        return VectorValue.vectorCoordinateTypeCode(coordinateType);
    }

    @Override
    protected Vector.CoordinateType vectorCoordinateType(byte coordinateType) {
        return VectorValue.vectorCoordinateType(coordinateType);
    }

    @Override
    protected void writeSchemaRuleValue(WritableChannel channel, Value value) throws IOException {
        PropertyValueFormat format =
                new PropertyValueFormat(-1, null, versionCustomizations(), PropertyValueFormat.FORMAT_FLAG_STANDALONE);
        format.prepare(new WritableChannelBlockWriter(channel));
        value.writeTo(format);
    }

    @Override
    protected Value readSchemaRuleValue(ReadableChannel channel) throws IOException {
        try {
            return PropertyValueFormat.readStandalone(new ReadableChannelBlockReader(channel));
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    @Override
    public BlockCommand.OntologyCommand readOntologyCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        var before = readNullableString(channel);
        var after = readNullableString(channel);
        return BlockCommand.OntologyCommand.create(this, before, after, memoryTracker);
    }

    @Override
    public void writeOntologyCommand(WritableChannel channel, BlockCommand.OntologyCommand command) throws IOException {
        channel.put(BlockCommandType.ONTOLOGY_COMMAND.type());
        writeNullableString(channel, command.before);
        writeNullableString(channel, command.after);
    }

    private static void writeNullableString(WritableChannel channel, String value) throws IOException {
        if (value == null) {
            channel.putInt(NULL_STRING_LENGTH);
            return;
        }
        var bytes = value.getBytes(UTF_8);
        channel.putInt(bytes.length);
        channel.put(bytes, bytes.length);
    }

    private static String readNullableString(ReadableChannel channel) throws IOException {
        int length = channel.getInt();
        if (length == NULL_STRING_LENGTH) {
            return null;
        }
        if (length < 0) {
            throw new IOException("Invalid ontology string length " + length);
        }
        var bytes = new byte[length];
        channel.get(bytes, length);
        return new String(bytes, UTF_8);
    }
}
