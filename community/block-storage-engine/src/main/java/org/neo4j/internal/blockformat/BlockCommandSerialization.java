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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_LONG_ARRAY;

import java.io.IOException;
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.internal.blockformat.BlockCommand.LabelToken;
import org.neo4j.internal.blockformat.BlockCommand.NodeCount;
import org.neo4j.internal.blockformat.BlockCommand.PropertyKeyToken;
import org.neo4j.internal.blockformat.BlockCommand.RelationshipCount;
import org.neo4j.internal.blockformat.BlockCommand.RelationshipTypeToken;
import org.neo4j.internal.blockformat.BlockCommand.Schema;
import org.neo4j.internal.blockformat.BlockCommand.UpgradeCommand;
import org.neo4j.internal.blockformat.indexcommand.IndexCommandSerialization;
import org.neo4j.internal.blockformat.indexcommand.IndexUpdateCommand;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.BaseCommandReader;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.wal.LogPositionAwareChannel;

public abstract class BlockCommandSerialization extends BaseCommandReader implements IndexCommandSerialization {
    private final KernelVersion kernelVersion;

    BlockCommandSerialization(KernelVersion kernelVersion) {
        this.kernelVersion = kernelVersion;
    }

    @Override
    public KernelVersion kernelVersion() {
        return kernelVersion;
    }

    @Override
    public final StorageCommand read(byte blockCommandType, ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        return switch (BlockCommandType.COMMAND_TYPE_ARRAY.get(blockCommandType)) {
            case NODE_COMMAND -> readNodeCommand(channel, memoryTracker);
            case RELATIONSHIPS_COMMAND -> readRelationshipsCommand(channel, memoryTracker);
            case LABEL_TOKEN -> readLabelTokenCommand(channel, memoryTracker);
            case RELATIONSHIP_TYPE_TOKEN -> readRelationshipTypeTokenCommand(channel, memoryTracker);
            case PROPERTY_KEY_TOKEN -> readPropertyKeyTokenCommand(channel, memoryTracker);
            case SCHEMA -> readSchemaCommand(channel, memoryTracker);
            case NODE_COUNT -> readNodeCountCommand(channel, memoryTracker);
            case RELATIONSHIP_COUNT -> readRelationshipCountCommand(channel, memoryTracker);
            case UPGRADE_COMMAND -> readUpgradeCommand(channel, memoryTracker);
            case BLOCK_ENRICHMENT_COMMAND -> readEnrichmentCommand(channel, memoryTracker);
            case BLOCK_INDEX_UPDATE_COMMAND_TYPE -> readIndexUpdateCommand(channel);
            case VECTOR_STORE_CREATE_COMMAND -> readVectorStoreCreateCommand(channel, memoryTracker);
            case ONTOLOGY_COMMAND -> readOntologyCommand(channel, memoryTracker);
            case GHOST_WRITE -> readGhostWrite(channel, memoryTracker);
            case null -> throw unknownCommandType(blockCommandType, channel);
        };
    }

    protected NodeCommand readNodeCommand(ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeNodeCommand(WritableChannel channel, NodeCommand command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected RelationshipsCommand readRelationshipsCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeRelationshipsCommand(WritableChannel channel, RelationshipsCommand command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected LabelToken readLabelTokenCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeLabelTokenCommand(WritableChannel channel, LabelToken command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected RelationshipTypeToken readRelationshipTypeTokenCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeRelationshipTypeTokenCommand(WritableChannel channel, RelationshipTypeToken command)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected PropertyKeyToken readPropertyKeyTokenCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writePropertyKeyTokenCommand(WritableChannel channel, PropertyKeyToken command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected Schema readSchemaCommand(ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeSchemaCommand(WritableChannel channel, Schema command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected NodeCount readNodeCountCommand(ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeNodeCountCommand(WritableChannel channel, NodeCount command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected RelationshipCount readRelationshipCountCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeRelationshipCountCommand(WritableChannel channel, RelationshipCount command)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected UpgradeCommand readUpgradeCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeUpgradeCommand(WritableChannel channel, UpgradeCommand command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected BlockEnrichmentCommand readEnrichmentCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeEnrichmentCommand(WritableChannel channel, BlockEnrichmentCommand command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    @Override
    public IndexUpdateCommand<?> readIndexUpdateCommand(ReadableChannel channel) throws IOException {
        throw unsupportedInThisVersionException();
    }

    public BlockCommand.VectorStoreCreateCommand readVectorStoreCreateCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        throw unsupportedInThisVersionException();
    }

    @Override
    public void writeIndexUpdateCommand(WritableChannel channel, IndexUpdateCommand<?> command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    public void writeVectorStoreCreateCommand(
            WritableChannel channel, BlockCommand.VectorStoreCreateCommand vectorStoreCreateCommand)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    public BlockCommand.OntologyCommand readOntologyCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    public void writeOntologyCommand(WritableChannel channel, BlockCommand.OntologyCommand command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected BlockCommand.GhostWrite readGhostWrite(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        throw unsupportedInThisVersionException();
    }

    protected void writeGhostWrite(WritableChannel channel, BlockCommand.GhostWrite command) throws IOException {
        throw unsupportedInThisVersionException();
    }

    public GraphUpdates instantiateGraphUpdates(
            Stores stores,
            CommitSerializationBuffers commitSerializationBuffers,
            Tombstones tombstones,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            IdSequenceProvider idSequenceProvider,
            boolean multiversion) {
        return new GraphUpdates(
                stores,
                this,
                commitSerializationBuffers,
                tombstones,
                memoryTracker,
                cursorContext,
                storeCursors,
                idSequenceProvider,
                multiversion);
    }

    protected static IOException unknownCommandType(byte commandType, ReadableChannel channel) throws IOException {
        String message = "Unknown command type[" + commandType + "]";
        if (channel instanceof LogPositionAwareChannel logChannel) {
            message += " near " + logChannel.getCurrentLogPosition();
        }
        return new IOException(message);
    }

    protected final IOException unsupportedInThisVersionException() {
        return new IOException("Unsupported in this version: " + getClass().getSimpleName());
    }

    public abstract GraphUpdates.VersionCustomizations versionCustomizations();

    static int longSizeCode(long value) {
        return value > 0xFFFFFFFFL ? 3 : value > 0xFFFF ? 2 : value > 0 ? 1 : 0;
    }

    static WritableChannel putCompactLong(WritableChannel channel, long value) throws IOException {
        int size = longSizeCode(value);
        return size == 3
                ? channel.putLong(value)
                : size == 2 ? channel.putInt((int) value) : size == 1 ? channel.putShort((short) value) : channel;
    }

    // size=0: 0B, size=1: 2B, size=2: 4B, size=3: 8B
    static long getCompactLong(ReadableChannel channel, int size) throws IOException {
        return size == 3
                ? channel.getLong()
                : size == 2 ? channel.getInt() & 0xFFFFFFFFL : size == 1 ? channel.getShort() & 0xFFFF : 0;
    }

    static int intSizeCode(int value) {
        return value > 0xFFFF ? 3 : value > 0xFF ? 2 : value > 0 ? 1 : 0;
    }

    static WritableChannel putCompactInt(WritableChannel channel, int id) throws IOException {
        int size = intSizeCode(id);
        return size == 3
                ? channel.putInt(id)
                : size == 2 ? channel.putShort((short) id) : size == 1 ? channel.put((byte) id) : channel;
    }

    // size=0: 0B, size=1: 1B, size=2: 2B, size=3: 4B
    static int getCompactInt(ReadableChannel channel, int size) throws IOException {
        return size == 3
                ? channel.getInt()
                : size == 2 ? channel.getShort() & 0xFFFF : size == 1 ? channel.get() & 0xFF : 0;
    }

    static void writeSortedLongArray(WritableChannel channel, long[] values) throws IOException {
        putCompactInt(channel, values.length);

        // [sizeCodes][4 longs][sizeCodes][4 longs]...
        long prev = -1;
        for (int i = 0; i < values.length; i += 4) {
            writeHeaderForNext4Longs(channel, values, i, prev);
            prev = writeNext4Longs(channel, values, i, prev);
        }
    }

    static void writeHeaderForNext4Longs(WritableChannel channel, long[] values, int i, long prev) throws IOException {
        byte header = 0;
        for (int j = 0; i + j < values.length && j < 4; j++) {
            // subtract -1 so that multiple consecutive IDs will take no space (except the 2 header bits)
            long absoluteValue = values[i + j];
            long value = absoluteValue - prev - 1;
            header |= longSizeCode(value) << (j * 2);
            prev = absoluteValue;
        }
        channel.put(header);
    }

    static long writeNext4Longs(WritableChannel channel, long[] values, int i, long prev) throws IOException {
        for (int j = 0; i + j < values.length && j < 4; j++) {
            long absoluteValue = values[i + j];
            long value = absoluteValue - prev - 1;
            putCompactLong(channel, value);
            prev = absoluteValue;
        }
        return prev;
    }

    static long[] readSortedLongArray(ReadableChannel channel, int lengthSizeCode) throws IOException {
        int length = getCompactArrayLength(channel, lengthSizeCode);
        if (length == 0) {
            return EMPTY_LONG_ARRAY;
        }
        long[] values = new long[length];
        long prev = -1;
        for (int i = 0; i < length; i += 4) {
            prev = readNext4Longs(channel, values, i, prev);
        }
        return values;
    }

    static long readNext4Longs(ReadableChannel channel, long[] values, int i, long prev) throws IOException {
        byte header = channel.get();
        for (int j = 0; i + j < values.length && j < 4; j++) {
            int sizeCode = (header >>> (j * 2)) & 0x3;
            long relativeValue = getCompactLong(channel, sizeCode);
            long value = prev + relativeValue + 1;
            values[i + j] = value;
            prev = value;
        }
        return prev;
    }

    static void writeSortedIntArray(WritableChannel channel, int[] values) throws IOException {
        putCompactInt(channel, values.length);

        // [sizeCodes][4 ints][sizeCodes][4 ints]...
        int prev = -1;
        for (int i = 0; i < values.length; i += 4) {
            writeHeaderForNext4Ints(channel, values, i, prev);
            prev = writeNext4Ints(channel, values, i, prev);
        }
    }

    static void writeHeaderForNext4Ints(WritableChannel channel, int[] values, int i, int prev) throws IOException {
        byte header = 0;
        for (int j = 0; i + j < values.length && j < 4; j++) {
            // subtract -1 so that multiple consecutive IDs will take no space (except the 2 header bits)
            int absoluteValue = values[i + j];
            int value = absoluteValue - prev - 1;
            header |= intSizeCode(value) << (j * 2);
            prev = absoluteValue;
        }
        channel.put(header);
    }

    static int writeNext4Ints(WritableChannel channel, int[] values, int i, int prev) throws IOException {
        for (int j = 0; i + j < values.length && j < 4; j++) {
            int absoluteValue = values[i + j];
            int value = absoluteValue - prev - 1;
            putCompactInt(channel, value);
            prev = absoluteValue;
        }
        return prev;
    }

    static int[] readSortedIntArray(ReadableChannel channel, int lengthSizeCode) throws IOException {
        int length = getCompactArrayLength(channel, lengthSizeCode);
        if (length == 0) {
            return EMPTY_INT_ARRAY;
        }
        int[] values = new int[length];
        int prev = -1;
        for (int i = 0; i < length; i += 4) {
            prev = readNext4Ints(channel, values, i, prev);
        }
        return values;
    }

    private static int getCompactArrayLength(ReadableChannel channel, int lengthSizeCode) throws IOException {
        int length = getCompactInt(channel, lengthSizeCode);
        if (length < 0 || length > PageCache.PAGE_SIZE) {
            long position =
                    switch (lengthSizeCode) {
                        case 1 -> channel.position() - 1;
                        case 2 -> channel.position() - 2;
                        case 3 -> channel.position() - 4;
                        default -> channel.position();
                    };
            throw new IllegalStateException("Corrupt sorted array length: " + length + " at offset " + position);
        }
        return length;
    }

    static int readNext4Ints(ReadableChannel channel, int[] values, int i, int prev) throws IOException {
        byte header = channel.get();
        for (int j = 0; i + j < values.length && j < 4; j++) {
            int sizeCode = (header >>> (j * 2)) & 0x3;
            int relativeValue = getCompactInt(channel, sizeCode);
            int value = prev + relativeValue + 1;
            values[i + j] = value;
            prev = value;
        }
        return prev;
    }
}
