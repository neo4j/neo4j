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

import static java.lang.Math.clamp;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.DELETE_ON_CLOSE;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.helpers.Numbers.ceilingPowerOfTwo;
import static org.neo4j.io.IOUtils.closeAllUnchecked;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.BufferOverflowException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.batchimport.api.PropertyValueLookup;
import org.neo4j.internal.batchimport.input.InputException;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockOpenOptions;
import org.neo4j.internal.blockformat.BufferFullException;
import org.neo4j.internal.blockformat.PropertyCodec;
import org.neo4j.internal.blockformat.ReadBuffer;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;

// Tracks node id -> input id
class BatchNodeInputs implements PropertyValueLookup, Closeable {
    private static final int SIZE = 8;
    private static final long LONG_BIT = 1L << 63;
    private static final ImmutableSet<OpenOption> mapOptions =
            BlockOpenOptions.buildOpenOptions(CREATE, TRUNCATE_EXISTING, DELETE_ON_CLOSE);

    private final PagedFile pagedNodes;
    private final PagedFile pagedStrings;
    private final AtomicLong nextStringsPage = new AtomicLong();
    private final int payloadSize;
    private final int numberPerPage;

    BatchNodeInputs(PageCache pageCache, Path temp, ImmutableSet<OpenOption> openOptions) throws IOException {
        this.pagedNodes = mapToPageCache(pageCache, temp, "nodeToInput");
        this.pagedStrings = mapToPageCache(pageCache, temp, "nodeInputStrings");
        this.payloadSize = pageCache.pagePayloadSize(openOptions);
        this.numberPerPage = payloadSize / SIZE;
    }

    BatchNodeInputs(PageCache pageCache, Path nodeToInput, Path nodeInputStrings, ImmutableSet<OpenOption> openOptions)
            throws IOException {
        this.pagedNodes = mapToPageCache(pageCache, nodeToInput);
        this.pagedStrings = mapToPageCache(pageCache, nodeInputStrings);
        this.payloadSize = pageCache.pagePayloadSize(openOptions);
        this.numberPerPage = payloadSize / SIZE;
    }

    @Override
    public void close() throws IOException {
        pagedNodes.close();
        pagedStrings.close();
    }

    private static int cursorAtNode(long nodeId, PageCursor cursor, int numberPerPage) throws IOException {
        var pageId = nodeId / numberPerPage;
        var pageOffset = (int) ((nodeId % numberPerPage) * SIZE);
        cursor.next(pageId);
        cursor.setOffset(pageOffset);
        return pageOffset;
    }

    private static boolean isLongData(long data) {
        return (data & LONG_BIT) != 0;
    }

    private static long makeLongIdData(long l) {
        if (isLongData(l)) {
            throw new InputException(
                    "Invalid input id: %d. Input ids must be 0 <= id <= %d".formatted(l, Long.MAX_VALUE));
        }
        return l | LONG_BIT;
    }

    private static void writeNode(long nodeId, PageCursor cursor, long data, int numberPerPage) throws IOException {
        cursorAtNode(nodeId, cursor, numberPerPage);
        cursor.putLong(data);
        checkCursor(cursor);
    }

    private long writeString(BlockByteBuffer inputId, PageCursor cursor, Pointer fromPointer) throws IOException {
        var size = inputId.limit();
        if (size > payloadSize) {
            throw new RuntimeException("String too big");
        }

        if (fromPointer.pageId == NULL || fromPointer.offset + size > payloadSize) {
            fromPointer.pageId = nextStringsPage.getAndIncrement();
            fromPointer.offset = 0;
        }

        long pointer = fromPointer.pointer();
        cursor.next(pointer / payloadSize);
        cursor.setOffset((int) (pointer % payloadSize));
        cursor.putBytes(inputId.array(), 0, size);
        fromPointer.offset += size;
        return pointer;
    }

    Writer newWriter() throws IOException {
        return new Writer();
    }

    @Override
    public PropertyValueLookup.Lookup newLookup(boolean readOnly) {
        return new Lookup(readOnly);
    }

    private static void checkCursor(PageCursor cursor) throws IOException {
        cursor.checkAndClearCursorException();
        if (cursor.checkAndClearBoundsFlag()) {
            throw new IOException(String.format("Cursor exception on %d", cursor.getCurrentPageId()));
        }
    }

    private static PagedFile mapToPageCache(PageCache pageCache, Path temporaryPath) throws IOException {
        return pageCache.map(new StoreFile(temporaryPath), "", mapOptions);
    }

    private static PagedFile mapToPageCache(PageCache pageCache, Path temporaryPath, String name) throws IOException {
        var path = makePageCacheFilename(temporaryPath, name, null);
        return pageCache.map(new StoreFile(path), "", mapOptions);
    }

    private static Path makePageCacheFilename(Path temporaryPath, String name, String suffix) {
        return Paths.get(temporaryPath.toString(), suffix != null ? String.format("%s_%s", name, suffix) : name);
    }

    private class Pointer {
        private long pageId = NULL;
        private int offset;

        long pointer() {
            return pageId * payloadSize + offset;
        }
    }

    class Writer implements AutoCloseable {
        private final PageCursor nodeCursor;
        private final PageCursor stringCursor;
        private BlockByteBuffer buffer;
        private final Pointer stringPointer = new Pointer();
        private final byte[] shortStringScratch = new byte[PropertyCodec.MAX_SHORTSTRING_LENGTH];

        private Writer() throws IOException {
            nodeCursor = pagedNodes.io(
                    PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, CursorContext.NULL_CONTEXT);
            stringCursor = pagedStrings.io(
                    PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, CursorContext.NULL_CONTEXT);
        }

        void write(long inputId, long nodeId) throws IOException {
            writeNode(nodeId, nodeCursor, makeLongIdData(inputId), numberPerPage);
        }

        void write(String inputId, long nodeId) throws IOException {
            boolean retry = false;
            do {
                if (retry || buffer == null) {
                    int estimateSize = clamp(ceilingPowerOfTwo(inputId.length() + 2), 128, payloadSize);
                    int newSize = Math.max(buffer == null ? 128 : 2 * buffer.capacity(), estimateSize);
                    if (newSize > payloadSize) {
                        throw new IllegalArgumentException("String id too long:" + inputId);
                    }
                    buffer = BlockByteBuffer.allocate(newSize);
                } else {
                    buffer.clear();
                }

                try {
                    PropertyCodec.writeString((byte) 0, inputId, shortStringScratch, buffer);
                    retry = false;
                } catch (BufferOverflowException | BufferFullException e) {
                    retry = true;
                }
            } while (retry);
            buffer.flip();

            long pointer = writeString(buffer, stringCursor, stringPointer);
            // Check that the pointer is not intruding on the meta data
            if (isLongData(pointer)) {
                throw new IOException("Too many strings");
            }
            // Let the node point to the string
            writeNode(nodeId, nodeCursor, pointer, numberPerPage);
        }

        @Override
        public void close() {
            nodeCursor.close();
            stringCursor.close();
        }
    }

    class Lookup implements PropertyValueLookup.Lookup, AutoCloseable {
        private final PageCursor nodeCursor;
        private final PageCursor stringCursor;
        private final ReadBuffer stringCursorAsReadBuffer;

        private Lookup(boolean readOnly) {
            try {
                int pfFlags = readOnly ? PagedFile.PF_SHARED_READ_LOCK : PagedFile.PF_SHARED_WRITE_LOCK;
                nodeCursor = pagedNodes.io(PageCursor.UNBOUND_PAGE_ID, pfFlags, CursorContext.NULL_CONTEXT);
                stringCursor = pagedStrings.io(PageCursor.UNBOUND_PAGE_ID, pfFlags, CursorContext.NULL_CONTEXT);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            stringCursorAsReadBuffer = ReadBuffer.wrap(stringCursor);
        }

        private Object get(long nodeId) throws IOException {
            // Read node data
            var offset = cursorAtNode(nodeId, nodeCursor, numberPerPage);
            var data = 0L;
            do {
                nodeCursor.setOffset(offset);
                data = nodeCursor.getLong();
            } while (nodeCursor.shouldRetry());
            // Check what type of data this is (string or long)
            if (isLongData(data)) {
                // This is a long
                return data & ~LONG_BIT;
            }
            // A string pointer
            var stringPointer = data;
            var pageId = stringPointer / payloadSize;
            var pageOffset = (int) (stringPointer % payloadSize);
            stringCursor.next(pageId);
            Value inputData;
            do {
                stringCursor.setOffset(pageOffset);
                var header = stringCursor.getByte();
                inputData = PropertyCodec.readString(header, stringCursorAsReadBuffer, false);
            } while (stringCursor.shouldRetry());
            checkCursor(stringCursor);
            if (inputData instanceof TextValue textValue) {
                return textValue.stringValue();
            }
            throw new IllegalArgumentException("Unable to read string value for node " + nodeId);
        }

        @Override
        public Object lookupProperty(long nodeId, MemoryTracker memoryTracker) {
            try {
                return get(nodeId);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close() {
            closeAllUnchecked(nodeCursor, stringCursor);
        }
    }
}
