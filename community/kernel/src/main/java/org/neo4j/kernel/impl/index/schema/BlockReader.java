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
package org.neo4j.kernel.impl.index.schema;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.fs.DelegatingStoreChannel;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.ReadAheadChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ScopedBuffer;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Hands out {@link BlockEntryReader} for each Block in file in sequential order. The resulting readers wrap the
 * underlying {@link StoreChannel} that they read from and need to be closed separately, i.e. this class does not
 * take responsibility for the created {@link BlockEntryReader}s. Note, it is still safe to close <i>this</i>
 * {@link BlockReader}, even if there are still child readers alive. When all potential readers are closed, then the
 * underlying {@link StoreChannel} will be closed.
 */
public class BlockReader<KEY, VALUE> implements Closeable {

    private final AtomicInteger blockChannels = new AtomicInteger();

    private final AtomicBoolean closed = new AtomicBoolean();

    private final StoreChannel channel;
    private final Layout<KEY, VALUE> layout;
    private final boolean produceNewKeyAndValueInstances;

    private long nextBlockPosition;

    BlockReader(FileSystemAbstraction fs, Path path, Layout<KEY, VALUE> layout, boolean produceNewKeyAndValueInstances)
            throws IOException {
        this.channel = fs.read(path);
        this.layout = layout;
        this.produceNewKeyAndValueInstances = produceNewKeyAndValueInstances;

        // for the actual underlying channel that the other block entry readers wrap at various offsets
        blockChannels.incrementAndGet();
    }

    BlockEntryReader<KEY, VALUE> nextBlock(ScopedBuffer blockBuffer) throws IOException {
        return nextBlock(blockBuffer.getBuffer());
    }

    BlockEntryReader<KEY, VALUE> nextBlock(ByteBuffer blockBuffer) throws IOException {
        if (nextBlockPosition >= channel.size()) {
            return null;
        }

        PageCursor pageCursor = new ReadableChannelPageCursor(
                new ReadAheadChannel<>(new BlockEntriesChannel(nextBlockPosition), blockBuffer));
        BlockEntryReader<KEY, VALUE> blockEntryReader =
                new BlockEntryReader<>(pageCursor, layout, produceNewKeyAndValueInstances);
        nextBlockPosition += blockEntryReader.blockSize();
        blockChannels.incrementAndGet();
        return blockEntryReader;
    }

    @Override
    public void close() throws IOException {
        if (closed.compareAndSet(false, true)) {
            internalClose();
        }
    }

    private void internalClose() throws IOException {
        if (blockChannels.decrementAndGet() == 0) {
            channel.close();
        }
    }

    private class BlockEntriesChannel extends DelegatingStoreChannel<StoreChannel> {

        private final long initialBlockPosition;

        private long blockPosition;

        private BlockEntriesChannel(long blockPosition) {
            super(channel);
            this.initialBlockPosition = blockPosition;
            this.blockPosition = blockPosition;
        }

        @Override
        public int write(ByteBuffer buffer) {
            throw new UnsupportedOperationException("Writes are not supported");
        }

        @Override
        public long write(ByteBuffer[] buffers) {
            throw new UnsupportedOperationException("Writes are not supported");
        }

        @Override
        public long write(ByteBuffer[] buffers, int offset, int length) {
            throw new UnsupportedOperationException("Writes are not supported");
        }

        @Override
        public void writeAll(ByteBuffer buffer) {
            throw new UnsupportedOperationException("Writes are not supported");
        }

        @Override
        public void writeAll(ByteBuffer buffer, long position) {
            throw new UnsupportedOperationException("Writes are not supported");
        }

        @Override
        public StoreChannel truncate(long size) {
            throw new UnsupportedOperationException("Truncate is not supported");
        }

        @Override
        public long position() {
            return blockPosition - initialBlockPosition;
        }

        @Override
        public StoreChannel position(long newPosition) {
            assert newPosition >= 0;
            blockPosition = toAbsolutePosition(newPosition);
            return this;
        }

        @Override
        public int read(ByteBuffer buffer) throws IOException {
            int read = super.read(buffer, blockPosition);
            blockPosition += read;
            return read;
        }

        @Override
        public int read(ByteBuffer buffer, long position) throws IOException {
            assert position >= 0;
            return super.read(buffer, toAbsolutePosition(position));
        }

        @Override
        public long read(ByteBuffer[] buffers) throws IOException {
            return read(buffers, 0, buffers.length);
        }

        @Override
        public long read(ByteBuffer[] buffers, int offset, int length) throws IOException {
            long read = 0;
            for (var i = offset; i < length; i++) {
                read += read(buffers[i]);
            }
            return read;
        }

        @Override
        public void readAll(ByteBuffer buffer) throws IOException {
            int toRead = buffer.remaining();
            super.readAll(buffer, blockPosition);
            blockPosition += toRead;
        }

        @Override
        public void readAll(ByteBuffer buffer, long position) throws IOException {
            assert position >= 0;
            super.readAll(buffer, toAbsolutePosition(position));
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            assert position >= 0;
            return super.map(mode, toAbsolutePosition(position), size);
        }

        @Override
        public void close() throws IOException {
            internalClose();
        }

        private long toAbsolutePosition(long relativePosition) {
            return initialBlockPosition + relativePosition;
        }
    }
}
