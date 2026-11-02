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
package org.neo4j.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.neo4j.io.fs.ChannelNativeAccessor;
import org.neo4j.io.fs.DelegatingStoreChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.wal.entry.IncompleteLogHeaderException;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.entry.LogHeaderReader;

public class PhysicalLogVersionedStoreChannel extends DelegatingStoreChannel<StoreChannel>
        implements LogVersionedStoreChannel {
    private final long version;
    private final LogFormat formatVersion;
    private long position;
    private final Path path;
    private final ChannelNativeAccessor nativeChannelAccessor;
    private final boolean raw;
    private final LogTracers databaseTracer;

    public PhysicalLogVersionedStoreChannel(
            StoreChannel delegateChannel,
            LogHeader header,
            Path path,
            ChannelNativeAccessor nativeChannelAccessor,
            LogTracers databaseTracer)
            throws IOException {
        this(
                delegateChannel,
                header.getLogVersion(),
                header.getLogFormatVersion(),
                path,
                nativeChannelAccessor,
                databaseTracer,
                false);
    }

    public PhysicalLogVersionedStoreChannel(
            StoreChannel delegateChannel,
            long fileVersion,
            LogFormat formatVersion,
            Path path,
            ChannelNativeAccessor nativeChannelAccessor,
            LogTracers databaseTracer)
            throws IOException {
        this(delegateChannel, fileVersion, formatVersion, path, nativeChannelAccessor, databaseTracer, false);
    }

    public PhysicalLogVersionedStoreChannel(
            StoreChannel delegateChannel,
            long fileVersion,
            LogFormat formatVersion,
            Path path,
            ChannelNativeAccessor nativeChannelAccessor,
            LogTracers databaseTracer,
            boolean raw)
            throws IOException {
        super(delegateChannel);
        this.version = fileVersion;
        this.formatVersion = formatVersion;
        this.position = delegateChannel.position();
        this.path = path;
        this.nativeChannelAccessor = nativeChannelAccessor;
        this.databaseTracer = databaseTracer;
        this.raw = raw;
    }

    /**
     * Wraps a channel opened for reading a log file of the given version, after reading and verifying its header.
     *
     * @param raw {@code true} to read the file without giving the OS any advice about caching it.
     * @throws IncompleteLogHeaderException if the file doesn't contain a complete header.
     * @throws IllegalStateException if the header is of another version.
     */
    public static PhysicalLogVersionedStoreChannel openForReading(
            StoreChannel channel,
            Path path,
            long version,
            boolean raw,
            ChannelNativeAccessor nativeChannelAccessor,
            LogTracers logTracers,
            MemoryTracker memoryTracker)
            throws IOException {
        try {
            logTracers.openLogFile(path);
            LogHeader header = LogHeaderReader.readLogHeader(channel, true, path, memoryTracker);
            if (header == null) {
                throw new IncompleteLogHeaderException(path, 0, Long.BYTES);
            }
            if (header.getLogVersion() != version) {
                throw new IllegalStateException(String.format(
                        "Unexpected log file header. Expected header version: %d, actual header: %s", version, header));
            }
            var versionedStoreChannel = new PhysicalLogVersionedStoreChannel(
                    channel, version, header.getLogFormatVersion(), path, nativeChannelAccessor, logTracers, raw);
            if (!raw) {
                nativeChannelAccessor.adviseSequentialAccessAndKeepInCache(channel, path);
            }
            return versionedStoreChannel;
        } catch (Throwable t) {
            try {
                channel.close();
            } catch (IOException e) {
                t.addSuppressed(e);
            }
            throw t;
        }
    }

    public Path getPath() {
        return path;
    }

    @Override
    public void writeAll(ByteBuffer src, long position) {
        throw new UnsupportedOperationException("Not needed");
    }

    @Override
    public void writeAll(ByteBuffer src) throws IOException {
        advance(src.remaining());
        super.writeAll(src);
    }

    @Override
    public int read(ByteBuffer dst, long position) {
        throw new UnsupportedOperationException("Not needed");
    }

    @Override
    public StoreChannel position(long newPosition) throws IOException {
        this.position = newPosition;
        return super.position(newPosition);
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        return (int) advance(super.read(dst));
    }

    private long advance(long bytes) {
        if (bytes != -1) {
            position += bytes;
        }
        return bytes;
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
        return (int) advance(super.write(src));
    }

    @Override
    public long position() {
        return position;
    }

    @Override
    public void close() throws IOException {
        if (!raw) {
            nativeChannelAccessor.evictFromSystemCache(this, path);
        }
        databaseTracer.closeLogFile(path);
        super.close();
    }

    @Override
    public long write(ByteBuffer[] sources, int offset, int length) throws IOException {
        return advance(super.write(sources, offset, length));
    }

    @Override
    public long write(ByteBuffer[] srcs) throws IOException {
        return advance(super.write(srcs));
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
        return advance(super.read(dsts, offset, length));
    }

    @Override
    public long read(ByteBuffer[] dsts) throws IOException {
        return advance(super.read(dsts));
    }

    @Override
    public long getLogVersion() {
        return version;
    }

    @Override
    public LogFormat getLogFormatVersion() {
        return formatVersion;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        PhysicalLogVersionedStoreChannel that = (PhysicalLogVersionedStoreChannel) o;

        return version == that.version && delegate.equals(that.delegate);
    }

    @Override
    public void flush() throws IOException {
        try (var ignored = databaseTracer.flushFile()) {
            super.flush();
        }
    }

    @Override
    public int hashCode() {
        int result = delegate.hashCode();
        result = 31 * result + (int) (version ^ (version >>> 32));
        return result;
    }
}
