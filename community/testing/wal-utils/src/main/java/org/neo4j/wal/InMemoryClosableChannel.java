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

import static java.lang.Math.toIntExact;
import static org.neo4j.kernel.KernelVersion.VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED;

import java.io.Closeable;
import java.io.Flushable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ReadableByteChannel;
import java.util.Arrays;
import java.util.zip.Checksum;
import org.neo4j.io.fs.ChecksumMismatchException;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;

/**
 * Implementation of {@link ReadableLogPositionAwareChannel} operating over a {@code byte[]} in memory.
 */
public class InMemoryClosableChannel
        implements ReadableLogPositionAwareChannel, FlushableLogPositionAwareChannel, ReadableByteChannel {
    private final byte[] bytes;
    private final Reader reader;
    private final Writer writer;
    private final boolean isReader;

    private boolean open = true;
    private KernelVersion currentVersion;

    public InMemoryClosableChannel() {
        this(false);
    }

    public InMemoryClosableChannel(boolean isReader) {
        this(new byte[1000], false, isReader, ByteOrder.LITTLE_ENDIAN);
    }

    public InMemoryClosableChannel(byte[] bytes, boolean append, boolean isReader, ByteOrder byteOrder) {
        this.bytes = bytes;
        this.isReader = isReader;
        ByteBuffer writeBuffer = ByteBuffer.wrap(this.bytes).order(byteOrder);
        ByteBuffer readBuffer = ByteBuffer.wrap(this.bytes).order(byteOrder);
        if (append) {
            writeBuffer.position(bytes.length);
        }
        this.writer = new Writer(writeBuffer);
        this.reader = new Reader(readBuffer);
    }

    public InMemoryClosableChannel(int bufferSize) {
        this(new byte[bufferSize], false, false, ByteOrder.LITTLE_ENDIAN);
    }

    public void reset() {
        writer.clear();
        reader.clear();
        Arrays.fill(bytes, (byte) 0);
    }

    public Reader reader() {
        return reader;
    }

    public Writer writer() {
        return writer;
    }

    @Override
    public InMemoryClosableChannel put(byte b) {
        writer.put(b);
        return this;
    }

    @Override
    public InMemoryClosableChannel putShort(short s) {
        writer.putShort(s);
        return this;
    }

    @Override
    public InMemoryClosableChannel putInt(int i) {
        writer.putInt(i);
        return this;
    }

    @Override
    public InMemoryClosableChannel putLong(long l) {
        writer.putLong(l);
        return this;
    }

    @Override
    public InMemoryClosableChannel putFloat(float f) {
        writer.putFloat(f);
        return this;
    }

    @Override
    public InMemoryClosableChannel putDouble(double d) {
        writer.putDouble(d);
        return this;
    }

    // Overridden so that it removes the declared checked exception
    @Override
    public InMemoryClosableChannel put(byte[] bytes, int length) {
        return put(bytes, 0, length);
    }

    @Override
    public InMemoryClosableChannel put(byte[] bytes, int offset, int length) {
        writer.put(bytes, offset, length);
        return this;
    }

    @Override
    public InMemoryClosableChannel putAll(ByteBuffer src) {
        writer.putAll(src);
        return this;
    }

    @Override
    public InMemoryClosableChannel putVersion(byte version) {
        currentVersion = KernelVersion.getForVersion(version);
        writer.putVersion(version);
        return this;
    }

    @Override
    public WritableChannel putAppendIndex(long appendIndex) {
        return writer.putAppendIndex(appendIndex);
    }

    @Override
    public boolean isOpen() {
        return open;
    }

    @Override
    public void close() {
        open = false;
        reader.close();
        writer.close();
    }

    @Override
    public Flushable prepareForFlush() {
        return NO_OP_FLUSHABLE;
    }

    @Override
    public byte get() throws ReadPastEndException {
        return reader.get();
    }

    @Override
    public short getShort() throws ReadPastEndException {
        return reader.getShort();
    }

    @Override
    public int getInt() throws ReadPastEndException {
        return reader.getInt();
    }

    @Override
    public long getLong() throws ReadPastEndException {
        return reader.getLong();
    }

    @Override
    public float getFloat() throws ReadPastEndException {
        return reader.getFloat();
    }

    @Override
    public double getDouble() throws ReadPastEndException {
        return reader.getDouble();
    }

    @Override
    public void get(byte[] bytes, int length) throws ReadPastEndException {
        reader.get(bytes, length);
    }

    @Override
    public byte getVersion() throws IOException {
        return reader.getVersion();
    }

    @Override
    public long getAppendIndex() throws IOException {
        return reader.getAppendIndex();
    }

    @Override
    public byte getContentType() throws IOException {
        return UNSPECIFIED_CONTENT_TYPE;
    }

    @Override
    public long getTerm() throws IOException {
        return BASE_TERM;
    }

    @Override
    public long getMaxTxId() throws IOException {
        throw new IllegalStateException("Max transaction id not supported");
    }

    @Override
    public byte markAndGetVersion(LogPositionMarker marker) throws IOException {
        return ReadableLogPositionAwareChannel.super.markAndGetVersion(marker);
    }

    @Override
    public boolean rewindAfterMarkAndGetVersion() {
        return reader.rewindAfterMarkAndGetVersion();
    }

    @Override
    public int directRead(ByteBuffer dst) throws IOException {
        return read(dst);
    }

    @Override
    public long alignWithStartEntry() throws IOException {
        return reader.alignWithStartEntry();
    }

    @Override
    public int endChecksumAndValidate() throws IOException {
        return reader.endChecksumAndValidate();
    }

    @Override
    public LogPositionMarker getCurrentLogPosition(LogPositionMarker positionMarker) {
        return getCurrentBuffer().getCurrentLogPosition(positionMarker);
    }

    @Override
    public LogPosition getCurrentLogPosition() {
        var buffer = isReader ? reader : writer;
        return buffer.getCurrentLogPosition();
    }

    @Override
    public void setLogPosition(LogPositionMarker positionMarker) {
        var buffer = isReader ? reader : writer;
        buffer.setLogPosition(positionMarker);
    }

    @Override
    public int putChecksum() throws ReadPastEndException {
        if (currentVersion == null) {
            throw new RuntimeException("putVersion must be called at least once.");
        }
        if (currentVersion.isLessThan(VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED)) {
            return writer.putChecksum();
        }
        return 0;
    }

    @Override
    public void beginChecksumForWriting() {
        writer.beginChecksumForWriting();
    }

    @Override
    public void beginChecksum() {
        reader.beginChecksum();
    }

    @Override
    public int getChecksum() {
        return reader.getChecksum();
    }

    public int positionWriter(int position) {
        int previous = (int) writer.position();
        writer.position(position);
        return previous;
    }

    public int positionReader(int position) {
        int previous = (int) reader.position();
        reader.position(position);
        return previous;
    }

    public int readerPosition() {
        return (int) reader.position();
    }

    public int writerPosition() {
        return (int) writer.position();
    }

    public void truncateTo(int offset) {
        reader.limit(offset);
    }

    public int capacity() {
        return bytes.length;
    }

    public int availableBytesToRead() {
        return reader.remaining();
    }

    public int availableBytesToWrite() {
        return writer.remaining();
    }

    private static final Flushable NO_OP_FLUSHABLE = () -> {};

    @Override
    public long position() throws IOException {
        return getCurrentBuffer().position();
    }

    @Override
    public void position(long byteOffset) {
        getCurrentBuffer().position(byteOffset);
    }

    @Override
    public int write(ByteBuffer buffer) throws IOException {
        int remaining = buffer.remaining();
        writer.write(buffer);
        return remaining;
    }

    @Override
    public int write(ByteBuffer buffer, long offset) throws IOException {
        // This implementation doesn't have to care about offset, falling back to regular one.
        return write(buffer);
    }

    @Override
    public boolean handlesRotationInternally() {
        return false;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        var readerRemaining = reader.buffer.remaining();
        if (readerRemaining == 0) {
            throw ReadPastEndException.INSTANCE;
        }
        if (readerRemaining >= dst.remaining()) {
            var limitedSlice = reader.buffer.slice().limit(dst.remaining());
            var remaining = limitedSlice.remaining();
            dst.put(limitedSlice);
            reader.buffer.position(reader.buffer.position() + remaining);
            return remaining;
        }
        dst.put(reader.buffer);
        return readerRemaining;
    }

    @Override
    public void resetAppendedBytesCounter() {
        writer.resetAppendedBytesCounter();
    }

    @Override
    public long getAppendedBytes() {
        return writer.getAppendedBytes();
    }

    @Override
    public boolean supportsEntrySkipping() {
        return false;
    }

    @Override
    public boolean isAtStartOfFullEntry() throws IOException {
        throw new IllegalStateException("Skipping log entries not supported");
    }

    @Override
    public long goToNextEntry() throws IOException {
        throw new IllegalStateException("Skipping log entries not supported");
    }

    @Override
    public LogPosition goToEndOfEntry() throws IOException {
        throw new IllegalStateException("Skipping log entries not supported");
    }

    @Override
    public void skip(int length) throws IOException {
        throw new IllegalStateException("Skipping bytes not supported");
    }

    @Override
    public void reloadChannelStateBeforeCurrentPosition() {
        // no-op
    }

    ByteBufferBase getCurrentBuffer() {
        return isReader ? reader : writer;
    }

    static class ByteBufferBase implements LogPositionAwareChannel, Closeable {
        protected final ByteBuffer buffer;
        protected boolean isClosed;

        ByteBufferBase(ByteBuffer buffer) {
            this.buffer = buffer;
        }

        void clear() {
            buffer.clear();
        }

        long position() {
            return buffer.position();
        }

        void position(long position) {
            buffer.position((int) position);
        }

        int remaining() {
            return buffer.remaining();
        }

        void limit(int offset) {
            buffer.limit(offset);
        }

        @Override
        public void close() {
            isClosed = true;
        }

        @Override
        public LogPositionMarker getCurrentLogPosition(LogPositionMarker positionMarker) {
            positionMarker.mark(0, buffer.position());
            return positionMarker;
        }

        @Override
        public LogPosition getCurrentLogPosition() {
            return new LogPosition(0, buffer.position());
        }

        @Override
        public void setLogPosition(LogPositionMarker positionMarker) {
            position(positionMarker.getByteOffset());
        }
    }

    public class Reader extends ByteBufferBase implements ReadableLogPositionAwareChannel {
        private final Checksum checksum = CHECKSUM_FACTORY.get();

        Reader(ByteBuffer buffer) {
            super(buffer);
        }

        @Override
        public byte get() throws ReadPastEndException {
            ensureAvailableToRead(Byte.BYTES);
            updateCrc(Byte.BYTES);
            return buffer.get();
        }

        @Override
        public short getShort() throws ReadPastEndException {
            ensureAvailableToRead(Short.BYTES);
            updateCrc(Short.BYTES);
            return buffer.getShort();
        }

        @Override
        public int getInt() throws ReadPastEndException {
            ensureAvailableToRead(Integer.BYTES);
            updateCrc(Integer.BYTES);
            return buffer.getInt();
        }

        @Override
        public long getLong() throws ReadPastEndException {
            ensureAvailableToRead(Long.BYTES);
            updateCrc(Long.BYTES);
            return buffer.getLong();
        }

        @Override
        public float getFloat() throws ReadPastEndException {
            ensureAvailableToRead(Float.BYTES);
            updateCrc(Float.BYTES);
            return buffer.getFloat();
        }

        @Override
        public double getDouble() throws ReadPastEndException {
            ensureAvailableToRead(Double.BYTES);
            updateCrc(Double.BYTES);
            return buffer.getDouble();
        }

        @Override
        public void get(byte[] bytes, int length) throws ReadPastEndException {
            ensureAvailableToRead(length);
            buffer.get(bytes, 0, length);
            checksum.update(bytes, 0, length);
        }

        @Override
        public byte getVersion() throws IOException {
            if (currentVersion == null) {
                throw ReadPastEndException.INSTANCE;
            }
            if (currentVersion.isLessThan(VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED)) {
                return get();
            }
            return currentVersion.version();
        }

        @Override
        public boolean rewindAfterMarkAndGetVersion() {
            return currentVersion.isLessThan(VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED);
        }

        @Override
        public int directRead(ByteBuffer dst) throws IOException {
            return read(dst);
        }

        @Override
        public long alignWithStartEntry() {
            return position();
        }

        @Override
        public long getAppendIndex() throws IOException {
            return getLong();
        }

        @Override
        public byte getContentType() {
            return UNSPECIFIED_CONTENT_TYPE;
        }

        @Override
        public long getTerm() throws IOException {
            return BASE_TERM;
        }

        @Override
        public int endChecksumAndValidate() throws IOException {
            if (currentVersion.isAtLeast(VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED)) {
                int fakeChecksum = (int) this.checksum.getValue();
                beginChecksum();
                return fakeChecksum;
            }
            ensureAvailableToRead(Integer.BYTES);
            int checksum = (int) this.checksum.getValue();
            int storedChecksum = buffer.getInt();
            if (checksum != storedChecksum) {
                throw new ChecksumMismatchException(storedChecksum, checksum);
            }
            beginChecksum();

            return checksum;
        }

        @Override
        public void beginChecksum() {
            checksum.reset();
        }

        @Override
        public int getChecksum() {
            return (int) this.checksum.getValue();
        }

        @Override
        public long position() {
            return buffer.position();
        }

        @Override
        public void position(long byteOffset) {
            buffer.position(toIntExact(byteOffset));
            beginChecksum();
        }

        private void ensureAvailableToRead(int i) throws ReadPastEndException {
            if (remaining() < i || position() + i > writer.position()) {
                throw ReadPastEndException.INSTANCE;
            }
        }

        private void updateCrc(int size) {
            checksum.update(buffer.array(), buffer.position(), size);
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            int remaining = dst.remaining();
            ensureAvailableToRead(remaining);
            dst.mark();
            dst.put(buffer);
            dst.reset();
            checksum.update(dst);
            return remaining;
        }

        @Override
        public boolean isOpen() {
            return !isClosed;
        }

        @Override
        public boolean supportsEntrySkipping() {
            return false;
        }

        @Override
        public boolean isAtStartOfFullEntry() throws IOException {
            throw new IllegalStateException("Skipping log entries not supported");
        }

        @Override
        public long goToNextEntry() throws IOException {
            throw new IllegalStateException("Skipping log entries not supported");
        }

        @Override
        public LogPosition goToEndOfEntry() throws IOException {
            throw new IllegalStateException("Skipping log entries not supported");
        }

        @Override
        public long getMaxTxId() throws IOException {
            throw new IllegalStateException("Max transaction id not supported");
        }

        @Override
        public void skip(int length) throws IOException {
            throw new IllegalStateException("Skipping bytes not supported");
        }

        @Override
        public void reloadChannelStateBeforeCurrentPosition() {
            // no-op
        }
    }

    public static class Writer extends ByteBufferBase implements FlushableLogPositionAwareChannel {
        private final Checksum checksum = CHECKSUM_FACTORY.get();

        private long appendedBytes;

        Writer(ByteBuffer buffer) {
            super(buffer);
        }

        @Override
        public Writer put(byte b) {
            buffer.put(b);
            return updateCrc(Byte.BYTES);
        }

        @Override
        public Writer putShort(short s) {
            buffer.putShort(s);
            return updateCrc(Short.BYTES);
        }

        @Override
        public Writer putInt(int i) {
            buffer.putInt(i);
            return updateCrc(Integer.BYTES);
        }

        @Override
        public Writer putLong(long l) {
            buffer.putLong(l);
            return updateCrc(Long.BYTES);
        }

        @Override
        public Writer putFloat(float f) {
            buffer.putFloat(f);
            return updateCrc(Float.BYTES);
        }

        @Override
        public Writer putDouble(double d) {
            buffer.putDouble(d);
            return updateCrc(Double.BYTES);
        }

        @Override
        public Writer put(byte[] bytes, int offset, int length) {
            buffer.put(bytes, offset, length);
            checksum.update(bytes, offset, length);
            appendedBytes += length;
            return this;
        }

        @Override
        public Writer putVersion(byte version) {
            if (KernelVersion.getForVersion(version).isLessThan(VERSION_ENVELOPED_TRANSACTION_LOGS_GUARANTEED)) {
                return put(version);
            }
            return this;
        }

        @Override
        public WritableChannel putAppendIndex(long appendIndex) {
            return putLong(appendIndex);
        }

        @Override
        public Writer putAll(ByteBuffer src) {
            src.mark();
            buffer.put(src);
            src.reset();
            checksum.update(src);
            appendedBytes += src.remaining();
            return this;
        }

        @Override
        public Flushable prepareForFlush() {
            return NO_OP_FLUSHABLE;
        }

        @Override
        public int putChecksum() {
            int value = (int) this.checksum.getValue();
            buffer.putInt(value);
            appendedBytes += Integer.BYTES;
            return value;
        }

        @Override
        public void beginChecksumForWriting() {
            checksum.reset();
        }

        private Writer updateCrc(int size) {
            checksum.update(buffer.array(), buffer.position() - size, size);
            appendedBytes += size;
            return this;
        }

        @Override
        public int write(ByteBuffer byteBuffer) throws IOException {
            int remaining = byteBuffer.remaining();
            appendedBytes += remaining;
            byteBuffer.mark();
            buffer.put(byteBuffer);
            byteBuffer.reset();
            checksum.update(byteBuffer);
            return remaining;
        }

        @Override
        public int write(ByteBuffer buffer, long offset) throws IOException {
            // This implementation doesn't have to care about offset, falling back to regular one.
            return write(buffer);
        }

        @Override
        public boolean handlesRotationInternally() {
            return false;
        }

        @Override
        public boolean isOpen() {
            return !isClosed;
        }

        @Override
        public void resetAppendedBytesCounter() {
            appendedBytes = 0;
        }

        @Override
        public long getAppendedBytes() {
            return appendedBytes;
        }
    }
}
