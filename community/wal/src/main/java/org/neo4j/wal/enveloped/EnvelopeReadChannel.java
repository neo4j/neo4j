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
package org.neo4j.wal.enveloped;

import static java.lang.Math.min;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.util.Preconditions.checkState;
import static org.neo4j.util.Preconditions.requireNonNegative;
import static org.neo4j.util.Preconditions.requirePowerOfTwo;
import static org.neo4j.wal.entry.TailUtils.checkTail;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.IGNORE_CONTENT_VERSION;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.KERNEL_CONTENT_TYPE;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.REPLICATED_TX_CONTENT_TYPE;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.UNSPECIFIED_INDEX;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.UNSPECIFIED_TERM;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.Arrays;
import org.neo4j.io.fs.ChecksumMismatchException;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.io.memory.NativeScopedBuffer;
import org.neo4j.io.memory.ScopedBuffer;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogPositionMarker;
import org.neo4j.wal.LogVersionBridge;
import org.neo4j.wal.LogVersionedStoreChannel;
import org.neo4j.wal.ReadableLogChannel;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeHeader;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;

/**
 * A channel for reading segmented data from a file. All reads are buffer, one segment at a time.
 * Each segment can contain one or more envelopes, with optional padding in the end. The padding
 * is used when there is not enough room left in the segment to fit an envelope with payload size 1.
 * <p>
 * Envelops can be described by the following struct:
 * <pre>
 * envelope {
 *     int checksum;
 *     byte envelopeType;
 *     int payloadLength;
 *     byte version;
 *     int previousChecksum;
 *     byte payload[payloadLength];
 * }
 * </pre>
 *
 * The {@code buffer} position denotes the current read position.
 * The bounds of the current payload is tracked by {@code payloadStartOffset} and {@code payloadEndOffset}.
 * <pre>
 *
 * ... ---> | <---      segmentBlockSize      ---> | <---      segmentBlockSize      ---> | <--- ...
 *          | <---           buffer           ---> |
 *
 *         buffer.position(0)  buffer.position()  buffer.capacity()
 *          ↓                      ↓               ↓
 *          | [envelope] [HHH   payload     ][000] | [           envelope               ] |
 *                           ↑              ↑
 *               payloadStartOffset     payloadEndOffset
 * </pre>
 *
 * @see LogEnvelopeHeader
 * @see EnvelopeType
 * @see EnvelopeWriteChannel
 */
public class EnvelopeReadChannel implements ReadableLogChannel {
    private static final long UNSPECIFIED_SEGMENT = -1;

    private final LogVersionBridge bridge;
    private final ScopedBuffer scopedBuffer;
    private final boolean raw;
    protected final ByteBuffer buffer;
    private final int segmentBlockSize;
    private final int segmentShift;
    private LogVersionedStoreChannel channel;
    // The log file header of the current file.
    private LogHeader logHeader;
    private LogEnvelopeHeaderSerializer logEnvelopeHeaderSerializer =
            LogEnvelopeHeader.envelopeHeaderSerializer(LogFormat.V10);
    private int headerSize = logEnvelopeHeaderSerializer.envelopeHeaderSize();
    private int maxPaddingSize = logEnvelopeHeaderSerializer.maxEnvelopePaddingSize();
    // In some situations we're not able to enforce the checksum chain, like when we reposition
    // the channel position as we don't know the checksum of the envelope before it.
    private boolean enforceChecksumChain;
    protected int currentChecksum;
    protected int previousChecksum;
    protected long currentSegment;
    protected EnvelopeType payloadType;
    protected long currentIndex = UNSPECIFIED_INDEX;
    protected long currentTerm = UNSPECIFIED_TERM;
    protected long currentMaxTxId = UNKNOWN_TX_ID;
    protected byte currentContentType = UNSPECIFIED_CONTENT_TYPE;
    protected byte payloadVersion;
    protected int payloadStartOffset;
    protected int payloadEndOffset;
    private volatile boolean closed;

    public EnvelopeReadChannel(
            LogVersionedStoreChannel startingChannel,
            int segmentBlockSize,
            LogVersionBridge bridge,
            MemoryTracker memoryTracker,
            boolean raw)
            throws IOException {
        this.channel = requireNonNull(startingChannel);
        requirePowerOfTwo(segmentBlockSize);
        this.segmentBlockSize = segmentBlockSize;
        this.segmentShift = 31 - Integer.numberOfLeadingZeros(segmentBlockSize);
        this.bridge = requireNonNull(bridge);
        this.raw = raw;

        boolean successfulInitialization = false;
        this.scopedBuffer = new NativeScopedBuffer(segmentBlockSize, LITTLE_ENDIAN, memoryTracker);
        try {
            this.buffer = scopedBuffer.getBuffer();

            long startPosition = channel.position();
            readAndValidateFileHeader();
            if (startPosition < segmentBlockSize) {
                startPosition = segmentBlockSize;
            }

            LogPositionMarker positionMarker = new LogPositionMarker();
            positionMarker.mark(channel.getLogVersion(), startPosition);
            setLogPosition(positionMarker);
            successfulInitialization = true;
        } finally {
            if (!successfulInitialization) {
                close();
            }
        }
    }

    /**
     * Positions the channel either at the beginning of the first entry found (this means not moving at all if this
     * is satisfied already) or at the end of the entry stream if there are no new entries to be found.
     *
     * @return starting position of the start entry, or end of the last entry if there are no start entries to be found
     */
    @Override
    public long alignWithStartEntry() throws IOException {
        try {
            // A fully consumed payload sits on an entry boundary, so rewinding would re-read that entry
            if (payloadType == null || checkForEndOfEnvelope()) {
                readEnvelopeHeader();
            } else {
                buffer.position(payloadStartOffset);
            }
            if (payloadType != EnvelopeType.FULL && payloadType != EnvelopeType.BEGIN) {
                goToNextEntry();
            }
            return position() - headerSize;
        } catch (ReadPastEndException e) {
            buffer.position(payloadEndOffset);
            return position();
        }
    }

    public long entryIndex() {
        return currentIndex;
    }

    @Override
    public LogPosition firstEntryPosition() throws IOException {
        long currentPosition = position();
        try {
            position(logHeader().getStartPosition().getByteOffset());
            var pos = alignWithStartEntry();
            return new LogPosition(getLogVersion(), pos);
        } finally {
            position(currentPosition);
        }
    }

    @Override
    public long getTerm() {
        return currentTerm;
    }

    @Override
    public long getLogVersion() {
        return channel.getLogVersion();
    }

    @Override
    public LogFormat getLogFormatVersion() {
        return channel.getLogFormatVersion();
    }

    /**
     *
     * @return test start of the current envelope
     */
    @Override
    public long position() {
        return (currentSegment * segmentBlockSize) + buffer.position();
    }

    @Override
    public void resetToPosition(long byteOffset) throws IOException {
        currentSegment = UNSPECIFIED_SEGMENT;
        position(byteOffset);
    }

    /**
     * Resumes reading after a stale buffered segment by re-reading only the tail of the current segment,
     * leaving the header-chain state in place so the next {@link #readEnvelopeHeader()} revalidates the
     * join through the checksum chain itself. Falls back to {@link #resetToPosition(long)} when the buffered
     * state no longer ends at {@code byteOffset}. The caller must ensure the log version has not changed.
     */
    public void resumeInPlace(long byteOffset) throws IOException {
        long newSegment = byteOffset >> segmentShift;
        int bufferOffset = getSegmentOffset(byteOffset);
        // read state has moved past byteOffset: a partly read multi-envelope entry, a torn header committed
        // before its checks, or checkTail's look-ahead loading later segments
        if (newSegment != currentSegment || bufferOffset != payloadEndOffset) {
            resetToPosition(byteOffset);
            return;
        }

        fillSegmentFrom(bufferOffset);
        buffer.position(bufferOffset);
    }

    @Override
    public void position(long byteOffset) throws IOException {
        requireNonNegative(byteOffset);

        LogPositionMarker positionMarker = new LogPositionMarker();
        positionMarker.mark(channel.getLogVersion(), byteOffset);
        setLogPosition(positionMarker);
    }

    @Override
    public LogPositionMarker getCurrentLogPosition(LogPositionMarker positionMarker) throws IOException {
        positionMarker.mark(channel.getLogVersion(), position());
        return positionMarker;
    }

    @Override
    public LogPosition getCurrentLogPosition() throws IOException {
        return new LogPosition(channel.getLogVersion(), position());
    }

    /**
     * Position the channel to a given position. If the position is within the envelope header it will
     * be moved to the start of the next payload.
     */
    @Override
    public void setLogPosition(LogPositionMarker positionMarker) throws IOException {
        if (positionMarker.getLogVersion() != channel.getLogVersion()) {
            throw new IllegalArgumentException("Trying to set position with version: %d, while channel has version: %d."
                    .formatted(positionMarker.getLogVersion(), channel.getLogVersion()));
        }

        long byteOffset = positionMarker.getByteOffset();
        long newSegment = byteOffset >> segmentShift;
        int newBufferOffset = getSegmentOffset(byteOffset);

        if (newSegment == 0) {
            throw new IOException("Invalid position: " + positionMarker);
        }

        if (newSegment == currentSegment) {
            if (newBufferOffset < payloadStartOffset || newBufferOffset > payloadEndOffset) {
                readAllEnvelopesUpToIncluding(newBufferOffset, false);
            }
        } else {
            loadSegmentIntoBuffer(newSegment);
            if (newBufferOffset != 0 || newSegment == 1) {
                // Read into envelopes, possibly skipping START_OFFSET entry
                // also setup checksum values
                readAllEnvelopesUpToIncluding(newBufferOffset, false);
            } else {
                // disable checking as we don't want to load previous segment
                payloadType = null;
                enforceChecksumChain = false;
                if (buffer.remaining() > headerSize) {
                    try {
                        // peek at envelope header
                        readEnvelopeHeader();
                        // rollback state ready for client to read into the envelope, but with previousChecksum
                        // and currentIndex initialised
                        currentChecksum = previousChecksum;
                        if (payloadType == EnvelopeType.BEGIN || payloadType == EnvelopeType.FULL) {
                            --currentIndex;
                        }
                    } catch (Exception e) {
                        // retain old behaviour where the channel will throw on next read
                        // have to reload segment as checking for preallocation, partial headers, etc may change the
                        // buffer
                        loadSegmentIntoBuffer(newSegment);
                        currentIndex = UNSPECIFIED_INDEX;
                        previousChecksum = logHeader.getPreviousLogFileChecksum();
                        currentChecksum = previousChecksum;
                        enforceChecksumChain = false;
                    }
                    // rollback remaining state
                    payloadType = null;
                    payloadStartOffset = 0;
                    payloadEndOffset = 0;
                    currentTerm = UNSPECIFIED_TERM;
                    currentMaxTxId = UNKNOWN_TX_ID;
                    currentContentType = UNSPECIFIED_CONTENT_TYPE;
                }
            }
        }
        checkState(
                newBufferOffset == 0 || newBufferOffset <= payloadEndOffset,
                "Invalid end of payload offset: %d. Expected payloadEndOffset: %d.",
                newBufferOffset,
                payloadEndOffset);

        buffer.position(Math.max(newBufferOffset, payloadStartOffset));
    }

    /**
     * Temporary because we are planning to get the checksum from the latest checkpoint instead of having to
     * read it from the channel. Might need something like this for the checkpoint log or tests though. But this
     * is a warning to not depend on it because it might change soon.
     *
     * @return checksum
     */
    public int temporaryFindPreviousChecksumBeforePosition(long byteOffset) throws IOException {
        long newSegment = byteOffset >> segmentShift;
        int newBufferOffset = getSegmentOffset(byteOffset);

        if (newSegment == 0) {
            throw new IOException("Invalid position: " + byteOffset);
        }

        // Read previous if at boundary
        if (newBufferOffset == 0 && newSegment != 1) {
            newSegment = newSegment - 1;
            newBufferOffset = segmentBlockSize;
        }

        if (newSegment != currentSegment) {
            loadSegmentIntoBuffer(newSegment);
        }

        readAllEnvelopesUpToIncluding(newBufferOffset, true);
        checkState(
                newBufferOffset == 0 || newBufferOffset <= payloadEndOffset,
                "Invalid end of payload offset: %d. Expected payloadEndOffset: %d.",
                newBufferOffset,
                payloadEndOffset);

        buffer.position(Math.max(newBufferOffset, payloadStartOffset));
        return currentChecksum;
    }

    @Override
    public void beginChecksum() {}

    public void setPositionUnsafe(long byteOffset) throws IOException {
        long newSegment = byteOffset >> segmentShift;
        int newBufferOffset = getSegmentOffset(byteOffset);
        if (newSegment != currentSegment) {
            loadSegmentIntoBuffer(newSegment);
        }
        buffer.position(newBufferOffset);
        payloadType = null;
        enforceChecksumChain = false;
        readEnvelopeHeader();
    }

    /**
     * Move the channel to a specific entryIndex.
     *
     * @return position of the next entry
     * @throws IOException          I/O error from channel.
     * @throws ReadPastEndException if the end is reached.
     */
    public long goToEntry(long entryIndex) throws IOException {
        if (entryIndex <= logHeader.getLastAppendIndex()) {
            throw new IllegalArgumentException("Invalid entry index: " + entryIndex + " is in a previous log file");
        }
        if (channel.size() <= segmentBlockSize) {
            // nothing except the header in this file
            throw ReadPastEndException.INSTANCE;
        }

        int totalSegments = Math.toIntExact(Math.ceilDiv(channel.size(), segmentBlockSize));

        var segmentBinarySearch = new SegmentBinarySearch(this, totalSegments, segmentBlockSize);
        var segmentPosition = LogBinarySearch.binarySearch(segmentBinarySearch, entryIndex);

        if (segmentPosition == -1) {
            // the header check above guarantees that the entry is in this file (if any). This therefor should only be
            // possible if the file is empty;
            throw ReadPastEndException.INSTANCE;
        }

        if (segmentPosition != position()) {
            position(segmentPosition);
            readEnvelopeHeader();
        }

        while (currentIndex < entryIndex) {
            goToNextEntry();
        }
        return position() - headerSize;
    }

    @Override
    public int endChecksumAndValidate() {
        return currentChecksum;
    }

    @Override
    public int getChecksum() {
        return currentChecksum;
    }

    public int getPreviousChecksum() {
        return previousChecksum;
    }

    @Override
    public byte markAndGetVersion(LogPositionMarker marker) throws IOException {
        // Mark before reading since getVersion can throw ReadPastEndException
        marker.mark(channel.getLogVersion(), position());

        byte versionByte = getVersion();
        checkState(versionByte != IGNORE_CONTENT_VERSION, "Could not find a valid envelope header.");

        // Mark position to start of envelope
        long position = position();
        if (buffer.position() == payloadStartOffset) {
            position -= headerSize;
        }
        marker.mark(channel.getLogVersion(), position);

        return versionByte;
    }

    @Override
    public boolean rewindAfterMarkAndGetVersion() {
        return false;
    }

    @Override
    public byte get() throws IOException {
        ensureDataExists(Byte.BYTES);
        return buffer.get();
    }

    @Override
    public short getShort() throws IOException {
        ensureDataExists(Short.BYTES);
        return buffer.getShort();
    }

    @Override
    public int getInt() throws IOException {
        ensureDataExists(Integer.BYTES);
        return buffer.getInt();
    }

    @Override
    public long getLong() throws IOException {
        ensureDataExists(Long.BYTES);
        return buffer.getLong();
    }

    @Override
    public float getFloat() throws IOException {
        ensureDataExists(Float.BYTES);
        return buffer.getFloat();
    }

    @Override
    public double getDouble() throws IOException {
        ensureDataExists(Double.BYTES);
        return buffer.getDouble();
    }

    /**
     * If the channel is positioned just before a new envelope/at the end of a previous envelope
     * this will read in the LogEnvelopeHeader information and position the channel at the start
     * of the data. In contrast to alignToStartEntry it will not seek to the start of a full entry.
     * Also, it will not move the channel position if the channel is already positioned within the payload
     * This is particularly useful when operating on a newly opened channel as it allows the properties
     * of the initial envelope to be read.
     * @throws IOException when there are errors on the underlying StoreChannel
     * @throws ReadPastEndException when reading the header takes the channel past the
     * (possibly bridged) end of the file
     */
    public void readEnvelopeHeaderIfRequired() throws IOException {
        if (checkForEndOfEnvelope()) {
            readEnvelopeHeader();
        }
    }

    @Override
    public void get(byte[] bytes, int length) throws IOException {
        assert length <= bytes.length;

        try {
            var bytesRead = 0;
            while (bytesRead < length) {
                readEnvelopeHeaderIfRequired();

                final var chunkSize = min(payloadEndOffset - buffer.position(), length - bytesRead);
                ensureDataExists(chunkSize);
                buffer.get(bytes, bytesRead, chunkSize);
                bytesRead += chunkSize;
            }
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }
    }

    @Override
    public byte getVersion() throws IOException {
        readEnvelopeHeaderIfRequired();
        return payloadVersion;
    }

    @Override
    public byte getContentType() throws IOException {
        readEnvelopeHeaderIfRequired();
        return currentContentType;
    }

    @Override
    public long getAppendIndex() throws IOException {
        return entryIndex();
    }
    /**
     * The highest transaction id in the log up to and including the envelope the channel is positioned in.
     * <p>
     * Returns {@link org.neo4j.storageengine.api.TransactionIdStore#UNKNOWN_TX_ID} for log formats before
     * {@link LogFormat#V11}, for logs that carry no transactions, and - like {@link #getTerm()} - immediately after
     * positioning exactly on a segment boundary, where the channel deliberately avoids loading the preceding
     * segment and reports nothing until the first envelope is read.
     */
    @Override
    public long getMaxTxId() {
        return currentMaxTxId;
    }
    /**
     * Move the channel to the start of the next transaction entry (either kernel or replicated from Raft), skipping
     * over any non-tx entries along the way.
     *
     * @return position of the next transaction entry
     * @throws IOException I/O error from channel.
     * @throws ReadPastEndException if the end is reached.
     */
    public long goToNextTransactionEntry() throws IOException {
        byte contentType;
        do {
            goToNextEntry();
            contentType = getContentType();
        } while (contentType != KERNEL_CONTENT_TYPE
                && contentType != UNSPECIFIED_CONTENT_TYPE
                && contentType != REPLICATED_TX_CONTENT_TYPE);
        return position() - headerSize;
    }

    @Override
    public boolean supportsEntrySkipping() {
        return true;
    }

    /**
     * Move the channel to the next start of the next entry.
     *
     * @return position of the next entry
     * @throws IOException          I/O error from channel.
     * @throws ReadPastEndException if the end is reached.
     */
    @Override
    public long goToNextEntry() throws IOException {
        do {
            goToNextEnvelope();
        } while (payloadType != EnvelopeType.FULL && payloadType != EnvelopeType.BEGIN);
        return position() - headerSize;
    }

    /**
     * Move the channel to the next envelope. This method should be used carefully since it may set the
     * position in the middle of an entry.
     *
     * @return position of the next entry
     * @throws IOException          I/O error from channel.
     * @throws ReadPastEndException if the end is reached.
     */
    public long goToNextEnvelope() throws IOException {
        skipToNextEnvelope();
        readEnvelopeHeader();
        return position() - headerSize;
    }

    public boolean isStartEnvelope() {
        return payloadType == EnvelopeType.FULL || payloadType == EnvelopeType.BEGIN;
    }

    @Override
    public boolean isAtStartOfFullEntry() throws IOException {
        if (checkForEndOfEnvelope()) {
            readEnvelopeHeader();
        }
        return (isStartEnvelope() && buffer.position() == payloadStartOffset);
    }

    /**
     * If not already at the end of an entry then moves to the end of that entry
     * otherwise seeks to the end of the following entry
     * @return LogPosition at the end of the possibly multi-envelope entry
     * @throws IOException          I/O error from channel.
     * @throws ReadPastEndException if the end is reached.
     */
    @Override
    public LogPosition goToEndOfEntry() throws IOException {
        if (buffer.position() == payloadEndOffset
                || (payloadType != EnvelopeType.FULL && payloadType != EnvelopeType.END)) {
            do {
                skipToNextEnvelope();
                readEnvelopeHeader();
            } while (payloadType != EnvelopeType.FULL && payloadType != EnvelopeType.END);
        }
        skipToNextEnvelope();
        return getCurrentLogPosition();
    }

    @Override
    public void skip(int length) throws IOException {
        assert length >= 0;

        try {
            int bytesToRead = length;

            while (bytesToRead != 0) {
                readEnvelopeHeaderIfRequired();

                int envelopeRemaining = payloadEndOffset - buffer.position();

                if (envelopeRemaining >= bytesToRead) {
                    // position in current envelope so skip and end
                    buffer.position(buffer.position() + bytesToRead);
                    bytesToRead = 0;
                } else {
                    // skip over this envelope
                    buffer.position(payloadEndOffset);
                    bytesToRead -= envelopeRemaining;
                }
            }
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }
    }

    @Override
    public void reloadChannelStateBeforeCurrentPosition() throws IOException {
        int initialPosition = buffer.position();
        if (initialPosition < headerSize) {
            // if at start of initial segment just read the header
            if (currentSegment <= 1) {
                previousChecksum = logHeader.getPreviousLogFileChecksum();
                currentChecksum = previousChecksum;
                currentIndex = logHeader.getLastAppendIndex();
                currentTerm = logHeader.getLastTerm();
                currentMaxTxId = logHeader.getPreviousFileMaxTxId();
                enforceChecksumChain = true;
                return;
            }
            // read previous segment and set position at the end
            loadSegmentIntoBuffer(currentSegment - 1);
            readAllEnvelopesUpToIncluding(endOfContentInLoadedSegment(), true);
            // stand at the segment end with any zero padding consumed, as after a flush-ending segment
            buffer.position(buffer.limit());
            payloadStartOffset = buffer.limit();
            payloadEndOffset = buffer.limit();
        } else {
            readAllEnvelopesUpToIncluding(initialPosition, true);
            // payloadStartOffset wins when initialPosition sits in the segment's trailing padding, which reports
            // as the payload at the segment end - standing there keeps the position within the payload bounds
            buffer.position(Math.max(initialPosition, payloadStartOffset));
        }
    }

    @Override
    public boolean isOpen() {
        return !closed;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            try {
                channel.close();
            } finally {
                scopedBuffer.close();
                channel = null;
            }
        }
    }

    public LogHeader logHeader() {
        return logHeader;
    }

    LogVersionedStoreChannel channel() {
        return channel;
    }

    private int endOfContentInLoadedSegment() throws IOException {
        int offset = 0;
        final int limit = buffer.limit();
        while (!isEndOfContent(offset)) {
            int payloadLength = logEnvelopeHeaderSerializer.peekPayloadLength(buffer, offset);
            if (payloadLength <= 0) {
                break;
            }
            offset += headerSize + payloadLength;
        }
        int endOfContent = min(offset, limit);
        enforceZerosFrom(endOfContent, limit);
        return endOfContent;
    }

    // Whether nothing but zero padding can follow this offset: either the segment has too little room left for
    // another envelope header, or the byte where the next envelope's type would sit reads as ZERO. Uses absolute
    // gets so the buffer's position is left untouched.
    private boolean isEndOfContent(int offset) {
        return buffer.limit() - offset <= headerSize
                || logEnvelopeHeaderSerializer.peekEnvelopeType(buffer, offset) == EnvelopeType.ZERO.typeValue;
    }

    // Same zero check readEnvelopeHeader()/enforceZeros() would have made had we walked this region
    // envelope by envelope instead of jumping straight to it -- catches corruption in what should be
    // trailing zero padding, using absolute gets so the buffer's position is left untouched.
    private void enforceZerosFrom(int fromOffset, int limit) throws IOException {
        int offset = fromOffset;
        while (limit - offset >= Long.BYTES) {
            if (buffer.getLong(offset) != 0) {
                break;
            }
            offset += Long.BYTES;
        }
        while (offset < limit) {
            if (buffer.get(offset) != 0) {
                throw new InvalidLogEnvelopeReadException(
                        "Unexpected non-zero data found at offset %d of segment %d. Expecting only zeros from offset %d onward."
                                .formatted(offset, currentSegment - 1, fromOffset));
            }
            offset++;
        }
    }

    private void readAllEnvelopesUpToIncluding(int bufferOffset, boolean forceReadingEvenIfAtEnd) throws IOException {
        assert currentSegment != 0;
        payloadType = null;
        // We need to skip the first checksum chain check as we don't know the previous checksum.
        enforceChecksumChain = false;
        payloadVersion = IGNORE_CONTENT_VERSION;
        buffer.position(0);
        payloadStartOffset = 0;
        payloadEndOffset = 0;

        if (bufferOffset == buffer.limit() && !forceReadingEvenIfAtEnd) {
            // Positioning at the end of the file
            buffer.position(bufferOffset);
            payloadStartOffset = bufferOffset;
            payloadEndOffset = bufferOffset;
            return;
        }

        if (currentSegment == 1) {
            consumeStartOffsetEnvelopeIfPresent();

            // Since we're in the first segment, we might be able to restore the previous checksum from the file
            // header.
            if (logHeader != null) {
                previousChecksum = logHeader.getPreviousLogFileChecksum();
                currentChecksum = previousChecksum;
                enforceChecksumChain = true;
            }

            if (bufferOffset <= buffer.position()) {
                // One of the two situation:
                // (a) didn't had an START_OFFSET envelope, which means buffer.position() is still 0 and we
                //     asked for bufferOffset to be 0. So we can just return and don't have to read anything
                //     else
                // (b) we had an START_OFFSET envelope, which means buffer.position() is now pointing to after
                //     it and we asked for an offset inside the START_OFFSET envelope. So we don't have to
                //     read anything else since we already skipped the START_OFFSET and positioned the buffer
                //     at the start of the next envelope.
                return;
            }
        }

        while (payloadEndOffset < bufferOffset) {
            if (isEndOfContent(payloadEndOffset)) {
                // bufferOffset points into the zeros that close this segment. No envelope ends in there.
                // This could be preallocated file content, or zero padding
                // We don't want to walk further than the available data, so end the loop here.
                enforceZerosFrom(payloadEndOffset, buffer.limit());
                if (buffer.limit() - payloadEndOffset > maxPaddingSize) {
                    // Wider than the writer ever pads, so these zeros are not padding but the pre-allocated
                    // space after the last content in the file. Report the file end.
                    throw ReadPastEndException.INSTANCE;
                }
                payloadStartOffset = buffer.limit();
                payloadEndOffset = buffer.limit();
                break;
            }
            readEnvelopeHeader();
            skipToNextEnvelope();
        }
    }

    private void consumeStartOffsetEnvelopeIfPresent() throws IOException {
        assert buffer.position() == 0 : "buffer was not positioned at 0 when started checking for START_OFFSET";

        buffer.getInt(); // envelope checksum
        var type = EnvelopeType.of(buffer.get());
        if (type == EnvelopeType.START_OFFSET) {
            int offsetLength = buffer.getInt();
            assert offsetLength > 0 : "START_OFFSET payload length should be bigger than 0";
            buffer.position(headerSize); // Skip the whole header.
            enforceZeros(offsetLength);
            assert buffer.position() == headerSize + offsetLength
                    : "buffer should have been positioned after START_OFFSET envelope";
            payloadStartOffset = buffer.position();
            payloadEndOffset = buffer.position();
        } else {
            // Not a START_OFFSET, so we rewind to read the envelope and process it as usual.
            buffer.position(0);
        }
    }

    protected void skipToNextEnvelope() throws IOException {
        try {
            buffer.position(payloadEndOffset);
        } catch (IllegalArgumentException e) {
            // Either an incomplete envelope, or a larger corruption if there is things after this segment.
            // Would only get here in the unlikely case that the checksums did not mismatch even though the
            // envelope wasn't complete.
            buffer.position(buffer.limit());
            checkTail(
                    this,
                    new LogPosition(channel.getLogVersion(), currentSegment * segmentBlockSize + payloadStartOffset),
                    e);
            throw new IncompleteEnvelopeReadException("Could not go to end of envelope", e);
        }
    }

    private void ensureDataExists(int requestedNumberOfBytes) throws IOException {
        try {
            readEnvelopeHeaderIfRequired();

            bufferCheck(requestedNumberOfBytes);
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }
    }

    private void handleClosedChannelException(ClosedChannelException e) throws ClosedChannelException {
        // We don't want to check the closed flag every time we read, instead we can avoid unnecessary the
        // read and catch ClosedChannelException where we see if the channel being closed was
        // deliberate or not. If it was deliberately closed then throw IllegalStateException instead so
        // that callers won't treat this as a kernel panic.
        if (channel == null || !channel.isOpen()) {
            throw new IllegalStateException("This log channel has been closed", e);
        }

        // OK, this channel was closed without us really knowing about it, throw exception as is.
        throw e;
    }

    private void bufferCheck(int requestedNumberOfBytes) throws IOException {
        if (buffer.remaining() < requestedNumberOfBytes) {
            throw new IncompleteEnvelopeReadException(
                    "Entry underflow. %d bytes was requested, but only %d are available."
                            .formatted(requestedNumberOfBytes, buffer.remaining()));
        }
    }

    protected boolean checkForEndOfEnvelope() throws InvalidLogEnvelopeReadException {
        if (buffer.position() > payloadEndOffset) {
            throw new InvalidLogEnvelopeReadException(
                    "Read has gone past an envelope boundary at position: %d of segment: %d. payloadEndOffset: %d, Envelope type: %s."
                            .formatted(buffer.position(), currentSegment, payloadEndOffset, payloadType));
        }
        return buffer.position() == payloadEndOffset;
    }

    private void enforceTerminalZeros() throws IOException {
        enforceZeros(buffer.remaining());
    }

    private void enforceZeros(int length) throws IOException {
        checkState(
                length <= buffer.remaining(),
                "Tried to enforce more zeros (%d) than the buffer's remaining size (%d).",
                length,
                buffer.remaining());

        while (length >= Long.BYTES) {
            long value = buffer.getLong();
            if (value != 0) {
                buffer.position(buffer.position() - Long.BYTES);
                // We break here, so it will continue on the loop below and point out exactly
                // the position where the non-zero was found.
                break;
            }
            length -= Long.BYTES;
        }
        while (length > 0) {
            final var value = buffer.get();
            if (value != 0) {
                buffer.position(buffer.position() - Byte.BYTES);
                printExcessData();
            }
            length -= Byte.BYTES;
        }
    }

    private void printExcessData() throws InvalidLogEnvelopeReadException {
        // don't need to fill up from the entire segment block size
        long position = position();
        final int remaining = Math.min(buffer.remaining(), 1024);
        final var excess = new byte[remaining];
        buffer.get(excess);
        throw new InvalidLogEnvelopeReadException("Unexpected data found at end of buffer at position: " + position
                + ". Expecting only zeros at this point. Found: " + Arrays.toString(excess));
    }

    protected void readEnvelopeHeader() throws IOException {
        EnvelopeHeader header;
        // Loop until we find the next header, or throws read past end exception
        while (true) {

            // Out of loaded bytes: either a short segment load the writer has since grown, or padding
            if (buffer.remaining() <= headerSize) {
                if (rereadGrownSegmentTail()) {
                    continue;
                }
                // Or could be broken last entry if we technically had room for the header
                if (buffer.capacity() - buffer.position() > headerSize) {
                    checkIfIncompleteEnvelopeHeader();
                } else {
                    enforceTerminalZeros();
                }
                nextSegment();
            }

            // Peek at the header start without consuming, since ZERO-type "headers" are really
            // padding and must not be parsed as a whole envelope header.
            header = logEnvelopeHeaderSerializer.deserializeEnvelopeHeader(buffer, buffer.position());

            if (header.type() == EnvelopeType.START_OFFSET) {
                consumeStartOffsetEnvelopeIfValid();
                continue;
            }
            if (header.type() != EnvelopeType.ZERO) {
                break;
            }

            if (header.checksum() != 0) {
                // checkTail scans from the buffer position, so step past only the checksum and the ZERO type byte:
                // the rest of the would-be header must be scanned for non-zero data too
                final int checkedBytes = LogEnvelopeHeaderSerializerV10.OFFSET_ENVELOPE_TYPE + Byte.BYTES;
                buffer.position(buffer.position() + checkedBytes);
                LogPosition currentLogPosition = getCurrentLogPosition();
                checkTail(this, currentLogPosition, null);
                // If tail was fine it is still an incomplete envelope to be handled
                throw new IncompleteEnvelopeReadException("Unexpected data found at "
                        + new LogPosition(
                                currentLogPosition.getLogVersion(), currentLogPosition.getByteOffset() - checkedBytes)
                        + " Found: " + header.checksum());
            }

            // Found zeroes, figure out if we are in padding or end of pre-allocated file
            final int zeroTail = buffer.remaining();
            enforceTerminalZeros();
            // The writer's padding bound is inclusive, so a tail of exactly MAX_ZERO_PADDING_SIZE is still padding.
            if (zeroTail > maxPaddingSize) {
                // Must be the end of actual content in a longer pre-allocated file
                // So we throw, to avoid the loop to keep going and just read a lot of zeroes
                // until the end of the file.

                // Position should be reset so we know where the actual content ended
                buffer.position(buffer.position() - zeroTail);
                throw ReadPastEndException.INSTANCE;
            }
        }

        // now safe to advance over header to payload start
        buffer.position(buffer.position() + headerSize);
        int nextPayloadLength = header.payloadLength();

        payloadType = header.type();
        payloadVersion = header.kernelVersion();
        currentIndex = header.appendIndex();
        currentTerm = header.term();
        currentMaxTxId = header.txId();
        currentContentType = header.contentType();
        payloadStartOffset = buffer.position();
        payloadEndOffset = payloadStartOffset + nextPayloadLength;
        if (payloadEndOffset > segmentBlockSize) {
            throw new InvalidLogEnvelopeReadException(
                    "Envelope span segment boundary - start: %d, length: %d, segmentBlockSize: %d."
                            .formatted(payloadStartOffset, nextPayloadLength, segmentBlockSize));
        }

        if (enforceChecksumChain) {
            if (currentChecksum != header.previousChecksum()) {
                if (header.term() == 0 && header.contentType() == 0) { // Fields after checksum
                    // Possibly this is just an incomplete tx that was cut off during writing the checksum
                    LogPosition currentLogPosition = getCurrentLogPosition();
                    try {
                        checkTail(this, currentLogPosition, null);
                        throw new IncompleteEnvelopeReadException(
                                "Found incomplete envelope header, incomplete at previousChecksum "
                                        + new LogPosition(
                                                currentLogPosition.getLogVersion(),
                                                currentLogPosition.getByteOffset() - Long.BYTES - Byte.BYTES)
                                        + " Found: " + header.previousChecksum());
                    } catch (IllegalStateException e) {
                        // Nope it's broken
                    }
                }

                throw new ChecksumMismatchException(
                        "Envelope checksum chain is broken. Previous checksum: %d, expected: %d.",
                        currentChecksum, header.previousChecksum());
            }
        } else {
            // If we skipped the checksum chain check because we're missing the previous checksum then
            // we can enable it again now that we'll have it again.
            enforceChecksumChain = true;
        }

        currentChecksum = header.checksum();
        previousChecksum = header.previousChecksum();
        int readChecksum = logEnvelopeHeaderSerializer.calculateChecksum(
                buffer, payloadStartOffset - headerSize, payloadEndOffset);
        if (readChecksum != header.checksum()) {
            throwOnMismatchingChecksum(header.checksum(), readChecksum);
        }
    }

    public int envelopeHeaderSize() {
        return headerSize;
    }

    public int maxPaddingSize() {
        return maxPaddingSize;
    }

    public LogEnvelopeHeader.EnvelopeHeader readEnvelopeHeader(ByteBuffer buffer)
            throws InvalidLogEnvelopeReadException {
        return logEnvelopeHeaderSerializer.deserializeEnvelopeHeader(buffer);
    }

    private void consumeStartOffsetEnvelopeIfValid() throws IOException {
        // Any START_OFFSET envelope we encounter that is not first in its file is an error/malformed log
        // file.
        if (currentSegment != 1 || buffer.position() != 0) {
            throw new InvalidLogEnvelopeReadException(EnvelopeType.START_OFFSET, currentSegment, buffer.position());
        }
        // START_OFFSET envelopes can be found in the beginning of any log file if the files have been
        // put together by aggregating backups. Allow as first envelope in any file.
        consumeStartOffsetEnvelopeIfPresent();
    }

    private void throwOnMismatchingChecksum(int nextEnvelopeChecksum, int readChecksum) throws IOException {
        // Oh no it didn't match! It could be because of an incomplete envelope..
        // Let's assume it is as long as there is no more data after the current envelope.
        ChecksumMismatchException e = new ChecksumMismatchException(nextEnvelopeChecksum, readChecksum);
        if (buffer.limit() >= payloadEndOffset) {
            buffer.position(payloadEndOffset);
            try {
                checkTail(this, getCurrentLogPosition(), null);
            } catch (IllegalStateException exception) {
                // It's a bigger corruption, let's throw our original checksum error
                // since that was the first problem.
                throw e;
            }
        }
        throw new IncompleteEnvelopeReadException(e);
    }

    private void checkIfIncompleteEnvelopeHeader() throws IOException {
        assert buffer.remaining() <= headerSize;
        try {
            enforceTerminalZeros();
        } catch (InvalidLogEnvelopeReadException e) {
            // We saw some data - this means either broken last entry or corruption
            checkTail(this, getCurrentLogPosition(), e);
            // Either check tail threw an exception or we just had zeroes. If just zeroes it should be
            // considered as a last broken entry
            throw new IncompleteEnvelopeReadException("Found incomplete envelope header", e);
        }
    }

    private void nextSegment() throws IOException {
        int read;
        if (channel.size() == channel.position()) {
            // We are at the end, don't try to load in the next segment because that will change the position and
            // it should be correct on calling getPosition if ReadPastEndException is thrown.
            do {
                goToNextFileOrThrow();
            } while (buffer.position() == buffer.limit()
                    && channel.size() == channel.position()); // Handle file with only header
            read = loadSegmentIntoBuffer(1);
        } else {
            read = loadSegmentIntoBuffer(currentSegment + 1);
            if (read == -1) {
                // Correct the file position for getPosition by backing the segment again.
                // Necessary if the below go-to-next throws a ReadPastEndException.
                currentSegment--;
                goToNextFileOrThrow();
                // Read the first data segment
                read = loadSegmentIntoBuffer(1);
            }
        }

        if (read < headerSize) {
            if (read < 1) {
                throw ReadPastEndException.INSTANCE;
            }
            byte[] excess = new byte[read];
            buffer.get(excess);
            throw new IncompleteEnvelopeReadException(
                    "Unexpected data found at start of buffer - expecting a valid header. Found: "
                            + Arrays.toString(excess));
        }
    }

    private void goToNextFileOrThrow() throws IOException {
        final var nextChannel = bridge.next(channel, raw);
        assert nextChannel != null;
        if (nextChannel == channel) {
            // no more channels - we cannot satisfy the requested number of bytes
            if (payloadType == EnvelopeType.BEGIN || payloadType == EnvelopeType.MIDDLE) {
                throw new InvalidEndOfFileReadException(
                        "Log file with version %d ended with an incomplete record type (%s) and no following log file could be found."
                                .formatted(channel.getLogVersion(), payloadType.name()));
            }
            throw ReadPastEndException.INSTANCE;
        }
        setNextChannel(nextChannel, true);
    }

    public void setNextChannel(LogVersionedStoreChannel nextChannel, boolean enforceChannelIntegrityChecks)
            throws IOException {
        channel = nextChannel;
        if (!enforceChannelIntegrityChecks) {
            enforceChecksumChain = false;
            payloadType = null;
        }
        readAndValidateFileHeader();
    }

    private void readAndValidateFileHeader() throws IOException {
        // First segment contains a header and zeros
        int read = loadSegmentIntoBuffer(0);
        if (read < segmentBlockSize) {
            // Too small file to contain data, just return and let other methods return ReadPastEndException
            return;
        }
        logHeader = LogFormat.parseHeader(buffer, true, null);
        if (logHeader == null) {
            // Pre-allocated file, just return and let other methods return ReadPastEndException
            return;
        }

        if (!enforceChecksumChain) {
            checkState(payloadType == null, "Can not override checksum in the middle of a payload");
            previousChecksum = logHeader.getPreviousLogFileChecksum();
            currentChecksum = previousChecksum;
        }
        enforceChecksumChain = true;

        checkState(
                segmentBlockSize == logHeader.getSegmentBlockSize(),
                "Changing segmentBlockSize not supported. Initialized segmentBlockSize: %d. Actual header: %s.",
                segmentBlockSize,
                logHeader);
        checkState(
                LogFormat.V10.getVersionByte()
                        <= logHeader.getLogFormatVersion().getVersionByte(),
                "Envelopes are not supported in LogFormat versions older than V10, but found: %s.",
                logHeader.getLogFormatVersion());
        if (currentChecksum != logHeader.getPreviousLogFileChecksum()) {
            throw new ChecksumMismatchException(
                    "Envelope checksum chain is broken on file change to logFileVersion: " + channel.getLogVersion()
                            + " currentChecksum: %d header checksum: %d",
                    currentChecksum,
                    logHeader.getPreviousLogFileChecksum());
        }

        enforceZeros(segmentBlockSize - buffer.position());
        logEnvelopeHeaderSerializer = LogEnvelopeHeader.envelopeHeaderSerializer(logHeader.getLogFormatVersion());
        headerSize = logEnvelopeHeaderSerializer.envelopeHeaderSize();
        maxPaddingSize = logEnvelopeHeaderSerializer.maxEnvelopePaddingSize();
    }

    private int loadSegmentIntoBuffer(long newSegment) throws IOException {
        currentSegment = newSegment;
        int totalRead = fillSegmentFrom(0);
        buffer.position(0);

        // Update state
        payloadStartOffset = 0;
        payloadEndOffset = 0;

        return totalRead == 0 ? -1 : totalRead;
    }

    /**
     * A short (non-preallocated) segment load is stale once the writer appends into the same segment; re-read
     * the bytes past the loaded extent so they are seen instead of being taken for the next segment.
     */
    private boolean rereadGrownSegmentTail() throws IOException {
        int loadedEnd = buffer.limit();
        long loadedEndPosition = currentSegment * segmentBlockSize + loadedEnd;
        if (loadedEnd == segmentBlockSize || channel.size() <= loadedEndPosition) {
            return false;
        }
        int resumeOffset = buffer.position();
        int newBytes = fillSegmentFrom(loadedEnd);
        buffer.position(resumeOffset);
        return newBytes > 0;
    }

    /**
     * Reads the current segment from {@code segmentOffset} to its end, or to EOF, into the buffer at the same
     * offset. Leaves the buffer limit at the end of what was read and the position unspecified.
     */
    private int fillSegmentFrom(int segmentOffset) throws IOException {
        buffer.limit(segmentBlockSize);
        buffer.position(segmentOffset);
        channel.position(currentSegment * segmentBlockSize + segmentOffset);
        int totalRead = 0;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer);
            if (read == -1) {
                break;
            }
            totalRead += read;
        }
        buffer.limit(segmentOffset + totalRead);
        return totalRead;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        int length = dst.remaining();
        try {
            var bytesRead = 0;
            while (bytesRead < length) {
                readEnvelopeHeaderIfRequired();

                final var chunkSize = min(payloadEndOffset - buffer.position(), length - bytesRead);
                dst.put(dst.position(), buffer, buffer.position(), chunkSize);
                dst.position(dst.position() + chunkSize);
                buffer.position(buffer.position() + chunkSize);
                bytesRead += chunkSize;
            }
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }
        return length;
    }

    @Override
    public int directRead(ByteBuffer dst) throws IOException {
        // Skip all the envelope handling
        int length = dst.remaining();
        try {
            var bytesRead = 0;
            // We don't know what envelopes we are reading over
            // and we need to avoid throwing
            // InvalidEndOfFileReadException in goToNextFileOrThrow
            // when we hit the log end,
            // so we clear the payloadType to Zero
            payloadType = EnvelopeType.ZERO;
            while (bytesRead < length) {
                if (buffer.position() == buffer.limit()) {
                    nextSegment();
                }
                final var chunkSize = min(buffer.remaining(), length - bytesRead);
                dst.put(dst.position(), buffer, buffer.position(), chunkSize);
                dst.position(dst.position() + chunkSize);
                buffer.position(buffer.position() + chunkSize);
                bytesRead += chunkSize;
            }
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }
        return length;
    }

    public ByteBuffer getBuffer() {
        return buffer;
    }

    public int getPadAdjustedSegmentOffset(long position) {
        var actualOffset = getSegmentOffset(position);
        var remainingBytesInSegment = segmentBlockSize - actualOffset;
        if (remainingBytesInSegment <= headerSize) {
            // entry will be written to the next segment
            return 0;
        }
        return actualOffset;
    }

    public int getSegmentOffset(long position) {
        return segmentOffset(segmentBlockSize, position);
    }

    public static int segmentOffset(int segmentBlockSize, long position) {
        return (int) (position & segmentBlockSize - 1);
    }

    @Override
    public String toString() {
        return "EnvelopeReadChannel{" + ", previousChecksum="
                + previousChecksum + ", currentSegment="
                + currentSegment + ", payloadType="
                + payloadType + ", currentIndex="
                + currentIndex + ", currentTerm="
                + currentTerm + ", currentContentType="
                + currentContentType + ", payloadVersion="
                + payloadVersion + ", payloadStartOffset="
                + payloadStartOffset + ", payloadEndOffset="
                + payloadEndOffset + ", logHeader="
                + logHeader + ", closed="
                + closed + '}';
    }
}
