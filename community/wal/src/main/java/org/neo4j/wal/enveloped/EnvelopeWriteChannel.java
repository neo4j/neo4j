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
import static java.util.Objects.requireNonNull;
import static org.neo4j.io.fs.ReadableChannel.UNSPECIFIED_CONTENT_TYPE;
import static org.neo4j.storageengine.api.LogVersionRepository.UNKNOWN_LOG_OFFSET;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.util.Preconditions.checkArgument;
import static org.neo4j.util.Preconditions.checkState;
import static org.neo4j.util.Preconditions.requireMultipleOf;
import static org.neo4j.util.Preconditions.requireNonNegative;
import static org.neo4j.util.Preconditions.requirePowerOfTwo;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.IGNORE_CONTENT_VERSION;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.UNSPECIFIED_TERM;

import java.io.Flushable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import org.neo4j.io.fs.ChecksumMismatchException;
import org.neo4j.io.fs.PhysicalLogChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.io.memory.ScopedBuffer;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.wal.LogTracers;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;
import org.neo4j.wal.rotation.LogRotation;
import org.neo4j.wal.rotation.NextLogHeader;

/**
 * A channel that will write data in segments.
 * Data will be wrapped in "envelopes" as defined by {@link LogEnvelopeHeader}.
 * <p/>
 * The reason for doing this so to allow the data to be chunked, and safety span multiple files.
 * It will also allow one to start reading from and arbitrary position in the files, which can be
 * beneficial when searching for a specific transaction.
 * <p/>
 * This gets a bit complex, so lets sum up.
 * <ul>
 *   <li>Each file will be divided into x numbers of "buffer windows".</li>
 *   <li>Each "buffer window" will contain one or more segments.</li>
 *   <li>Each segment contains one or more envelopes, with optional padding at the end.</li>
 *   <li>
 *       One or more envelopes are used to represent "logical units", entries, that are
 *       separated by calls to {@link #endCurrentEntry()}. Entries are e.g. transactions.
 *   </li>
 *   <li>The first segment of each file is reserved for the file header.</li>
 * </ul>
 * <pre>
 *     | <---                              file size                              ---> |
 *     | <---        buffer window        ---> | <---        buffer window        ---> |
 *     | <--- segment ---> | <--- segment ---> | <--- segment ---> | <--- segment ---> |
 *     | <- file header -> | [###][###][###]00 | [###############] | [####]            |
 *     | "envelope type"     FULL FULL FULL 00   BEGIN               END               |
 *     | "transactions"      |tx1||tx2||tx3|     | <---    tx 4     --->  |            |
 *                                           ↑                             ↑
 *                                        Padding                   Initial position
 * </pre>
 * The reason for keeping the {@code buffer window} aligned to the file boundaries is to better support direct IO.
 * <p/>
 * Since we write the envelope header as part of completing an envelope, calling {@link #prepareForFlush()} will
 * <strong>only</strong> flush up until the <em>last completed envelope</em>.
 */
public class EnvelopeWriteChannel implements PhysicalLogChannel {

    @VisibleForTesting
    static final String ERROR_MSG_TEMPLATE_OFFSET_SIZE_TOO_SMALL =
            "offset size (%d) must be at least envelope header size (%d).";

    @VisibleForTesting
    static final String ERROR_MSG_TEMPLATE_OFFSET_SIZE_TOO_LARGE =
            "offset size (%d) cannot be bigger than the segment size (%d) and must leave enough space for at least one "
                    + "envelope after it.";

    @VisibleForTesting
    static final String ERROR_MSG_TEMPLATE_OFFSET_MUST_BE_FIRST_IN_THE_FIRST_SEGMENT =
            "START_OFFSET envelopes can only be inserted at the start of the first segment";

    @VisibleForTesting
    static final String ERROR_MSG_TEMPLATE_OFFSET_MUST_NOT_BE_INSIDE_ANOTHER_ENVELOPE =
            "START_OFFSET cannot be inserted while another envelope is still open. Close the current entry first.";

    @VisibleForTesting
    static final String ERROR_MSG_TEMPLATE_OFFSET_NOT_CONSISTENT =
            "The provided offset is aligned on a segment, but the existing channel is at a different offset";

    private byte[] paddingZeros;

    /**
     * Whether this log's format can carry a transaction id in the envelope header (V11 and later).
     * When false the channel writes exactly the bytes it always did
     */
    private boolean txTracking;

    private final ScopedBuffer scopedBuffer;
    private final LogRotation logRotation;
    private final LogTracers logTracers;
    private final ByteBuffer buffer;
    private final int segmentBlockSize;
    private LogEnvelopeHeaderSerializer logEnvelopeHeaderSerializer;
    private int headerSize;
    private int maxPaddingSize;

    private StoreChannel channel;
    private int currentEnvelopeStart;
    private byte currentVersion = IGNORE_CONTENT_VERSION;
    private byte currentContentType = UNSPECIFIED_CONTENT_TYPE;
    // The index of the current entry. See LogEnvelopeHeader.index.
    private long currentIndex;
    private long currentTerm;
    private long nextTerm;
    // The highest transaction id written to this log so far. Multi-chunk MVCC transactions can name an older id, so
    // this only ever moves forwards.
    private long currentMaxTxId;
    private long nextTxId = UNKNOWN_TX_ID;

    private int lastWrittenPosition;
    private boolean begin = true;
    private int nextSegmentOffset;
    private int previousChecksum;
    private long rotateAtSize;
    private long appendedBytes;
    private volatile boolean closed;

    public EnvelopeWriteChannel(
            StoreChannel channel,
            ScopedBuffer scopedBuffer,
            LogFormat logFormat,
            int segmentBlockSize,
            int initialChecksum,
            long currentIndex,
            long initialTerm,
            long initialMaxTxId,
            LogTracers logTracers,
            LogRotation logRotation)
            throws IOException {
        this.scopedBuffer = requireNonNull(scopedBuffer);
        boolean successfulInitialization = false;
        try {
            this.channel = requireNonNull(channel);
            this.previousChecksum = initialChecksum;
            requirePowerOfTwo(segmentBlockSize);
            this.segmentBlockSize = segmentBlockSize;
            applyLogFormat(logFormat);
            this.logRotation = requireNonNull(logRotation);
            this.logTracers = requireNonNull(logTracers);
            this.buffer = scopedBuffer.getBuffer();
            this.currentIndex = currentIndex;
            this.currentTerm = initialTerm;
            this.currentMaxTxId = initialMaxTxId;
            this.nextTerm = initialTerm;
            requireMultipleOf("Buffer", buffer.capacity(), "segment block size", segmentBlockSize);

            initialPositions(channel.position());
            successfulInitialization = true;
        } finally {
            if (!successfulInitialization) {
                this.scopedBuffer.close();
            }
        }
    }

    private void applyLogFormat(LogFormat logFormat) {
        this.logEnvelopeHeaderSerializer = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        this.txTracking = logFormat.supportsConsensusEntries();
        this.headerSize = logEnvelopeHeaderSerializer.envelopeHeaderSize();
        this.maxPaddingSize = logEnvelopeHeaderSerializer.maxEnvelopePaddingSize();
        this.paddingZeros = new byte[maxPaddingSize];
    }

    private static EnvelopeType completedEnvelopeType(boolean begin, boolean end) {
        if (begin && end) {
            return EnvelopeType.FULL;
        } else if (begin) {
            return EnvelopeType.BEGIN;
        } else if (end) {
            return EnvelopeType.END;
        } else {
            return EnvelopeType.MIDDLE;
        }
    }

    public int currentChecksum() {
        return previousChecksum;
    }

    public void endCurrentEntry() {
        checkState(currentPayloadLength() > 0, "Closing empty envelope is not allowed.");
        completeEnvelope(true);
        currentContentType = UNSPECIFIED_CONTENT_TYPE; // expected to be set for every new entry.
    }

    public void prepareNextEnvelope() throws IOException {
        checkState(begin, "Cannot start a new envelope: an entry with index %s is still open.", currentIndex);
        checkNoBufferedEnvelope("Cannot start a new envelope");
        prepareWrite();
        beginNewEnvelope();
    }

    @Override
    public void resetAppendedBytesCounter() {
        appendedBytes = 0;
    }

    @Override
    public long getAppendedBytes() {
        return appendedBytes;
    }

    /**
     * @param channel a newly allocated channel that should already contain a header. The channel must
     *                be position at the end of the header.
     */
    @Override
    public void setChannel(StoreChannel channel) throws IOException {
        checkArgument(
                channel != this.channel,
                "Must NOT update the channel to the same instance otherwise we're overwriting data!");
        this.channel = channel;
        checkState(
                channel.position() == segmentBlockSize,
                "The set channel must be positioned on first segment at %d, but was at %d",
                segmentBlockSize,
                channel.position());
        initialPositions(segmentBlockSize);
    }

    /**
     * As {@link #setChannel(StoreChannel)}, for a channel whose file may have been written in a different
     * {@link LogFormat}, e.g. after a rotation triggered by a kernel version upgrade. The envelope header layout can
     * only change between entries, as an entry cannot span log formats.
     */
    public void setChannel(StoreChannel channel, LogFormat logFormat) throws IOException {
        if (logFormat != logFormat()) {
            checkState(
                    begin,
                    "Cannot switch from log format %s to %s part way through the entry at index %s.",
                    logFormat(),
                    logFormat,
                    currentIndex);
            applyLogFormat(logFormat);
        }
        setChannel(channel);
    }

    /**
     * This value is only valid when called after a call to {@link #endCurrentEntry()}
     *
     * @return the position in the channel.
     * @throws IOException when unable to determine the position in the underlying log channel
     */
    @Override
    public long position() throws IOException {
        checkState(
                buffer.position() == currentEnvelopeStart,
                "position() must be called right after endCurrentEntry() at offset %d but positioned at %d",
                currentEnvelopeStart,
                channel.position());

        long bufferViewStart = channel.position() - lastWrittenPosition;
        return bufferViewStart + currentEnvelopeStart;
    }

    @Override
    public void beginChecksumForWriting() throws IOException {
        prepareNextEnvelope();
    }

    @Override
    public Flushable prepareForFlush() throws IOException {
        checkChannelClosed(null);
        if (lastWrittenPosition == currentEnvelopeStart) {
            return channel; // Nothing to flush
        }

        int oldPosition = buffer.position();

        // Since we write the header last, we can only flush until the start of the current envelope
        buffer.position(lastWrittenPosition).limit(currentEnvelopeStart);
        try {
            channel.writeAll(buffer);
        } catch (ClosedChannelException e) {
            handleClosedChannelException(e);
        }

        buffer.clear().position(oldPosition);
        lastWrittenPosition = currentEnvelopeStart;

        if (currentEnvelopeStart >= buffer.capacity()) {
            // Buffer is exhausted, reset and start over
            buffer.clear();
            lastWrittenPosition = 0;
            currentEnvelopeStart = 0;
            nextSegmentOffset = 0; // Updated from padSegmentAndGoToNext
        }

        return channel;
    }

    @Override
    public EnvelopeWriteChannel put(byte value) throws IOException {
        nextSegmentOnOverflow(Byte.BYTES);
        buffer.put(value);
        return updateBytesWritten(Byte.BYTES);
    }

    @Override
    public EnvelopeWriteChannel putShort(short value) throws IOException {
        nextSegmentOnOverflow(Short.BYTES);
        buffer.putShort(value);
        return updateBytesWritten(Short.BYTES);
    }

    @Override
    public EnvelopeWriteChannel putInt(int value) throws IOException {
        nextSegmentOnOverflow(Integer.BYTES);
        buffer.putInt(value);
        return updateBytesWritten(Integer.BYTES);
    }

    @Override
    public EnvelopeWriteChannel putLong(long value) throws IOException {
        nextSegmentOnOverflow(Long.BYTES);
        buffer.putLong(value);
        return updateBytesWritten(Long.BYTES);
    }

    @Override
    public EnvelopeWriteChannel putFloat(float value) throws IOException {
        nextSegmentOnOverflow(Float.BYTES);
        buffer.putFloat(value);
        return updateBytesWritten(Float.BYTES);
    }

    @Override
    public EnvelopeWriteChannel putDouble(double value) throws IOException {
        nextSegmentOnOverflow(Double.BYTES);
        buffer.putDouble(value);
        return updateBytesWritten(Double.BYTES);
    }

    @Override
    public EnvelopeWriteChannel put(byte[] value, int length) throws IOException {
        return put(value, 0, length);
    }

    @Override
    public EnvelopeWriteChannel put(byte[] src, int offset, int length) throws IOException {
        int srcIndex = offset;
        while (srcIndex < length) {
            int remainingPayloadSpace = nextSegmentOffset - buffer.position();
            int payloadChunk = min(length - srcIndex, remainingPayloadSpace);
            buffer.put(src, srcIndex, payloadChunk);
            srcIndex += payloadChunk;

            if (srcIndex != length) {
                // Still have data left to put
                completeEnvelopeAndGoToNextSegment();
            }
        }

        appendedBytes += length;
        return this;
    }

    /**
     * Writes all remaining data in the {@link ByteBuffer} to this channel.
     * The channel will handle chunking the data into envelopes if needed.
     *
     * @param src buffer with data to write to this channel.
     * @return this channel, for fluent usage.
     * @throws IOException if I/O error occurs.
     */
    @Override
    public EnvelopeWriteChannel putAll(ByteBuffer src) throws IOException {
        int length = src.remaining();
        int srcIndex = src.position();
        int srcLimit = src.limit();
        while (srcIndex < srcLimit) {
            int remainingPayloadSpace = nextSegmentOffset - buffer.position();
            int payloadChunk = min(srcLimit - srcIndex, remainingPayloadSpace);
            buffer.put(buffer.position(), src, srcIndex, payloadChunk);
            buffer.position(buffer.position() + payloadChunk);
            srcIndex += payloadChunk;

            if (srcIndex != srcLimit) {
                // Still have data left to put
                completeEnvelopeAndGoToNextSegment();
            }
        }
        appendedBytes += length;
        return this;
    }

    /**
     * Writes all remaining data in the {@link ByteBuffer} to this channel overriding the channel's envelope chunking.
     * The data in the buffer must be already finished envelopes from another source, and it must be put on the same
     * offset within a segment for the envelope boundaries to become correct.
     * The method takes care of inserting a start offset envelope if necessary.
     * This method does not handle any file rotation, it must be done externally before this call if necessary.
     *
     * @param src buffer with data to write to this channel.
     * @param offset offset of the data on the origin. Will be used to figure out the offset to start on within the
     *               segment. -1 if the data should be put directly after previously written data.
     * @return this channel, for fluent usage.
     * @throws IOException if I/O error occurs.
     */
    @Override
    public PhysicalLogChannel directPutAll(ByteBuffer src, long offset) throws IOException {
        // Some magic to get around the buffer already being positioned one header after any previous envelope.
        if (offset != UNKNOWN_LOG_OFFSET) {
            int offsetIntoSegment =
                    (int) (offset & (segmentBlockSize - 1)); // segmentBlockSize is guaranteed power of 2
            // Should write a start offset envelope if there is not already data up to the offset
            if (offsetIntoSegment != 0 && (currentEnvelopeStart % segmentBlockSize != offsetIntoSegment)) {
                insertStartOffset(offsetIntoSegment);
            }
            // provided offset on segment boundary
            if (offsetIntoSegment == 0) {
                // writer about to zero pad, so add missing padding, or throw if state doesn't match
                int currentStartOffsetIntoSegment = currentEnvelopeStart % segmentBlockSize;
                if (currentStartOffsetIntoSegment >= (segmentBlockSize - headerSize)) {
                    padSegmentAndGoToNext(false);
                } else if (currentStartOffsetIntoSegment != 0) {
                    throw new IllegalStateException(ERROR_MSG_TEMPLATE_OFFSET_NOT_CONSISTENT);
                }
            }
        }

        int length = src.remaining();
        int srcIndex = src.position();
        int srcEnd = srcIndex + length;
        while (srcIndex < srcEnd) {
            int remainingPayloadSpace = nextSegmentOffset - buffer.position();
            int payloadChunk = min(srcEnd - srcIndex, remainingPayloadSpace);
            buffer.put(buffer.position(), src, srcIndex, payloadChunk);
            buffer.position(buffer.position() + payloadChunk);
            srcIndex += payloadChunk;

            if (srcIndex != srcEnd) {
                // Still have data left to put. Make sure we flush if buffer is full
                padSegmentAndGoToNext(false);
            }
        }
        appendedBytes += length;
        // Update envelope start so that everything we have written will be flushed on next flush call
        currentEnvelopeStart = buffer.position();
        return this;
    }

    /**
     * Appends one whole raft entry, shipped verbatim from another member as the envelopes its log already holds:
     * {@code chunks} must together carry every envelope of exactly one entry (empty chunks are ignored). Only entry
     * envelopes ship: a START_OFFSET filler belongs to the local file it was rotated or truncated into, not to the
     * envelope chain the members share, so it is never valid input here. Unlike
     * {@link #directPutAll(ByteBuffer, long)}, which leaves rotation to the caller, this rotates on the size limit
     * like the local append path.
     * <p>
     * Every envelope is verified before its bytes can reach the log, and the channel's tracked state is updated
     * from it, so the channel stays calibrated across raw appends without re-reading the tail from disk.
     * Verification costs one CRC32C pass over the envelope — the same order of work as the copy it accompanies. A corrupt envelope would otherwise be
     * caught only when later read for apply: by then it is durable in the log and may have been shipped onward, so
     * rejecting here keeps the durable log clean.
     * <p>
     * Padding is not always part of the shipped bytes — the padding after a range's last entry, for instance, is
     * never shipped — so the zero bytes the sender's log holds before the next entry may be missing here. Whether
     * they are due cannot be known from the write position alone (a small enough envelope still fits in the tail),
     * so the inbound envelope's header is peeked before each entry starts, and any missing padding is re-created;
     * padding that does arrive in-stream is copied verbatim. Kernel-version consistency within a file is not
     * checked per envelope; the upgrade flow forces a rotation on version changes.
     *
     * @throws ChecksumMismatchException when an envelope's checksum does not match its bytes, or its
     * previous-checksum field does not continue the tracked chain — corrupt shipping or a diverged log.
     * @throws IllegalStateException when the entry is torn (an envelope cut mid-chunk, or a last envelope leaving
     * the entry open), ships no envelopes, disagrees with {@code index}/{@code term}, or is misaligned to this
     * log's segment grid. Only verified bytes are ever flushed, but an entry crossing a segment boundary can
     * leave earlier envelopes durable before a later one is rejected; recovery truncates that torn tail.
     */
    public PhysicalLogChannel appendRaw(ByteBuffer[] chunks, long index, long term) throws IOException {
        checkNoBufferedEnvelope("Cannot append raw envelopes");
        boolean sawEnvelope = false;
        boolean stateSeeded = false;
        for (ByteBuffer src : chunks) {
            if (!src.hasRemaining()) {
                // with nothing to peek, the padding logic below would mistake a short tail for a stripped
                // padding run and pad (possibly rotate) on thin air
                continue;
            }
            // Shipped buffers arrive big-endian (ByteBuffer.wrap default), but the envelope header ints we peek were
            // written in the log's byte order; read them as such. The bulk byte copies below are order-independent.
            src.order(buffer.order());
            padBeforeRawEnvelope(src, index, true);
            // parse watermark: raw bytes below this buffer offset have been parsed and mirrored into channel state
            int rawParsedOffset = buffer.position();
            if (!stateSeeded) {
                // assigned after the first chunk's pre-write rotation check, so a rotation at the entry start
                // carries the previous entry's index and term
                currentIndex = index;
                currentTerm = term;
                nextTerm = term;
                stateSeeded = true;
            }
            final int length = src.remaining();
            final int srcEnd = src.position() + length;
            int srcIndex = src.position();
            while (srcIndex < srcEnd) {
                int payloadChunk = min(srcEnd - srcIndex, nextSegmentOffset - buffer.position());
                buffer.put(buffer.position(), src, srcIndex, payloadChunk);
                buffer.position(buffer.position() + payloadChunk);
                srcIndex += payloadChunk;
                if (srcIndex != srcEnd) {
                    // the buffer window may wrap below, so this window's envelopes must be parsed while still in it
                    var parsed = parseRawEnvelopes(rawParsedOffset, false);
                    sawEnvelope |= parsed.sawEnvelope();
                    // the payload-length bounds keep every envelope inside its own segment, so a walk that got
                    // this far cannot stall short of the boundary it reached
                    assert parsed.watermark() == buffer.position();
                    padSegmentAndGoToNext();
                    rawParsedOffset = buffer.position();
                }
            }
            var parsed = parseRawEnvelopes(rawParsedOffset, false);
            rawParsedOffset = parsed.watermark();
            sawEnvelope |= parsed.sawEnvelope();
            if (rawParsedOffset != buffer.position()) {
                throw new IllegalStateException(
                        ("Raw appended entry with index %s is torn: a chunk ended with %s bytes of an incomplete "
                                        + "envelope at file position %s. Every envelope must be appended whole within "
                                        + "one chunk.")
                                .formatted(index, buffer.position() - rawParsedOffset, filePosition(rawParsedOffset)));
            }
            appendedBytes += length;
        }
        // the caller has already counted this entry as appended; accepting an envelope-less entry would surface
        // the divergence one entry later
        checkState(
                sawEnvelope,
                "Raw appended entry with index %s and term %s contains no envelopes: an entry must ship at least "
                        + "one envelope.",
                index,
                term);
        checkState(
                begin,
                "Raw appended entry with index %s is torn: its last envelope leaves the entry open. "
                        + "All envelopes of an entry must be appended in one call.",
                index);
        currentEnvelopeStart = buffer.position();
        return this;
    }

    /**
     * Appends the next bytes of a shipped log range: a byte-for-byte copy of the sender's file from an entry start
     * (or, for a file after the first, from its first data segment), cut into chunks without regard for envelope
     * boundaries. Like {@link #appendRaw}, every envelope is verified and mirrored into the channel's state before
     * its bytes can be flushed, so a corrupt or diverged range never becomes durable. Unlike it, a call may carry
     * any number of entries or end mid-envelope; the remainder waits in the buffer for the next call. A file's
     * leading START_OFFSET filler is accepted, and padding that is not shipped must be re-created by the caller
     * first, see {@link #padBeforeRawRange}. Does not rotate: the caller mimics the sender's file boundaries.
     *
     * @throws ChecksumMismatchException when an envelope's checksum does not match its bytes, or its
     * previous-checksum field does not continue the tracked chain.
     * @throws IllegalStateException when the bytes are not envelopes on this log's segment grid, or the envelopes
     * do not form consecutive entries.
     */
    public void appendRawRange(ByteBuffer src) throws IOException {
        final int length = src.remaining();
        final int srcEnd = src.position() + length;
        int srcIndex = src.position();
        while (srcIndex < srcEnd) {
            int payloadChunk = min(srcEnd - srcIndex, nextSegmentOffset - buffer.position());
            buffer.put(buffer.position(), src, srcIndex, payloadChunk);
            buffer.position(buffer.position() + payloadChunk);
            srcIndex += payloadChunk;
            if (srcIndex != srcEnd) {
                // the buffer window may wrap below, so this segment must be fully parsed while still in it
                int watermark = parseRawEnvelopes(currentEnvelopeStart, true).watermark();
                if (watermark != buffer.position()) {
                    throw new IllegalStateException(
                            ("Raw range append found an envelope at file position %s (last parsed index %s) crossing the "
                                            + "segment boundary at file position %s.")
                                    .formatted(filePosition(watermark), currentIndex, filePosition(buffer.position())));
                }
                padSegmentAndGoToNext(false);
            }
        }
        currentEnvelopeStart = parseRawEnvelopes(currentEnvelopeStart, true).watermark();
        appendedBytes += length;
    }

    /**
     * Checks that the channel is between entries: no envelope partly written and no entry left open.
     */
    public void verifyAtEntryBoundary() throws IOException {
        checkNoBufferedEnvelope("Not at an entry boundary");
        checkState(begin, "Not at an entry boundary: entry with index %s is still open.", currentIndex);
    }

    /**
     * Parses the raw bytes appended between {@code rawParsedOffset} and the buffer position, mirroring channel
     * state from every completed envelope and skipping segment-tail padding. A {@code range} parse spans entries
     * and accepts a file's leading START_OFFSET filler; otherwise the envelopes must belong to the one entry
     * {@link #appendRaw} was called with.
     *
     * @return the new watermark — the buffer offset up to which the appended bytes have been parsed — and
     * whether this walk parsed any envelope.
     */
    private RawParse parseRawEnvelopes(int rawParsedOffset, boolean range) throws IOException {
        final int parseEnd = buffer.position();
        boolean sawEnvelope = false;
        while (rawParsedOffset < parseEnd) {
            final int segmentEnd = (rawParsedOffset / segmentBlockSize + 1) * segmentBlockSize;
            final int available = parseEnd - rawParsedOffset;
            if (segmentEnd - rawParsedOffset <= headerSize) {
                // too close to the boundary to fit any envelope: must be a padding run
                rawParsedOffset = skipRawPadding(rawParsedOffset, min(segmentEnd, parseEnd));
                continue;
            }
            if (available < headerSize) {
                return new RawParse(rawParsedOffset, sawEnvelope); // cannot tell an envelope from a padding run yet
            }
            final byte type = logEnvelopeHeaderSerializer.peekEnvelopeType(buffer, rawParsedOffset);
            if (type == EnvelopeType.ZERO.typeValue) {
                if (segmentEnd - rawParsedOffset > maxPaddingSize) {
                    throw new IllegalStateException(
                            ("Raw append of entry with index %s found a zero envelope type byte at file position %s, "
                                            + "%s bytes before the segment boundary: zero padding is only valid "
                                            + "within %s bytes of it.")
                                    .formatted(
                                            currentIndex,
                                            filePosition(rawParsedOffset),
                                            segmentEnd - rawParsedOffset,
                                            maxPaddingSize));
                }
                rawParsedOffset = skipRawPadding(rawParsedOffset, min(segmentEnd, parseEnd));
                continue;
            }
            final boolean fileStartFiller = range
                    && type == EnvelopeType.START_OFFSET.typeValue
                    && filePosition(rawParsedOffset) == segmentBlockSize;
            if (!fileStartFiller && !isRawEnvelopeType(type)) {
                throw new IllegalStateException(
                        ("Raw append of entry with index %s expected an envelope at file position %s but found envelope "
                                        + "type %s: only FULL, BEGIN, MIDDLE and END envelopes can be raw appended.")
                                .formatted(currentIndex, filePosition(rawParsedOffset), type));
            }
            final int payloadLength = logEnvelopeHeaderSerializer.peekPayloadLength(buffer, rawParsedOffset);
            final int spaceLeftInSegment = segmentEnd - rawParsedOffset - headerSize;
            if (payloadLength <= 0 || payloadLength > spaceLeftInSegment) {
                throw new IllegalStateException(
                        ("Raw appended envelope at file position %s (index %s) has payload length %s, "
                                        + "outside (0, %s], the payload space left in its segment.")
                                .formatted(
                                        filePosition(rawParsedOffset),
                                        currentIndex,
                                        payloadLength,
                                        spaceLeftInSegment));
            }
            final int envelopeEnd = rawParsedOffset + headerSize + payloadLength;
            if (envelopeEnd > parseEnd) {
                return new RawParse(rawParsedOffset, sawEnvelope); // incomplete envelope
            }
            if (fileStartFiller) {
                verifyRawEnvelopeChecksum(rawParsedOffset, envelopeEnd);
            } else {
                parseRawEnvelope(rawParsedOffset, envelopeEnd, type, range);
                sawEnvelope = true;
            }
            rawParsedOffset = envelopeEnd;
        }
        return new RawParse(rawParsedOffset, sawEnvelope);
    }

    private void parseRawEnvelope(int envelopeStart, int envelopeEnd, byte type, boolean range) throws IOException {
        final LogEnvelopeHeader.EnvelopeHeader envelopeHeader = verifyRawEnvelopeChecksum(envelopeStart, envelopeEnd);
        if (envelopeHeader.previousChecksum() != previousChecksum) {
            throw new ChecksumMismatchException(
                    "Raw appended envelope at file position " + filePosition(envelopeStart) + " (claiming index "
                            + envelopeHeader.appendIndex() + ", term " + envelopeHeader.term()
                            + "): Envelope checksum chain is broken. Previous checksum field: %d, "
                            + "expected: %d.",
                    envelopeHeader.previousChecksum(),
                    previousChecksum);
        }
        if (range) {
            checkRangeEnvelopeContinuesEntries(
                    envelopeStart, type, envelopeHeader.appendIndex(), envelopeHeader.term());
            currentIndex = envelopeHeader.appendIndex();
            currentTerm = envelopeHeader.term();
        } else {
            if (envelopeHeader.appendIndex() != currentIndex) {
                throw new IllegalStateException(
                        "Raw appended envelope at file position %s has index %s but the append was called with index %s"
                                .formatted(filePosition(envelopeStart), envelopeHeader.appendIndex(), currentIndex));
            }
            if (envelopeHeader.term() != currentTerm) {
                throw new IllegalStateException(
                        ("Raw appended envelope at file position %s (index %s) has term %s but the append was called "
                                        + "with term %s")
                                .formatted(
                                        filePosition(envelopeStart), currentIndex, envelopeHeader.term(), currentTerm));
            }
        }

        previousChecksum = envelopeHeader.checksum();
        currentVersion = envelopeHeader.kernelVersion();
        currentContentType = envelopeHeader.contentType();
        currentMaxTxId = envelopeHeader.txId();
        begin = type == EnvelopeType.FULL.typeValue || type == EnvelopeType.END.typeValue;
    }

    private LogEnvelopeHeader.EnvelopeHeader verifyRawEnvelopeChecksum(int envelopeStart, int envelopeEnd)
            throws IOException {
        final LogEnvelopeHeader.EnvelopeHeader envelopeHeader =
                logEnvelopeHeaderSerializer.deserializeEnvelopeHeader(buffer, envelopeStart);
        final int computedChecksum = logEnvelopeHeaderSerializer.calculateChecksum(buffer, envelopeStart, envelopeEnd);
        if (envelopeHeader.checksum() != computedChecksum) {
            throw new ChecksumMismatchException(
                    "Raw appended envelope at file position " + filePosition(envelopeStart) + " (claiming index "
                            + envelopeHeader.appendIndex() + ", term " + envelopeHeader.term()
                            + "): the stored checksum '%d' does not match the calculated checksum of '%d'.",
                    envelopeHeader.checksum(),
                    computedChecksum);
        }
        return envelopeHeader;
    }

    private void checkRangeEnvelopeContinuesEntries(int envelopeStart, byte type, long envelopeIndex, long envelopeTerm)
            throws IOException {
        boolean entryStart = isRawEntryStart(type);
        long expectedIndex = entryStart ? currentIndex + 1 : currentIndex;
        boolean termContinues = entryStart ? envelopeTerm >= currentTerm : envelopeTerm == currentTerm;
        if (entryStart != begin || envelopeIndex != expectedIndex || !termContinues) {
            throw new IllegalStateException(
                    ("Raw range envelope at file position %s (type %s, index %s, term %s) does not continue the "
                                    + "entries: expected %s with index %s and term %s%s.")
                            .formatted(
                                    filePosition(envelopeStart),
                                    type,
                                    envelopeIndex,
                                    envelopeTerm,
                                    begin ? "an entry start" : "a continuation of the open entry",
                                    begin ? currentIndex + 1 : currentIndex,
                                    begin ? "at least " : "",
                                    currentTerm));
        }
    }

    private record RawParse(int watermark, boolean sawEnvelope) {}

    private int skipRawPadding(int paddingStart, int paddingEnd) throws IOException {
        for (int i = paddingStart; i < paddingEnd; i++) {
            final byte padByte = buffer.get(i);
            if (padByte != 0) {
                throw new IllegalStateException(
                        ("Raw append of entry with index %s expected zero padding up to the segment boundary but "
                                        + "found non-zero byte %s at file position %s.")
                                .formatted(currentIndex, padByte, filePosition(i)));
            }
        }
        return paddingEnd;
    }

    void checkNoBufferedEnvelope(String action) throws IOException {
        if (buffer.position() != currentEnvelopeStart) {
            throw new IllegalStateException(
                    ("%s: a partly written envelope has %s bytes pending after the last completed envelope at "
                                    + "file position %s.")
                            .formatted(
                                    action,
                                    buffer.position() - currentEnvelopeStart,
                                    filePosition(currentEnvelopeStart)));
        }
    }

    /**
     * Maps a buffer-window offset to its position in the log file. Only for failure messages: the mapping reads
     * {@code channel.position()}, a syscall too hot for eager checkState arguments, which is why the raw-append
     * rejections use explicit if-throws.
     */
    private long filePosition(int bufferOffset) throws IOException {
        return channel.position() - lastWrittenPosition + bufferOffset;
    }

    /**
     * Re-creates the segment-tail padding the source log holds before a raw range starting at {@code src}'s
     * position. By contract a raw range starts with a whole envelope header and never carries the padding before
     * it, so whether that padding is due must be decided by peeking the header before any of the range is written.
     * Inside a range the padding comes with the bytes. Does not rotate: the caller mimics the source's file
     * boundaries.
     */
    public void padBeforeRawRange(ByteBuffer src, long index) throws IOException {
        checkNoBufferedEnvelope("Cannot pad before a shipped entry");
        padBeforeRawEnvelope(src.duplicate().order(buffer.order()), index, false);
    }

    /**
     * Pads the current segment (and, when {@code allowRotation}, rotates on the size limit) before a shipped envelope
     * that would not fit in the bytes left to the boundary, folding in the plain "no room for a header" check.
     * <p>
     * It is not possible to know if padding is needed without peeking, this is because padding depends on what content was written after the header and
     * therefor peeking is necessary.
     */
    private void padBeforeRawEnvelope(ByteBuffer src, long index, boolean allowRotation) throws IOException {
        int envelopeStart = src.position();
        int tail = nextSegmentOffset - buffer.position();
        if (tail >= segmentBlockSize) {
            return; // already on a fresh segment boundary
        }
        boolean fits;
        if (src.remaining() >= headerSize
                && isRawEntryStart(logEnvelopeHeaderSerializer.peekEnvelopeType(src, envelopeStart))) {
            final int payloadLength = logEnvelopeHeaderSerializer.peekPayloadLength(src, envelopeStart);
            final int segmentPayloadSpace = segmentBlockSize - headerSize;
            // the parser's per-position bound only sees this length after the copy, by which point a garbage
            // length has already decided the padding below, and padding can rotate
            checkState(
                    payloadLength > 0 && payloadLength <= segmentPayloadSpace,
                    "Raw append of entry with index %d peeked payload length %d in the shipped envelope header, "
                            + "outside (0, %d], the payload space of a segment.",
                    index,
                    payloadLength,
                    segmentPayloadSpace);
            final int envelopeLength = headerSize + payloadLength;
            checkState(
                    envelopeLength <= tail || tail <= maxPaddingSize,
                    "Raw append of entry with index %d would pad a %d-byte tail before a %d-byte envelope, but a "
                            + "tail larger than the max zero-padding size (%d) cannot be padding; the shipped bytes "
                            + "are misaligned to the segment grid.",
                    index,
                    tail,
                    envelopeLength,
                    maxPaddingSize);
            fits = envelopeLength <= tail;
        } else {
            // MIDDLE/END continuation, or a sub-header chunk: only advance the grid when on a boundary.
            fits = tail > headerSize;
        }
        if (!fits) {
            padSegmentAndGoToNext(allowRotation);
        }
    }

    private static boolean isRawEntryStart(byte type) {
        return type == EnvelopeType.FULL.typeValue || type == EnvelopeType.BEGIN.typeValue;
    }

    private static boolean isRawEnvelopeType(byte type) {
        return type == EnvelopeType.FULL.typeValue
                || type == EnvelopeType.BEGIN.typeValue
                || type == EnvelopeType.MIDDLE.typeValue
                || type == EnvelopeType.END.typeValue;
    }

    @Override
    public boolean handlesRotationInternally() {
        return true;
    }

    @Override
    public void prepareWrite() throws IOException {
        if ((buffer.position() + headerSize) >= nextSegmentOffset) {
            padSegmentAndGoToNext();
        }
    }

    @Override
    public EnvelopeWriteChannel putTerm(long term) {
        checkState(
                currentTerm <= term,
                "Failed to write entry to replication log, the entry's term was less than the "
                        + "last appended term, terms must be monotonically increasing. [lastTermAppended=%d, entryTerm=%d]",
                currentTerm,
                term);
        this.nextTerm = term;
        return this;
    }
    /**
     * Declares the transaction id of the entry about to be written, so the log can track the highest id it holds.
     * Only entries that carry a transaction call this; raft-only content simply does not, and leaves the tracked
     * maximum where it is. Chunked transactions may pass the same id repeatedly, and a follow-on MVCC chunk may
     * pass an older one - only the maximum is kept.
     * <p>
     * The id may advance by at most one. That is not an implementation limit but the log's model of itself:
     * transaction ids are gap free. A gap here means an id was assigned that never reached the log, so it is rejected
     * rather than written out and believed. Deliberate rebases go through {@link #rebaseTxId(long)}.
     * <p>
     * Has no effect on log formats before {@link LogFormat#V11}, which have nowhere to put the id.
     *
     * @throws IllegalStateException if {@code transactionId} would leave a gap.
     */
    @Override
    public EnvelopeWriteChannel putTxId(long transactionId) {
        if (txTracking) {
            checkState(
                    currentMaxTxId == UNKNOWN_TX_ID || transactionId <= currentMaxTxId + 1,
                    "Transaction id %d leaves a gap after %d, the highest in the log. Transaction ids are gap free, "
                            + "so this means an id was assigned that never reached the log. A deliberate rebase - "
                            + "seeding an empty store, or bootstrapping a raft group onto a restored store - must "
                            + "call rebaseTxId instead.",
                    transactionId,
                    currentMaxTxId);
            this.nextTxId = transactionId;
        }
        return this;
    }

    /**
     * Rebases the log's transaction ids onto {@code transactionId}, breaking continuity on purpose.
     * <p>
     * There are two callers. An empty store is seeded from a temporary standalone database built elsewhere and
     * copied in, so the log starts life having to agree with a store that already has transaction ids. A raft group
     * bootstrapped onto a store restored from a backup has to continue from whatever that backup reached, and its
     * bootstrap entry can land partway into a log whose earlier entries belong to the previous group. Both are
     * jumps no {@link #putTxId(long)} may express. Log pull also mirrors such a rebase when a remote file header
     * shows one that no envelope carried: it calls this between entries, just before it rotates.
     * <p>
     * Call it where {@link #putTxId(long)} would go, before any of the entry's content is written.
     * It must not be called part way through an entry.
     */
    public EnvelopeWriteChannel rebaseTxId(long transactionId) {
        checkState(
                begin,
                "Cannot rebase transaction ids part way through the entry at index %s - the rebase marker belongs "
                        + "on an entry's first envelope.",
                currentIndex);
        if (txTracking) {
            this.currentMaxTxId = transactionId;
            this.nextTxId = UNKNOWN_TX_ID;
        }
        return this;
    }

    @Override
    public EnvelopeWriteChannel putContentType(byte contentType) {
        assert contentType >= 0;
        this.currentContentType = contentType;
        return this;
    }

    @Override
    public WritableChannel putAppendIndex(long appendIndex) {
        // Tracked internally but this method still exist because of the old format.
        // Indexes need to match otherwise there could be some very weird errors with
        // saved positions for append indexes.
        // Let's treat it as an error if they don't
        // An offset for currentIndex not being increased until first header of a tx/chunk is written
        if (appendIndex != currentIndex + (begin ? 1 : 0)) {
            throw new IllegalStateException("Append index %s should be the same as current index %s"
                    .formatted(appendIndex, currentIndex + (begin ? 1 : 0)));
        }
        return this;
    }

    @Override
    public EnvelopeWriteChannel putVersion(byte version) {
        currentVersion = version;
        return this;
    }

    @Override
    public int putChecksum() throws IOException {
        endCurrentEntry();
        return previousChecksum;
    }

    @Override
    public boolean isOpen() {
        return !closed;
    }

    public void truncateToPosition(
            long position, int previousChecksum, long previousIndex, long previousTerm, long previousMaxTxId)
            throws IOException {
        requireNonNegative(position);
        checkArgument(position <= channel.position(), "Can only truncate written data.");
        checkArgument(position >= segmentBlockSize, "Truncating the first segment is not possible");
        checkState(
                lastWrittenPosition == currentEnvelopeStart,
                "Buffered envelopes must be flushed before truncating to %d. The rotation below flushes, which would "
                        + "write buffered data [%d,%d) back into the file being shortened, re-extending it past the "
                        + "truncation point and overwriting bytes concurrent readers may already be shipping.",
                position,
                lastWrittenPosition,
                currentEnvelopeStart);
        this.previousChecksum = previousChecksum;
        this.currentIndex = previousIndex;
        this.currentTerm = previousTerm;
        this.currentMaxTxId = previousMaxTxId;
        this.nextTxId = UNKNOWN_TX_ID;
        // the reseed state describes a complete entry: any half-appended raw entry is truncated away
        this.begin = true;
        channel.truncate(position);
        // After truncation, it's critical that subsequent writes go to a completely different file rather than
        // overwriting the sections of an existing file. This is because there might be readers in other threads
        // reading the existing files, for example, Raft binary log shipping reads asynchronously. Overwriting
        // data after a truncation could silently ship a mix of old and new data, whereas shortening a file
        // will just ship less data.
        rotateLogFile();
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            try {
                prepareForFlush().flush();
            } finally {
                this.closed = true;
                try {
                    this.channel.close();
                } finally {
                    this.scopedBuffer.close();
                }
            }
        }
    }

    /**
     * @param initialPosition initial position where we should start appending.
     */
    private void initialPositions(long initialPosition) throws IOException {
        int bufferWindowOffset = (int) (initialPosition % buffer.capacity());
        currentEnvelopeStart = bufferWindowOffset;
        lastWrittenPosition = bufferWindowOffset;
        nextSegmentOffset = (bufferWindowOffset / segmentBlockSize + 1) * segmentBlockSize; // Round up to next
        rotateAtSize = logRotation.rotationSize();
        requireMultipleOf("Rotation size", rotateAtSize, "segment size", segmentBlockSize);
        if (rotateAtSize == 0) {
            rotateAtSize = Long.MAX_VALUE; // Rotation disabled
        }
        buffer.clear().position(bufferWindowOffset);

        // Handle the case where we started up on a channel that is already at rotation size.
        // Make sure it is on a segment boundary though, otherwise it needs to wait until it hits the next boundary
        long channelPos = channel.position();
        if (channelPos >= rotateAtSize && currentEnvelopeStart == (nextSegmentOffset - segmentBlockSize)) {
            // Setting nextSegmentOffset to current position to trigger rotation on the first envelope
            nextSegmentOffset = currentEnvelopeStart;
        }
    }

    private void completeEnvelopeAndGoToNextSegment() throws IOException {
        completeEnvelope(false);
        padSegmentAndGoToNext();
        beginNewEnvelope();
    }

    /**
     * @param end if this is the last entry
     */
    private void completeEnvelope(boolean end) {
        EnvelopeType type = completedEnvelopeType(begin, end);
        final int payLoadLength = currentPayloadLength();
        if (payLoadLength == 0) {
            checkState(
                    (nextSegmentOffset - currentEnvelopeStart) <= maxPaddingSize,
                    "Empty envelopes can only be discarded at the end of the segment.");
            // Nothing to complete. This will be the case when we try to start a new entry at the end of the segment.
            // Reset back position to last start and let the padding zero out the rest.
            buffer.position(currentEnvelopeStart);
            return;
        }
        writeHeader(type, payLoadLength);
        begin = end;
    }

    private void writeHeader(EnvelopeType type, int payloadLength) {
        final int payloadEndOffset = buffer.position();

        if (begin && type != EnvelopeType.START_OFFSET) {
            currentIndex++;
            if (nextTerm != UNSPECIFIED_TERM) {
                currentTerm = nextTerm;
                nextTerm = UNSPECIFIED_TERM;
            }
            if (nextTxId != UNKNOWN_TX_ID) {
                if (nextTxId > currentMaxTxId) {
                    currentMaxTxId = nextTxId;
                }
                nextTxId = UNKNOWN_TX_ID;
            }
        }
        buffer.position(currentEnvelopeStart);
        int newChecksum = logEnvelopeHeaderSerializer.serializeEnvelopeHeader(
                buffer,
                logEnvelopeHeaderSerializer.newEnvelopeHeader(
                        0,
                        type,
                        payloadLength,
                        currentIndex,
                        currentVersion,
                        previousChecksum,
                        currentTerm,
                        currentContentType,
                        currentMaxTxId),
                true);
        // Update chain, except for START_OFFSET envelopes
        if (type != EnvelopeType.START_OFFSET) {
            previousChecksum = newChecksum;
        }

        // Now we're ready to reposition the buffer to start writing the next envelope.
        buffer.position(payloadEndOffset);
        currentEnvelopeStart = payloadEndOffset;
    }

    private EnvelopeWriteChannel updateBytesWritten(int count) {
        appendedBytes += count;
        return this;
    }

    private void nextSegmentOnOverflow(int spaceInBytes) throws IOException {
        if ((buffer.position() + spaceInBytes) > nextSegmentOffset) {
            // Add data would overflow the segment, write out the current envelop and continue in next segment
            completeEnvelopeAndGoToNextSegment();
        }
    }

    private void rotateIfLimitReached() throws IOException {
        if (channel.position() >= rotateAtSize) {
            rotateLogFile();
            // NOTE! 'channel' will be updated by 'setChannel'.
            // 'setChannel' will also update buffer and positions.
        }
    }

    private void beginNewEnvelope() {
        currentEnvelopeStart = buffer.position();
        buffer.position(currentEnvelopeStart + headerSize);
        appendedBytes += headerSize;
    }

    private void padSegmentAndGoToNext() throws IOException {
        padSegmentAndGoToNext(true);
    }

    private void padSegmentAndGoToNext(boolean allowRotation) throws IOException {
        int position = buffer.position();
        if (position < nextSegmentOffset) {
            buffer.put(paddingZeros, 0, nextSegmentOffset - position);
            appendedBytes += nextSegmentOffset - position;
        }
        assert buffer.position() == nextSegmentOffset;

        currentEnvelopeStart = nextSegmentOffset;

        if (currentEnvelopeStart == buffer.capacity()
                || (channel.position() + currentEnvelopeStart - lastWrittenPosition) >= rotateAtSize) {
            prepareForFlush();
        }
        nextSegmentOffset += segmentBlockSize;
        if (allowRotation) {
            rotateIfLimitReached();
        }
    }

    private void rotateLogFile() throws IOException {
        try (var logAppendEvent = logTracers.logAppend()) {
            // use our definition of appendIndex as appendIndexProvider may be pre-incremented
            logRotation.locklessRotateLogFile(
                    logAppendEvent,
                    NextLogHeader.builder().withTail(currentIndex, previousChecksum, currentTerm, currentMaxTxId));
            // and notify the event tracer
            logAppendEvent.setLogRotated(true);
        }
    }

    private void handleClosedChannelException(ClosedChannelException e) throws ClosedChannelException {
        // We don't want to check the closed flag every time we empty, instead we can avoid unnecessary the
        // volatile read and catch ClosedChannelException where we see if the channel being closed was
        // deliberate or not. If it was deliberately closed then throw IllegalStateException instead so
        // that callers won't treat this as a kernel panic.
        checkChannelClosed(e);

        // OK, this channel was closed without us really knowing about it, throw exception as is.
        throw e;
    }

    private void checkChannelClosed(ClosedChannelException e) throws IllegalStateException {
        if (closed) {
            throw new IllegalStateException("This log channel has been closed", e);
        }
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
        int remaining = src.remaining();
        putAll(src);
        return remaining;
    }

    private int currentPayloadLength() {
        return buffer.position() - (currentEnvelopeStart + headerSize);
    }

    /**
     * Writes a START_OFFSET envelope to the current segment, which will shift all
     * following envelopes by `size` bytes. This can be used to align the following
     * envelopes if necessary while replicating envelopes from other machines.
     * <p>
     * This method can only be called to insert an offset envelope at the beginning
     * of a segment and cannot be called while writing of another envelope (so, make
     * sure to close the current envelope with {@link #endCurrentEntry()}/{@link #putChecksum()}
     * before calling this method.
     *
     * @param size must be at least the length of one envelope header (see {@link #envelopeHeaderSize()})
     *             and must leave enough space for another envelope to be added after it in the current segment.
     */
    public void insertStartOffset(int size) throws IOException {
        checkArgument(size > headerSize, ERROR_MSG_TEMPLATE_OFFSET_SIZE_TOO_SMALL, size, headerSize);
        checkArgument(
                size < segmentBlockSize - headerSize, ERROR_MSG_TEMPLATE_OFFSET_SIZE_TOO_LARGE, size, segmentBlockSize);
        checkState(
                (currentEnvelopeStart == 0 || currentEnvelopeStart == segmentBlockSize)
                        && channel.position() == segmentBlockSize,
                ERROR_MSG_TEMPLATE_OFFSET_MUST_BE_FIRST_IN_THE_FIRST_SEGMENT);
        checkState(
                currentEnvelopeStart == buffer.position(),
                ERROR_MSG_TEMPLATE_OFFSET_MUST_NOT_BE_INSIDE_ANOTHER_ENVELOPE);

        final int payloadLength = size - headerSize;
        buffer.position(currentEnvelopeStart + headerSize);
        // put will update appendedBytes counter
        put(new byte[payloadLength], payloadLength);
        writeHeader(EnvelopeType.START_OFFSET, payloadLength);
    }

    public long currentIndex() {
        return currentIndex;
    }

    @VisibleForTesting
    byte currentVersion() {
        return currentVersion;
    }

    @VisibleForTesting
    byte currentContentType() {
        return currentContentType;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public long currentMaxTxId() {
        return currentMaxTxId;
    }

    public LogFormat logFormat() {
        return logEnvelopeHeaderSerializer.logFormat();
    }

    public int envelopeHeaderSize() {
        return headerSize;
    }
}
