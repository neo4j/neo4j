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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import org.neo4j.util.Preconditions;

/**
 * A converter between two character encodings.
 * <p>
 * A converter should always be used by making
 * the following sequence of method invocations, referred to as a <i>conversion operation</i>:
 *
 * <ol>
 *   <li><p> Reset the converter via the {@link #reset()}  method, unless it has not been used before; </p></li>
 *
 *   <li><p> Allocate a target buffer by invoking the {@link #allocateTargetBuffer(ByteBuffer)} method; </p></li>
 *
 *   <li><p>Repeating the following one or more times:</p>
 *   <ol>
 *       <li><p>Invoke the {@link #limitInputBuffer(ByteBuffer, ByteBuffer)} method to size the source buffer so that
 *       average-case content, once encoded, fits into the target; </p></li>
 *
 *       <li><p>Fill the source buffer with data to convert, e.g. by reading from a file channel; </p></li>
 *
 *       <li><p>Flip the source buffer to prepare it for reading; </p></li>
 *
 *       <li><p> Invoke the {@link #convert(ByteBuffer, ByteBuffer, boolean)}  convert} method. As
 *       long as additional input may be available, pass {@code false} for the
 *       {@code endOfInput} argument. The last invocation must be made with {@code true} for the {@code endOfInput}
 *       argument. Pass the allocated target buffer for the {@code target} parameter, and the limited
 *       source buffer for the {@code source} parameter. Use the returned buffer — which may be a grown copy of the
 *       given target — for all subsequent operations, including the next iteration; </p></li>
 *
 *       <li><p> Process the converted data in the target buffer, and clear or compact the target buffer to prepare
 *       it for the next conversion. </p></li>
 *   </ol>
 *   </li>
 * </ol>
 * A converter may be used for multiple conversion operations, sequentially.
 */
public sealed interface EncodingConverter {

    /**
     * Must be invoked before starting a new conversion.
     */
    void reset();

    /**
     * Converts the given source buffer from the source encoding to the target encoding, and places the converted bytes
     * into the given target buffer. The source buffer is read from starting at its current positions, and the
     * target buffer is written to starting at its current position.
     * The source buffer must not be larger than the chunk size specified when creating the converter, otherwise an exception will be thrown.
     * If the target buffer cannot hold the converted bytes, a larger one is allocated and returned instead;
     * callers must therefore use the returned buffer for all subsequent operations.
     * The source buffer will be compacted, if any bytes remain after the last consumed byte (e.g. due to multi-byte
     * characters that were not fully consumed). The source is in other words ready to be filled with more data.
     * <p/>
     * The returned target buffer will be ready to read (i.e. its position will be set to 0 and its limit will be set to the end of the converted data).
     *
     * @return the target buffer holding the converted data — either {@code target} or a grown copy of it.
     */
    ByteBuffer convert(ByteBuffer source, ByteBuffer target, boolean endOfInput) throws CharacterCodingException;

    /**
     * Allocate a target buffer that is big enough to hold the converted bytes for an average-case source buffer.
     * The source buffer is not modified by this method.
     * The returned buffer may the same instance as the source buffer.
     * This buffer is intended to be reused across multiple calls to {@link #convert convert}; should it ever be
     * too small, {@link #convert} grows it on demand.
     */
    ByteBuffer allocateTargetBuffer(ByteBuffer source);

    /**
     * Limits the source buffer to only have as many remaining bytes as should, for average-case content, fit into
     * the target buffer when converting. This is a sizing heuristic, not a guarantee: worst-case content may not
     * fit, in which case {@link #convert} grows the target buffer on demand.
     * This method is intended to be called before filling the source buffer with more data, especially when the
     * target buffer contains some leftovers from compacting.
     */
    void limitInputBuffer(ByteBuffer source, ByteBuffer target);

    /**
     * Computes how many bytes in the original (source) encoding correspond to the slice
     * {@code [fromInclusive, toExclusive)} of the given target buffer (which is in the target encoding).
     * <p>
     * The slice must end at a character boundary in the target encoding, otherwise the result is undefined.
     * <p>
     * <b>Stateful</b>: successive calls are expected to be made over consecutive, non-overlapping prefixes
     * of an evolving conversion stream. Call {@link #reset()} on the converter to start a fresh stream
     * (e.g. when moving to a new source file). This matches the way {@link #convert} is used.
     * <p>
     * Used to translate target-buffer positions back to original-file byte offsets when the source and
     * target encodings differ.
     */
    int sourceBytesFor(ByteBuffer target, int fromInclusive, int toExclusive) throws CharacterCodingException;

    /**
     * Simply returns a duplicate of the source buffer, since the source and target encodings are the same.
     */
    record IdentityConverter() implements EncodingConverter {

        @Override
        public void reset() {}

        @Override
        public ByteBuffer convert(ByteBuffer source, ByteBuffer target, boolean endOfInput) {
            // Nothing to do
            return target;
        }

        @Override
        public ByteBuffer allocateTargetBuffer(ByteBuffer source) {
            return source;
        }

        @Override
        public void limitInputBuffer(ByteBuffer source, ByteBuffer target) {
            // Nothing to do
        }

        @Override
        public int sourceBytesFor(ByteBuffer target, int fromInclusive, int toExclusive) {
            return toExclusive - fromInclusive;
        }
    }

    final class Converter implements EncodingConverter {
        private final int chunkSize;

        private final CharsetDecoder decoder;
        private final CharsetEncoder encoder;
        // For sourceBytesFor: reverse direction (target encoding -> chars -> source encoding).
        private final CharsetDecoder reverseDecoder;
        private final CharsetEncoder reverseEncoder;
        // Reused buffers, mutable: grown on demand when average-case pre-sizing turns out too small for the
        // actual content.
        private CharBuffer intermediateBuffer;
        private CharBuffer reverseChars;
        private ByteBuffer reverseSourceBytes;

        public Converter(Charset sourceEncoding, Charset targetEncoding, int chunkSize) {
            this.chunkSize = chunkSize;
            Preconditions.checkArgument(chunkSize >= 4, "Chunk size must be at least 4");
            this.decoder = sourceEncoding
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE);
            this.encoder = targetEncoding
                    .newEncoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE);
            this.reverseDecoder = targetEncoding
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE);
            this.reverseEncoder = sourceEncoding
                    .newEncoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE);
            int averageCharsPerChunk = (int) Math.ceil(decoder.averageCharsPerByte() * chunkSize);
            this.intermediateBuffer = CharBuffer.allocate(averageCharsPerChunk);
            int initialTagetCapacity = (int) Math.ceil(encoder.averageBytesPerChar() * averageCharsPerChunk);
            this.reverseChars =
                    CharBuffer.allocate((int) Math.ceil(reverseDecoder.averageCharsPerByte() * initialTagetCapacity));
            this.reverseSourceBytes = ByteBuffer.allocate(
                    (int) Math.ceil(reverseEncoder.averageBytesPerChar() * reverseChars.capacity()));
        }

        @Override
        public void reset() {
            decoder.reset();
            encoder.reset();
            // Also reset the reverse direction so that any BOM-emitting encoders (e.g. UTF-16) line up with
            // the source file at the start of a fresh conversion. sourceBytesFor itself does not reset
            // these — see its contract.
            reverseDecoder.reset();
            reverseEncoder.reset();
        }

        @Override
        public ByteBuffer convert(ByteBuffer source, ByteBuffer target, boolean endOfInput)
                throws CharacterCodingException {
            Preconditions.checkArgument(
                    source.remaining() <= chunkSize,
                    "Source buffer is larger (%d) than chunk size (%d)",
                    source.remaining(),
                    chunkSize);

            // Decode. The intermediate buffer starts average-case sized, so worst-case content can overflow it;
            // grow on demand. Only once decode ends in underflow is it guaranteed that any bytes remaining in
            // the source are an incomplete trailing character, which compact then stitches with the next chunk.
            intermediateBuffer.clear();
            CoderResult decodeResult;
            do {
                decodeResult = decoder.decode(source, intermediateBuffer, endOfInput);
                if (decodeResult.isOverflow()) {
                    intermediateBuffer = grow(intermediateBuffer);
                }
            } while (decodeResult.isOverflow());
            if (!decodeResult.isUnderflow()) {
                decodeResult.throwException();
            }
            source.compact();
            if (endOfInput) {
                CoderResult decodeFlushResult;
                do {
                    decodeFlushResult = decoder.flush(intermediateBuffer);
                    if (decodeFlushResult.isOverflow()) {
                        intermediateBuffer = grow(intermediateBuffer);
                    }
                } while (decodeFlushResult.isOverflow());
                if (!decodeFlushResult.isUnderflow()) {
                    decodeFlushResult.throwException();
                }
            }
            intermediateBuffer.flip();

            // Encode. The target is average-case sized, so worst-case content can overflow it; grow on demand.
            CoderResult encodeResult;
            do {
                encodeResult = encoder.encode(intermediateBuffer, target, endOfInput);
                if (encodeResult.isOverflow()) {
                    target = grow(target);
                }
            } while (encodeResult.isOverflow());
            if (!encodeResult.isUnderflow()) {
                encodeResult.throwException();
            }

            if (endOfInput) {
                CoderResult encodeFlushResult;
                do {
                    encodeFlushResult = encoder.flush(target);
                    if (encodeFlushResult.isOverflow()) {
                        target = grow(target);
                    }
                } while (encodeFlushResult.isOverflow());
                if (!encodeFlushResult.isUnderflow()) {
                    encodeFlushResult.throwException();
                }
            }
            target.flip();
            return target;
        }

        @Override
        public ByteBuffer allocateTargetBuffer(ByteBuffer source) {
            int averageCharsPerChunk = (int) Math.ceil(decoder.averageCharsPerByte() * chunkSize);
            return ByteBuffer.allocate((int) Math.ceil(encoder.averageBytesPerChar() * averageCharsPerChunk))
                    .order(ByteOrder.LITTLE_ENDIAN);
        }

        @Override
        public void limitInputBuffer(ByteBuffer source, ByteBuffer target) {
            int remainingInTarget = target.remaining();
            int averageAllowedInSource = (int)
                    Math.ceil((remainingInTarget / encoder.averageBytesPerChar()) / decoder.averageCharsPerByte());
            // Fill the source only with as many bytes as should, on average, fit into the target buffer
            source.limit(source.position() + Math.min(averageAllowedInSource, source.remaining()));
        }

        // HotSpot rejects array allocations above Integer.MAX_VALUE - 2; leave margin like the JDK's own
        // collection growth code does.
        private static final int MAX_BUFFER_CAPACITY = Integer.MAX_VALUE - 8;

        private static ByteBuffer grow(ByteBuffer buffer) {
            int newCapacity = (int) Math.min(2L * buffer.capacity(), MAX_BUFFER_CAPACITY);
            Preconditions.checkState(
                    newCapacity > buffer.capacity(), "Cannot grow buffer of capacity %d", buffer.capacity());
            ByteBuffer bigger = ByteBuffer.allocate(newCapacity).order(buffer.order());
            buffer.flip();
            bigger.put(buffer);
            return bigger;
        }

        private static CharBuffer grow(CharBuffer buffer) {
            int newCapacity = (int) Math.min(2L * buffer.capacity(), MAX_BUFFER_CAPACITY);
            Preconditions.checkState(
                    newCapacity > buffer.capacity(), "Cannot grow buffer of capacity %d", buffer.capacity());
            CharBuffer bigger = CharBuffer.allocate(newCapacity);
            buffer.flip();
            bigger.put(buffer);
            return bigger;
        }

        /**
         * {@inheritDoc}
         * <p>
         * <b>Stateful contract:</b> the reverse decoder/encoder retain state across calls. Successive calls
         * are expected to be made over consecutive, non-overlapping prefixes of an evolving conversion
         * stream — i.e. the same call pattern the forward {@link #convert} method follows. Call
         * {@link #reset()} on the converter to start a new conversion stream (e.g. when moving to a new
         * source file). This statefulness is what allows BOM-emitting target encodings (such as
         * {@link java.nio.charset.StandardCharsets#UTF_16}) to track the file's single leading BOM correctly
         * across chunks, instead of accidentally emitting one per call.
         */
        @Override
        public int sourceBytesFor(ByteBuffer target, int fromInclusive, int toExclusive)
                throws CharacterCodingException {
            ByteBuffer slice = target.slice(fromInclusive, toExclusive - fromInclusive);

            reverseChars.clear();
            CoderResult decodeResult;
            do {
                decodeResult = reverseDecoder.decode(slice, reverseChars, false);
                if (decodeResult.isOverflow()) {
                    reverseChars = grow(reverseChars);
                }
            } while (decodeResult.isOverflow());
            if (!decodeResult.isUnderflow()) {
                decodeResult.throwException();
            }

            reverseChars.flip();

            reverseSourceBytes.clear();
            CoderResult encodeResult;
            do {
                encodeResult = reverseEncoder.encode(reverseChars, reverseSourceBytes, false);
                if (encodeResult.isOverflow()) {
                    reverseSourceBytes = grow(reverseSourceBytes);
                }
            } while (encodeResult.isOverflow());
            if (!encodeResult.isUnderflow()) {
                encodeResult.throwException();
            }
            return reverseSourceBytes.position();
        }
    }

    static EncodingConverter create(Charset sourceEncoding, Charset targetEncoding, int chunkSize) {
        if (sourceEncoding.equals(targetEncoding)) {
            return new IdentityConverter();
        } else {
            return new Converter(sourceEncoding, targetEncoding, chunkSize);
        }
    }
}
