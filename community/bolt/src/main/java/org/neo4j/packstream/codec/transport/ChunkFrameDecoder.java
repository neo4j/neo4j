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
package org.neo4j.packstream.codec.transport;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.ArrayList;
import java.util.List;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.packstream.error.reader.LimitExceededException;
import org.neo4j.packstream.io.PackstreamBuf;

/**
 * Decodes message frames based on a 16-bit unsigned length prefix.
 * <p>
 * Messages may consist of multiple chunks (each prefixed with its respective length) followed by a single null chunk (consisting of an empty payload).
 * <p>
 * This implementation does not impose any lower bound on chunk sizes. As such, peers may choose to flush their buffers at any point they deem sufficient.
 * <p>
 * An incomplete message is left unconsumed in the cumulation buffer, so that a replacement decoder (see
 * {@link #limit(long)}) takes it over; between invocations this decoder only remembers how far it has scanned. The
 * given cumulator applies once the decoder is {@link #unlimited()}; a limited decoder always merges.
 */
public class ChunkFrameDecoder extends ByteToMessageDecoder {
    public static final String NAME = "chunkFrameDecoder";
    public static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(ChunkFrameDecoder.class);

    private static final int CHUNK_HEADER_SIZE = Short.BYTES;

    private final long limit;
    private final Cumulator cumulator;
    private final InternalLog log;

    private int scannedBytes;
    private int scannedChunks;
    private long messageLength;

    private ChunkFrameDecoder(long limit, Cumulator cumulator, InternalLog log) {
        this.limit = limit;
        this.cumulator = cumulator;
        this.log = log;

        // a limited message is small, so copying it costs little and bounds what an unauthenticated peer can pin
        this.setCumulator(limit == -1 ? cumulator : MERGE_CUMULATOR);
    }

    public ChunkFrameDecoder(long limit, Cumulator cumulator, InternalLogProvider logging) {
        this(limit, cumulator, logging.getLog(ChunkFrameDecoder.class));
    }

    public ChunkFrameDecoder(long limit, InternalLogProvider logging) {
        this(limit, COMPOSITE_CUMULATOR, logging);
    }

    public ChunkFrameDecoder(InternalLogProvider logging) {
        this(-1, logging);
    }

    public ChunkFrameDecoder unlimited() {
        return new ChunkFrameDecoder(-1, this.cumulator, this.log);
    }

    public ChunkFrameDecoder limit(long limit) {
        return new ChunkFrameDecoder(limit, this.cumulator, this.log);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws LimitExceededException {
        while (true) {
            var headerIndex = in.readerIndex() + this.scannedBytes;
            if (in.writerIndex() - headerIndex < CHUNK_HEADER_SIZE) {
                return;
            }

            var chunkLength = in.getUnsignedShort(headerIndex);

            if (chunkLength == 0) {
                if (this.scannedChunks == 0) {
                    // when an empty chunk is passed without prior context, it is interpreted as a keep-alive
                    // message and is thus discarded as it has previously been handled within the pipeline
                    in.skipBytes(CHUNK_HEADER_SIZE);
                } else {
                    out.add(PackstreamBuf.wrap(this.readMessage(ctx, in)));
                }
                continue;
            }

            // ensure that messages do not exceed any configured limitations within the pipeline and exit early if
            // we detect a violation
            var length = this.messageLength + chunkLength;
            if (this.limit != -1 && length > this.limit) {
                // explicitly consume the buffer to ensure that it will be released by
                // ByteToMessageDecoder at the end of decode().
                // without this logic, the release is delayed until the channel closes meaning
                // we retain memory that we no longer need
                in.skipBytes(in.readableBytes());
                this.reset();

                log.debug(
                        "Client %s has exceeded message size limit of %d bytes",
                        ctx.channel().remoteAddress(), this.limit);
                throw LimitExceededException.protocolMessageLengthLimitOverflow(this.limit, length);
            }

            // await further data if the current chunk has yet to be fully transmitted
            if (in.writerIndex() - headerIndex - CHUNK_HEADER_SIZE < chunkLength) {
                return;
            }

            this.scannedBytes += CHUNK_HEADER_SIZE + chunkLength;
            this.scannedChunks++;
            this.messageLength += chunkLength;
        }
    }

    private ByteBuf readMessage(ChannelHandlerContext ctx, ByteBuf in) {
        var slices = new ArrayList<ByteBuf>(this.scannedChunks);
        try {
            for (var i = 0; i < this.scannedChunks; ++i) {
                var chunkLength = in.readUnsignedShort();
                slices.add(in.readRetainedSlice(chunkLength));
            }
            in.skipBytes(CHUNK_HEADER_SIZE);

            var message = ctx.alloc().compositeBuffer(slices.size());
            try {
                message.addComponents(true, slices);
            } catch (Throwable error) {
                // addComponents releases each slice it fails to add, and the composite owns the rest
                slices.clear();
                message.release();
                throw error;
            }
            slices.clear();
            return message;
        } finally {
            slices.forEach(ByteBuf::release);
            this.reset();
        }
    }

    private void reset() {
        this.scannedBytes = 0;
        this.scannedChunks = 0;
        this.messageLength = 0;
    }
}
