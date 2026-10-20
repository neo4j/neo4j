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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.neo4j.packstream.codec.transport.CumulatorProbe.retainsCumulatedInput;

import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledDirectByteBuf;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.DecoderException;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.neo4j.bolt.testing.annotation.StrictBufferExtension;
import org.neo4j.bolt.testing.assertions.ByteBufAssertions;
import org.neo4j.bolt.testing.channel.StrictBufferContext;
import org.neo4j.bolt.testing.channel.StrictBufferContext.RootStrictBufferContext;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.packstream.error.reader.LimitExceededException;
import org.neo4j.packstream.io.PackstreamBuf;

@StrictBufferExtension
class ChunkFrameDecoderTest {

    private ChunkFrameDecoder createDecoder() {
        return new ChunkFrameDecoder(128, NullLogProvider.getInstance());
    }

    /**
     * Evaluates whether the implementation correctly decodes chunks which are entirely self enclosed
     * and ready to be read off the wire.
     */
    @TestFactory
    List<DynamicTest> shouldDecodeSelfEnclosedChunks(RootStrictBufferContext root) {
        return IntStream.range(1, 128)
                .mapToObj(size -> {
                    var payload = root.scopedBuffer();
                    for (var i = 0; i < size; ++i) {
                        payload.writeByte(i % 128);
                    }
                    return payload;
                })
                .map(expected -> root.test(expected.readableBytes() + " bytes", (ctx) -> {
                    var channel = ctx.channel(this.createDecoder());

                    // allocate as output buffer since this handler is expected to be chained
                    // resulting in a reusable buffer at the end of the run
                    var encoded = ctx.outputBuffer()
                            .writeShort(expected.readableBytes())
                            .writeBytes(expected.duplicate())
                            .writeShort(0x0000);

                    channel.writeInbound(encoded);
                    channel.checkException();

                    var actual = ctx.output(channel.<PackstreamBuf>readInbound().raw());

                    ByteBufAssertions.assertThat(actual).contains(expected).hasNoRemainingReadableBytes();
                }))
                .collect(Collectors.toList());
    }

    /**
     * Evaluates whether the implementation correctly decodes fragmented messages which are
     * immediately available to be read off the wire.
     */
    @TestFactory
    List<DynamicTest> shouldDecodeFragmentedMessages(RootStrictBufferContext root) {
        return IntStream.range(4, 64)
                .map(i -> i * 2)
                .<ByteBuf>mapToObj(
                        size -> { // IntelliJ does not like this syntax
                            var payload = root.scopedBuffer(size);
                            for (var i = 0; i < size; ++i) {
                                payload.writeByte(i % 128);
                            }
                            return payload;
                        })
                .map(expected -> root.test(expected.readableBytes() + " bytes", (ctx) -> {
                    var channel = ctx.channel(this.createDecoder());
                    var fragmentedSize = expected.readableBytes() / 2;

                    var encoded = ctx.scopedBuffer()
                            .writeShort(fragmentedSize)
                            .writeBytes(expected.slice(0, fragmentedSize))
                            .writeShort(fragmentedSize)
                            .writeBytes(expected.slice(fragmentedSize, fragmentedSize))
                            .writeShort(0x0000);

                    channel.writeInbound(encoded);
                    channel.checkException();

                    var actual = ctx.output(channel.<PackstreamBuf>readInbound().raw());

                    ByteBufAssertions.assertThat(actual).contains(expected).hasNoRemainingReadableBytes();

                    // ensure the input buffer still has two references as a result of being sliced
                    // up
                    ByteBufAssertions.assertThat(encoded).hasReferences(2);
                }))
                .collect(Collectors.toList());
    }

    /**
     * Evaluates whether the implementation correctly decodes fragmented messages which are only
     * partially available during the first decoder invocation.
     */
    @TestFactory
    List<DynamicTest> shouldDecodeDelayedFragmentedMessages(RootStrictBufferContext root) {
        return IntStream.range(4, 64)
                .map(i -> i * 2)
                .<ByteBuf>mapToObj(
                        size -> { // IntelliJ has issues understanding this ...
                            var payload = root.scopedBuffer(size);
                            for (var i = 0; i < size; ++i) {
                                payload.writeByte(i % 128);
                            }
                            return payload;
                        })
                .map(expected -> root.test(expected.readableBytes() + " bytes", (ctx) -> {
                    var channel = ctx.channel(this.createDecoder());
                    var fragmentedSize = expected.readableBytes() / 2;

                    var encoded1 =
                            ctx.buffer().writeShort(fragmentedSize).writeBytes(expected.slice(0, fragmentedSize));
                    var encoded2 = ctx.buffer()
                            .writeShort(fragmentedSize)
                            .writeBytes(expected.slice(fragmentedSize, fragmentedSize));
                    var encoded3 = ctx.buffer().writeShort(0x0000);

                    channel.writeInbound(encoded1);
                    channel.checkException();

                    ByteBuf actual = ctx.output(channel.readInbound());

                    ByteBufAssertions.assertThat(actual).isNull();

                    channel.writeInbound(encoded2);
                    channel.checkException();

                    actual = ctx.tracked(channel.readInbound());

                    ByteBufAssertions.assertThat(actual).isNull();

                    channel.writeInbound(encoded3);
                    channel.checkException();

                    actual = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());

                    ByteBufAssertions.assertThat(actual).contains(expected).hasNoRemainingReadableBytes();

                    ByteBufAssertions.assertThat(expected).hasReferences(1);

                    ByteBufAssertions.assertThat(actual).hasReferences(1);

                    // the message is composed of the received buffers, so releasing it has to release all of them
                    actual.release();
                }))
                .collect(Collectors.toList());
    }

    /**
     * Evaluates whether the implementation ignores empty standalone chunks (e.g. keep-alive chunks).
     */
    @Test
    void shouldIgnoreEmptyStandaloneChunks(StrictBufferContext ctx) {
        var channel = ctx.channel(this.createDecoder());

        var payload = ctx.buffer(256);
        for (var i = 0; i < 128; ++i) {
            payload.writeShort(0x0000);
        }

        channel.writeInbound(payload);
        channel.checkException();

        var actual = ctx.output(channel.readInbound());
        assertNull(actual);
    }

    /**
     * Evaluates whether the implementation ignores additional empty chunks between messages (e.g.
     * keep-alive chunks).
     */
    @Test
    void shouldIgnoreEmptyDelimitingChunks(StrictBufferContext ctx) {
        var channel = ctx.channel(this.createDecoder());

        var payload = ctx.scopedBuffer(8)
                .writeShort(0x08)
                .writeBytes(new byte[] {0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07})
                .writeShort(0x0000)
                .writeShort(0x0000)
                .writeShort(0x08)
                .writeBytes(new byte[] {0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07})
                .writeShort(0x0000)
                .writeShort(0x0000);

        channel.writeInbound(payload);
        channel.checkException();

        var firstMessage = ctx.output(channel.<PackstreamBuf>readInbound().raw());
        var secondMessage = ctx.output(channel.<PackstreamBuf>readInbound().raw());
        var nullMessage = ctx.output(channel.<PackstreamBuf>readInbound());

        ByteBufAssertions.assertThat(firstMessage).hasReadableBytes(8);
        ByteBufAssertions.assertThat(secondMessage).hasReadableBytes(8);
        ByteBufAssertions.assertThat(nullMessage).isNull();

        // we're using a scoped buffer for simplicity - ensure that the buffer retains exactly two
        // references (one for each message)
        ByteBufAssertions.assertThat(payload).hasReferences(2);
    }

    @Test
    void shouldFailWithLimitExceededWhenLargePayloadIsGiven(StrictBufferContext ctx) {
        var channel = ctx.channel(this.createDecoder());

        var payload = ctx.buffer().writeShort(64).writeBytes(new byte[64]).writeShort(65);

        Assertions.assertThatExceptionOfType(DecoderException.class)
                .isThrownBy(() -> channel.writeInbound(payload))
                .withRootCauseInstanceOf(LimitExceededException.class);
    }

    @Test
    void shouldFailWithLimitExceededWhenOversizedChunkHeaderArrivesSeparately(StrictBufferContext ctx) {
        var channel = ctx.channel(this.createDecoder());

        channel.writeInbound(ctx.buffer().writeShort(64).writeBytes(new byte[64]));
        channel.checkException();

        // the limit is only exceeded by the sum of both chunks, so the decoder has to carry the first chunk's
        // length over to the next invocation
        var oversizedHeader = ctx.buffer().writeShort(65);
        Assertions.assertThatExceptionOfType(DecoderException.class)
                .isThrownBy(() -> channel.writeInbound(oversizedHeader))
                .havingRootCause()
                .isInstanceOfSatisfying(
                        LimitExceededException.class,
                        e -> assertThat(e.getActual()).isEqualTo(64 + 65));
    }

    @Test
    void shouldDecodeMessagesArrivingOneByteAtATime(StrictBufferContext ctx) {
        var channel = ctx.channel(new ChunkFrameDecoder(NullLogProvider.getInstance()));

        var first = payload(5 + 300 + 1);
        var second = payload(7);
        var encoded = ctx.buffer()
                .writeShort(5)
                .writeBytes(first, 0, 5)
                .writeShort(300)
                .writeBytes(first, 5, 300)
                .writeShort(1)
                .writeBytes(first, 305, 1)
                .writeShort(0x0000)
                .writeShort(0x0000)
                .writeShort(7)
                .writeBytes(second)
                .writeShort(0x0000);

        while (encoded.isReadable()) {
            channel.writeInbound(encoded.readRetainedSlice(1));
            channel.checkException();
        }

        var firstMessage = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());
        var secondMessage = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());

        ByteBufAssertions.assertThat(firstMessage)
                .contains(Unpooled.wrappedBuffer(first))
                .hasNoRemainingReadableBytes();
        ByteBufAssertions.assertThat(secondMessage)
                .contains(Unpooled.wrappedBuffer(second))
                .hasNoRemainingReadableBytes();
        assertNull(channel.readInbound());

        firstMessage.release();
        secondMessage.release();
        encoded.release();
    }

    @Test
    void shouldHandIncompleteMessageOverToReplacementDecoder(StrictBufferContext ctx) {
        var decoder = this.createDecoder();
        var channel = ctx.channel(decoder);

        var expected = payload(16);
        channel.writeInbound(ctx.buffer()
                .writeShort(8)
                .writeBytes(expected, 0, 8)
                .writeShort(8)
                .writeBytes(expected, 8, 4));
        channel.checkException();

        channel.pipeline().replace(decoder, ChunkFrameDecoder.NAME, decoder.unlimited());

        channel.writeInbound(ctx.buffer().writeBytes(expected, 12, 4).writeShort(0x0000));
        channel.checkException();

        var actual = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());
        ByteBufAssertions.assertThat(actual)
                .contains(Unpooled.wrappedBuffer(expected))
                .hasNoRemainingReadableBytes();
        actual.release();
    }

    @Test
    void shouldResumeScanningAfterCompositeCumulationIsRebuilt(StrictBufferContext ctx) {
        this.shouldResumeScanningAfterCumulationIsRebuilt(ctx, new ChunkFrameDecoder(NullLogProvider.getInstance()));
    }

    @Test
    void shouldResumeScanningAfterMergeCumulationIsRebuilt(StrictBufferContext ctx) {
        this.shouldResumeScanningAfterCumulationIsRebuilt(
                ctx, new ChunkFrameDecoder(-1, ByteToMessageDecoder.MERGE_CUMULATOR, NullLogProvider.getInstance()));
    }

    /**
     * The first buffer holds a complete message followed by the first chunk of the next one. The second write makes
     * the decoder rebuild its cumulation from the reader index (a composite is always rebuilt, a full merge buffer is
     * replaced), so the scan position has to be relative to the reader index rather than absolute.
     */
    private void shouldResumeScanningAfterCumulationIsRebuilt(StrictBufferContext ctx, ChunkFrameDecoder decoder) {
        var channel = ctx.channel(decoder);

        var first = payload(4);
        var second = payload(8);
        channel.writeInbound(ctx.buffer(14, 14)
                .writeShort(4)
                .writeBytes(first)
                .writeShort(0x0000)
                .writeShort(4)
                .writeBytes(second, 0, 4));
        channel.checkException();

        channel.writeInbound(ctx.buffer().writeShort(4).writeBytes(second, 4, 4).writeShort(0x0000));
        channel.checkException();

        var firstMessage = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());
        var secondMessage = ctx.tracked(channel.<PackstreamBuf>readInbound().raw());

        ByteBufAssertions.assertThat(firstMessage)
                .contains(Unpooled.wrappedBuffer(first))
                .hasNoRemainingReadableBytes();
        ByteBufAssertions.assertThat(secondMessage)
                .contains(Unpooled.wrappedBuffer(second))
                .hasNoRemainingReadableBytes();

        firstMessage.release();
        secondMessage.release();
    }

    @Test
    void shouldCumulateWithoutCopyingOnceUnlimited() {
        var decoder = new ChunkFrameDecoder(NullLogProvider.getInstance());

        assertThat(retainsCumulatedInput(decoder)).isTrue();
        assertThat(retainsCumulatedInput(decoder.limit(1024).unlimited())).isTrue();
    }

    @Test
    void shouldReleaseEachChunkOnceWhenMessageAssemblyFails() {
        var allocator = new FailingCompositeAllocator();
        var channel = new EmbeddedChannel(new ChunkFrameDecoder(NullLogProvider.getInstance()));
        channel.config().setAllocator(allocator);
        var input = Unpooled.buffer()
                .writeShort(2)
                .writeShort(42)
                .writeShort(2)
                .writeShort(43)
                .writeShort(0);

        try {
            assertThatThrownBy(() -> channel.writeInbound(input)).isInstanceOf(OutOfMemoryError.class);

            assertThat(allocator.composite.refCnt()).isZero();
            assertThat(input.refCnt()).isZero();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void shouldCopyIntoCumulationWhileLimited() {
        assertThat(retainsCumulatedInput(new ChunkFrameDecoder(1024, NullLogProvider.getInstance())))
                .isFalse();
        assertThat(retainsCumulatedInput(new ChunkFrameDecoder(NullLogProvider.getInstance()).limit(1024)))
                .isFalse();
    }

    @Test
    void shouldCopyIntoCumulationWhenMergeCumulatorIsSelected() {
        var decoder = new ChunkFrameDecoder(1024, ByteToMessageDecoder.MERGE_CUMULATOR, NullLogProvider.getInstance());

        assertThat(retainsCumulatedInput(decoder.unlimited())).isFalse();
        assertThat(retainsCumulatedInput(decoder.unlimited().limit(1024).unlimited()))
                .isFalse();
    }

    private static byte[] payload(int size) {
        var payload = new byte[size];
        for (var i = 0; i < size; ++i) {
            payload[i] = (byte) (i % 128);
        }
        return payload;
    }

    private static final class FailingCompositeAllocator extends AbstractByteBufAllocator {
        private CompositeByteBuf composite;

        @Override
        public CompositeByteBuf compositeHeapBuffer(int maxNumComponents) {
            composite = new FailingCompositeByteBuf(this, false, maxNumComponents);
            return composite;
        }

        @Override
        public CompositeByteBuf compositeDirectBuffer(int maxNumComponents) {
            composite = new FailingCompositeByteBuf(this, true, maxNumComponents);
            return composite;
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledHeapByteBuf(this, initialCapacity, maxCapacity);
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledDirectByteBuf(this, initialCapacity, maxCapacity);
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }

    private static final class FailingCompositeByteBuf extends CompositeByteBuf {
        FailingCompositeByteBuf(ByteBufAllocator alloc, boolean direct, int maxNumComponents) {
            super(alloc, direct, maxNumComponents);
        }

        // fails after the first component the way Netty does: the composite keeps the added buffer and releases the
        // ones it did not add
        @Override
        public CompositeByteBuf addComponents(boolean increaseWriterIndex, Iterable<ByteBuf> buffers) {
            var it = buffers.iterator();
            addComponent(increaseWriterIndex, it.next());
            it.forEachRemaining(ByteBuf::release);
            throw new OutOfMemoryError("Simulated failure while adding a component");
        }
    }
}
