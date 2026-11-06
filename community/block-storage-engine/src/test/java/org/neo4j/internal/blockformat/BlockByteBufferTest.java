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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.nio.ReadOnlyBufferException;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class BlockByteBufferTest {

    public static Stream<Arguments> expectedPrettyStrings() {
        return Stream.of(
                Arguments.of(BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111}), """
                        [01001100, 00011111]
                        |^                 |"""),
                Arguments.of(BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111}, 0, 1), """
                        [01001100, 00011111]
                        |^       |"""),
                Arguments.of(BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111}, 1, 1), """
                        [01001100, 00011111]
                        |          ^       |"""),
                Arguments.of(BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111}, 1, 0), """
                        [01001100, 00011111]
                        |          ^|"""),
                Arguments.of(BlockByteBuffer.wrap(new byte[] {}), """
                        []
                        |^|"""),
                Arguments.of(BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111, -1}), """
                        [01001100, 00011111, 11111111]
                        |^                           |"""),
                Arguments.of(
                        BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111, 0b01010101})
                                .slice(1, 2),
                        """
                        [01001100, 00011111, 01010101]
                                  |^                 |"""),
                Arguments.of(
                        BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111, 0b01010101})
                                .slice(1, 1),
                        """
                        [01001100, 00011111, 01010101]
                                  |^       |"""),
                Arguments.of(
                        BlockByteBuffer.wrap(new byte[] {0b01001100, 0b00011111, 0b01010101})
                                .slice(0, 2)
                                .position(1),
                        """
                        [01001100, 00011111, 01010101]
                        |          ^       |"""));
    }

    @ParameterizedTest
    @MethodSource("expectedPrettyStrings")
    void shouldPrettyPrint(BlockByteBuffer bbb, String expected) {
        assertThat(bbb.prettyPrint()).isEqualTo(expected);
    }

    @Test
    void asReadOnlyBufferShouldKeepByteOrder() {
        final var bbb = BlockByteBuffer.allocate(2);
        final var expectedOrder = bbb.order();
        final var readOnlyBuffer = bbb.asReadOnlyBuffer();
        assertThat(readOnlyBuffer.order()).isEqualTo(expectedOrder);
    }

    @Test
    void asReadOnlyBufferShouldBeReadOnly() {
        final var bbb = BlockByteBuffer.allocate(2);
        final var readOnlyBuffer = bbb.asReadOnlyBuffer();
        assertThatThrownBy(() -> readOnlyBuffer.put((byte) 5)).isInstanceOf(ReadOnlyBufferException.class);
    }

    @ParameterizedTest()
    @MethodSource("methods")
    void shouldThrowBufferFullExceptionOnRelevantMethods(Consumer<BlockByteBuffer> putMethod) {
        // given a full buffer
        var buffer = BlockByteBuffer.allocate(4);
        buffer.putInt(123);

        // when/then
        assertThatThrownBy(() -> putMethod.accept(buffer)).isInstanceOf(BufferFullException.class);
    }

    public static Stream<Arguments> methods() {
        return Stream.of(
                method("put(byte)", buffer -> buffer.put((byte) 5)),
                method("put(int,byte)", buffer -> buffer.put(buffer.position(), (byte) 5)),
                method("putShort(short)", buffer -> buffer.putShort((short) 6)),
                method("putShort(int,short)", buffer -> buffer.putShort(buffer.position(), (short) 6)),
                method("putShort(int,short).alt", buffer -> buffer.putShort(buffer.position() - 1, (short) 6)),
                method("putInt(int)", buffer -> buffer.putInt(7)),
                method("putInt(int,int)", buffer -> buffer.putInt(buffer.position(), 7)),
                method("putInt(int,int).alt", buffer -> buffer.putInt(buffer.position() - 1, 7)),
                method("putLong(long)", buffer -> buffer.putLong(8L)),
                method("putLong(int,long)", buffer -> buffer.putLong(buffer.position(), 8L)),
                method("putLong(int,long).alt", buffer -> buffer.putLong(buffer.position() - 1, 8L)),
                method("putFloat(float)", buffer -> buffer.putFloat(9F)),
                method("putFloat(int,float)", buffer -> buffer.putFloat(buffer.position(), 9f)),
                method("putFloat(int,float).alt", buffer -> buffer.putFloat(buffer.position() - 1, 9f)),
                method("putDouble(double)", buffer -> buffer.putDouble(10D)),
                method("putDouble(int,double)", buffer -> buffer.putDouble(buffer.position(), 10D)),
                method("putDouble(int,double).alt", buffer -> buffer.putDouble(buffer.position() - 1, 10D)),
                method("putChar(char)", buffer -> buffer.putChar('a')),
                method("putChar(int,char)", buffer -> buffer.putChar(buffer.position(), 'a')),
                method("putChar(int,char).alt", buffer -> buffer.putChar(buffer.position() - 1, 'a')),
                method("put(byte[])", buffer -> buffer.put(new byte[] {1, 2, 3})),
                method("put(byte[],int,int)", buffer -> buffer.put(new byte[] {1, 2, 3}, 0, 3)),
                method("put(int,byte[])", buffer -> buffer.put(buffer.position(), new byte[] {1, 2, 3})),
                method("put(int,byte[]).alt", buffer -> buffer.put(buffer.position() - 1, new byte[] {1, 2, 3})),
                method("put(int,byte[],int,int)", buffer -> buffer.put(buffer.position(), new byte[] {1, 2, 3}, 0, 3)),
                method(
                        "put(int,byte[],int,int).alt",
                        buffer -> buffer.put(buffer.position() - 1, new byte[] {1, 2, 3}, 0, 3)),
                method("put(BlockByteBuffer)", buffer -> buffer.put(BlockByteBuffer.allocate(3))),
                method(
                        "put(int,BlockByteBuffer)",
                        buffer -> buffer.put(buffer.position(), BlockByteBuffer.allocate(3), 0, 3)),
                method(
                        "put(int,BlockByteBuffer).alt",
                        buffer -> buffer.put(buffer.position() - 1, BlockByteBuffer.allocate(3), 0, 3)),
                method("position(int)", buffer -> buffer.position(buffer.limit() + 1)),
                method("position(int).alt", buffer -> buffer.position(-1)),
                method("limit(int)", buffer -> buffer.limit(buffer.capacity() + 1)),
                method("limit(int).alt", buffer -> buffer.limit(-1)));
    }

    // Just helping the "arguments" call know the lambda type, to avoid ugly casts in "putMethods"
    private static Arguments method(String name, Consumer<BlockByteBuffer> method) {
        return arguments(named(name, method));
    }
}
