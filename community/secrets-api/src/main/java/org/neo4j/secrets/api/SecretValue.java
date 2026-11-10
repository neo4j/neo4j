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
package org.neo4j.secrets.api;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A secret value held in memory. The factory methods take ownership of the given array; {@link #close()} zeroes the
 * contents so that the secret does not linger on the heap. Reading a zeroed value throws.
 */
public final class SecretValue implements AutoCloseable {
    private char[] chars;
    private byte[] bytes;
    private boolean zeroed;

    private SecretValue(char[] chars, byte[] bytes) {
        this.chars = chars;
        this.bytes = bytes;
    }

    /** Takes ownership of the given array. */
    public static SecretValue fromChars(char[] value) {
        return new SecretValue(value, null);
    }

    /** Takes ownership of the given array. */
    public static SecretValue fromBytes(byte[] value) {
        return new SecretValue(null, value);
    }

    /** Whether {@link #close()} has been called. */
    public synchronized boolean isZeroed() {
        return zeroed;
    }

    /** A copy of the value, decoding the bytes as UTF-8 if the value is bytes-backed; zero the copy after use. */
    public synchronized char[] valueAsChars() {
        requireNotZeroed();
        if (chars != null) {
            return Arrays.copyOf(chars, chars.length);
        }
        CharBuffer decoded = StandardCharsets.UTF_8.decode(ByteBuffer.wrap(bytes));
        char[] result = new char[decoded.remaining()];
        decoded.get(result);
        if (decoded.hasArray()) {
            Arrays.fill(decoded.array(), '\0');
        }
        return result;
    }

    /** A copy of the value, encoding the chars as UTF-8 if the value is chars-backed; zero the copy after use. */
    public synchronized byte[] valueAsBytes() {
        requireNotZeroed();
        if (bytes != null) {
            return Arrays.copyOf(bytes, bytes.length);
        }
        ByteBuffer encoded = StandardCharsets.UTF_8.encode(CharBuffer.wrap(chars));
        byte[] result = new byte[encoded.remaining()];
        encoded.get(result);
        if (encoded.hasArray()) {
            Arrays.fill(encoded.array(), (byte) 0);
        }
        return result;
    }

    @Override
    public synchronized void close() {
        if (zeroed) {
            return;
        }
        if (chars != null) {
            Arrays.fill(chars, '\0');
            chars = null;
        }
        if (bytes != null) {
            Arrays.fill(bytes, (byte) 0);
            bytes = null;
        }
        zeroed = true;
    }

    private void requireNotZeroed() {
        if (zeroed) {
            throw new IllegalStateException("Secret value has been zeroed");
        }
    }

    /** Never prints the contents. */
    @Override
    public String toString() {
        return "***";
    }
}
