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

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.io.fs.ReadableChannel;

public class ReadableChannelBlockReader implements BlockReader {
    private final ReadableChannel channel;

    public ReadableChannelBlockReader(ReadableChannel channel) {
        this.channel = channel;
    }

    @Override
    public byte get() {
        try {
            return channel.get();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public short getShort() {
        try {
            return channel.getShort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public char getChar() {
        try {
            return (char) channel.getShort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public int getInt() {
        try {
            return channel.getInt();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public long getLong() {
        try {
            return channel.getLong();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public BlockReader get(byte[] bytes) {
        try {
            channel.get(bytes, bytes.length);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public boolean isUnsafe() {
        return false;
    }

    @Override
    public void handleException(String message) {
        throw new IllegalStateException(message);
    }

    @Override
    public boolean canRead(int length) {
        return true;
    }
}
