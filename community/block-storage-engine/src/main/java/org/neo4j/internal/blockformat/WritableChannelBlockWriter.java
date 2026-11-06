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
import org.neo4j.io.fs.WritableChannel;

public class WritableChannelBlockWriter implements BlockWriter {
    private final WritableChannel channel;

    public WritableChannelBlockWriter(WritableChannel channel) {
        this.channel = channel;
    }

    @Override
    public BlockWriter put(byte value) {
        try {
            channel.put(value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter putChar(char value) {
        try {
            channel.putShort((short) value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter putShort(short value) {
        try {
            channel.putShort(value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter putInt(int value) {
        try {
            channel.putInt(value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter putLong(long value) {
        try {
            channel.putLong(value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter put(byte[] src) {
        try {
            channel.put(src, src.length);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    @Override
    public BlockWriter put(byte[] src, int offset, int length) {
        try {
            channel.put(src, offset, length);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }
}
