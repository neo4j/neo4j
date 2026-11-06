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

import java.io.IOException;
import java.nio.ByteBuffer;
import org.neo4j.csv.reader.Magic;
import org.neo4j.io.fs.StoreChannel;

/**
 * A {@link PositionedByteSource} backed directly by a {@link StoreChannel}.
 */
final class ChannelPositionedByteSource implements PositionedByteSource {
    private final StoreChannel channel;

    ChannelPositionedByteSource(StoreChannel channel) {
        this.channel = channel;
    }

    @Override
    public int read(ByteBuffer dst, long position) throws IOException {
        return channel.read(dst, position);
    }

    @Override
    public long size() throws IOException {
        return channel.size();
    }

    @Override
    public double compressionRatio() {
        return 1.0;
    }

    @Override
    public Magic magic() throws IOException {
        ByteBuffer magicBuffer = ByteBuffer.allocate(Magic.longest());
        channel.read(magicBuffer, 0);
        magicBuffer.flip();
        byte[] magicBytes = new byte[magicBuffer.remaining()];
        magicBuffer.get(magicBytes);
        return Magic.of(magicBytes);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
