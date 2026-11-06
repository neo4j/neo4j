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

import org.neo4j.io.pagecache.PageCursor;

public interface ReadBuffer extends BlockReader {
    byte get(int position);

    short getShort(int position);

    char getChar(int position);

    int getInt(int position);

    long getLong(int position);

    ReadBuffer get(byte[] bytes, int arrayOffset, int length);

    void skip(int bytes);

    int position();

    ReadBuffer position(int position);

    int limit();

    @Override
    default boolean canRead(int numBytes) {
        return numBytes <= limit() - position();
    }

    default int remaining() {
        final int rem = limit() - position();
        return Math.max(0, rem);
    }

    default boolean hasRemaining() {
        return position() < limit();
    }

    static ReadBuffer wrap(PageCursor cursor) {
        return new PageCursorReadBuffer().with(cursor);
    }

    final class PageCursorReadBuffer implements ReadBuffer {
        private PageCursor cursor;

        PageCursorReadBuffer with(PageCursor cursor) {
            this.cursor = cursor;
            return this;
        }

        @Override
        public byte get() {
            return cursor.getByte();
        }

        @Override
        public byte get(int position) {
            return cursor.getByte(position);
        }

        @Override
        public short getShort() {
            return cursor.getShort();
        }

        @Override
        public short getShort(int position) {
            return cursor.getShort(position);
        }

        @Override
        public char getChar() {
            return (char) cursor.getShort();
        }

        @Override
        public char getChar(int position) {
            return (char) cursor.getShort(position);
        }

        @Override
        public int getInt() {
            return cursor.getInt();
        }

        @Override
        public int getInt(int position) {
            return cursor.getInt(position);
        }

        @Override
        public long getLong() {
            return cursor.getLong();
        }

        @Override
        public long getLong(int position) {
            return cursor.getLong(position);
        }

        @Override
        public PageCursorReadBuffer get(byte[] bytes) {
            cursor.getBytes(bytes);
            return this;
        }

        @Override
        public PageCursorReadBuffer get(byte[] bytes, int arrayOffset, int length) {
            cursor.getBytes(bytes, arrayOffset, length);
            return this;
        }

        @Override
        public void skip(int bytes) {
            cursor.setOffset(cursor.getOffset() + bytes);
        }

        @Override
        public int position() {
            return cursor.getOffset();
        }

        @Override
        public ReadBuffer position(int position) {
            cursor.setOffset(position);
            return this;
        }

        @Override
        public int limit() {
            return cursor.getPagedFile().payloadSize();
        }

        @Override
        public boolean isUnsafe() {
            return true;
        }

        @Override
        public void handleException(String message) {
            cursor.setCursorException(message);
        }
    }
}
