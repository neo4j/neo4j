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
package org.neo4j.io.async;

import java.io.IOException;

public class DelegatingAsyncBlockAccessor implements AsyncBlockAccessor {
    private final AsyncBlockAccessor delegate;

    public DelegatingAsyncBlockAccessor(AsyncBlockAccessor delegate) {
        this.delegate = delegate;
    }

    @Override
    public boolean isAvailable() {
        return delegate.isAvailable();
    }

    @Override
    public void asyncWrite(int fileDescriptor, long pageRef, long offset, long bufferAddress, int bufferSize)
            throws IOException {
        delegate.asyncWrite(fileDescriptor, pageRef, offset, bufferAddress, bufferSize);
    }

    @Override
    public void asyncRead(int fileDescriptor, long pageRef, long offset, long bufferAddress, int bufferSize)
            throws IOException {
        delegate.asyncRead(fileDescriptor, pageRef, offset, bufferAddress, bufferSize);
    }

    @Override
    public void asyncVectorWrite(
            int fileDescriptor,
            long offset,
            long[] bufferAddresses,
            int[] bufferSizes,
            int length,
            long[] pagesRefs,
            long[] flushStamps,
            int pagesToFlush)
            throws IOException {
        delegate.asyncVectorWrite(
                fileDescriptor, offset, bufferAddresses, bufferSizes, length, pagesRefs, flushStamps, pagesToFlush);
    }

    @Override
    public void asyncVectorRead(
            int fileDescriptor,
            long offset,
            long[] bufferAddresses,
            int[] bufferSizes,
            long[] pageRefs,
            int length,
            AsyncReadCallback readCallback)
            throws IOException {
        delegate.asyncVectorRead(fileDescriptor, offset, bufferAddresses, bufferSizes, pageRefs, length, readCallback);
    }

    @Override
    public void completeSubmitted() {
        delegate.completeSubmitted();
    }

    @Override
    public void completeAvailable() {
        delegate.completeAvailable();
    }

    @Override
    public void close() {
        delegate.close();
    }
}
