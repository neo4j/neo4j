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
package org.neo4j.io.pagecache;

import java.io.IOException;
import java.nio.file.Path;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.async.AsyncReadCallback;
import org.neo4j.io.pagecache.impl.muninn.swapper.PageSwapper;
import org.neo4j.io.pagecache.tracing.PageFileSwapperTracer;

/**
 * A PageSwapper that delegates all calls to a wrapped PageSwapper instance.
 *
 * Useful for overriding specific functionality in a sub-class.
 */
public class DelegatingPageSwapper implements PageSwapper {
    private final PageSwapper delegate;

    public DelegatingPageSwapper(PageSwapper delegate) {
        this.delegate = delegate;
    }

    @Override
    public long read(long filePageId, long bufferAddress) throws IOException {
        return delegate.read(filePageId, bufferAddress);
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public void evicted(long pageRef, long filePageId) {
        delegate.evicted(pageRef, filePageId);
    }

    @Override
    public void force() throws IOException {
        delegate.force();
    }

    @Override
    public Path path() {
        return delegate.path();
    }

    @Override
    public long write(long filePageId, long bufferAddress) throws IOException {
        return delegate.write(filePageId, bufferAddress);
    }

    @Override
    public long write(long filePageId, long bufferAddress, int bufferLength) throws IOException {
        return delegate.write(filePageId, bufferAddress, bufferLength);
    }

    @Override
    public void asyncWrite(AsyncBlockAccessor accessor, long pageRef, long filePageId, long bufferAddress)
            throws IOException {
        delegate.asyncWrite(accessor, pageRef, filePageId, bufferAddress);
    }

    @Override
    public long getLastPageId() throws IOException {
        return delegate.getLastPageId();
    }

    @Override
    public void notifyFileGrewTo(long fileSizeInBytes) throws IOException {
        delegate.notifyFileGrewTo(fileSizeInBytes);
    }

    @Override
    public void truncate() throws IOException {
        delegate.truncate();
    }

    @Override
    public void truncate(long size) throws IOException {
        delegate.truncate(size);
    }

    @Override
    public boolean canAllocate() {
        return delegate.canAllocate();
    }

    @Override
    public void allocate(long newFileSize) throws IOException {
        delegate.allocate(newFileSize);
    }

    @Override
    public int swapperId() {
        return delegate.swapperId();
    }

    @Override
    public PageFileSwapperTracer fileSwapperTracer() {
        return delegate.fileSwapperTracer();
    }

    @Override
    public boolean isPageFlushable(long pageRef) {
        return delegate.isPageFlushable(pageRef);
    }

    @Override
    public void closeAndDelete() throws IOException {
        delegate.closeAndDelete();
    }

    @Override
    public long read(long startFilePageId, long[] bufferAddresses, int[] bufferLengths, int length) throws IOException {
        return delegate.read(startFilePageId, bufferAddresses, bufferLengths, length);
    }

    @Override
    public long write(long startFilePageId, long[] bufferAddresses, int[] bufferLengths, int length)
            throws IOException {
        return delegate.write(startFilePageId, bufferAddresses, bufferLengths, length);
    }

    @Override
    public void asyncWrite(
            AsyncBlockAccessor accessor,
            long startFilePageId,
            long[] bufferAddresses,
            int[] bufferLengths,
            int length,
            long[] pageRefs,
            long[] flushStamps,
            int pagesToFlush)
            throws IOException {
        delegate.asyncWrite(
                accessor, startFilePageId, bufferAddresses, bufferLengths, length, pageRefs, flushStamps, pagesToFlush);
    }

    @Override
    public void asyncRead(
            AsyncBlockAccessor accessor,
            long startFilePageId,
            long[] bufferAddresses,
            int[] bufferLengths,
            long[] pageRefs,
            int length,
            AsyncReadCallback callback)
            throws IOException {
        delegate.asyncRead(accessor, startFilePageId, bufferAddresses, bufferLengths, pageRefs, length, callback);
    }
}
