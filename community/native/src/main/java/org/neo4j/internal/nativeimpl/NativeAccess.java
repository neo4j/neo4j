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
package org.neo4j.internal.nativeimpl;

public interface NativeAccess {
    /**
     * Operation completed successfully
     */
    int SUCCESS = 0;

    /**
     * Generic operation error
     */
    int ERROR = -1;

    /**
     * Check if native access is available
     * @return true if available, false otherwise
     */
    boolean isAvailable();

    /**
     * Try to evict cached pages of file referenced by provided file descriptor.
     * Useful for files that we do not need to access ever again. For example: log files, WAL files, etc.
     * @param fd file descriptor
     * @return returns zero on success, or an error number on failure
     */
    NativeCallResult tryEvictFromCache(int fd);

    /**
     * Try to advice that file referenced by provided file descriptor will be accessed in a sequential fashion.
     * Useful for files that we will read from start to the end sequentially. For example: WAL files.
     * @param fd file descriptor
     * @return returns zero on success, or an error number on failure
     */
    NativeCallResult tryAdviseSequentialAccess(int fd);

    /**
     * Try to advice that file referenced by provided file descriptor will be accessed again in the near future and we will need those pages again.
     * Useful for files that we will read from start to the end sequentially. For example: WAL files.
     * @param fd file descriptor
     * @return returns zero on success, or an error number on failure
     */
    NativeCallResult tryAdviseToKeepInCache(int fd);

    /**
     * Try to advise that the given range of the file referenced by provided file descriptor will be accessed in the
     * near future, so that the kernel can start reading it into the page cache without making the caller wait.
     * @param fd file descriptor
     * @param offset where the range starts
     * @param bytes number of bytes in the range, starting at {@code offset}
     * @return returns zero on success, or an error number on failure
     */
    default NativeCallResult tryAdviseWillNeed(int fd, long offset, long bytes) {
        return new NativeCallResult(ERROR, "Advising file ranges is not supported.");
    }

    /**
     * Try to preallocate disk space for the given range of the file referenced by provided file descriptor, so that a
     * file which grows a piece at a time need not have its whole length preallocated again each time.
     * Unless overridden, preallocates from the start of the file to the end of the range.
     * @param fd file descriptor
     * @param offset where the range starts
     * @param bytes number of bytes to preallocate from {@code offset}
     * @return returns zero on success, or an error number on failure
     */
    NativeCallResult tryPreallocateSpace(int fd, long offset, long bytes);

    /**
     * Truncate the file referenced by provided file descriptor to the provided length, with the semantics of
     * {@code ftruncate(2)}: a shorter length discards the data past it, a longer length extends the file with zeroes,
     * and the file offset is left unchanged.
     * @param fd file descriptor, open for writing
     * @param length new length of the file in bytes
     * @return returns zero on success, or an error number on failure
     */
    NativeCallResult truncate(int fd, long length);

    /**
     * Try to populate, or prefault, the given range of memory, so that later accesses to it do not take
     * first-touch page faults. The contents of the memory are left untouched.
     * The start must be aligned to the system memory page size. The length is rounded up to a multiple of the page size.
     * @param address start of the memory range, aligned to the system memory page size
     * @param bytes   length of the memory range in bytes
     * @return returns zero on success, or an error number on failure
     */
    default NativeCallResult tryPopulateMemory(long address, long bytes) {
        return new NativeCallResult(ERROR, "Populating memory is not supported.");
    }

    /**
     * Try to advise that the given range of a memory mapped file will be accessed in the near future, so that the
     * kernel can start reading it into the page cache and return without waiting. Unlike
     * {@link #tryPopulateMemory(long, long)} this does not prefault anything, so it is a way to buy queue depth for a
     * batch of independent reads rather than a way to avoid first-touch faults.
     * The start must be aligned to the system memory page size.
     * The length must be a multiple of the page size.
     * @param address start of the memory range, aligned to the system memory page size
     * @param bytes   length of the memory range in bytes
     * @return returns zero on success, or an error number on failure
     */
    default NativeCallResult tryAdviseWillNeedMemory(long address, long bytes) {
        return new NativeCallResult(ERROR, "Advising memory is not supported.");
    }

    /**
     * High level error translator to be able to map high level exceptions checks with low level error codes on particular system
     */
    ErrorTranslator errorTranslator();

    /**
     * Details about native access provider
     *
     * @return details about native access
     */
    String describe();
}
