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

import static org.apache.commons.lang3.exception.ExceptionUtils.getStackTrace;
import static org.neo4j.internal.nativeimpl.LinuxErrorTranslator.EINVAL;
import static org.neo4j.internal.nativeimpl.LinuxErrorTranslator.ERANGE;

import com.sun.jna.LastErrorException;
import com.sun.jna.Native;
import com.sun.jna.Platform;
import com.sun.jna.Pointer;

public class LinuxNativeAccess implements NativeAccess {

    /**
     * Constant defined in fadvise.h and suggest that the specified data will be accessed sequentially (with lower offsets read before higher ones).
     * For more info check man page for posix_fadvise.
     */
    private static final int POSIX_FADV_SEQUENTIAL = 2;

    /**
     * Constant defined in fadvise.h and suggest that the specified data will be will be accessed in the near future.
     * For more info check man page for posix_fadvise.
     */
    private static final int POSIX_FADV_WILLNEED = 3;

    /**
     * Constant defined in fadvise.h and suggest that the specified data will not be accessed in the near future.
     * For more info check man page for posix_fadvise.
     */
    private static final int POSIX_FADV_DONTNEED = 4;

    /**
     * Constant defined in mman-common.h and asks to populate, or prefault, page tables writable for the specified
     * range, as if the whole range was written to. Supported since Linux 5.14, older kernels fail with EINVAL.
     * For more info check man page for madvise.
     */
    private static final int MADV_POPULATE_WRITE = 23;

    /**
     * Constant defined in mman-common.h and asks the kernel to start reading the specified range into the page cache
     * without waiting for it. Same value as POSIX_MADV_WILLNEED, which glibc implements with this call.
     * For more info check man page for madvise.
     */
    private static final int MADV_WILLNEED = 3;

    private static final boolean NATIVE_ACCESS_AVAILABLE;
    private static final Throwable INITIALIZATION_FAILURE;

    static {
        Throwable initFailure = null;
        boolean available = false;
        try {
            if (Platform.isLinux()) {
                Native.register(Platform.C_LIBRARY_NAME);
                available = true;
            }
        } catch (Throwable t) {
            initFailure = t;
        }
        NATIVE_ACCESS_AVAILABLE = available;
        INITIALIZATION_FAILURE = initFailure;
    }

    /**
     * Declare an access pattern for file data. Announce an intention to access file data in a specific pattern in the future,
     * thus allowing the kernel to perform appropriate optimizations.
     * The advice applies to a region starting at offset and extending for len bytes (or until the end of the file if len is 0)
     * within the file referred to by fd. The advice is not binding; it merely constitutes an expectation on behalf of the application.
     * @param fd file descriptor
     * @param offset offset in the file
     * @param len advise len in bytes
     * @param flag advise options
     * @return 0 on success. On error, an error number is returned
     */
    private static native int posix_fadvise(int fd, long offset, long len, int flag) throws LastErrorException;

    /**
     *  Ensures that disk space is allocated for the file referred to by the file descriptor fd for the bytes in the range starting at offset
     *  and continuing for len bytes.
     *  After a successful call to posix_fallocate, subsequent writes to bytes in the specified range are guaranteed not to fail because of lack of disk space.
     *  If the size of the file is less than offset+len, then the file is increased to this size; otherwise the file size is left unchanged.
     * @param fd file descriptor
     * @param offset offset in the file
     * @param len len in bytes
     * @return returns zero on success, or an error number on failure
     */
    private static native int posix_fallocate(int fd, long offset, long len) throws LastErrorException;

    /**
     * Truncates the regular file referenced by the file descriptor fd to a size specified by length bytes.
     * If the file previously was larger than this size, the extra data is lost. If the file previously was shorter,
     * it is extended, and the extended part reads as null bytes. The file offset is not changed.
     * @param fd file descriptor, must be open for writing
     * @param length new size of the file in bytes
     * @return 0 on success. On error, -1 is returned and errno is set
     */
    private static native int ftruncate(int fd, long length) throws LastErrorException;

    /**
     * Give advice about use of memory in the given range. The advice is not binding for some options, but
     * MADV_POPULATE_WRITE performs the requested population before returning.
     * For more info check man page for madvise.
     * @param addr start of the memory range, must be page-aligned
     * @param length length of the memory range in bytes
     * @param advice advice option
     * @return 0 on success. On error, -1 is returned and errno is set
     */
    private static native int madvise(long addr, long length, int advice) throws LastErrorException;

    /**
     * Return pointer to a string describing error number, possibly using the LC_MESSAGES part of the current locale to select the appropriate language.
     * @param errnum error number to describe
     * @param buffPtr pointer to error message buffer
     * @param buffLength length of error message buffer
     */
    public static native long strerror_r(int errnum, long buffPtr, int buffLength);

    @Override
    public boolean isAvailable() {
        return NATIVE_ACCESS_AVAILABLE;
    }

    @Override
    public NativeCallResult tryEvictFromCache(int fd) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor.");
        }
        return wrapResult(() -> posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED));
    }

    @Override
    public NativeCallResult tryAdviseSequentialAccess(int fd) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor.");
        }
        return wrapResult(() -> posix_fadvise(fd, 0, 0, POSIX_FADV_SEQUENTIAL));
    }

    @Override
    public NativeCallResult tryAdviseToKeepInCache(int fd) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor.");
        }
        return wrapResult(() -> posix_fadvise(fd, 0, 0, POSIX_FADV_WILLNEED));
    }

    @Override
    public NativeCallResult tryAdviseWillNeed(int fd, long offset, long bytes) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor.");
        }
        if (offset < 0 || bytes <= 0) {
            return new NativeCallResult(
                    ERROR,
                    "Incorrect offset or number of bytes. Requested offset: " + offset + ", number of bytes: " + bytes);
        }
        return wrapResult(() -> posix_fadvise(fd, offset, bytes, POSIX_FADV_WILLNEED));
    }

    @Override
    public NativeCallResult tryPreallocateSpace(int fd, long offset, long bytes) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor.");
        }
        if (bytes <= 0) {
            return new NativeCallResult(
                    ERROR, "Number of bytes to preallocate should be positive. Requested: " + bytes);
        }
        if (offset < 0) {
            return new NativeCallResult(
                    ERROR, "Offset to preallocate from should not be negative. Requested: " + offset);
        }
        return wrapResult(() -> posix_fallocate(fd, offset, bytes));
    }

    @Override
    public NativeCallResult truncate(int fd, long length) {
        if (fd <= 0) {
            return new NativeCallResult(ERROR, "Incorrect file descriptor: " + fd);
        }
        if (length < 0) {
            return new NativeCallResult(ERROR, "Length to truncate to should not be negative. Requested: " + length);
        }
        return wrapResult(() -> ftruncate(fd, length));
    }

    @Override
    public NativeCallResult tryPopulateMemory(long address, long bytes) {
        if (address == 0 || bytes <= 0) {
            return new NativeCallResult(
                    ERROR,
                    "Incorrect address or number of bytes. Requested address: " + address + ", number of bytes: "
                            + bytes);
        }
        return wrapResult(() -> madvise(address, bytes, MADV_POPULATE_WRITE));
    }

    @Override
    public NativeCallResult tryAdviseWillNeedMemory(long address, long bytes) {
        if (address == 0 || bytes <= 0) {
            return new NativeCallResult(
                    ERROR,
                    "Incorrect address or number of bytes. Requested address: " + address + ", number of bytes: "
                            + bytes);
        }
        return wrapResult(() -> madvise(address, bytes, MADV_WILLNEED));
    }

    @Override
    public ErrorTranslator errorTranslator() {
        return LinuxErrorTranslator.INSTANCE;
    }

    @Override
    public String describe() {
        if (NATIVE_ACCESS_AVAILABLE) {
            return "Linux native access is available.";
        }
        StringBuilder descriptionBuilder = new StringBuilder("Linux native access is not available.");
        if (INITIALIZATION_FAILURE != null) {
            String exception = getStackTrace(INITIALIZATION_FAILURE);
            descriptionBuilder.append(" Details: ").append(exception);
        }
        return descriptionBuilder.toString();
    }

    private static NativeCallResult wrapResult(NativeCall call) {
        try {
            int result = call.call();
            if (result == SUCCESS) {
                return NativeCallResult.SUCCESS;
            } else {
                return new NativeCallResult(result, tryExtractError(result));
            }
        } catch (LastErrorException e) {
            return new NativeCallResult(e.getErrorCode(), e.getMessage());
        }
    }

    public static String tryExtractError(int errorCode) {
        // The GNU C Library uses a buffer of 1024 characters for strerror().
        // This buffer size therefore should be sufficient to avoid an ERANGE error when calling strerror_r() and
        // strerror_l().
        final int bufferLength = 1024;
        final long bufferPointer = Native.malloc(bufferLength);
        if (bufferPointer > 0) {
            try {
                //                The strerror_r() function is similar to strerror(), but is thread safe.
                //                This function is available in two versions: an XSI-compliant version specified in
                // POSIX.1-2001 (available
                //                since glibc 2.3.4, but not POSIX-compliant until glibc 2.13), and a GNU-specific
                // version (available since glibc 2.0).
                //                The XSI-compliant version is provided with the feature test
                //                macros  settings  shown in the SYNOPSIS; otherwise the GNU-specific version is
                // provided.
                //                The XSI-compliant strerror_r() is preferred for portable applications.
                long result = strerror_r(errorCode, bufferPointer, bufferLength);

                //                The GNU-specific strerror_r() returns a pointer to a string containing the error
                // message.
                //                This may be either a pointer to a string that the function stores in buf, or a
                // pointer
                //                to  some  (immutable)  static  string (in which case buf is unused).
                //                If the function stores a string in buf, then at most buflen bytes are stored (the
                // string may be truncated if
                //                buflen is too small and errnum is unknown).
                //                The string always includes a terminating null byte ('\0').

                //                The XSI-compliant strerror_r() function returns 0 on success.
                //                On error, a (positive) error number is returned (since glibc 2.13), or -1 is returned
                // and errno is set to  indicate
                //                the error (glibc versions before 2.13).
                if (result == SUCCESS) {
                    return new Pointer(bufferPointer).getString(0);
                }
                // not error, not EINVAL and not ERANGE
                if (result != ERROR && result != EINVAL && result != ERANGE) {
                    return new Pointer(result).getString(0);
                }
            } catch (Throwable t) {
                // ignore and use generic error message instead.
            } finally {
                Native.free(bufferPointer);
            }
        }
        return "Error occurred calling native function. Please check error code.";
    }

    @FunctionalInterface
    private interface NativeCall {
        int call() throws LastErrorException;
    }
}
