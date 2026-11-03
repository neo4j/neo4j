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
package org.neo4j.io.os;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import org.neo4j.util.VisibleForTesting;

/**
 * Linux bounds the number of memory mappings a process may hold through {@code vm.max_map_count};
 * exceeding it makes mmap calls fail. Other platforms have no such limit, in which case every
 * method here returns {@link #VALUE_UNAVAILABLE}.
 */
public final class VmMapCountUtil {
    public static final long VALUE_UNAVAILABLE = -1;

    private static final boolean LINUX =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("linux");

    private static final Path MAX_MAP_COUNT_FILE = Path.of("/proc/sys/vm/max_map_count");
    private static final Path MAPS_FILE = Path.of("/proc/self/maps");

    private VmMapCountUtil() {}

    /**
     * @return the kernel's {@code vm.max_map_count}, or {@link #VALUE_UNAVAILABLE} if it cannot be read.
     */
    public static long getMaxMapCount() {
        return LINUX ? readMaxMapCount(MAX_MAP_COUNT_FILE) : VALUE_UNAVAILABLE;
    }

    /**
     * @return the process's current number of memory mappings, or {@link #VALUE_UNAVAILABLE} if it cannot be read.
     */
    public static long getCurrentMapCount() {
        return LINUX ? countMappings(MAPS_FILE) : VALUE_UNAVAILABLE;
    }

    // A real linux kernel limit is five-plus digits and far above what a JVM even needs to start; a
    // smaller reading is a botched read of the file, not a limit to honour.
    @VisibleForTesting
    static final long MIN_PLAUSIBLE_MAX_MAP_COUNT = 1024;

    @VisibleForTesting
    static long readMaxMapCount(Path file) {
        // procfs reports a size of 0 for its pseudo-files, which degrades Files.readString to a
        // single-byte read; and sysctl files return EOF for any read at a non-zero offset. The value
        // must therefore be read sequentially from offset zero -- if not, 65530 would read as 6.
        try (InputStream in = Files.newInputStream(file)) {
            byte[] buffer = new byte[64];
            int total = 0;
            int read;
            while (total < buffer.length && (read = in.read(buffer, total, buffer.length - total)) != -1) {
                total += read;
            }
            long max = Long.parseLong(new String(buffer, 0, total, StandardCharsets.US_ASCII).trim());
            return max >= MIN_PLAUSIBLE_MAX_MAP_COUNT ? max : VALUE_UNAVAILABLE;
        } catch (Throwable t) {
            return VALUE_UNAVAILABLE;
        }
    }

    @VisibleForTesting
    static long countMappings(Path mapsFile) {
        try (InputStream in = Files.newInputStream(mapsFile)) {
            long count = 0;
            byte[] buffer = new byte[64 * 1024];
            int read;
            int last = -1;
            while ((read = in.read(buffer)) != -1) {
                for (int i = 0; i < read; i++) {
                    if (buffer[i] == '\n') {
                        count++;
                    }
                }
                last = buffer[read - 1];
            }
            if (last != -1 && last != '\n') {
                // final line without a trailing newline, /proc/self/maps always has one, but be exact
                count++;
            }
            return count;
        } catch (Throwable t) {
            return VALUE_UNAVAILABLE;
        }
    }
}
