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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.io.os.VmMapCountUtil.VALUE_UNAVAILABLE;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

class VmMapCountUtilTest {
    @TempDir
    private Path dir;

    @Test
    void shouldReadMaxMapCount() throws Exception {
        Path file = Files.writeString(dir.resolve("max_map_count"), "262144\n");
        assertThat(VmMapCountUtil.readMaxMapCount(file)).isEqualTo(262144);
    }

    @Test
    void shouldReadMaxMapCountWithoutTrailingNewline() throws Exception {
        Path file = Files.writeString(dir.resolve("max_map_count"), "65530");
        assertThat(VmMapCountUtil.readMaxMapCount(file)).isEqualTo(65530);
    }

    @Test
    void shouldReturnUnavailableWhenMaxMapCountIsImplausiblySmall() throws Exception {
        // what Files.readString actually sees on procfs: the first digit of 65530
        Path file = Files.writeString(dir.resolve("max_map_count"), "6\n");
        assertThat(VmMapCountUtil.readMaxMapCount(file)).isEqualTo(VALUE_UNAVAILABLE);
    }

    @Test
    void shouldReadSmallestPlausibleMaxMapCount() throws Exception {
        Path file = Files.writeString(dir.resolve("max_map_count"), "1024\n");
        assertThat(VmMapCountUtil.readMaxMapCount(file)).isEqualTo(VmMapCountUtil.MIN_PLAUSIBLE_MAX_MAP_COUNT);
    }

    @Test
    void shouldReturnUnavailableWhenMaxMapCountIsMissing() {
        assertThat(VmMapCountUtil.readMaxMapCount(dir.resolve("nonexistent"))).isEqualTo(VALUE_UNAVAILABLE);
    }

    @Test
    void shouldReturnUnavailableWhenMaxMapCountIsNotANumber() throws Exception {
        Path file = Files.writeString(dir.resolve("max_map_count"), "lots\n");
        assertThat(VmMapCountUtil.readMaxMapCount(file)).isEqualTo(VALUE_UNAVAILABLE);
    }

    @Test
    void shouldCountMappings() throws Exception {
        Path file = Files.writeString(dir.resolve("maps"), "a\nb\nc\n");
        assertThat(VmMapCountUtil.countMappings(file)).isEqualTo(3);
    }

    @Test
    void shouldCountMappingsWithoutTrailingNewline() throws Exception {
        Path file = Files.writeString(dir.resolve("maps"), "a\nb\nc");
        assertThat(VmMapCountUtil.countMappings(file)).isEqualTo(3);
    }

    @Test
    void shouldCountZeroMappingsInEmptyFile() throws Exception {
        Path file = Files.writeString(dir.resolve("maps"), "");
        assertThat(VmMapCountUtil.countMappings(file)).isEqualTo(0);
    }

    @Test
    void shouldReturnUnavailableWhenMapsIsMissing() {
        assertThat(VmMapCountUtil.countMappings(dir.resolve("nonexistent"))).isEqualTo(VALUE_UNAVAILABLE);
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void shouldReadRealFilesOnLinux() throws Exception {
        // Read the same file through a BufferedReader, whose non-zero first read gets the whole value,
        // and hold the util to exactly that: Files.readString on procfs sees only the first digit.
        String reference = Files.newBufferedReader(Path.of("/proc/sys/vm/max_map_count"))
                .readLine()
                .trim();
        assertThat(VmMapCountUtil.getMaxMapCount())
                .isEqualTo(Long.parseLong(reference))
                .isGreaterThanOrEqualTo(VmMapCountUtil.MIN_PLAUSIBLE_MAX_MAP_COUNT);
        assertThat(VmMapCountUtil.getCurrentMapCount()).isNotEqualTo(VALUE_UNAVAILABLE);
    }
}
