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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.nativeimpl.NativeCallResult.SUCCESS;

import org.junit.jupiter.api.Test;

class AbsentNativeAccessTest {
    private final AbsentNativeAccess absentNativeAccess = new AbsentNativeAccess();

    @Test
    void absentNativeAccessIsNotAvailable() {
        assertThat(absentNativeAccess.isAvailable()).isFalse();
    }

    @Test
    void absentNativeAccessSkipCacheAlwaysFinishSuccessfully() {
        assertThat(absentNativeAccess.tryEvictFromCache(1).isError()).isFalse();
        assertThat(absentNativeAccess.tryEvictFromCache(2).isError()).isFalse();
        assertThat(absentNativeAccess.tryEvictFromCache(-1).isError()).isFalse();
    }

    @Test
    void absentNativeAccessPreallocationsAlwaysFinishSuccessfully() {
        assertThat(absentNativeAccess.tryPreallocateSpace(0, 0, 1L)).isEqualTo(SUCCESS);
        assertThat(absentNativeAccess.tryPreallocateSpace(1, 0, 2L)).isEqualTo(SUCCESS);
        assertThat(absentNativeAccess.tryPreallocateSpace(3, 0, 4L)).isEqualTo(SUCCESS);
    }

    @Test
    void absentNativeAccessTruncateAlwaysFails() {
        assertThat(absentNativeAccess.truncate(1, 0).isError()).isTrue();
        assertThat(absentNativeAccess.truncate(2, 1024).isError()).isTrue();
    }

    @Test
    void absentNativeAccessPopulateMemoryAlwaysFails() {
        assertThat(absentNativeAccess.tryPopulateMemory(4096, 4096).isError()).isTrue();
        assertThat(absentNativeAccess.tryAdviseWillNeedMemory(4096, 4096).isError())
                .isTrue();
    }
}
