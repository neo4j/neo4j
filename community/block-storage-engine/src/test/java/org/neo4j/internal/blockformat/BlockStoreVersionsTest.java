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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.storageengine.api.StoreVersionIdentifier;

class BlockStoreVersionsTest {
    private static final BlockLayoutVersion LAYOUT_1 = new BlockLayoutVersion.UnknownVersion(1);
    private static final BlockLayoutVersion LAYOUT_2 = new BlockLayoutVersion.UnknownVersion(2);

    private static final BlockStoreVersion VERSION_1_1 = new BlockStoreVersion(LAYOUT_1, (byte) 1, false, "");
    private static final BlockStoreVersion VERSION_1_4 = new BlockStoreVersion(LAYOUT_1, (byte) 4, false, "");
    private static final BlockStoreVersion VERSION_2_1 = new BlockStoreVersion(LAYOUT_2, (byte) 1, false, "");
    private static final BlockStoreVersion VERSION_2_2 = new BlockStoreVersion(LAYOUT_2, (byte) 2, false, "");

    @Test
    void findLatestVersion() {
        assertThat(new BlockStoreVersions(VERSION_1_1, VERSION_1_4).findLatestVersion(BlockStorageEngineFactory.NAME))
                .isEqualTo(svi(VERSION_1_4));
        assertThat(new BlockStoreVersions(VERSION_1_1, VERSION_1_4, VERSION_2_1, VERSION_2_2)
                        .findLatestVersion(BlockStorageEngineFactory.NAME))
                .isEqualTo(svi(VERSION_2_2));
    }

    @Test
    void findLatestMinor() {
        assertThat(new BlockStoreVersions(VERSION_1_1, VERSION_1_4, VERSION_2_2).findLatestMinor(VERSION_1_1))
                .isEqualTo(svi(VERSION_1_4));
        assertThat(new BlockStoreVersions(VERSION_1_1, VERSION_1_4, VERSION_2_1).findLatestMinor(VERSION_2_1))
                .isEqualTo(svi(VERSION_2_1));
    }

    private static StoreVersionIdentifier svi(BlockStoreVersion version) {
        return new StoreVersionIdentifier(
                BlockStorageEngineFactory.NAME, version.formatName(), version.majorVersion(), version.minorVersion());
    }
}
