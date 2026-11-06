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
package org.neo4j.internal.blockformat.estimation;

import org.neo4j.io.ByteUnit;

/**
 * Hardware description for potential imports
 * <br>
 * These values are based (and extended to the larger sizes) using Fields sizing spreadsheet for record format
 * deployment sizing.
 */
public enum HardwareTier {
    GB1(1, 1, 1, ByteUnit.GibiByte),
    GB2(1, 1, 2, ByteUnit.GibiByte),
    GB4(2, 1, 4, ByteUnit.GibiByte),
    GB8(4, 1, 8, ByteUnit.GibiByte),
    GB16(8, 2, 16, ByteUnit.GibiByte),
    GB32(16, 3, 32, ByteUnit.GibiByte),
    GB48(24, 5, 48, ByteUnit.GibiByte),
    GB64(32, 6, 64, ByteUnit.GibiByte),
    GB96(48, 10, 96, ByteUnit.GibiByte),
    GB128(64, 12, 128, ByteUnit.GibiByte),
    GB192(96, 20, 192, ByteUnit.GibiByte),
    GB256(128, 24, 256, ByteUnit.GibiByte),
    GB384(192, 36, 384, ByteUnit.GibiByte),
    GB512(256, 48, 512, ByteUnit.GibiByte),
    GB768(384, 82, 768, ByteUnit.GibiByte),
    TB1(512, 96, 1, ByteUnit.TebiByte),
    TB2(768, 128, 2, ByteUnit.TebiByte),
    TB4(1024, 256, 4, ByteUnit.TebiByte),
    TB8(2048, 512, 8, ByteUnit.TebiByte),
    TB16(2048, 512, 16, ByteUnit.TebiByte),
    TB32(2048, 512, 32, ByteUnit.TebiByte),
    TB64(2048, 512, 64, ByteUnit.TebiByte),
    TB128(2048, 512, 128, ByteUnit.TebiByte),
    // 'max' value that bears little resemblance to real life DB that could ever exist/be supported ...... currently ;-)
    TB512(2048, 512, 512, ByteUnit.TebiByte);

    public static final HardwareTier[] ALL_HARDWARE = HardwareTier.values();

    public final int ramInGb;

    public final int cores;

    public final long dbSizeInBytes;

    HardwareTier(int ramInGb, int cores, long dbSize, ByteUnit unit) {
        this.ramInGb = ramInGb;
        this.cores = cores;
        this.dbSizeInBytes = unit.toBytes(dbSize);
    }

    public MachineSpec toMachineSpec() {
        return new MachineSpec(ramInGb, cores, dbSizeInBytes);
    }

    public HardwareTier nextBand() {
        if (this == HardwareTier.TB512) {
            // can't go any higher
            return this;
        }

        return ALL_HARDWARE[ordinal() + 1];
    }

    public static HardwareTier fit(long dbSize) {
        for (var size : ALL_HARDWARE) {
            if (dbSize < size.dbSizeInBytes) {
                return size;
            }
        }

        return TB512;
    }
}
