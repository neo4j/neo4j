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

import java.io.Serializable;
import org.neo4j.io.ByteUnit;

/**
 * A machine's hardware specification
 */
public record MachineSpec(int ramInGb, int cores, long diskSizeInBytes) implements Serializable {
    /**
     * @return the RAM (in gibibytes) in human-readable form
     */
    public String ram() {
        return ramInGb + ByteUnit.GibiByte.abbreviation();
    }

    /**
     * @return the disk size in human-readable form
     */
    public String diskSize() {
        return ByteUnit.bytesToString(diskSizeInBytes);
    }

    /**
     * @param newDiskSizeInBytes the new disk size to use
     * @return a new machine specification with the provided disk size
     */
    public MachineSpec withUpdatedStorage(long newDiskSizeInBytes) {
        return new MachineSpec(ramInGb, cores, newDiskSizeInBytes);
    }
}
