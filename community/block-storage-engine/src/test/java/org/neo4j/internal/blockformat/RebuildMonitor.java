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

import java.util.BitSet;

class RebuildMonitor implements BareBoneSingleFileStore.Monitor {
    boolean rebuildRequired;
    final BitSet foundFreeIds = new BitSet();

    @Override
    public void idRebuildRequired() {
        this.rebuildRequired = true;
    }

    @Override
    public void foundFreeIdDuringRebuild(long id) {
        foundFreeIds.set((int) id);
    }

    static int bitsInCommon(BitSet one, BitSet other) {
        BitSet both = new BitSet();
        both.or(one);
        both.and(other);
        return both.cardinality();
    }
}
