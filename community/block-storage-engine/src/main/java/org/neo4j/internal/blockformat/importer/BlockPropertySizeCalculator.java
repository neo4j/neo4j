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
package org.neo4j.internal.blockformat.importer;

import java.util.List;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.values.storable.Value;

public class BlockPropertySizeCalculator implements PropertySizeCalculator {
    private final PropertyValueFormat.BestCaseSizeEstimator bestCase =
            new PropertyValueFormat.BestCaseSizeEstimator(false, false);
    private final PropertyValueFormat.WorstCaseSizeEstimator worstCase =
            new PropertyValueFormat.WorstCaseSizeEstimator(false);

    @Override
    public long calculateSize(Value[] values, CursorContext cursorContext, MemoryTracker memoryTracker) {
        return calculateSize(List.of(values));
    }

    public long calculateSize(Iterable<Value> values) {
        long result = 2;
        for (var value : values) {
            value.writeTo(bestCase);
            value.writeTo(worstCase);
            // These additional bytes represent average space usage for any additional header plus key in between
            // values, because this calculated size will need to match up with the actual size of the
            // property data (keys+values) written into BatchCollector temporary data structures.
            result += 3;
        }
        long best = bestCase.size();
        long worst = worstCase.size();
        bestCase.reset();
        worstCase.reset();
        result += (long) Math.ceil((best + worst) / 2D);
        return result;
    }
}
