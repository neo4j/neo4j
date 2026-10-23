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
package org.neo4j.importing.sleipnir.csv;

import java.nio.ByteBuffer;

public interface OffsetCsvStream extends CsvStream {
    /**
     * Index all separators in CSV data. Separators includes field and row delimiters.
     * <p>
     * Scans the buffer from index 0 to its limit, whatever its position, and leaves the position at the limit.
     *
     * @param buffer      a UTF-8 encoded string containing the CSV data to parse.
     * @param baseOffset  the amount to adjust the offsets with, e.g. if the {@code buffer} does not
     *                    contain part of the total data.
     * @param destination array to insert all indexes into.
     * @return the number of indexes inserted into the {@code destionation} array.
     */
    int indexSeparators(ByteBuffer buffer, int baseOffset, int[] destination);

    /**
     * How large a {@code destination} array {@link #indexSeparators} may need for an input of the given
     * length: one entry per byte in the worst case.
     *
     * @param inputLength longest input, in bytes, that will be handed to {@link #indexSeparators}.
     * @return required destination length.
     */
    default int destinationCapacityFor(int inputLength) {
        // Worst case for offset output: a separator in every byte, plus the slack extractIndexes writes
        // past the last one it needs.
        return inputLength + 16;
    }
}
