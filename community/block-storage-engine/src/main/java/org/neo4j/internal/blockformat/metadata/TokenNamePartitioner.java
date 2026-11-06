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
package org.neo4j.internal.blockformat.metadata;

import static org.neo4j.internal.blockformat.metadata.TokenLayout.BYTES_PER_PARTITION;

import org.neo4j.string.UTF8;

public class TokenNamePartitioner {

    private static final int NUMBER_OF_WIDEST_CODE_UNITS = TokenLayout.BYTES_PER_PARTITION / 4;

    public static int numberOfPartitions(String tokenName) {
        if (tokenName.length() < NUMBER_OF_WIDEST_CODE_UNITS) {
            return 1;
        }
        return numberOfPartitions(UTF8.encode(tokenName));
    }

    public static int numberOfPartitions(byte[] data) {
        int partitions = Math.max((data.length + BYTES_PER_PARTITION - 1) / BYTES_PER_PARTITION, 1);
        if (partitions > TokenLayout.MAX_PARTITIONS) {
            throw new IllegalArgumentException(
                    "Token partitioning exceeds the maximum supported number of partitions.");
        }
        return partitions;
    }

    public static boolean needsPartitioning(String tokenName) {
        return numberOfPartitions(tokenName) > 1;
    }
}
