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
package org.neo4j.kernel.impl.index.schema;

import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;

import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.values.storable.RandomValues;

/**
 * Builds the index tree in key ranges, however few entries the population has.
 */
class RangeIndexPopulationInKeyRangesStressTest extends IndexPopulationStressTest {
    RangeIndexPopulationInKeyRangesStressTest() {
        super(true, RandomValues::nextValue, test -> {
            DatabaseIndexContext context = DatabaseIndexContext.builder(
                            test.pageCache, test.fs, test.contextFactory, test.pageCacheTracer, DEFAULT_DATABASE_NAME)
                    .build();
            return new RangeIndexProvider(
                    context, test.directory(), immediate(), inKeyRanges(), NullLogProvider.getInstance());
        });
    }

    static Config inKeyRanges() {
        return Config.newBuilder()
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load, true)
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load_ranges, 8)
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load_min_range_size, 1L)
                .build();
    }

    @Override
    IndexType indexType() {
        return IndexType.RANGE;
    }
}
