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

import static org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatNodeFileHeader;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatRelationshipFileHeader;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactory;

/**
 * {@link CsvInput} that skips data sampling and reports fixed estimates, so malformed data does not fail
 * estimation before the component under test sees it, and tiny inputs need no padding.
 */
final class SamplingDisabledCsvInputs {
    private SamplingDisabledCsvInputs() {}

    static CsvInput create(
            Iterable<DataFactory> nodeData, Iterable<DataFactory> relationshipData, IdType idType, int knownNodeCount) {
        return new CsvInput(
                nodeData,
                defaultFormatNodeFileHeader(),
                relationshipData,
                defaultFormatRelationshipFileHeader(),
                idType,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE) {
            @Override
            protected boolean shouldSampleData() {
                return false;
            }

            @Override
            public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads)
                    throws IOException {
                super.validateAndEstimate(valueSizeCalculator, numberOfThreads);
                return Estimates.knownEstimates(knownNodeCount, 0, knownNodeCount, 0, 64, 0, 0);
            }
        };
    }
}
