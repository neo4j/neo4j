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

import org.neo4j.batchimport.api.InputIterable;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.batchimport.api.input.ReadableGroups;

public class EmptyInput implements Input {
    public static final Input INSTANCE = new EmptyInput();

    private static final InputChunk EMPTY_INPUT_CHUNK = new InputChunk() {
        @Override
        public boolean next(InputEntityVisitor visitor) {
            return false;
        }

        @Override
        public void close() {}
    };

    private static final InputIterator EMPTY_INPUT_ITERATOR = new InputIterator() {
        @Override
        public InputChunk newChunk() {
            return EMPTY_INPUT_CHUNK;
        }

        @Override
        public boolean next(InputChunk chunk) {
            return false;
        }

        @Override
        public void close() {}
    };

    EmptyInput() {
        // no-op
    }

    @Override
    public InputIterable nodes(Collector badCollector) {
        return () -> EMPTY_INPUT_ITERATOR;
    }

    @Override
    public InputIterable relationships(Collector badCollector) {
        return () -> EMPTY_INPUT_ITERATOR;
    }

    @Override
    public IdType idType() {
        return IdType.ACTUAL;
    }

    @Override
    public ReadableGroups groups() {
        return ReadableGroups.EMPTY;
    }

    @Override
    public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads) {
        return Estimates.knownEstimates(0, 0, 0, 0, 0, 0, 0);
    }

    @Override
    public boolean containsVectorData() {
        return false;
    }
}
