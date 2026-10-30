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
package org.neo4j.batchimport.api.input;

import java.io.IOException;
import java.util.Map;
import org.neo4j.batchimport.api.BatchImporter;
import org.neo4j.batchimport.api.InputIterable;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.token.TokenHolders;

/**
 * Unifies all data input given to a {@link BatchImporter} to allow for more coherent implementations.
 */
public interface Input extends AutoCloseable {
    String CONFIG_IDENTIFIER = "identifier";

    /**
     * Provides all node data for an import.
     *
     * @param badCollector for collecting bad entries.
     * @return an {@link InputIterator} which will provide all node data for the whole import.
     */
    InputIterable nodes(Collector badCollector);

    /**
     * Provides all relationship data for an import.
     *
     * @param badCollector for collecting bad entries.
     * @return an {@link InputIterator} which will provide all relationship data for the whole import.
     */
    InputIterable relationships(Collector badCollector);

    /**
     * @return {@link IdType} that is suitable for instantiating an IdMapper that will work
     * for all {@link IdType}s present in this {@link Input}.
     * Will get populated by node import and later queried by relationship import
     * to resolve potentially temporary input node ids to actual node ids in the database.
     */
    IdType idType();

    /**
     * @return accessor for id groups that this input has.
     */
    ReadableGroups groups();

    /**
     * Validates the {@link Input} and estimates the expected size of the graph using a small, initial section of the
     * data and extrapolating using the full size of the data.
     * <br>
     * Examples of types of validation could include:
     * <ul>
     *     <li>checking the configuration provided is valid and consistent</li>
     *     <li>that no duplicated resource are present in the node/relationship inputs</li>
     *     <li>that any header information is valid and consistent</li>
     * </ul>
     * @param valueSizeCalculator for calculating property sizes on disk.
     * @param numberOfThreads number of threads to use for estimation, sampling and validation work.
     * @return {@link Estimates} for this input w/o reading through it entirely.
     * @throws IOException on I/O error.
     */
    Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads) throws IOException;

    /**
     * @return a {@link Map} where key is group name and value which {@link SchemaDescriptor index} it refers to.
     * @param tokenHolders available tokens.
     */
    default Map<String, SchemaDescriptor> referencedNodeSchema(TokenHolders tokenHolders) {
        throw new UnsupportedOperationException();
    }

    /**
     * @return the schema commands to be applied after the data has been imported.
     */
    default SchemaCommandSource schemaCommandSource() {
        return ResolvedSchemaCommands.of();
    }

    /**
     * @return if the {@link Input} is known to contain any vector data
     */
    boolean containsVectorData();

    @Override
    default void close() throws IOException {}

    static Input input(
            InputIterable nodes,
            InputIterable relationships,
            IdType idType,
            Estimates estimates,
            ReadableGroups groups,
            boolean containsVectorData) {
        return new Input() {
            @Override
            public InputIterable relationships(Collector badCollector) {
                return relationships;
            }

            @Override
            public InputIterable nodes(Collector badCollector) {
                return nodes;
            }

            @Override
            public IdType idType() {
                return idType;
            }

            @Override
            public ReadableGroups groups() {
                return groups;
            }

            @Override
            public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads) {
                return estimates;
            }

            @Override
            public boolean containsVectorData() {
                return containsVectorData;
            }
        };
    }

    class Delegate implements Input {
        protected final Input delegate;

        public Delegate(Input delegate) {
            this.delegate = delegate;
        }

        @Override
        public InputIterable relationships(Collector badCollector) {
            return delegate.relationships(badCollector);
        }

        @Override
        public InputIterable nodes(Collector badCollector) {
            return delegate.nodes(badCollector);
        }

        @Override
        public IdType idType() {
            return delegate.idType();
        }

        @Override
        public ReadableGroups groups() {
            return delegate.groups();
        }

        @Override
        public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads)
                throws IOException {
            return delegate.validateAndEstimate(valueSizeCalculator, numberOfThreads);
        }

        @Override
        public Map<String, SchemaDescriptor> referencedNodeSchema(TokenHolders tokenHolders) {
            return delegate.referencedNodeSchema(tokenHolders);
        }

        @Override
        public SchemaCommandSource schemaCommandSource() {
            return delegate.schemaCommandSource();
        }

        @Override
        public boolean containsVectorData() {
            return delegate.containsVectorData();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    static Input estimatesCachingInput(Input actual) {
        return new Input.Delegate(actual) {
            private Estimates estimates;

            @Override
            public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads)
                    throws IOException {
                if (estimates == null) {
                    estimates = super.validateAndEstimate(valueSizeCalculator, numberOfThreads);
                }
                return estimates;
            }
        };
    }
}
