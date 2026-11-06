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

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.stream.Stream;
import org.neo4j.batchimport.api.InputIterable;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.graphdb.Vector;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.batchimport.input.InputEntity.Property;
import org.neo4j.internal.helpers.collection.Iterators;

public class ArrayInput implements Input {
    private final Groups groups;
    private final IdType idType;
    private final int batchSize;
    private final InputEntity[] nodes;
    private final InputEntity[] relationships;
    private final SchemaCommandSource schemaCommandSource;

    ArrayInput(IdType idType, int batchSize, Groups groups, InputEntity[] nodes, InputEntity[] relationships) {
        this(idType, batchSize, groups, nodes, relationships, SchemaCommandSource.ResolvedSchemaCommands.of());
    }

    ArrayInput(
            IdType idType,
            int batchSize,
            Groups groups,
            InputEntity[] nodes,
            InputEntity[] relationships,
            SchemaCommandSource schemaCommandSource) {
        this.idType = idType;
        this.batchSize = batchSize;
        this.groups = groups;
        this.nodes = nodes;
        this.relationships = relationships;
        this.schemaCommandSource = schemaCommandSource;
    }

    @Override
    public InputIterable nodes(Collector badCollector) {
        return new ArrayInputIterable(batchSize, nodes);
    }

    @Override
    public InputIterable relationships(Collector badCollector) {
        return new ArrayInputIterable(batchSize, relationships);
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
    public SchemaCommandSource schemaCommandSource() {
        return schemaCommandSource;
    }

    @Override
    public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads)
            throws IOException {
        // Precise estimates doesn't matter I think
        return Estimates.knownEstimates(
                nodes.length,
                relationships.length,
                nodes.length,
                relationships.length,
                nodes.length,
                relationships.length,
                nodes.length,
                containsUpdates(nodes),
                containsUpdates(relationships));
    }

    @Override
    public boolean containsVectorData() {
        return Stream.concat(Arrays.stream(nodes), Arrays.stream(relationships))
                .flatMap(e -> e.properties.stream())
                .map(Property::value)
                .anyMatch(Vector.class::isInstance);
    }

    private boolean containsUpdates(InputEntity[] data) {
        return Arrays.stream(data).anyMatch(e -> e.applicationMode() != ApplicationMode.CREATE);
    }

    private static class ArrayInputIterable implements InputIterable, InputIterator {
        private final int batchSize;
        private final InputEntity[] entities;
        private int cursor;

        ArrayInputIterable(int batchSize, InputEntity... entities) {
            this.batchSize = batchSize;
            this.entities = entities;
        }

        @Override
        public InputIterator iterator() {
            return this;
        }

        @Override
        public InputChunk newChunk() {
            return new ArrayInputChunk();
        }

        @Override
        public synchronized boolean next(InputChunk chunk) {
            if (cursor >= entities.length) {
                return false;
            }
            int to = Math.min(entities.length, cursor + batchSize);
            ((ArrayInputChunk) chunk).feed(Arrays.copyOfRange(entities, cursor, to));
            cursor = to;
            return true;
        }

        @Override
        public void close() {}
    }

    private static class ArrayInputChunk implements InputChunk {
        private Iterator<InputEntity> entities;

        void feed(InputEntity... entities) {
            this.entities = Iterators.iterator(entities);
        }

        @Override
        public boolean next(InputEntityVisitor visitor) throws IOException {
            if (!entities.hasNext()) {
                return false;
            }
            var entity = entities.next();
            entity.replayOnto(visitor);
            return true;
        }

        @Override
        public void close() {}
    }
}
