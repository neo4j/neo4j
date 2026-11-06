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

import org.neo4j.batchimport.api.input.Collector;

/**
 * Supplies the property-column and id-column {@link Collector}s a {@link CsvNodePropertyColumnReader} reports to.
 */
public interface CollectorFactory {
    Collector propertyCollector();

    Collector idColumnCollector();

    static CollectorFactory of(Collector real, CollectorScope scope) {
        return switch (scope) {
            case ANY ->
                new CollectorFactory() {
                    @Override
                    public Collector propertyCollector() {
                        return real;
                    }

                    @Override
                    public Collector idColumnCollector() {
                        return real;
                    }
                };
            case PROPERTIES_ONLY ->
                new CollectorFactory() {
                    @Override
                    public Collector propertyCollector() {
                        return real;
                    }

                    @Override
                    public Collector idColumnCollector() {
                        return Collector.EMPTY;
                    }
                };
        };
    }
}
