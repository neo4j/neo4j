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
package org.neo4j.cypher.cucumber.user.procedure;

import java.util.Map;
import java.util.stream.Stream;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.Procedure;
import org.neo4j.procedure.UserFunction;

public final class GraphEngineApocStubs {

    public static final class Procedures {

        public record MetaSchemaResult(Map<String, Object> value) {}

        public record MetaStatsResult(
                long labelCount,
                long relTypeCount,
                long propertyKeyCount,
                long nodeCount,
                long relCount,
                Map<String, Long> labels,
                Map<String, Long> relTypes,
                Map<String, Long> relTypesCount,
                Map<String, Object> stats) {}

        @Procedure("apoc.meta.schema")
        public Stream<MetaSchemaResult> schema(
                @Name(value = "config", defaultValue = "{}") Map<String, Object> config) {
            throw new UnsupportedOperationException("Expected apoc.meta.schema to be redirected to the graph engine");
        }

        @Procedure("apoc.meta.stats")
        public Stream<MetaStatsResult> stats() {
            throw new UnsupportedOperationException("Expected apoc.meta.stats to be redirected to the graph engine");
        }
    }

    public static final class Functions {

        @UserFunction("apoc.convert.toJson")
        public String toJson(@Name("value") Object value) {
            throw new UnsupportedOperationException(
                    "Expected apoc.convert.toJson to be redirected to the graph engine");
        }
    }
}
