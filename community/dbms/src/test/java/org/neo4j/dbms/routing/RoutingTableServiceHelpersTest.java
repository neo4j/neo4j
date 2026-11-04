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
package org.neo4j.dbms.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.dbms.routing.RoutingTableServiceHelpers.withConnectionDefaults;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.values.virtual.MapValue;
import org.neo4j.values.virtual.MapValueBuilder;

class RoutingTableServiceHelpersTest {
    @Test
    void shouldFillInMissingKeysFromTheConnectionContext() {
        var merged = withConnectionDefaults(MapValue.EMPTY, Map.of("address", "db:7687", "policy", "tagged"));

        assertThat(merged.get("address")).isEqualTo(stringValue("db:7687"));
        assertThat(merged.get("policy")).isEqualTo(stringValue("tagged"));
    }

    @Test
    void shouldPreferTheRoutingContextOverTheConnectionContext() {
        var routingContext = new MapValueBuilder();
        routingContext.add("address", stringValue("explicit:7687"));
        routingContext.add("region", stringValue("eu"));

        var merged = withConnectionDefaults(routingContext.build(), Map.of("address", "db:7687", "policy", "tagged"));

        assertThat(merged.get("address")).isEqualTo(stringValue("explicit:7687"));
        assertThat(merged.get("region")).isEqualTo(stringValue("eu"));
        assertThat(merged.get("policy")).isEqualTo(stringValue("tagged"));
    }

    @Test
    void shouldKeepAnExplicitNullFromTheRoutingContext() {
        var routingContext = new MapValueBuilder();
        routingContext.add("policy", NO_VALUE);

        var merged = withConnectionDefaults(routingContext.build(), Map.of("policy", "tagged"));

        assertThat(merged.get("policy")).isEqualTo(NO_VALUE);
    }

    @Test
    void shouldReturnTheRoutingContextWhenThereIsNoConnectionContext() {
        var routingContext = new MapValueBuilder();
        routingContext.add("policy", stringValue("tagged"));
        var context = routingContext.build();

        assertThat(withConnectionDefaults(context, Map.of())).isSameAs(context);
        assertThat(withConnectionDefaults(context, null)).isSameAs(context);
    }
}
