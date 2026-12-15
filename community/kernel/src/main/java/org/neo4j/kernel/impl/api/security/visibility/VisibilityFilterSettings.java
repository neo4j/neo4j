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
package org.neo4j.kernel.impl.api.security.visibility;

import static org.neo4j.configuration.SettingImpl.newBuilder;
import static org.neo4j.configuration.SettingValueParsers.BOOL;
import static org.neo4j.configuration.SettingValueParsers.LONG;
import static org.neo4j.configuration.SettingValueParsers.STRING;

import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.configuration.Description;
import org.neo4j.configuration.SettingsDeclaration;
import org.neo4j.graphdb.config.Setting;

@ServiceProvider
public class VisibilityFilterSettings implements SettingsDeclaration {
    @Description("The name of the entity visibility filter to apply to user databases, as given by "
            + "`EntityVisibilityFilterFactory.name()` of a factory on the class path. "
            + "Empty means no filter. The system database is never filtered.")
    public static final Setting<String> visibility_filter =
            newBuilder("db.security.visibility_filter", STRING, "").build();

    @Description("Keep a visibility class per node for a filter that declares its inputs, so that index cursors "
            + "decide visibility from the node id and filtered counts come from counts per class. "
            + "Only applies when `db.security.visibility_filter` names a filter with declared inputs.")
    public static final Setting<Boolean> visibility_class_store = newBuilder(
                    "db.security.visibility_filter.class_store_enabled", BOOL, true)
            .build();

    @Description("The most relationship count cells to keep, one per (type, relationship class, start node class, end "
            + "node class) that occurs. Past it, filtered relationship counts are computed by scanning, and a node "
            + "class change no longer walks the node's relationships at commit. The number of cells grows with the "
            + "cube of the number of classes, up to the number of relationships.")
    public static final Setting<Long> relationship_count_cells_max = newBuilder(
                    "db.security.visibility_filter.relationship_count_cells_max", LONG, 1_000_000L)
            .build();
}
