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
package org.neo4j.configuration;

import static org.neo4j.configuration.SettingConstraints.max;
import static org.neo4j.configuration.SettingConstraints.min;
import static org.neo4j.configuration.SettingImpl.newBuilder;
import static org.neo4j.configuration.SettingValueParsers.BOOL;
import static org.neo4j.configuration.SettingValueParsers.INT;

import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.graphdb.config.Setting;

@ServiceProvider
public class BlockStorageSettings implements SettingsDeclaration {
    @Internal
    @Description("Maximum number of record units the internal dynamic relationships records can grow to."
            + " These records stores relationship data in 'sparse' representation, which is cheaper than"
            + " 'dense' representation where the relationship data goes to a different, more bloaty, store."
            + " Record unit size is 128 and max number of units is therefor 64 (resulting in an 8k record)."
            + " One downside of increasing this value too much is that transaction log size may get a little bigger,"
            + " depending on the shape of the write load")
    public static final Setting<Integer> dynamic_relationships_record_max_units = newBuilder(
                    "internal.db.block.dynamic_relationships_record_max_units", INT, 16)
            .addConstraint(min(8))
            .addConstraint(max(64))
            .build();

    @Internal
    @Description("Whether to allow fragmentation of records in the BigPropertyValueStore, i.e. if one sub-page"
            + " record can be broken up into multiple smaller records, improving ID reuse.")
    public static final Setting<Boolean> big_value_store_fragmentation = newBuilder(
                    "internal.db.block.big_value_store_fragmentation", BOOL, true)
            .build();
}
