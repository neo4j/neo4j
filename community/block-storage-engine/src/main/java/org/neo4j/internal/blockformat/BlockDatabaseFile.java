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
package org.neo4j.internal.blockformat;

import static org.apache.commons.lang3.StringUtils.EMPTY;

import java.util.Set;
import org.eclipse.collections.impl.factory.Sets;
import org.neo4j.io.layout.DatabaseFile;

public enum BlockDatabaseFile implements DatabaseFile {
    SHARED_X1_STORE("x1"),
    DYNAMIC_NODE_STORE("node.xd"),
    DYNAMIC_RELATIONSHIP_STORE("relationship.xd"),
    DENSE_RELATIONSHIP_STORE("relationship.dense", false),
    BIG_PROPERTY_STORE("big_values"),
    RELATIONSHIP_DEGREE_STORE("relationship.degrees", false),
    RELATIONSHIP_ID_MAP_STORE("relationship.map"),

    // Removed since its data got moved into HUGE_ENTITY_STORE. It's still here as reference tho
    // because at some point we need to read from it in order to migrate away from it.
    // See LegacyHugeNodeStore
    // HUGE_NODE_STORE("node.huge", false),

    HUGE_ENTITY_STORE("huge", false),
    PROPERTY_KEY_TOKEN_STORE("token.property_key"),
    RELATIONSHIP_TYPE_TOKEN_STORE("token.relationship_type"),
    LABEL_TOKEN_STORE("token.label"),
    SCHEMA_STORE("schema"),
    COUNTS_STORE("counts", false),
    METADATA_STORE("metadata", false),
    INDEX_STATISTICS_STORE("indexstats", false),
    VECTORS_STORES_STORE("vectors", false),
    ONTOLOGY_STORE("ontology", false),

    SEGMENTS_METADATA("segments.metadata", EMPTY, false);

    public static final String PREFIX = "block.";
    public static final BlockDatabaseFile EXISTS_MARKER = METADATA_STORE;

    private final String name;
    private final boolean hasIdFile;

    BlockDatabaseFile(String name) {
        this(name, true);
    }

    BlockDatabaseFile(String name, boolean hasIdFile) {
        this(name, DATABASE_FILE_SUFFIX, hasIdFile);
    }

    BlockDatabaseFile(String name, String suffix, boolean hasIdFile) {
        this.name = PREFIX + name + suffix;
        this.hasIdFile = hasIdFile;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public boolean hasIdFile() {
        return hasIdFile;
    }

    // For now, exclude the vector stores store.
    // The existence of a file is currently couple to a feature flag, but it also/instead needs to be
    // coupled to a BlockStorageVersion.
    private static final Set<BlockDatabaseFile> ALL_FILES =
            Sets.difference(Set.of(values()), Set.of(VECTORS_STORES_STORE, ONTOLOGY_STORE));

    static final Set<DatabaseFile> RECOVERABLE_STORE_FILES =
            Set.of(COUNTS_STORE, RELATIONSHIP_DEGREE_STORE, INDEX_STATISTICS_STORE, SEGMENTS_METADATA);
}
