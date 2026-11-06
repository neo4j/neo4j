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

import org.eclipse.collections.api.list.primitive.IntList;
import org.neo4j.common.EntityType;

/**
 * The positions of the id-carrying columns of a CSV header, extracted once per file by
 * {@link AbstractCsvColumnReader#extractIdColumns}. Node files carry a single set of {@code :ID} columns
 * ({@link NodeIdColumns}); relationship files carry one set for startIds and one set for endIds ({@link RelationshipIdColumns}).
 */
sealed interface IdColumnLayout permits NodeIdColumns, RelationshipIdColumns {

    /**
     * Indexes of every id-carrying column in the header, in ascending order.
     */
    IntList allIndexes();

    /** The entity type whose ids these columns carry, e.g. for bad-entry reports. */
    EntityType entityType();
}
