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
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.common.EntityType;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;

/**
 * One set of id columns of a CSV header: their indexes (empty for anonymous nodes, more than one for a composite id)
 * and their group. Models the {@link Type#ID} columns of a node header.
 */
record NodeIdColumns(IntList allIndexes, Group group) implements IdColumnLayout {

    static NodeIdColumns of(Header.Entry[] headerEntries) {
        return of(headerEntries, Type.ID);
    }

    static NodeIdColumns of(Header.Entry[] headerEntries, Type idType) {
        MutableIntList indexes = IntLists.mutable.withInitialCapacity(headerEntries.length);
        Group group = null;
        for (int i = 0; i < headerEntries.length; i++) {
            Header.Entry headerEntry = headerEntries[i];
            if (headerEntry.type() == idType) {
                indexes.add(i);
                if (group == null) {
                    group = headerEntry.group();
                }
            }
        }
        return new NodeIdColumns(indexes.toImmutable(), group);
    }

    @Override
    public EntityType entityType() {
        return EntityType.NODE;
    }
}
