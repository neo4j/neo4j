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
import org.neo4j.common.EntityType;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;

/**
 * The id columns of a relationship CSV header: one {@link NodeIdColumns} per node. The nodes are extracted
 * independently because the {@link Type#START_ID} and {@link Type#END_ID} columns can belong to different groups.
 */
record RelationshipIdColumns(NodeIdColumns start, NodeIdColumns end, IntList allIndexes) implements IdColumnLayout {

    static RelationshipIdColumns of(Header.Entry[] headerEntries) {
        NodeIdColumns start = NodeIdColumns.of(headerEntries, Type.START_ID);
        NodeIdColumns end = NodeIdColumns.of(headerEntries, Type.END_ID);
        MutableIntList allIndexes = IntLists.mutable.with();
        allIndexes.addAll(start.allIndexes());
        allIndexes.addAll(end.allIndexes());
        allIndexes.sortThis();
        return new RelationshipIdColumns(start, end, allIndexes.toImmutable());
    }

    @Override
    public EntityType entityType() {
        return EntityType.RELATIONSHIP;
    }
}
