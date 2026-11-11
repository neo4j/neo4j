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
package org.neo4j.internal.blockformat.dense;

import java.io.Closeable;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StoragePropertyCursor;

public sealed interface DenseRelationshipCursor extends Closeable permits AbstractDenseRelationshipCursor {

    boolean next();

    long relationshipId();

    long originNodeId();

    long neighbourNodeId();

    int type();

    RelationshipDirection direction();

    boolean includesChangesFromThisTransaction();

    BlockByteBuffer getPropertiesBuffer();

    boolean hasProperties();

    void initializeGroup(
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            boolean excludeLoops,
            boolean readProperties);

    void initializeSingle(
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            long relationshipId,
            boolean readProperties);

    void properties(StoragePropertyCursor propertyCursor, PropertySelection selection);

    boolean propertiesOffloaded();

    BlockFormatVersion valueVersion();
}
