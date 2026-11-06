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
package org.neo4j.internal.blockformat.huge;

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;

import java.io.Closeable;
import java.io.IOException;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.storable.Value;

/**
 * A store for entity data that is too big, or inconveniently big, to fit in X/dense stores.
 * E.g. when a node gets too many properties (or rather its inlined X-property data is too big) its properties
 * are moved to this store. Same goes for relationships and their properties.
 */
public sealed interface HugeEntityStore extends Lifecycle, Closeable, ConsistencyCheckable, CheckpointableStore
        permits MultiRootHugeEntityStore, SingleRootHugeEntityStore {

    record HugeProperties(int[] keys, Value[] values, BlockByteBuffer[] rawValues) {}

    HugeProperties EMPTY_PROPERTIES = new HugeProperties(EMPTY_INT_ARRAY, new Value[] {}, new BlockByteBuffer[] {});

    HugeProperties readProperties(
            long entityId,
            EntityType entityType,
            PropertySelection selection,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            boolean includeRawValues,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer);

    @VisibleForTesting
    HugeVersions readVersions(
            long entityId, EntityType entityType, PropertySelection selection, CursorContext cursorContext);

    boolean hasProperties(long entityId, EntityType entityType, CursorContext cursorContext);

    int[] readNodeLabels(long nodeId, CursorContext cursorContext);

    boolean hasNodeLabel(long nodeId, int label, CursorContext cursorContext);

    boolean hasNodeLabels(long nodeId, CursorContext cursorContext);

    HugeStoreUpdater updater(BlockFormatVersion version, CursorContext cursorContext);

    void createHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext) throws IOException;

    void deleteHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext) throws IOException;

    void createHugeNodeLabels(long entityId, CursorContext cursorContext) throws IOException;

    void deleteHugeNodeLabels(long entityId, CursorContext cursorContext) throws IOException;

    void visitEntities(CursorContext cursorContext, HugeEntityVisitor visitor) throws IOException;

    void clearCache();

    interface HugeEntityVisitor {
        void nodeProperties(long nodeId);

        void relationshipProperties(long relationshipId);

        void nodeLabels(long nodeId);
    }

    @VisibleForTesting
    record HugeVersions(int[] keys, BlockFormatVersion[] versions) {}
}
