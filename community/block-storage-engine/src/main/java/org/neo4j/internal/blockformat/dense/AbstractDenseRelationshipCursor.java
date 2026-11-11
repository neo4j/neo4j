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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.Predicate;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StoragePropertyCursor;

abstract sealed class AbstractDenseRelationshipCursor<KEY> implements DenseRelationshipCursor
        permits MultiRootDenseRelationshipStore.MultiRootCursor, SingleRootDenseRelationshipStore.SingleRootCursor {

    private static final Predicate<DenseRelationshipCursor> NO_LOOP_FILTER = r -> r.direction() != LOOP;

    private final CursorAccessPatternTracer.ThreadAccess accessTracer;
    private final CursorContext cursorContext;
    private final MemoryTracker memoryTracker;
    private final boolean includesChangesFromThisTransaction;
    private long nodeId;
    private int requestedType;
    private long requestedNeighbourNodeId;
    private Direction requestedDirection;
    private Direction currentDirection;
    private Predicate<DenseRelationshipCursor> filter;
    private Seeker<KEY, DenseValue> treeSeeker;
    private RelationshipInfo relationshipInfo;
    private DenseValue value;
    private boolean readProperties;

    protected record RelationshipInfo(
            int typeId, RelationshipDirection direction, long neighbourNodeId, long compactRelationshipId) {}

    AbstractDenseRelationshipCursor(
            CursorAccessPatternTracer.ThreadAccess accessTracer,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            boolean includesChangesFromThisTransaction) {
        this.accessTracer = accessTracer;
        this.includesChangesFromThisTransaction = includesChangesFromThisTransaction;
        this.cursorContext =
                includesChangesFromThisTransaction ? cursorContext : cursorContext.noCurrentTransactionContext();
        this.memoryTracker = memoryTracker;
    }

    protected abstract KEY createKey(
            long nodeId, int type, Direction direction, long neighbourNodeId, long compactRelationshipId);

    protected abstract KEY createGroupBound(
            long nodeId, int type, int directionBits, long neighbourNodeId, long compactRelationshipId);

    protected abstract RelationshipInfo convertKey(KEY key);

    protected abstract Seeker<KEY, DenseValue> allocateSeeker(CursorContext cursorContext) throws IOException;

    protected abstract void seek(Seeker<KEY, DenseValue> seeker, long nodeId, KEY from, KEY to, boolean readProperties)
            throws IOException;

    @Override
    public void initializeSingle(
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            long relationshipId,
            boolean readProperties) {
        assert neighbourNodeId != NULL;
        assert direction != Direction.BOTH;
        assert type != ANY_RELATIONSHIP_TYPE;
        assert relationshipId != NULL;
        this.nodeId = nodeId;
        this.requestedType = type;
        this.requestedDirection = direction;
        this.readProperties = readProperties;
        var compactRelationshipId = RelationshipId.toCompact(relationshipId);
        var key = createKey(nodeId, type, direction, neighbourNodeId, compactRelationshipId);
        initializeSeeker(nodeId, direction, key, key, false, readProperties);
    }

    @Override
    public void initializeGroup(
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            boolean excludeLoops,
            boolean readProperties) {
        this.nodeId = nodeId;
        this.requestedType = type;
        this.requestedDirection = direction;
        this.requestedNeighbourNodeId = neighbourNodeId;
        this.readProperties = readProperties;
        // If we're looking for a specific neighbour in BOTH directions we have to first look in OUTGOING and then
        // INCOMING
        // (a condition on next():false will make it go into INCOMING after OUTGOING)
        if (neighbourNodeId == NULL) {
            var from =
                    createGroupBound(nodeId, type, groupFromDirectionBits(direction), Long.MIN_VALUE, Long.MIN_VALUE);
            var to = createGroupBound(
                    nodeId, toType(type), groupToDirectionBits(direction), Long.MAX_VALUE, Long.MAX_VALUE);
            initializeSeeker(nodeId, direction, from, to, excludeLoops, readProperties);
        } else {
            initializeNeighbourNodeSeeker(direction, readProperties);
        }
    }

    private static int groupFromDirectionBits(Direction direction) {
        return switch (direction) {
            case OUTGOING, BOTH -> DenseStoreUtil.DIRECTION_BIT_OUTGOING;
            case INCOMING -> DenseStoreUtil.DIRECTION_BITS_LOOP;
        };
    }

    private static int groupToDirectionBits(Direction direction) {
        return switch (direction) {
            case OUTGOING -> DenseStoreUtil.DIRECTION_BITS_LOOP;
            case INCOMING, BOTH -> DenseStoreUtil.DIRECTION_BIT_INCOMING;
        };
    }

    private void initializeNeighbourNodeSeeker(Direction direction, boolean readProperties) {
        // If we're searching for "BOTH" we start with OUTGOING and switch to INCOMING (in next() ) once all
        // OUTGOING are found
        Direction searchDir = direction == Direction.BOTH ? Direction.OUTGOING : direction;
        var from = createKey(nodeId, fromType(requestedType), searchDir, requestedNeighbourNodeId, Long.MIN_VALUE);
        var to = createKey(nodeId, toType(requestedType), searchDir, requestedNeighbourNodeId, Long.MAX_VALUE);
        initializeSeeker(nodeId, searchDir, from, to, false, readProperties);
    }

    static int fromType(int type) {
        return type == ANY_RELATIONSHIP_TYPE ? Integer.MIN_VALUE : type;
    }

    static int toType(int type) {
        return type == ANY_RELATIONSHIP_TYPE ? Integer.MAX_VALUE : type;
    }

    protected void initializeSeeker(
            long nodeId, Direction direction, KEY from, KEY to, boolean excludeLoops, boolean readProperties) {
        try {
            accessTracer.registerDenseNodeSeek();
            currentDirection = direction;
            if (treeSeeker == null) {
                memoryTracker.allocateHeap(MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE);
                treeSeeker = allocateSeeker(cursorContext);
            }
            seek(treeSeeker, nodeId, from, to, readProperties);
            filter = buildFilter(requestedType, direction, requestedNeighbourNodeId, excludeLoops);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Builds the filter predicate for a cursor seek. {@code direction} is the direction used for this particular
     * seek phase (may differ from the originally requested direction when switching OUTGOING→INCOMING for a specific
     * neighbour).
     */
    static Predicate<DenseRelationshipCursor> buildFilter(
            int type, Direction direction, long neighbourNodeId, boolean excludeLoops) {
        boolean preciseType = type != ANY_RELATIONSHIP_TYPE;
        boolean preciseDirection = direction != Direction.BOTH;
        boolean preciseNeighbour = neighbourNodeId != NULL;
        boolean needsFiltering = !preciseType && preciseDirection || !preciseDirection && preciseNeighbour;
        Predicate<DenseRelationshipCursor> filter = needsFiltering
                ? r -> r.direction().matches(direction)
                        && (neighbourNodeId == NULL || neighbourNodeId == r.neighbourNodeId())
                : null;
        if (excludeLoops) {
            filter = (filter == null) ? NO_LOOP_FILTER : filter.and(NO_LOOP_FILTER);
        }
        return filter;
    }

    @Override
    public boolean next() {
        try {
            while (true) {
                boolean next = treeSeeker.next();
                if (!next
                        && requestedNeighbourNodeId != NULL
                        // a self neighbour only has loops, which the OUTGOING phase returned
                        && requestedNeighbourNodeId != nodeId
                        && requestedDirection == Direction.BOTH
                        && currentDirection == Direction.OUTGOING) {
                    // Let's check the INCOMING direction for this specific neighbourNodeId, shall we?
                    initializeNeighbourNodeSeeker(Direction.INCOMING, readProperties);
                    continue;
                }
                if (!next) {
                    return false;
                }
                relationshipInfo = convertKey(treeSeeker.key());
                value = null;
                if (filter != null && !filter.test(this)) {
                    continue;
                }
                return true;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public long relationshipId() {
        boolean outgoing = relationshipInfo.direction() != RelationshipDirection.INCOMING;
        return RelationshipId.fromCompact(
                relationshipInfo.compactRelationshipId(),
                nodeId,
                relationshipInfo.neighbourNodeId(),
                relationshipInfo.typeId(),
                outgoing);
    }

    @Override
    public long originNodeId() {
        return nodeId;
    }

    @Override
    public long neighbourNodeId() {
        return relationshipInfo.neighbourNodeId();
    }

    @Override
    public int type() {
        return relationshipInfo.typeId();
    }

    @Override
    public RelationshipDirection direction() {
        return relationshipInfo.direction();
    }

    @Override
    public boolean includesChangesFromThisTransaction() {
        return includesChangesFromThisTransaction;
    }

    private DenseValue value() {
        if (value == null) {
            value = treeSeeker.value();
        }
        return value;
    }

    @Override
    public void properties(StoragePropertyCursor propertyCursor, PropertySelection selection) {
        long relationshipId = relationshipId();
        var value = value();
        if (!value.propertiesOffloaded) {
            value.data.position(0);
            if (value.data.remaining() == 0) {
                propertyCursor.reset();
                return;
            }
            ((BlockPropertyCursor) propertyCursor)
                    .readPropertyValuesFrom(relationshipId, EntityType.RELATIONSHIP, selection, value.data);
        } else {
            ((BlockPropertyCursor) propertyCursor)
                    .readHugePropertyValues(relationshipId, EntityType.RELATIONSHIP, selection);
        }
    }

    @Override
    public BlockByteBuffer getPropertiesBuffer() {
        return value().data;
    }

    @Override
    public boolean hasProperties() {
        var value = value();
        return value.data.limit() > 0 || value.propertiesOffloaded;
    }

    @Override
    public BlockFormatVersion valueVersion() {
        return value().version;
    }

    @Override
    public boolean propertiesOffloaded() {
        return value().propertiesOffloaded;
    }

    @Override
    public String toString() {
        RelationshipDirection direction = direction();
        return "DenseRelationshipCursor{at relationship: "
                + MutableRelationships.relationshipDataToString(nodeId, requestedType, direction, neighbourNodeId())
                + "}";
    }

    @Override
    public void close() throws IOException {
        if (treeSeeker != null) {
            treeSeeker.close();
            memoryTracker.releaseHeap(MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE);
        }
    }
}
