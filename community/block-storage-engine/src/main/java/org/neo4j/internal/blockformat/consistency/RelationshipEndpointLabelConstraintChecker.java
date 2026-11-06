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
package org.neo4j.internal.blockformat.consistency;

import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType.NODE;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType.RELATIONSHIP;
import static org.neo4j.internal.schema.EndpointType.START;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.util.Arrays;
import java.util.Locale;
import org.eclipse.collections.api.factory.primitive.IntIntMaps;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.map.primitive.MutableIntIntMap;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.storageengine.api.RelationshipSelection;

public class RelationshipEndpointLabelConstraintChecker implements StoreReader.Visitor {

    private final MutableIntIntMap requiredStartLabelsForRelationshipType = IntIntMaps.mutable.empty();
    private final MutableIntIntMap requiredEndLabelsForRelationshipType = IntIntMaps.mutable.empty();
    private final Context context;

    RelationshipEndpointLabelConstraintChecker(Context context) {
        this.context = context;
        try (var inconsistencies = new SimpleStatistics.Map((context.summary))) {
            extractConstrainedLabelsByRelType(inconsistencies);
        }
    }

    @Override
    public void visitNodeAfter(
            long nodeId,
            IntList relationshipTypes,
            IntList outgoingRelationshipTypes,
            IntList incomingRelationshipTypes,
            int[] labels,
            StoreReader.VisitorContext visitorContext) {
        if (Stage.SPARSE == visitorContext.stage()) {
            if (requiredEndLabelsForRelationshipType.isEmpty() && requiredStartLabelsForRelationshipType.isEmpty()) {
                // This schema has no endpoint constraints, skip!
                return;
            }
            outgoingRelationshipTypes.forEach((relType) -> {
                int requiredLabel = requiredStartLabelsForRelationshipType.getIfAbsent(relType, NO_TOKEN);
                checkRequiredLabelOnEndpoint(
                        nodeId, labels, visitorContext, relType, requiredLabel, Direction.OUTGOING);
            });
            incomingRelationshipTypes.forEach((relType) -> {
                int requiredLabel = requiredEndLabelsForRelationshipType.getIfAbsent(relType, NO_TOKEN);
                checkRequiredLabelOnEndpoint(
                        nodeId, labels, visitorContext, relType, requiredLabel, Direction.INCOMING);
            });
        }
    }

    private void checkRequiredLabelOnEndpoint(
            long nodeId,
            int[] labels,
            StoreReader.VisitorContext visitorContext,
            int relType,
            int requiredLabel,
            Direction direction) {
        if (requiredLabel != NO_TOKEN) {
            if (Arrays.binarySearch(labels, requiredLabel) < 0) {
                // go to relationship and node and check
                reportConstraintViolationInconsistency(nodeId, visitorContext, relType, requiredLabel, direction);
            }
        }
    }

    private void reportConstraintViolationInconsistency(
            long nodeId,
            StoreReader.VisitorContext visitorContext,
            int relType,
            int requiredLabel,
            Direction direction) {
        try (BlockRelationshipTraversalCursor cursor = context.cursorFactory.allocateRelationshipTraversalCursor(
                visitorContext.cursorContext(), visitorContext.cursors(), visitorContext.memoryTracker())) {
            cursor.init(nodeId, BlockConstants.NULL, RelationshipSelection.selection(relType, direction));
            while (cursor.next()) {
                context.logError(
                        visitorContext
                                .inconsistencies()
                                .get(BlockConsistencyChecker.InconsistencyType.CONSTRAINT_VIOLATION),
                        "`%s` -> `%s` violates relationship endpoint constraint for %s (requires %s on %s node)",
                        NODE.withId(nodeId),
                        RELATIONSHIP.withId(cursor.entityReference()),
                        TokenType.RELATIONSHIP_TYPE.withId(relType),
                        TokenType.LABEL.withId(requiredLabel),
                        direction == Direction.OUTGOING ? "source" : "target");
            }
        }
    }

    private void extractConstrainedLabelsByRelType(SimpleStatistics.Map inconsistencies) {
        for (ConstraintDescriptor constraint : context.schemaCache.constraints()) {
            if (constraint.isRelationshipEndpointLabelConstraint()) {
                var relType = constraint.schema().getRelTypeId();

                var endpointLabel =
                        constraint.asRelationshipEndpointLabelConstraint().endpointLabelId();
                var endpointType =
                        constraint.asRelationshipEndpointLabelConstraint().endpointType();

                assert endpointLabel != NO_TOKEN;

                putRequiredOrConflict(
                        endpointType == START
                                ? requiredStartLabelsForRelationshipType
                                : requiredEndLabelsForRelationshipType,
                        inconsistencies,
                        constraint,
                        relType,
                        endpointType,
                        endpointLabel);
            }
        }
    }

    private void putRequiredOrConflict(
            MutableIntIntMap map,
            SimpleStatistics.Map inconsistencies,
            ConstraintDescriptor constraint,
            int relType,
            EndpointType endpointType,
            int endpointLabel) {
        if (map.getIfAbsent(relType, NO_TOKEN) != NO_TOKEN) {
            conflictingConstraintFound(inconsistencies, constraint, relType, endpointType);
        } else {
            map.put(relType, endpointLabel);
        }
    }

    private void conflictingConstraintFound(
            SimpleStatistics.Map inconsistencies,
            ConstraintDescriptor constraint,
            int relType,
            EndpointType endpointType) {
        // More than one endpoint constraint on same entity and endpoint constraint,
        // NOT ALLOWED!
        context.logError(
                inconsistencies.get(BlockConsistencyChecker.InconsistencyType.CONSTRAINT_RULE),
                "There is more than one relationship endpoint constraint on the same relationship type and endpoint type: %s %s. Violating constraint `%s`",
                TokenType.RELATIONSHIP_TYPE.withId(relType),
                endpointType.name().toLowerCase(Locale.ROOT),
                BlockConsistencyChecker.SchemaType.CONSTRAINT.withId(constraint.getId()));
    }
}
