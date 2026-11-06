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
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;

import java.util.List;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.values.storable.Value;

class MandatoryPropertiesChecker implements StoreReader.Visitor {
    private final MutableIntObjectMap<MutableIntSet> mandatoryNodeProperties = IntObjectMaps.mutable.empty();
    private final MutableIntObjectMap<MutableIntSet> mandatoryRelationshipProperties = IntObjectMaps.mutable.empty();
    private final Context context;

    MandatoryPropertiesChecker(Context context) {
        this.context = context;
        extractMandatoryProperties(mandatoryNodeProperties, mandatoryRelationshipProperties);
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        if (Stage.SPARSE == visitorContext.stage()) {
            for (var label : labels) {
                validateMandatoryProperties(
                        NODE,
                        nodeId,
                        propertyValues.keySet(),
                        mandatoryNodeProperties.get(label),
                        visitorContext.inconsistencies());
            }
        }
    }

    @Override
    public void visitRelationship(
            long nodeId,
            long relationshipId,
            int type,
            long otherNode,
            RelationshipDirection direction,
            long sourceNode,
            long targetNode,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        if (direction != INCOMING) {
            validateMandatoryProperties(
                    RELATIONSHIP,
                    relationshipId,
                    propertyValues.keySet(),
                    mandatoryRelationshipProperties.get(type),
                    visitorContext.inconsistencies());
        }
    }

    private void validateMandatoryProperties(
            BlockConsistencyChecker.EntityType entityType,
            long id,
            IntSet actualProperties,
            IntSet mandatory,
            BlockConsistencyChecker.SimpleStatistics.Map inconsistencies) {
        if (mandatory != null && !actualProperties.containsAll(mandatory)) {
            context.logError(
                    inconsistencies.get(BlockConsistencyChecker.InconsistencyType.CONSTRAINT_VIOLATION),
                    "`%s` violate property existence constraint(s). Actual vs. expected: %s vs. %s",
                    entityType.withId(id),
                    actualProperties,
                    mandatory);
        }
    }

    private void extractMandatoryProperties(
            MutableIntObjectMap<MutableIntSet> mandatoryNodeProperties,
            MutableIntObjectMap<MutableIntSet> mandatoryRelationshipProperties) {
        for (ConstraintDescriptor constraint : context.schemaCache.constraints()) {
            if (constraint.enforcesPropertyExistence()) {
                var schema = constraint.schema();
                var propertyIds = schema.getPropertyIds();
                if (constraint.schema().entityType() == org.neo4j.common.EntityType.NODE) {
                    mandatoryNodeProperties
                            .getIfAbsentPut(schema.getLabelId(), IntSets.mutable::empty)
                            .addAll(propertyIds);
                } else {
                    mandatoryRelationshipProperties
                            .getIfAbsentPut(schema.getRelTypeId(), IntSets.mutable::empty)
                            .addAll(propertyIds);
                }
            }
        }
    }
}
