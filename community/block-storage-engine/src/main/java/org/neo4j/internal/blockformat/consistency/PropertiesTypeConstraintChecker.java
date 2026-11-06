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
import org.apache.commons.lang3.ArrayUtils;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SchemaType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.values.storable.Value;

class PropertiesTypeConstraintChecker implements StoreReader.Visitor {
    private final MutableIntObjectMap<MutableIntObjectMap<PropertyTypeSet>> typedNodeProperties =
            new IntObjectHashMap<>();
    private final MutableIntObjectMap<MutableIntObjectMap<PropertyTypeSet>> typedRelationshipProperties =
            new IntObjectHashMap<>();
    private final Context context;

    PropertiesTypeConstraintChecker(Context context) {
        this.context = context;
        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            extractConstrainedProperties(typedNodeProperties, typedRelationshipProperties, inconsistencies);
        }
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        if ((Stage.SPARSE == visitorContext.stage()) && !typedNodeProperties.isEmpty()) {
            for (var label : labels) {
                validateTypeOfProperties(
                        NODE, nodeId, propertyValues, typedNodeProperties.get(label), visitorContext.inconsistencies());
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
            validateTypeOfProperties(
                    RELATIONSHIP,
                    relationshipId,
                    propertyValues,
                    typedRelationshipProperties.get(type),
                    visitorContext.inconsistencies());
        }
    }

    private void validateTypeOfProperties(
            EntityType entityType,
            long id,
            IntObjectMap<Value> actualProperties,
            IntObjectMap<PropertyTypeSet> typedPropertiesForToken,
            SimpleStatistics.Map inconsistencies) {
        if (typedPropertiesForToken != null) {
            for (IntObjectPair<PropertyTypeSet> propertyTypePair : typedPropertiesForToken.keyValuesView()) {
                var allowed = propertyTypePair.getTwo();
                var key = propertyTypePair.getOne();
                Value value = actualProperties.get(key);
                TypeRepresentation typeRepresentation;
                if (value instanceof PropertyValueFormat.ReadPointerValue pointerValue) {
                    typeRepresentation = pointerValue.typeRepresentation();
                } else {
                    typeRepresentation = TypeRepresentation.infer(value);
                }

                if (TypeRepresentation.disallows(allowed, typeRepresentation)) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.CONSTRAINT_VIOLATION),
                            "`%s` violate property type constraint(s) for %s",
                            entityType.withId(id),
                            context.token(TokenType.PROPERTY_KEY, propertyTypePair.getOne()));
                }
            }
        }
    }

    private void extractConstrainedProperties(
            MutableIntObjectMap<MutableIntObjectMap<PropertyTypeSet>> typedNodeProperties,
            MutableIntObjectMap<MutableIntObjectMap<PropertyTypeSet>> typedRelProperties,
            SimpleStatistics.Map inconsistencies) {
        for (ConstraintDescriptor constraint : context.schemaCache.constraints()) {
            if (constraint.enforcesPropertyType()) {
                var schema = constraint.schema();
                var propertyIds = schema.getPropertyIds();
                verifyCorrectNumberOfProperties(inconsistencies, constraint, propertyIds);
                if (constraint.schema().entityType() == org.neo4j.common.EntityType.NODE) {
                    putAndVerifySingleTypeConstraintOnSchema(
                            inconsistencies, typedNodeProperties, constraint, schema.getLabelId(), propertyIds);
                } else {
                    putAndVerifySingleTypeConstraintOnSchema(
                            inconsistencies, typedRelProperties, constraint, schema.getRelTypeId(), propertyIds);
                }
            }
        }
    }

    private void putAndVerifySingleTypeConstraintOnSchema(
            SimpleStatistics.Map inconsistencies,
            MutableIntObjectMap<MutableIntObjectMap<PropertyTypeSet>> typedProperties,
            ConstraintDescriptor constraint,
            int entityTokenId,
            int[] propertyKeyIds) {
        var byEntityToken = typedProperties.getIfAbsentPut(entityTokenId, IntObjectHashMap::new);
        if (byEntityToken.put(
                        propertyKeyIds[0], constraint.asPropertyTypeConstraint().propertyType())
                != null) {
            context.logError(
                    inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                    "There is more than one property type constraint on the same schema: %s %s. Violating constraint `%s`",
                    context.token(TokenType.of(constraint.schema().entityType()), entityTokenId),
                    context.token(TokenType.PROPERTY_KEY, propertyKeyIds[0]),
                    SchemaType.CONSTRAINT.withId(constraint.getId()));
        }
    }

    private void verifyCorrectNumberOfProperties(
            SimpleStatistics.Map inconsistencies, ConstraintDescriptor constraint, int[] propertyIds) {
        if (propertyIds.length != 1) {
            context.logError(
                    inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                    "Each property type constraint should only constrain one property. Violating constraint `%s`. Actual properties %s",
                    SchemaType.CONSTRAINT.withId(constraint.getId()),
                    ArrayUtils.toString(propertyIds));
        }
    }
}
