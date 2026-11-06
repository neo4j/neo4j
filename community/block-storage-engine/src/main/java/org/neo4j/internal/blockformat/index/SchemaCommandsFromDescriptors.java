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
package org.neo4j.internal.blockformat.index;

import java.util.List;
import org.eclipse.collections.api.factory.Lists;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.GraphTypeDependence;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeKey;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodePropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeUniqueness;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipKey;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipPropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipUniqueness;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeFulltext;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeLookup;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodePoint;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeRange;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeText;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeVector;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipFulltext;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipLookup;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipPoint;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipRange;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipText;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipVector;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.constraints.DefaultValue;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;

public class SchemaCommandsFromDescriptors {

    private static final boolean IF_NOT_EXISTS = false;

    public static IndexCommand.Create convert(TokenNameLookup tokens, IndexDescriptor index) {
        return switch (index.getIndexType()) {
            case FULLTEXT -> fulltext(tokens, index);
            case LOOKUP -> lookup(index);
            case TEXT -> text(tokens, index);
            case RANGE -> range(tokens, index);
            case POINT -> point(tokens, index);
            case VECTOR -> vector(tokens, index);
        };
    }

    public static ConstraintCommand.Create convert(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        return switch (constraint.type()) {
            case UNIQUE -> uniqueness(tokens, constraint);
            case EXISTS -> existence(tokens, constraint);
            case UNIQUE_EXISTS -> key(tokens, constraint);
            case PROPERTY_TYPE -> propertyType(tokens, constraint);
            case RELATIONSHIP_ENDPOINT_LABEL -> relationshipEndpointLabel(tokens, constraint);
            case NODE_LABEL_EXISTENCE -> nodeLabelExistence(tokens, constraint);
        };
    }

    public static List<SchemaCommand> convert(TokenNameLookup tokens, Iterable<SchemaRule> schemaRules) {
        final var commands = Lists.mutable.<SchemaCommand>empty();
        for (var schemaRule : schemaRules) {
            if (schemaRule instanceof IndexDescriptor index) {
                commands.add(convert(tokens, index));
            } else {
                commands.add(convert(tokens, (ConstraintDescriptor) schemaRule));
            }
        }
        return commands;
    }

    private static IndexCommand.Create fulltext(TokenNameLookup tokens, IndexDescriptor index) {
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodeFulltext(
                    index.getName(),
                    labels(tokens, index),
                    properties(tokens, index),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        } else {
            return new RelationshipFulltext(
                    index.getName(),
                    types(tokens, index),
                    properties(tokens, index),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        }
    }

    private static IndexCommand.Create lookup(IndexDescriptor index) {
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodeLookup(index.getName(), IF_NOT_EXISTS);
        } else {
            return new RelationshipLookup(index.getName(), IF_NOT_EXISTS);
        }
    }

    private static IndexCommand.Create text(TokenNameLookup tokens, IndexDescriptor index) {
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodeText(index.getName(), label(tokens, index), property(tokens, index), IF_NOT_EXISTS);
        } else {
            return new RelationshipText(index.getName(), type(tokens, index), property(tokens, index), IF_NOT_EXISTS);
        }
    }

    private static IndexCommand.Create range(TokenNameLookup tokens, IndexDescriptor index) {
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodeRange(index.getName(), label(tokens, index), properties(tokens, index), IF_NOT_EXISTS);
        } else {
            return new RelationshipRange(
                    index.getName(), type(tokens, index), properties(tokens, index), IF_NOT_EXISTS);
        }
    }

    private static IndexCommand.Create point(TokenNameLookup tokens, IndexDescriptor index) {
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodePoint(
                    index.getName(),
                    label(tokens, index),
                    property(tokens, index),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        } else {
            return new RelationshipPoint(
                    index.getName(),
                    type(tokens, index),
                    property(tokens, index),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        }
    }

    private static IndexCommand.Create vector(TokenNameLookup tokens, IndexDescriptor index) {
        // Kernel stores all properties as a single list with the vector property first followed by the
        // additional filter properties.
        final List<String> properties = properties(tokens, index);
        final String vectorProperty = properties.get(0);
        final List<String> additionalProperties = properties.subList(1, properties.size());
        if (index.schema().entityType() == EntityType.NODE) {
            return new NodeVector(
                    index.getName(),
                    labels(tokens, index),
                    vectorProperty,
                    additionalProperties,
                    index.getIndexProvider(),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        } else {
            return new RelationshipVector(
                    index.getName(),
                    types(tokens, index),
                    vectorProperty,
                    additionalProperties,
                    index.getIndexProvider(),
                    IF_NOT_EXISTS,
                    index.getIndexConfig());
        }
    }

    private static ConstraintCommand.Create uniqueness(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        if (constraint.schema().entityType() == EntityType.NODE) {
            return new NodeUniqueness(
                    constraint.getName(), label(tokens, constraint), properties(tokens, constraint), IF_NOT_EXISTS);
        } else {
            return new RelationshipUniqueness(
                    constraint.getName(), type(tokens, constraint), properties(tokens, constraint), IF_NOT_EXISTS);
        }
    }

    private static ConstraintCommand.Create key(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        if (constraint.schema().entityType() == EntityType.NODE) {
            return new NodeKey(
                    constraint.getName(), label(tokens, constraint), properties(tokens, constraint), IF_NOT_EXISTS);
        } else {
            return new RelationshipKey(
                    constraint.getName(), type(tokens, constraint), properties(tokens, constraint), IF_NOT_EXISTS);
        }
    }

    private static ConstraintCommand.Create existence(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        var isDependent = constraint.graphTypeDependence() == GraphTypeDependence.DEPENDENT;
        if (constraint.schema().entityType() == EntityType.NODE) {
            return new NodeExistence(
                    constraint.getName(),
                    label(tokens, constraint),
                    property(tokens, constraint),
                    isDependent,
                    IF_NOT_EXISTS);
        } else {
            return new RelationshipExistence(
                    constraint.getName(),
                    type(tokens, constraint),
                    property(tokens, constraint),
                    isDependent,
                    IF_NOT_EXISTS);
        }
    }

    private static ConstraintCommand.Create propertyType(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        var isDependent = constraint.graphTypeDependence() == GraphTypeDependence.DEPENDENT;
        if (constraint.schema().entityType() == EntityType.NODE) {
            return new NodePropertyType(
                    constraint.getName(),
                    label(tokens, constraint),
                    property(tokens, constraint),
                    typeSet(constraint),
                    defaultValue(constraint),
                    isDependent,
                    false);
        } else {
            return new RelationshipPropertyType(
                    constraint.getName(),
                    type(tokens, constraint),
                    property(tokens, constraint),
                    typeSet(constraint),
                    defaultValue(constraint),
                    isDependent,
                    false);
        }
    }

    private static ConstraintCommand.Create relationshipEndpointLabel(
            TokenNameLookup tokens, ConstraintDescriptor constraint) {
        var endpointConstraint = constraint.asRelationshipEndpointLabelConstraint();
        return new ConstraintCommand.Create.RelationshipEndpointLabel(
                constraint.getName(),
                type(tokens, constraint),
                tokens.labelGetName(endpointConstraint.endpointLabelId()),
                endpointConstraint.endpointType(),
                false);
    }

    private static ConstraintCommand.Create nodeLabelExistence(
            TokenNameLookup tokens, ConstraintDescriptor constraint) {
        var nodeLabelConstraint = constraint.asNodeLabelExistenceConstraint();
        return new ConstraintCommand.Create.NodeLabelExistence(
                constraint.getName(),
                label(tokens, constraint),
                tokens.labelGetName(nodeLabelConstraint.requiredLabelId()),
                false);
    }

    private static String label(TokenNameLookup tokens, IndexDescriptor index) {
        return tokens.labelGetName(index.schema().getEntityTokenIds()[0]);
    }

    private static List<String> labels(TokenNameLookup tokens, IndexDescriptor index) {
        final var labels = Lists.mutable.<String>empty();
        for (var tokenId : index.schema().getEntityTokenIds()) {
            labels.add(tokens.labelGetName(tokenId));
        }
        return labels;
    }

    private static String type(TokenNameLookup tokens, IndexDescriptor index) {
        return tokens.relationshipTypeGetName(index.schema().getEntityTokenIds()[0]);
    }

    private static List<String> types(TokenNameLookup tokens, IndexDescriptor index) {
        final var types = Lists.mutable.<String>empty();
        for (var tokenId : index.schema().getEntityTokenIds()) {
            types.add(tokens.relationshipTypeGetName(tokenId));
        }
        return types;
    }

    private static String property(TokenNameLookup tokens, IndexDescriptor index) {
        return tokens.propertyKeyGetName(index.schema().getPropertyId());
    }

    private static List<String> properties(TokenNameLookup tokens, IndexDescriptor index) {
        final var properties = Lists.mutable.<String>empty();
        for (var tokenId : index.schema().getPropertyIds()) {
            properties.add(tokens.propertyKeyGetName(tokenId));
        }
        return properties;
    }

    private static String label(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        return tokens.labelGetName(constraint.schema().getEntityTokenIds()[0]);
    }

    private static String type(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        return tokens.relationshipTypeGetName(constraint.schema().getEntityTokenIds()[0]);
    }

    private static String property(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        return tokens.propertyKeyGetName(constraint.schema().getPropertyId());
    }

    private static List<String> properties(TokenNameLookup tokens, ConstraintDescriptor constraint) {
        final var properties = Lists.mutable.<String>empty();
        for (var tokenId : constraint.schema().getPropertyIds()) {
            properties.add(tokens.propertyKeyGetName(tokenId));
        }
        return properties;
    }

    private static PropertyTypeSet typeSet(ConstraintDescriptor constraint) {
        return constraint.asPropertyTypeConstraint().propertyType();
    }

    private static DefaultValue defaultValue(ConstraintDescriptor constraint) {
        return constraint.asPropertyTypeConstraint().defaultValue().orElse(null);
    }
}
