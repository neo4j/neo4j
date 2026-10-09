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
package org.neo4j.internal.schema.constraints;

import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.internal.schema.ConstraintType.PROPERTY_TYPE;
import static org.neo4j.internal.schema.GraphTypeDependence.DEPENDENT;
import static org.neo4j.internal.schema.GraphTypeDependence.INDEPENDENT;
import static org.neo4j.internal.schema.SchemaUserDescription.TOKEN_ID_NAME_LOOKUP;

import java.util.Objects;
import java.util.Optional;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.ConstraintType;
import org.neo4j.internal.schema.GraphTypeDependence;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaNameUtil;
import org.neo4j.internal.schema.SchemaUserDescription;
import org.neo4j.string.Mask;
import org.neo4j.util.Preconditions;

/**
 * Internal representation of a property type constraint, including the schema unit it targets (eg. label-property combination).
 */
public class TypeConstraintDescriptorImplementation extends ConstraintDescriptorAdaptor
        implements TypeConstraintDescriptor {
    private final GraphTypeDependence graphTypeDependence;
    private final SchemaDescriptor schema;
    private final String name;
    private final PropertyTypeSet propertyType;
    private final DefaultValue defaultValue;

    static TypeConstraintDescriptor makePropertyTypeConstraint(
            SchemaDescriptor schema, PropertyTypeSet propertyType, boolean isDependent) {
        Preconditions.checkState(
                propertyType != null, "Property types should be supplied for property type constraints");
        return new TypeConstraintDescriptorImplementation(
                isDependent ? DEPENDENT : INDEPENDENT, schema, NO_ID, null, propertyType, null);
    }

    private TypeConstraintDescriptorImplementation(
            GraphTypeDependence dependence,
            SchemaDescriptor schema,
            long id,
            String name,
            PropertyTypeSet propertyType,
            DefaultValue defaultValue) {
        super(id);
        this.graphTypeDependence = dependence;
        this.schema = schema;
        this.name = name;
        this.propertyType = propertyType;
        this.defaultValue = defaultValue;

        if (defaultValue != null && dependence != DEPENDENT) {
            throw new IllegalArgumentException("Only dependent constraints can have default values");
        }
    }

    @Override
    public SchemaDescriptor schema() {
        return schema;
    }

    @Override
    public ConstraintType type() {
        return ConstraintType.PROPERTY_TYPE;
    }

    @Override
    public GraphTypeDependence graphTypeDependence() {
        return graphTypeDependence;
    }

    @Override
    public boolean enforcesPropertyType() {
        return true;
    }

    @Override
    public boolean isPropertyTypeConstraint() {
        return true;
    }

    @Override
    public boolean isNodePropertyTypeConstraint() {
        return schema.entityType() == NODE;
    }

    @Override
    public boolean isRelationshipPropertyTypeConstraint() {
        return schema.entityType() == RELATIONSHIP;
    }

    @Override
    public TypeConstraintDescriptor asPropertyTypeConstraint() {
        return this;
    }

    @Override
    public TypeConstraintDescriptor withId(long id) {
        return new TypeConstraintDescriptorImplementation(
                graphTypeDependence, schema, id, name, propertyType, defaultValue);
    }

    @Override
    public TypeConstraintDescriptor withName(String name) {
        if (name == null) {
            return this;
        }
        name = SchemaNameUtil.sanitiseName(name);
        return new TypeConstraintDescriptorImplementation(
                graphTypeDependence, schema, id, name, propertyType, defaultValue);
    }

    @Override
    public IndexBackedConstraintDescriptor withOwnedIndexId(long id) {
        throw new IllegalStateException("ConstraintDescriptor missing IndexType when connected to index");
    }

    @Override
    public TypeConstraintDescriptor withDefaultValue(DefaultValue defaultValue) {
        return new TypeConstraintDescriptorImplementation(
                graphTypeDependence, schema, id, name, propertyType, defaultValue);
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public boolean conflictsWith(ConstraintDescriptor other) {
        if (graphTypeDependence == DEPENDENT
                && schema.entityType() == NODE
                && other instanceof NodeLabelExistenceConstraintDescriptorImplementation) {
            NodeLabelExistenceConstraintDescriptor that = other.asNodeLabelExistenceConstraint();
            if (this.schema.getLabelId() == that.requiredLabelId()) {
                return true;
            }
        }

        return other.type() == ConstraintType.PROPERTY_TYPE && this.schema.equals(other.schema());
    }

    @Override
    public final boolean equals(Object o) {
        if (!(o instanceof ConstraintDescriptor that)) {
            return false;
        }
        return equalsIgnoreName(that) && Objects.equals(this.name, that.getName());
    }

    @Override
    public boolean equalsIgnoreName(ConstraintDescriptor that) {
        if (that.type() != PROPERTY_TYPE) {
            return false;
        }

        if (this.graphTypeDependence != that.graphTypeDependence()) {
            return false;
        }

        if (!this.schema().equals(that.schema())) {
            return false;
        }

        if (that.isIndexBackedConstraint()) {
            return false;
        }

        TypeConstraintDescriptor other = that.asPropertyTypeConstraint();
        if (!this.propertyType.equals(other.propertyType())) {
            return false;
        }

        boolean thisHasDefaultValue = this.defaultValue != null;
        boolean thatHasDefaultValue = other.defaultValue().isPresent();
        if (thisHasDefaultValue != thatHasDefaultValue) {
            return false;
        }
        return !thisHasDefaultValue
                || this.defaultValue.equals(other.defaultValue().get());
    }

    @Override
    public PropertyTypeSet propertyType() {
        return propertyType;
    }

    @Override
    public String toString() {
        return toString(Mask.NO);
    }

    @Override
    public String toString(Mask mask) {
        // TOKEN_ID_NAME_LOOKUP makes sure we don't include schema token names, regardless of masking
        return userDescription(TOKEN_ID_NAME_LOOKUP, mask);
    }

    @Override
    public final int hashCode() {
        return Objects.hash(PROPERTY_TYPE, graphTypeDependence, schema, name, propertyType, defaultValue);
    }

    /**
     * @param tokenNameLookup used for looking up names for token ids.
     * @return a user-friendly description of this constraint.
     */
    @Override
    public String userDescription(TokenNameLookup tokenNameLookup) {
        return userDescription(tokenNameLookup, Mask.NO);
    }

    private String userDescription(TokenNameLookup tokenNameLookup, Mask mask) {
        return SchemaUserDescription.forConstraint(
                tokenNameLookup,
                id,
                name,
                PROPERTY_TYPE,
                schema(),
                graphTypeDependence,
                null,
                propertyType,
                null,
                null,
                defaultValue,
                mask);
    }

    @Override
    public Optional<DefaultValue> defaultValue() {
        return Optional.ofNullable(defaultValue);
    }
}
