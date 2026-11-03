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

import static java.util.Objects.requireNonNull;

import java.util.Objects;
import org.neo4j.common.EntityType;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.ConstraintType;
import org.neo4j.internal.schema.GraphTypeDependence;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.string.Mask;

public abstract class ConstraintDescriptorAdaptor implements ConstraintDescriptor {
    protected final GraphTypeDependence graphTypeDependence;
    protected final SchemaDescriptor schema;
    protected final ConstraintType type;
    protected final long id;
    protected final String name;

    protected ConstraintDescriptorAdaptor(
            GraphTypeDependence graphTypeDependence,
            SchemaDescriptor schema,
            ConstraintType type,
            long id,
            String name) {
        this.graphTypeDependence = requireNonNull(graphTypeDependence, "graphTypeDependence cannot be null");
        this.schema = requireNonNull(schema, "schema cannot be null");
        this.type = requireNonNull(type, "type cannot be null");
        this.id = id;
        this.name = name;
    }

    @Override
    public boolean enforcesUniqueness() {
        return type.enforcesUniqueness();
    }

    @Override
    public boolean enforcesPropertyExistence() {
        return type.enforcesPropertyExistence();
    }

    @Override
    public boolean enforcesPropertyType() {
        return type.enforcesPropertyType();
    }

    @Override
    public boolean isPropertyTypeConstraint() {
        return false;
    }

    @Override
    public boolean isRelationshipEndpointLabelConstraint() {
        return false;
    }

    @Override
    public boolean isNodeLabelExistenceConstraint() {
        return false;
    }

    @Override
    public boolean isNodePropertyTypeConstraint() {
        return isPropertyTypeConstraint() && schema.entityType() == EntityType.NODE;
    }

    @Override
    public boolean isRelationshipPropertyTypeConstraint() {
        return isPropertyTypeConstraint() && schema.entityType() == EntityType.RELATIONSHIP;
    }

    @Override
    public TypeConstraintDescriptor asPropertyTypeConstraint() {
        throw conversionException(TypeConstraintDescriptor.class);
    }

    @Override
    public boolean isPropertyExistenceConstraint() {
        return false;
    }

    @Override
    public boolean isRelationshipPropertyExistenceConstraint() {
        return isPropertyExistenceConstraint() && schema.entityType() == EntityType.RELATIONSHIP;
    }

    @Override
    public boolean isNodePropertyExistenceConstraint() {
        return isPropertyExistenceConstraint() && schema.entityType() == EntityType.NODE;
    }

    @Override
    public ExistenceConstraintDescriptor asPropertyExistenceConstraint() {
        throw conversionException(ExistenceConstraintDescriptor.class);
    }

    @Override
    public boolean isUniquenessConstraint() {
        return false;
    }

    @Override
    public boolean isNodeUniquenessConstraint() {
        return isUniquenessConstraint() && schema.entityType() == EntityType.NODE;
    }

    @Override
    public boolean isRelationshipUniquenessConstraint() {
        return isUniquenessConstraint() && schema.entityType() == EntityType.RELATIONSHIP;
    }

    @Override
    public UniquenessConstraintDescriptor asUniquenessConstraint() {
        throw conversionException(UniquenessConstraintDescriptor.class);
    }

    @Override
    public boolean isKeyConstraint() {
        return false;
    }

    @Override
    public boolean isNodeKeyConstraint() {
        return isKeyConstraint() && schema.entityType() == EntityType.NODE;
    }

    @Override
    public boolean isRelationshipKeyConstraint() {
        return isKeyConstraint() && schema.entityType() == EntityType.RELATIONSHIP;
    }

    @Override
    public boolean isIndexBackedConstraint() {
        return false;
    }

    @Override
    public IndexBackedConstraintDescriptor asIndexBackedConstraint() {
        throw conversionException(IndexBackedConstraintDescriptor.class);
    }

    @Override
    public KeyConstraintDescriptor asKeyConstraint() {
        throw conversionException(KeyConstraintDescriptor.class);
    }

    @Override
    public RelationshipEndpointLabelConstraintDescriptor asRelationshipEndpointLabelConstraint() {
        throw conversionException(RelationshipEndpointLabelConstraintDescriptor.class);
    }

    @Override
    public NodeLabelExistenceConstraintDescriptor asNodeLabelExistenceConstraint() {
        throw conversionException(NodeLabelExistenceConstraintDescriptor.class);
    }

    @Override
    public long getId() {
        if (!hasId()) {
            throw new IllegalStateException("This constraint descriptor have no id assigned: " + this);
        }
        return id;
    }

    @Override
    public boolean hasId() {
        return id != NO_ID;
    }

    IllegalStateException conversionException(Class<? extends ConstraintDescriptor> targetType) {
        return new IllegalStateException("Cannot cast this schema to a " + targetType
                + " because it does not match that structure: " + this + ".");
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof ConstraintDescriptor that)) {
            return false;
        }
        return equalsIgnoreName(that) && Objects.equals(this.getName(), that.getName());
    }

    @Override
    public abstract int hashCode();

    @Override
    public String toString() {
        return toString(Mask.NO);
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public SchemaDescriptor schema() {
        return schema;
    }

    @Override
    public ConstraintType type() {
        return type;
    }

    @Override
    public GraphTypeDependence graphTypeDependence() {
        return graphTypeDependence;
    }

    @Override
    public IndexBackedConstraintDescriptor withOwnedIndexId(long id) {
        throw new IllegalStateException(
                String.format("ConstraintDescriptor of type:%s cannot have an owned index", type));
    }
}
