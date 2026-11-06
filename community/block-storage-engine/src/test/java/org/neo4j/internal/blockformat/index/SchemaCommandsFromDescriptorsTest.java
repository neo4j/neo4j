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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.existsForLabel;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.existsForRelType;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.keyForSchema;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.nodeLabelExistenceForLabel;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.relationshipEndpointLabelForRelType;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.typeForSchema;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.uniqueForSchema;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.internal.schema.IndexConfig;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeKey;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeLabelExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodePropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeUniqueness;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipEndpointLabel;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipKey;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipPropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipUniqueness;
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
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.kernel.api.schema.vector.VectorTestUtils.VectorIndexSettings;
import org.neo4j.test.LatestVersions;
import org.neo4j.values.storable.Values;

class SchemaCommandsFromDescriptorsTest {

    private static final String NAME = "testing";
    private static final boolean IF_NOT_EXISTS = false;
    private static final long ID = 0L;

    private static final String LABEL1 = "Label1";
    private static final String LABEL2 = "Label1";
    private static final String LABEL3 = "Label1";
    private static final int LABEL1_ID = 0;
    private static final int LABEL2_ID = 1;
    private static final int LABEL3_ID = 2;

    private static final String TYPE1 = "TYPE1";
    private static final String TYPE2 = "TYPE1";
    private static final String TYPE3 = "TYPE1";
    private static final int TYPE1_ID = 4;
    private static final int TYPE2_ID = 5;
    private static final int TYPE3_ID = 6;

    private static final String PROPERTY1 = "prop1";
    private static final String PROPERTY2 = "prop2";
    private static final String PROPERTY3 = "prop3";
    private static final int PROPERTY1_ID = 7;
    private static final int PROPERTY2_ID = 8;
    private static final int PROPERTY3_ID = 9;

    private static final IndexConfig FULLTEXT =
            IndexConfig.with(Map.of("fulltext.eventually_consistent", Values.booleanValue(false)));
    private static final IndexConfig POINT = IndexConfig.with(Map.of(
            "spatial.cartesian.min",
            Values.doubleArray(new double[] {0.0, 0.0}),
            "spatial.cartesian.max",
            Values.doubleArray(new double[] {1.0, 1.0})));
    private static final IndexConfig VECTOR =
            VectorIndexSettings.create().toIndexConfigWith(LatestVersions.LATEST_VECTOR_INDEX_VERSION);

    private TokenNameLookup tokens;

    @BeforeEach
    void setup() {
        tokens = mock(TokenNameLookup.class);
        when(tokens.labelGetName(LABEL1_ID)).thenReturn(LABEL1);
        when(tokens.labelGetName(LABEL2_ID)).thenReturn(LABEL2);
        when(tokens.labelGetName(LABEL3_ID)).thenReturn(LABEL3);

        when(tokens.relationshipTypeGetName(TYPE1_ID)).thenReturn(TYPE1);
        when(tokens.relationshipTypeGetName(TYPE2_ID)).thenReturn(TYPE2);
        when(tokens.relationshipTypeGetName(TYPE3_ID)).thenReturn(TYPE3);

        when(tokens.propertyKeyGetName(PROPERTY1_ID)).thenReturn(PROPERTY1);
        when(tokens.propertyKeyGetName(PROPERTY2_ID)).thenReturn(PROPERTY2);
        when(tokens.propertyKeyGetName(PROPERTY3_ID)).thenReturn(PROPERTY3);
    }

    @Test
    void nodeFulltext() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.NODE, new int[] {LABEL2_ID, LABEL3_ID}, new int[] {PROPERTY2_ID, PROPERTY3_ID}))
                .withIndexType(IndexType.FULLTEXT)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_FULLTEXT_DESCRIPTOR)
                .withIndexConfig(FULLTEXT);
        assertSchemaCommand(
                index,
                new NodeFulltext(
                        NAME, List.of(LABEL2, LABEL3), List.of(PROPERTY2, PROPERTY3), IF_NOT_EXISTS, FULLTEXT));
    }

    @Test
    void relFulltext() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.RELATIONSHIP, new int[] {TYPE2_ID, TYPE3_ID}, new int[] {PROPERTY2_ID, PROPERTY3_ID
                        }))
                .withIndexType(IndexType.FULLTEXT)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_FULLTEXT_DESCRIPTOR)
                .withIndexConfig(FULLTEXT);
        assertSchemaCommand(
                index,
                new RelationshipFulltext(
                        NAME, List.of(TYPE2, TYPE3), List.of(PROPERTY2, PROPERTY3), IF_NOT_EXISTS, FULLTEXT));
    }

    @Test
    void nodeLookup() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forAnyEntityTokens(EntityType.NODE))
                .withIndexType(IndexType.LOOKUP)
                .withIndexProvider(AllIndexProviderDescriptors.TOKEN_DESCRIPTOR);
        assertSchemaCommand(index, new NodeLookup(NAME, IF_NOT_EXISTS));
    }

    @Test
    void relLookup() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forAnyEntityTokens(EntityType.RELATIONSHIP))
                .withIndexType(IndexType.LOOKUP)
                .withIndexProvider(AllIndexProviderDescriptors.TOKEN_DESCRIPTOR);
        assertSchemaCommand(index, new RelationshipLookup(NAME, IF_NOT_EXISTS));
    }

    @Test
    void nodeText() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID))
                .withIndexType(IndexType.TEXT)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_TEXT_DESCRIPTOR);
        assertSchemaCommand(index, new NodeText(NAME, LABEL1, PROPERTY1, IF_NOT_EXISTS));
    }

    @Test
    void relText() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID))
                .withIndexType(IndexType.TEXT)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_TEXT_DESCRIPTOR);
        assertSchemaCommand(index, new RelationshipText(NAME, TYPE1, PROPERTY1, IF_NOT_EXISTS));
    }

    @Test
    void nodeRange() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID, PROPERTY2_ID))
                .withIndexType(IndexType.RANGE)
                .withIndexProvider(AllIndexProviderDescriptors.RANGE_DESCRIPTOR);
        assertSchemaCommand(index, new NodeRange(NAME, LABEL1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void relRange() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID, PROPERTY2_ID))
                .withIndexType(IndexType.RANGE)
                .withIndexProvider(AllIndexProviderDescriptors.RANGE_DESCRIPTOR);
        assertSchemaCommand(index, new RelationshipRange(NAME, TYPE1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void nodePoint() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID))
                .withIndexType(IndexType.POINT)
                .withIndexProvider(AllIndexProviderDescriptors.POINT_DESCRIPTOR)
                .withIndexConfig(POINT);
        assertSchemaCommand(index, new NodePoint(NAME, LABEL1, PROPERTY1, IF_NOT_EXISTS, POINT));
    }

    @Test
    void relPoint() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID))
                .withIndexType(IndexType.POINT)
                .withIndexProvider(AllIndexProviderDescriptors.POINT_DESCRIPTOR)
                .withIndexConfig(POINT);
        assertSchemaCommand(index, new RelationshipPoint(NAME, TYPE1, PROPERTY1, IF_NOT_EXISTS, POINT));
    }

    @Test
    void nodeVector() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.NODE, new int[] {LABEL1_ID}, new int[] {PROPERTY1_ID}))
                .withIndexType(IndexType.VECTOR)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR)
                .withIndexConfig(VECTOR);
        assertSchemaCommand(
                index,
                new NodeVector(
                        NAME,
                        List.of(LABEL1),
                        PROPERTY1,
                        List.of(),
                        AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR,
                        IF_NOT_EXISTS,
                        VECTOR));
    }

    @Test
    void relVector() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.RELATIONSHIP, new int[] {TYPE1_ID}, new int[] {PROPERTY1_ID}))
                .withIndexType(IndexType.VECTOR)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR)
                .withIndexConfig(VECTOR);
        assertSchemaCommand(
                index,
                new RelationshipVector(
                        NAME,
                        List.of(TYPE1),
                        PROPERTY1,
                        List.of(),
                        AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR,
                        IF_NOT_EXISTS,
                        VECTOR));
    }

    @Test
    void nodeVectorWithMultipleLabelsAndAdditionalProperties() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.NODE,
                        new int[] {LABEL1_ID, LABEL2_ID},
                        new int[] {PROPERTY1_ID, PROPERTY2_ID, PROPERTY3_ID}))
                .withIndexType(IndexType.VECTOR)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR)
                .withIndexConfig(VECTOR);
        assertSchemaCommand(
                index,
                new NodeVector(
                        NAME,
                        List.of(LABEL1, LABEL2),
                        PROPERTY1,
                        List.of(PROPERTY2, PROPERTY3),
                        AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR,
                        IF_NOT_EXISTS,
                        VECTOR));
    }

    @Test
    void relVectorWithMultipleTypesAndAdditionalProperties() {
        final var index = IndexPrototype.forSchema(SchemaDescriptors.forSemanticSearch(
                        EntityType.RELATIONSHIP,
                        new int[] {TYPE1_ID, TYPE2_ID},
                        new int[] {PROPERTY1_ID, PROPERTY2_ID, PROPERTY3_ID}))
                .withIndexType(IndexType.VECTOR)
                .withIndexProvider(AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR)
                .withIndexConfig(VECTOR);
        assertSchemaCommand(
                index,
                new RelationshipVector(
                        NAME,
                        List.of(TYPE1, TYPE2),
                        PROPERTY1,
                        List.of(PROPERTY2, PROPERTY3),
                        AllIndexProviderDescriptors.DEFAULT_VECTOR_DESCRIPTOR,
                        IF_NOT_EXISTS,
                        VECTOR));
    }

    @Test
    void nodeUniqueness() {
        final var constraint = uniqueForSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID, PROPERTY2_ID));
        assertSchemaCommand(constraint, new NodeUniqueness(NAME, LABEL1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void relUniqueness() {
        final var constraint = uniqueForSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID, PROPERTY2_ID));
        assertSchemaCommand(
                constraint, new RelationshipUniqueness(NAME, TYPE1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void nodeKey() {
        final var constraint = keyForSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID, PROPERTY2_ID));
        assertSchemaCommand(constraint, new NodeKey(NAME, LABEL1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void relKey() {
        final var constraint = keyForSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID, PROPERTY2_ID));
        assertSchemaCommand(constraint, new RelationshipKey(NAME, TYPE1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS));
    }

    @Test
    void nodeExistence() {
        assertSchemaCommand(
                existsForLabel(false, LABEL1_ID, PROPERTY1_ID),
                new NodeExistence(NAME, LABEL1, PROPERTY1, false, IF_NOT_EXISTS));
        assertSchemaCommand(
                existsForLabel(true, LABEL1_ID, PROPERTY1_ID),
                new NodeExistence(NAME, LABEL1, PROPERTY1, true, IF_NOT_EXISTS));
    }

    @Test
    void relExistence() {
        assertSchemaCommand(
                existsForRelType(false, TYPE1_ID, PROPERTY1_ID),
                new RelationshipExistence(NAME, TYPE1, PROPERTY1, false, IF_NOT_EXISTS));
        assertSchemaCommand(
                existsForRelType(true, TYPE1_ID, PROPERTY1_ID),
                new RelationshipExistence(NAME, TYPE1, PROPERTY1, true, IF_NOT_EXISTS));
    }

    @Test
    void nodePropertyType() {
        final var allowedTypes = PropertyTypeSet.of(SchemaValueType.FLOAT);
        assertSchemaCommand(
                typeForSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID), allowedTypes, false),
                new NodePropertyType(NAME, LABEL1, PROPERTY1, allowedTypes, null, false, IF_NOT_EXISTS));
        assertSchemaCommand(
                typeForSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID), allowedTypes, true),
                new NodePropertyType(NAME, LABEL1, PROPERTY1, allowedTypes, null, true, IF_NOT_EXISTS));
    }

    @Test
    void relPropertyType() {
        final var allowedTypes = PropertyTypeSet.of(SchemaValueType.DURATION);
        assertSchemaCommand(
                typeForSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID), allowedTypes, false),
                new RelationshipPropertyType(NAME, TYPE1, PROPERTY1, allowedTypes, null, false, IF_NOT_EXISTS));
        assertSchemaCommand(
                typeForSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID), allowedTypes, true),
                new RelationshipPropertyType(NAME, TYPE1, PROPERTY1, allowedTypes, null, true, IF_NOT_EXISTS));
    }

    @Test
    void nodeLabelExistence() {
        assertSchemaCommand(
                nodeLabelExistenceForLabel(LABEL1_ID, LABEL2_ID),
                new NodeLabelExistence(NAME, LABEL1, LABEL2, IF_NOT_EXISTS));
    }

    @Test
    void relationshipEndpointLabel() {
        assertSchemaCommand(
                relationshipEndpointLabelForRelType(TYPE1_ID, LABEL1_ID, EndpointType.START),
                new RelationshipEndpointLabel(NAME, TYPE1, LABEL1, EndpointType.START, IF_NOT_EXISTS));
        assertSchemaCommand(
                relationshipEndpointLabelForRelType(TYPE1_ID, LABEL2_ID, EndpointType.END),
                new RelationshipEndpointLabel(NAME, TYPE1, LABEL2, EndpointType.END, IF_NOT_EXISTS));
    }

    @Test
    void multipleSchemas() {
        final var name1 = NAME + "1";
        final var name2 = NAME + "2";
        final var name3 = NAME + "3";
        final var name4 = NAME + "4";
        final var name5 = NAME + "5";

        final var index1 = IndexPrototype.forSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID))
                .withIndexType(IndexType.POINT)
                .withIndexProvider(AllIndexProviderDescriptors.POINT_DESCRIPTOR)
                .withIndexConfig(POINT)
                .withName(name1)
                .materialise(1);
        final var constraint1 = existsForRelType(false, TYPE1_ID, PROPERTY1_ID).withName(name2);
        final var index2 = IndexPrototype.forSchema(SchemaDescriptors.forRelType(TYPE1_ID, PROPERTY1_ID, PROPERTY2_ID))
                .withIndexType(IndexType.RANGE)
                .withIndexProvider(AllIndexProviderDescriptors.RANGE_DESCRIPTOR)
                .withName(name3)
                .materialise(2);
        final var constraint2 = uniqueForSchema(SchemaDescriptors.forLabel(LABEL1_ID, PROPERTY1_ID, PROPERTY2_ID))
                .withName(name4);
        final var constraint3 = existsForRelType(true, TYPE1_ID, PROPERTY2_ID).withName(name5);

        final var commands = SchemaCommandsFromDescriptors.convert(
                tokens, List.of(index1, index2, constraint1, constraint2, constraint3));
        assertThat(commands)
                .isEqualTo(List.of(
                        new NodePoint(name1, LABEL1, PROPERTY1, IF_NOT_EXISTS, POINT),
                        new RelationshipRange(name3, TYPE1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS),
                        new RelationshipExistence(name2, TYPE1, PROPERTY1, false, IF_NOT_EXISTS),
                        new NodeUniqueness(name4, LABEL1, List.of(PROPERTY1, PROPERTY2), IF_NOT_EXISTS),
                        new RelationshipExistence(name5, TYPE1, PROPERTY2, true, IF_NOT_EXISTS)));
    }

    private void assertSchemaCommand(IndexPrototype index, SchemaCommand expected) {
        assertThat(SchemaCommandsFromDescriptors.convert(
                        tokens, index.withName(NAME).materialise(ID)))
                .isEqualTo(expected);
    }

    private void assertSchemaCommand(ConstraintDescriptor constraint, SchemaCommand expected) {
        assertThat(SchemaCommandsFromDescriptors.convert(tokens, constraint.withName(NAME)))
                .isEqualTo(expected);
    }
}
