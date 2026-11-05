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
package org.neo4j.importer;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.internal.schema.constraints.SchemaValueType.INTEGER;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.cypher.internal.CypherVersion;
import org.neo4j.cypher.internal.schema.SchemaCommandConverter;
import org.neo4j.importer.SchemaCommandReader.ReaderConfig;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodePropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipPropertyType;
import org.neo4j.internal.schema.SchemaCommand.SchemaCommandReaderException;
import org.neo4j.internal.schema.constraints.DefaultValue;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.values.storable.Values;

class SchemaCommandsBuilderTest {

    @Test
    void acceptsDefaultValueMatchingPropertyTypes() {
        assertThatCode(() -> SchemaCommandsBuilder.validateTypeConstraintDefaults(
                        List.of(nodeTypeConstraint(new DefaultValue.Constant(Values.longValue(42))))))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsNodeDefaultValueNotMatchingPropertyTypes() {
        assertThatThrownBy(() -> SchemaCommandsBuilder.validateTypeConstraintDefaults(
                        List.of(nodeTypeConstraint(new DefaultValue.Constant(Values.stringValue("abc"))))))
                .isInstanceOf(SchemaCommandReaderException.class)
                .hasMessageContaining("Default value for property 'prop'")
                .hasMessageContaining("INTEGER");
    }

    @Test
    void rejectsRelationshipDefaultValueNotMatchingPropertyTypes() {
        assertThatThrownBy(() -> SchemaCommandsBuilder.validateTypeConstraintDefaults(
                        List.of(relationshipTypeConstraint(new DefaultValue.Constant(Values.stringValue("abc"))))))
                .isInstanceOf(SchemaCommandReaderException.class)
                .hasMessageContaining("Default value for property 'p'")
                .hasMessageContaining("INTEGER");
    }

    @Test
    void rejectsDefaultValueNotMatchingPropertyTypesAddedByGraphType() {
        var graphType = new SchemaCommand.GraphType(
                Set.of(nodeTypeConstraint(new DefaultValue.Constant(Values.stringValue("abc")))),
                Set.of(),
                SchemaCommand.GraphType.Operation.ADD);

        assertThatThrownBy(() -> SchemaCommandsBuilder.validateTypeConstraintDefaults(List.of(graphType)))
                .isInstanceOf(SchemaCommandReaderException.class)
                .hasMessageContaining("Default value for property 'prop'")
                .hasMessageContaining("INTEGER");
    }

    @Test
    void buildRejectsDefaultNodeValueNotMatchingPropertyTypes() {
        var command = nodeTypeConstraint(new DefaultValue.Constant(Values.stringValue("abc")));
        var converter = mock(SchemaCommandConverter.class);
        when(converter.apply(any(), any(), any())).thenReturn(command);

        var builder = new SchemaCommandsBuilder(ReaderConfig.forTesting(true, true, Config.defaults()), converter)
                .withCommand(null, CypherVersion.Cypher5);

        assertThatThrownBy(builder::build)
                .isInstanceOf(SchemaCommandReaderException.class)
                .hasMessageContaining("Default value for property 'prop'")
                .hasMessageContaining("INTEGER");
    }

    @Test
    void buildRejectsDefaultRelationshipValueNotMatchingPropertyTypes() {
        var command = relationshipTypeConstraint(new DefaultValue.Constant(Values.stringValue("abc")));
        var converter = mock(SchemaCommandConverter.class);
        when(converter.apply(any(), any(), any())).thenReturn(command);

        var builder = new SchemaCommandsBuilder(ReaderConfig.forTesting(true, true, Config.defaults()), converter)
                .withCommand(null, CypherVersion.Cypher5);

        assertThatThrownBy(builder::build)
                .isInstanceOf(SchemaCommandReaderException.class)
                .hasMessageContaining("Default value for property 'p'")
                .hasMessageContaining("INTEGER");
    }

    private static NodePropertyType nodeTypeConstraint(DefaultValue defaultValue) {
        return new NodePropertyType("badNode", "L", "prop", PropertyTypeSet.of(INTEGER), defaultValue, true, false);
    }

    private static RelationshipPropertyType relationshipTypeConstraint(DefaultValue defaultValue) {
        return new RelationshipPropertyType("badRel", "T", "p", PropertyTypeSet.of(INTEGER), defaultValue, true, false);
    }
}
