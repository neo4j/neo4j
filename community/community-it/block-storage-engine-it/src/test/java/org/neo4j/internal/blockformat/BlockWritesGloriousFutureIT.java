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
package org.neo4j.internal.blockformat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.latest_kernel_version;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.latest_runtime_version;
import static org.neo4j.values.storable.RandomValues.newConfigurationBuilder;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.junit.jupiter.api.Test;
import org.neo4j.dbms.database.DbmsRuntimeVersion;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueType;

class BlockWritesGloriousFutureIT extends BlockBaseIT {
    @Override
    protected Map<Setting<?>, Object> settings() {
        Map<Setting<?>, Object> settings = super.settings();
        settings.put(latest_runtime_version, DbmsRuntimeVersion.GLORIOUS_FUTURE.getVersion());
        settings.put(latest_kernel_version, KernelVersion.GLORIOUS_FUTURE.version());
        return settings;
    }

    @Override
    protected void configure(TestDatabaseManagementServiceBuilder builder) {}

    @Test
    void shouldWriteAndReadEntitiesWithPropertiesOfAllTypes() throws KernelException {
        // given
        random.withConfiguration(
                        newConfigurationBuilder().maxVectorDimensions(100).build())
                .reset();
        var label = Label.label("Label");
        var key = "key";
        var relationshipType = RelationshipType.withName("RELATIONSHIP");
        try (var tx = blockDb.beginTx()) {
            tx.schema().indexFor(label).on(key).create();
            tx.commit();
        }
        try (var tx = blockDb.beginTx()) {
            tx.schema().awaitIndexesOnline(1, TimeUnit.MINUTES);
        }

        // when
        MutableLongObjectMap<Value> nodeValues = LongObjectMaps.mutable.empty();
        MutableLongObjectMap<Value> relationshipValues = LongObjectMaps.mutable.empty();
        int labelId;
        int propertyKeyId;
        int relationshipTypeId;
        try (var tx = blockDb.beginTransaction()) {
            var ktx = tx.kernelTransaction();
            labelId = ktx.tokenWrite().labelGetOrCreateForName(label.name());
            propertyKeyId = ktx.tokenWrite().propertyKeyGetOrCreateForName(key);
            relationshipTypeId = ktx.tokenWrite().relationshipTypeGetOrCreateForName(relationshipType.name());
            var dataWrite = ktx.dataWrite();
            for (var type : ValueType.ALL_TYPES) {
                // create node
                long nodeId = dataWrite.nodeCreateWithLabels(new int[] {labelId});
                var nodeValue = random.nextValue(type);
                dataWrite.nodeSetProperty(nodeId, propertyKeyId, nodeValue);

                // create relationship
                long relationshipId = dataWrite.relationshipCreate(nodeId, relationshipTypeId, nodeId);
                var relationshipValue = random.nextValue(type);
                dataWrite.relationshipSetProperty(relationshipId, propertyKeyId, relationshipValue);
                nodeValues.put(nodeId, nodeValue);
                relationshipValues.put(relationshipId, relationshipValue);
            }
            tx.commit();
        }

        // then
        try (var tx = blockDb.beginTransaction()) {
            var ktx = tx.kernelTransaction();
            var nodeCursor = ktx.ambientNodeCursor();
            var propertyCursor = ktx.ambientPropertyCursor();
            var relationshipCursor = ktx.ambientRelationshipCursor();
            var dataRead = ktx.dataRead();
            // assert nodes
            for (var expected : nodeValues.keyValuesView()) {
                dataRead.singleNode(expected.getOne(), nodeCursor);
                assertThat(nodeCursor.next()).isTrue();
                assertThat(nodeCursor.labels().all()).isEqualTo(new int[] {labelId});
                nodeCursor.properties(propertyCursor);
                assertThat(propertyCursor.next()).isTrue();
                assertThat(propertyCursor.propertyKey()).isEqualTo(propertyKeyId);
                assertThat(propertyCursor.propertyValue()).isEqualTo(expected.getTwo());
            }

            // assert relationships
            for (var expected : relationshipValues.keyValuesView()) {
                dataRead.singleRelationship(expected.getOne(), relationshipCursor);
                assertThat(relationshipCursor.next()).isTrue();
                assertThat(relationshipCursor.type()).isEqualTo(relationshipTypeId);
                relationshipCursor.properties(propertyCursor);
                assertThat(propertyCursor.next()).isTrue();
                assertThat(propertyCursor.propertyKey()).isEqualTo(propertyKeyId);
                assertThat(propertyCursor.propertyValue()).isEqualTo(expected.getTwo());
            }
        }
    }
}
