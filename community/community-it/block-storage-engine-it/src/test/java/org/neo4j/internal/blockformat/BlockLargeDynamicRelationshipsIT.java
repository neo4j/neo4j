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
import static org.neo4j.configuration.BlockStorageSettings.dynamic_relationships_record_max_units;
import static org.neo4j.internal.blockformat.BlockAnalysis.layout;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.internal.blockformat.BlockAnalysis.PartType;
import org.neo4j.internal.blockformat.BlockAnalysis.RecordType;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.values.storable.Values;

class BlockLargeDynamicRelationshipsIT extends BlockBaseIT {
    private boolean largeSize = true;

    @Override
    protected Map<Setting<?>, Object> settings() {
        var settings = super.settings();
        settings.put(
                dynamic_relationships_record_max_units,
                largeSize ? 64 : dynamic_relationships_record_max_units.defaultValue());
        return settings;
    }

    @Test
    void shouldWriteAndReadDynamicRelationshipsInLargerRecords() throws KernelException {
        // given
        int relationshipCount = 400;
        long nodeId;
        try (var ktx = beginKtx()) {
            nodeId = ktx.dataWrite().nodeCreate();
            int keyId = ktx.tokenWrite().propertyKeyGetOrCreateForName("key");
            for (int i = 0; i < relationshipCount; i++) {
                int relationshipType = ktx.tokenWrite()
                        .relationshipTypeGetOrCreateForName(
                                relationshipType(i % 4).name());
                long relationshipId = ktx.dataWrite().relationshipCreate(nodeId, relationshipType, nodeId);
                ktx.dataWrite().relationshipSetProperty(relationshipId, keyId, Values.intValue(i));
            }
            ktx.commit();
        }
        assertPhysicalLayout(nodeId, layout().add(PartType.RELATIONSHIPS, RecordType.XD));

        // when
        largeSize = false;
        restartDbms();

        // then
        try (var ktx = beginKtx()) {
            assertThat(countRelationships(ktx, nodeId, RelationshipSelection.ALL_RELATIONSHIPS))
                    .isEqualTo(relationshipCount);
        }

        // and when
        try (var ktx = beginKtx()) {
            int typeId = ktx.tokenWrite()
                    .relationshipTypeGetOrCreateForName(relationshipType(0).name());
            ktx.dataWrite().relationshipCreate(nodeId, typeId, nodeId);
            ktx.commit();
        }

        // then
        try (var ktx = beginKtx()) {
            assertThat(countRelationships(ktx, nodeId, RelationshipSelection.ALL_RELATIONSHIPS))
                    .isEqualTo(relationshipCount + 1);
        }
        assertPhysicalLayout(nodeId, layout().add(PartType.RELATIONSHIPS, RecordType.DENSE, RecordType.XD));
    }

    private void assertPhysicalLayout(long nodeId, BlockAnalysis.PhysicalLayout expectedLayout) {
        var analysis = new BlockAnalysis(blockDb.getDependencyResolver()
                .resolveDependency(BlockStorageEngine.class)
                .stores());
        assertThat(analysis.matchesPhysicalLayout(nodeId, expectedLayout)).isTrue();
    }

    private static RelationshipType relationshipType(int ordinal) {
        return RelationshipType.withName("T" + ordinal);
    }
}
