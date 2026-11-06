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

import static org.neo4j.configuration.GraphDatabaseInternalSettings.latest_kernel_version;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.latest_runtime_version;

import org.neo4j.configuration.Config;
import org.neo4j.dbms.database.DbmsRuntimeVersion;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.blockformat.VectorStore;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.logging.Level;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;

class BlockConsistencyCheckerGloriousFutureIT extends BlockGraphDataConsistencyCheckerBaseIT {
    @Override
    Config.Builder configure(Config.Builder builder) {
        return super.configure(builder)
                .set(latest_runtime_version, DbmsRuntimeVersion.GLORIOUS_FUTURE.getVersion())
                .set(latest_kernel_version, KernelVersion.GLORIOUS_FUTURE.version());
    }

    @ConsistentDatabaseTest
    final void coupleOfNodesAndRelationshipsWithLabelsAndProperties() throws KernelException {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                int i = 0;
                int propertyKeyId = tx.tokenWrite().propertyKeyGetOrCreateForName("key");
                for (var type : ValueType.ALL_TYPES) {
                    // Node
                    int labelId = tx.tokenWrite().labelGetOrCreateForName("Label" + i++);
                    long nodeId = tx.dataWrite().nodeCreateWithLabels(new int[] {labelId});
                    tx.dataWrite().nodeSetProperty(nodeId, propertyKeyId, random.nextValue(type));

                    // Relationship
                    int relationshipTypeId = tx.tokenWrite().relationshipTypeGetOrCreateForName("RelType" + i++);
                    long relationshipId = tx.dataWrite().relationshipCreate(nodeId, relationshipTypeId, nodeId);
                    tx.dataWrite().relationshipSetProperty(relationshipId, propertyKeyId, random.nextValue(type));
                }
                tx.commit();
            }
        }
    }

    @InconsistentDatabaseTest
    final void nodeVectorArrayContainingInvalidVectors() throws Exception {
        long nodeId;
        try (var context = new Context()) {
            VectorArray vectorArray = (VectorArray) random.nextValue(ValueType.VECTOR_ARRAY);
            try (var tx = context.beginKtx()) {
                int propertyKeyId = tx.tokenWrite().propertyKeyGetOrCreateForName("key");
                nodeId = tx.dataWrite().nodeCreate();
                tx.dataWrite().nodeSetProperty(nodeId, propertyKeyId, vectorArray);
                tx.commit();
            }

            // now go and manually delete one of the vector records
            VectorValue oneOfTheVectors = vectorArray.value(random.nextInt(vectorArray.intSize()));
            VectorStore vectorStore =
                    context.stores().vectorStores.get(oneOfTheVectors.coordinateType(), oneOfTheVectors.dimensions());
            try (var cursor = vectorStore.openWriteCursor(CursorContext.NULL_CONTEXT)) {
                vectorStore.delete(0, IdUpdateListener.DIRECT, CursorContext.NULL_CONTEXT, cursor);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    BlockConsistencyChecker.StoreType.VECTOR.name(),
                                    "is not valid for",
                                    BlockConsistencyChecker.EntityType.NODE.x1WithId(nodeId)));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipVectorArrayContainingInvalidVectors() throws Exception {
        long relationshipId;
        try (var context = new Context()) {
            VectorArray vectorArray = (VectorArray) random.nextValue(ValueType.VECTOR_ARRAY);
            try (var tx = context.beginKtx()) {
                int propertyKeyId = tx.tokenWrite().propertyKeyGetOrCreateForName("key");
                long nodeId = tx.dataWrite().nodeCreate();
                int relationshipTypeId = tx.tokenWrite().relationshipTypeGetOrCreateForName("RelType");
                relationshipId = tx.dataWrite().relationshipCreate(nodeId, relationshipTypeId, nodeId);
                tx.dataWrite().relationshipSetProperty(relationshipId, propertyKeyId, vectorArray);
                tx.commit();
            }

            // now go and manually delete one of the vector records
            VectorValue oneOfTheVectors = vectorArray.value(random.nextInt(vectorArray.intSize()));
            VectorStore vectorStore =
                    context.stores().vectorStores.get(oneOfTheVectors.coordinateType(), oneOfTheVectors.dimensions());
            try (var cursor = vectorStore.openWriteCursor(CursorContext.NULL_CONTEXT)) {
                vectorStore.delete(0, IdUpdateListener.DIRECT, CursorContext.NULL_CONTEXT, cursor);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    BlockConsistencyChecker.StoreType.VECTOR.name(),
                                    "is not valid for",
                                    BlockConsistencyChecker.EntityType.RELATIONSHIP.withId(relationshipId)));
        }
    }
}
