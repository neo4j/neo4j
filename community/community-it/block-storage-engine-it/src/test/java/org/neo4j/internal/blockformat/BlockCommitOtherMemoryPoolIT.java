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

import static java.time.Duration.ofHours;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.memory.MemoryGroup;
import org.neo4j.memory.MemoryPools;
import org.neo4j.memory.ScopedMemoryPool;

class BlockCommitOtherMemoryPoolIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("marker");
    private static final RelationshipType TYPE = RelationshipType.withName("connects");
    private static final int TRANSACTIONS = 50;
    private static final int NODES_PER_TRANSACTION = 10;

    @Override
    protected Map<Setting<?>, Object> settings() {
        var settings = super.settings();
        settings.put(GraphDatabaseSettings.check_point_interval_time, ofHours(5));
        settings.put(GraphDatabaseInternalSettings.id_controller_maintenance_interval, ofHours(5));
        return settings;
    }

    @Test
    void commitShouldNotAllocateFromOtherMemoryPool() {
        writeTransaction();

        ScopedMemoryPool otherPool = otherMemoryPoolOfBlockDatabase();
        long baselineHeap = otherPool.usedHeap();
        long baselineNative = otherPool.usedNative();

        for (int i = 0; i < TRANSACTIONS; i++) {
            writeTransaction();
        }

        assertThat(otherPool.usedHeap()).isEqualTo(baselineHeap);
        assertThat(otherPool.usedNative()).isEqualTo(baselineNative);

        long expectedNodes = (long) (TRANSACTIONS + 1) * (NODES_PER_TRANSACTION + 1);
        long nodes = execute(tx -> tx.getAllNodes().stream().count());
        assertThat(nodes).isEqualTo(expectedNodes);
    }

    private void writeTransaction() {
        run(tx -> {
            var previous = createNode(tx, LABEL);
            for (int i = 0; i < NODES_PER_TRANSACTION; i++) {
                var node = createNode(tx, LABEL);
                node.setProperty("name", "node-" + i);
                previous.createRelationshipTo(node, TYPE).setProperty("weight", i);
                previous = node;
            }
        });
    }

    private ScopedMemoryPool otherMemoryPoolOfBlockDatabase() {
        return dependencies.resolveDependency(MemoryPools.class).getPools().stream()
                .filter(pool -> pool.group() == MemoryGroup.OTHER)
                .findFirst()
                .orElseThrow()
                .getDatabasePools()
                .stream()
                .filter(pool -> DB_NAME.equals(pool.databaseName()))
                .findFirst()
                .orElseThrow();
    }
}
