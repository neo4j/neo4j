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

import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.BlockStatistics.Stats;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;

class BlockStatsIT extends BlockBaseIT {
    @Test
    void shouldCalculateStats() {
        // Given
        try (var tx = blockDb.beginTx()) {
            createRelationshipsBetween(tx.createNode(), tx.createNode(), 20);
            createRelationshipsBetween(tx.createNode(), tx.createNode(), 500);
            addProperties(tx.createNode(), 500);
            tx.commit();
        }

        // When
        var statistics = storageEngine().statistics();
        var nodeStats = statistics.gatherNodeStats(ProgressMonitorFactory.NONE);
        var relStats = statistics.gatherRelationshipStats(ProgressMonitorFactory.NONE);

        // Node stats
        assertStats(nodeStats, 5, 0, 21, 0);

        // Relationship stats
        assertStats(relStats, 5, 0, 2, 0);
        assertThat(relStats.numHasDense()).isEqualTo(2);
    }

    private void assertStats(Stats stats, int usedX1, int unusedX1, int usedXD, int unusedXD) {
        assertThat(stats.usedX1Records()).isEqualTo(usedX1);
        assertThat(stats.unusedX1Records()).isEqualTo(unusedX1);
        assertThat(stats.usedXDRecords()).isEqualTo(usedXD);
        assertThat(stats.unusedXDRecords()).isEqualTo(unusedXD);
    }
}
