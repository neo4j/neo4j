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
package org.neo4j.fleetmanagement.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.junit.jupiter.api.Test;
import org.neo4j.fleetmanagement.communication.model.DataPoint;

class MemoryCollectorTest {
    private static final long HEAP_USED = 10;
    private static final long HEAP_COMMITTED = 20;
    private static final long HEAP_MAX = 30;
    private static final long NON_HEAP_USED = 5;
    private static final long TOTAL_MEMORY = 1000;

    @Test
    void collectsHeapAndOsMemoryMetrics() throws Exception {
        var collector = new MemoryCollector(memoryMXBean(), mBeanServer(TOTAL_MEMORY), osMemory(400, 100, 40));
        Map<String, List<DataPoint>> data = new HashMap<>();

        collector.collect(data);

        assertThat(data)
                .containsEntry(MemoryCollector.MetricNames.HEAP_USED.metricName, List.of(new DataPoint(HEAP_USED)))
                .containsEntry(
                        MemoryCollector.MetricNames.HEAP_COMMITTED.metricName, List.of(new DataPoint(HEAP_COMMITTED)))
                .containsEntry(
                        MemoryCollector.MetricNames.NON_HEAP_USED.metricName, List.of(new DataPoint(NON_HEAP_USED)))
                .containsEntry(MemoryCollector.MetricNames.TOTAL_HEAP.metricName, List.of(new DataPoint(HEAP_MAX)))
                .containsEntry(
                        MemoryCollector.MetricNames.TOTAL_MEMORY.metricName, List.of(new DataPoint(TOTAL_MEMORY)))
                .containsEntry(MemoryCollector.MetricNames.MEMORY_FREE.metricName, List.of(new DataPoint(400L)))
                .containsEntry(MemoryCollector.MetricNames.SWAP_TOTAL.metricName, List.of(new DataPoint(100L)))
                .containsEntry(MemoryCollector.MetricNames.SWAP_USED.metricName, List.of(new DataPoint(60L)));
    }

    @Test
    void skipsUnavailableOsValues() throws Exception {
        var collector = new MemoryCollector(memoryMXBean(), mBeanServer(TOTAL_MEMORY), osMemory(-1, -1, -1));
        Map<String, List<DataPoint>> data = new HashMap<>();

        collector.collect(data);

        assertThat(data)
                .doesNotContainKeys(
                        MemoryCollector.MetricNames.MEMORY_FREE.metricName,
                        MemoryCollector.MetricNames.SWAP_USED.metricName,
                        MemoryCollector.MetricNames.SWAP_TOTAL.metricName);
    }

    private static MemoryMXBean memoryMXBean() {
        var memoryMXBean = mock(MemoryMXBean.class);
        when(memoryMXBean.getHeapMemoryUsage()).thenReturn(new MemoryUsage(0, HEAP_USED, HEAP_COMMITTED, HEAP_MAX));
        when(memoryMXBean.getNonHeapMemoryUsage()).thenReturn(new MemoryUsage(0, NON_HEAP_USED, NON_HEAP_USED, -1));
        return memoryMXBean;
    }

    private static MBeanServer mBeanServer(long totalMemory) throws Exception {
        var mBeanServer = mock(MBeanServer.class);
        when(mBeanServer.getAttribute(any(ObjectName.class), eq("TotalPhysicalMemorySize")))
                .thenReturn(totalMemory);
        return mBeanServer;
    }

    private static MemoryCollector.OsMemory osMemory(long freeMemory, long totalSwap, long freeSwap) {
        return new MemoryCollector.OsMemory() {
            @Override
            public long freeMemory() {
                return freeMemory;
            }

            @Override
            public long totalSwapSpace() {
                return totalSwap;
            }

            @Override
            public long freeSwapSpace() {
                return freeSwap;
            }
        };
    }
}
