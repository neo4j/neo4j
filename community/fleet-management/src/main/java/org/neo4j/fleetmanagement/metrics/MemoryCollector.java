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

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.List;
import java.util.Map;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.neo4j.fleetmanagement.communication.model.DataPoint;
import org.neo4j.io.os.OsBeanUtil;

public class MemoryCollector implements ICollector {

    public enum MetricNames {
        HEAP_USED("fleet_management_heap_used"),
        HEAP_COMMITTED("fleet_management_heap_committed"),
        NON_HEAP_USED("fleet_management_non_heap_used"),
        TOTAL_HEAP("fleet_management_total_heap"),
        TOTAL_MEMORY("fleet_management_total_memory"),
        MEMORY_USED("fleet_management_memory_used"),
        MEMORY_FREE("fleet_management_memory_free"),
        SWAP_USED("fleet_management_swap_used"),
        SWAP_TOTAL("fleet_management_swap_total");

        public final String metricName;

        MetricNames(String metricName) {
            this.metricName = metricName;
        }
    }

    interface OsMemory {
        long freeMemory();

        long totalSwapSpace();

        long freeSwapSpace();
    }

    private static final OsMemory OS_MEMORY = new OsMemory() {
        @Override
        public long freeMemory() {
            return OsBeanUtil.getFreeMemory();
        }

        @Override
        public long totalSwapSpace() {
            return OsBeanUtil.getTotalSwapSpace();
        }

        @Override
        public long freeSwapSpace() {
            return OsBeanUtil.getFreeSwapSpace();
        }
    };

    private final MemoryMXBean memoryMXBean;
    private final MBeanServer mBeanServer;
    private final OsMemory osMemory;

    public MemoryCollector() {
        this(ManagementFactory.getMemoryMXBean(), ManagementFactory.getPlatformMBeanServer(), OS_MEMORY);
    }

    MemoryCollector(MemoryMXBean memoryMXBean, MBeanServer mBeanServer, OsMemory osMemory) {
        this.memoryMXBean = memoryMXBean;
        this.mBeanServer = mBeanServer;
        this.osMemory = osMemory;
    }

    @Override
    public void start() {}

    @Override
    public void collect(Map<String, List<DataPoint>> data) {
        var heap = this.memoryMXBean.getHeapMemoryUsage().getUsed();
        var heapCommitted = this.memoryMXBean.getHeapMemoryUsage().getCommitted();
        var nonHeap = this.memoryMXBean.getNonHeapMemoryUsage().getUsed();
        var totalHeap = this.memoryMXBean.getHeapMemoryUsage().getMax();

        data.put(MetricNames.HEAP_USED.metricName, List.of(new DataPoint(heap)));
        data.put(MetricNames.HEAP_COMMITTED.metricName, List.of(new DataPoint(heapCommitted)));
        data.put(MetricNames.NON_HEAP_USED.metricName, List.of(new DataPoint(nonHeap)));
        data.put(MetricNames.TOTAL_HEAP.metricName, List.of(new DataPoint(totalHeap)));

        var jvmMemory = Runtime.getRuntime().totalMemory();

        long totalMemory;
        try {
            var osBean = new ObjectName("java.lang:type=OperatingSystem");
            var attribute = mBeanServer.getAttribute(osBean, "TotalPhysicalMemorySize");
            totalMemory = Long.parseLong(attribute.toString());
        } catch (Exception e) {
            System.out.println("Error getting total physical memory: " + e.getMessage());
            totalMemory = jvmMemory;
        }

        var usedMemory = jvmMemory - Runtime.getRuntime().freeMemory();

        data.put(MetricNames.TOTAL_MEMORY.metricName, List.of(new DataPoint(totalMemory)));
        data.put(MetricNames.MEMORY_USED.metricName, List.of(new DataPoint(usedMemory)));

        var freeMemory = osMemory.freeMemory();
        if (freeMemory >= 0) {
            data.put(MetricNames.MEMORY_FREE.metricName, List.of(new DataPoint(freeMemory)));
        }

        var totalSwap = osMemory.totalSwapSpace();
        if (totalSwap >= 0) {
            data.put(MetricNames.SWAP_TOTAL.metricName, List.of(new DataPoint(totalSwap)));
        }

        var freeSwap = osMemory.freeSwapSpace();
        if (totalSwap >= 0 && freeSwap >= 0) {
            data.put(MetricNames.SWAP_USED.metricName, List.of(new DataPoint(Math.max(0, totalSwap - freeSwap))));
        }
    }
}
