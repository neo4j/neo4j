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
package org.neo4j.io.os;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.neo4j.io.os.CgroupMetricsAccessor.VALUE_UNAVAILABLE;

import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

@EnabledOnOs(OS.LINUX)
class CgroupMetricsAccessorTest {
    private static Stream<LongSupplier> longMetrics() {
        return Stream.of(
                CgroupMetricsAccessor::getCpuUsage,
                CgroupMetricsAccessor::getCpuUserUsage,
                CgroupMetricsAccessor::getCpuSystemUsage,
                CgroupMetricsAccessor::getCpuPeriod,
                CgroupMetricsAccessor::getCpuQuota,
                CgroupMetricsAccessor::getCpuShares,
                CgroupMetricsAccessor::getCpuNumPeriods,
                CgroupMetricsAccessor::getCpuNumThrottled,
                CgroupMetricsAccessor::getCpuThrottledTime,
                CgroupMetricsAccessor::getEffectiveCpuCount,
                CgroupMetricsAccessor::getMemoryFailCount,
                CgroupMetricsAccessor::getMemoryLimit,
                CgroupMetricsAccessor::getMemoryUsage,
                CgroupMetricsAccessor::getTcpMemoryUsage,
                CgroupMetricsAccessor::getMemoryAndSwapLimit,
                CgroupMetricsAccessor::getMemoryAndSwapUsage,
                CgroupMetricsAccessor::getMemorySoftLimit,
                CgroupMetricsAccessor::getPidsMax,
                CgroupMetricsAccessor::getPidsCurrent,
                CgroupMetricsAccessor::getBlkIOServiceCount,
                CgroupMetricsAccessor::getBlkIOServiced);
    }

    @Test
    void neverThrows() {
        assertThatCode(() -> {
                    CgroupMetricsAccessor.getProvider();
                    CgroupMetricsAccessor.isContainerized();
                    CgroupMetricsAccessor.getPerCpuUsage();
                    CgroupMetricsAccessor.getCpuSetCpus();
                    CgroupMetricsAccessor.getEffectiveCpuSetCpus();
                    CgroupMetricsAccessor.getCpuSetMems();
                    CgroupMetricsAccessor.getEffectiveCpuSetMems();
                    longMetrics().forEach(LongSupplier::getAsLong);
                })
                .doesNotThrowAnyException();
    }

    @Test
    void longValuesAreMeasurementsOrUnavailable() {
        longMetrics().forEach(metric -> assertThat(metric.getAsLong()).isGreaterThanOrEqualTo(VALUE_UNAVAILABLE));
    }

    @Test
    void arraysAreNeverNull() {
        assertThat(CgroupMetricsAccessor.getPerCpuUsage()).isNotNull();
        assertThat(CgroupMetricsAccessor.getCpuSetCpus()).isNotNull();
        assertThat(CgroupMetricsAccessor.getEffectiveCpuSetCpus()).isNotNull();
        assertThat(CgroupMetricsAccessor.getCpuSetMems()).isNotNull();
        assertThat(CgroupMetricsAccessor.getEffectiveCpuSetMems()).isNotNull();
    }

    @Test
    void exposesCgroupMetricsOnLinux() {
        assertThat(CgroupMetricsAccessor.getProvider()).isIn("cgroupv1", "cgroupv2");
        assertThat(CgroupMetricsAccessor.isAvailable()).isTrue();
        assertThat(CgroupMetricsAccessor.getEffectiveCpuCount()).isGreaterThan(0);
        assertThat(CgroupMetricsAccessor.getCpuUsage()).isGreaterThanOrEqualTo(0);
    }
}
