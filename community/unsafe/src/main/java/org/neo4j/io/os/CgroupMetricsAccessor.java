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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_LONG_ARRAY;

import java.lang.reflect.Method;

public final class CgroupMetricsAccessor {
    public static final long VALUE_UNAVAILABLE = -1;
    private static final String METRICS_CONTAINER_CLASS = "jdk.internal.platform.Container";

    private static final Object metrics;
    private static final Method getProviderMethod;
    private static final Method isContainerizedMethod;
    private static final Method getCpuUsageMethod;
    private static final Method getPerCpuUsageMethod;
    private static final Method getCpuUserUsageMethod;
    private static final Method getCpuSystemUsageMethod;
    private static final Method getCpuPeriodMethod;
    private static final Method getCpuQuotaMethod;
    private static final Method getCpuSharesMethod;
    private static final Method getCpuNumPeriodsMethod;
    private static final Method getCpuNumThrottledMethod;
    private static final Method getCpuThrottledTimeMethod;
    private static final Method getEffectiveCpuCountMethod;
    private static final Method getCpuSetCpusMethod;
    private static final Method getEffectiveCpuSetCpusMethod;
    private static final Method getCpuSetMemsMethod;
    private static final Method getEffectiveCpuSetMemsMethod;
    private static final Method getMemoryFailCountMethod;
    private static final Method getMemoryLimitMethod;
    private static final Method getMemoryUsageMethod;
    private static final Method getTcpMemoryUsageMethod;
    private static final Method getMemoryAndSwapLimitMethod;
    private static final Method getMemoryAndSwapUsageMethod;
    private static final Method getMemorySoftLimitMethod;
    private static final Method getPidsMaxMethod;
    private static final Method getPidsCurrentMethod;
    private static final Method getBlkIOServiceCountMethod;
    private static final Method getBlkIOServicedMethod;

    static {
        metrics = lookupMetrics();
        getProviderMethod = findMetricsMethod("getProvider");
        isContainerizedMethod = findMetricsMethod("isContainerized");
        getCpuUsageMethod = findMetricsMethod("getCpuUsage");
        getPerCpuUsageMethod = findMetricsMethod("getPerCpuUsage");
        getCpuUserUsageMethod = findMetricsMethod("getCpuUserUsage");
        getCpuSystemUsageMethod = findMetricsMethod("getCpuSystemUsage");
        getCpuPeriodMethod = findMetricsMethod("getCpuPeriod");
        getCpuQuotaMethod = findMetricsMethod("getCpuQuota");
        getCpuSharesMethod = findMetricsMethod("getCpuShares");
        getCpuNumPeriodsMethod = findMetricsMethod("getCpuNumPeriods");
        getCpuNumThrottledMethod = findMetricsMethod("getCpuNumThrottled");
        getCpuThrottledTimeMethod = findMetricsMethod("getCpuThrottledTime");
        getEffectiveCpuCountMethod = findMetricsMethod("getEffectiveCpuCount");
        getCpuSetCpusMethod = findMetricsMethod("getCpuSetCpus");
        getEffectiveCpuSetCpusMethod = findMetricsMethod("getEffectiveCpuSetCpus");
        getCpuSetMemsMethod = findMetricsMethod("getCpuSetMems");
        getEffectiveCpuSetMemsMethod = findMetricsMethod("getEffectiveCpuSetMems");
        getMemoryFailCountMethod = findMetricsMethod("getMemoryFailCount");
        getMemoryLimitMethod = findMetricsMethod("getMemoryLimit");
        getMemoryUsageMethod = findMetricsMethod("getMemoryUsage");
        getTcpMemoryUsageMethod = findMetricsMethod("getTcpMemoryUsage");
        getMemoryAndSwapLimitMethod = findMetricsMethod("getMemoryAndSwapLimit");
        getMemoryAndSwapUsageMethod = findMetricsMethod("getMemoryAndSwapUsage");
        getMemorySoftLimitMethod = findMetricsMethod("getMemorySoftLimit");
        getPidsMaxMethod = findMetricsMethod("getPidsMax");
        getPidsCurrentMethod = findMetricsMethod("getPidsCurrent");
        getBlkIOServiceCountMethod = findMetricsMethod("getBlkIOServiceCount");
        getBlkIOServicedMethod = findMetricsMethod("getBlkIOServiced");
    }

    private CgroupMetricsAccessor() {
        throw new AssertionError("Not for instantiation!");
    }

    public static String getProvider() {
        return invokeToString(getProviderMethod);
    }

    public static boolean isContainerized() {
        return invokeToBoolean(isContainerizedMethod);
    }

    public static boolean isAvailable() {
        return getEffectiveCpuCount() > 0;
    }

    public static long getCpuUsage() {
        return invokeToLong(getCpuUsageMethod);
    }

    public static long[] getPerCpuUsage() {
        return invokeToLongArray(getPerCpuUsageMethod);
    }

    public static long getCpuUserUsage() {
        return invokeToLong(getCpuUserUsageMethod);
    }

    public static long getCpuSystemUsage() {
        return invokeToLong(getCpuSystemUsageMethod);
    }

    public static long getCpuPeriod() {
        return invokeToLong(getCpuPeriodMethod);
    }

    public static long getCpuQuota() {
        return invokeToLong(getCpuQuotaMethod);
    }

    public static long getCpuShares() {
        return invokeToLong(getCpuSharesMethod);
    }

    public static long getCpuNumPeriods() {
        return invokeToLong(getCpuNumPeriodsMethod);
    }

    public static long getCpuNumThrottled() {
        return invokeToLong(getCpuNumThrottledMethod);
    }

    public static long getCpuThrottledTime() {
        return invokeToLong(getCpuThrottledTimeMethod);
    }

    public static long getEffectiveCpuCount() {
        return invokeToLong(getEffectiveCpuCountMethod);
    }

    public static int[] getCpuSetCpus() {
        return invokeToIntArray(getCpuSetCpusMethod);
    }

    public static int[] getEffectiveCpuSetCpus() {
        return invokeToIntArray(getEffectiveCpuSetCpusMethod);
    }

    public static int[] getCpuSetMems() {
        return invokeToIntArray(getCpuSetMemsMethod);
    }

    public static int[] getEffectiveCpuSetMems() {
        return invokeToIntArray(getEffectiveCpuSetMemsMethod);
    }

    public static long getMemoryFailCount() {
        return invokeToLong(getMemoryFailCountMethod);
    }

    public static long getMemoryLimit() {
        return invokeToLong(getMemoryLimitMethod);
    }

    public static long getMemoryUsage() {
        return invokeToLong(getMemoryUsageMethod);
    }

    public static long getTcpMemoryUsage() {
        return invokeToLong(getTcpMemoryUsageMethod);
    }

    public static long getMemoryAndSwapLimit() {
        return invokeToLong(getMemoryAndSwapLimitMethod);
    }

    public static long getMemoryAndSwapUsage() {
        return invokeToLong(getMemoryAndSwapUsageMethod);
    }

    public static long getMemorySoftLimit() {
        return invokeToLong(getMemorySoftLimitMethod);
    }

    public static long getPidsMax() {
        return invokeToLong(getPidsMaxMethod);
    }

    public static long getPidsCurrent() {
        return invokeToLong(getPidsCurrentMethod);
    }

    public static long getBlkIOServiceCount() {
        return invokeToLong(getBlkIOServiceCountMethod);
    }

    public static long getBlkIOServiced() {
        return invokeToLong(getBlkIOServicedMethod);
    }

    private static Object lookupMetrics() {
        try {
            return Class.forName(METRICS_CONTAINER_CLASS).getMethod("metrics").invoke(null);
        } catch (Throwable t) {
            return null;
        }
    }

    private static Method findMetricsMethod(String methodName) {
        try {
            return metrics == null ? null : metrics.getClass().getMethod(methodName);
        } catch (Throwable t) {
            return null;
        }
    }

    private static Object invoke(Method method) throws ReflectiveOperationException {
        return method == null ? null : method.invoke(metrics);
    }

    private static long invokeToLong(Method method) {
        try {
            Object value = invoke(method);
            if (value == null) {
                return VALUE_UNAVAILABLE;
            }
            long longValue = ((Number) value).longValue();
            return longValue < 0 ? VALUE_UNAVAILABLE : longValue;
        } catch (Throwable t) {
            return VALUE_UNAVAILABLE;
        }
    }

    private static boolean invokeToBoolean(Method method) {
        try {
            Object value = invoke(method);
            return value != null && (Boolean) value;
        } catch (Throwable t) {
            return false;
        }
    }

    private static String invokeToString(Method method) {
        try {
            Object value = invoke(method);
            return value == null ? null : value.toString();
        } catch (Throwable t) {
            return null;
        }
    }

    private static int[] invokeToIntArray(Method method) {
        try {
            Object value = invoke(method);
            return value == null ? EMPTY_INT_ARRAY : ((int[]) value).clone();
        } catch (Throwable t) {
            return EMPTY_INT_ARRAY;
        }
    }

    private static long[] invokeToLongArray(Method method) {
        try {
            Object value = invoke(method);
            return value == null ? EMPTY_LONG_ARRAY : ((long[]) value).clone();
        } catch (Throwable t) {
            return EMPTY_LONG_ARRAY;
        }
    }
}
