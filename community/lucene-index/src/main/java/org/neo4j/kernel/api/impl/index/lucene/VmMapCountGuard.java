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
package org.neo4j.kernel.api.impl.index.lucene;

import static org.neo4j.io.os.VmMapCountUtil.VALUE_UNAVAILABLE;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.neo4j.io.os.VmMapCountUtil;
import org.neo4j.kernel.api.impl.index.storage.DirectoryFactory;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.util.FeatureToggles;
import org.neo4j.util.VisibleForTesting;

/**
 * Decides, each time an index directory is opened, whether Lucene may mmap it or must use
 * NIO ({@code NIOFSDirectory}) instead. mmap is preferred, but every mapped file consumes at least one
 * mapping against the Linux {@code vm.max_map_count} budget, and running out of mappings often leads to
 * terrible things (read: incidents and post mortems). Once usage crosses the threshold fraction of the limit,
 * newly opened directories go NIO. The threshold comes from {@link LuceneSettings#lucene_map_count_threshold}.
 *
 * On platforms without the limit (anything but Linux), or when the current count cannot be determined,
 * this always permits mmap, i.e. behaviour is exactly as if the guard did not exist. The existing
 * {@code default_directory_factory} toggle still forces NIO unconditionally when set to false.
 */
public final class VmMapCountGuard {
    public static final double DEFAULT_THRESHOLD = 0.8;

    private static final long TTL_NANOS = TimeUnit.SECONDS.toNanos(10);

    private final LongSupplier maxMapCount;
    private final LongSupplier currentMapCount;
    private final double threshold;
    private final LongSupplier nanoClock;
    private final long ttlNanos;
    private final Consumer<String> warner;

    // The current-count probe reads all of /proc/self/maps, which is far too expensive to do for
    // every directory during a mass index-open burst, so the reading is cached for ttlNanos.
    private long cachedCount = VALUE_UNAVAILABLE;
    private long cachedAt;
    private boolean warned;

    /**
     * Logs the switch-over at WARN level, once per guard, when the threshold is crossed.
     */
    public VmMapCountGuard(double threshold, InternalLogProvider logProvider) {
        this(threshold, logProvider.getLog(VmMapCountGuard.class)::warn);
    }

    private VmMapCountGuard(double threshold, Consumer<String> warner) {
        this(
                VmMapCountUtil::getMaxMapCount,
                VmMapCountUtil::getCurrentMapCount,
                threshold,
                System::nanoTime,
                TTL_NANOS,
                warner);
    }

    @VisibleForTesting
    VmMapCountGuard(
            LongSupplier maxMapCount,
            LongSupplier currentMapCount,
            double threshold,
            LongSupplier nanoClock,
            long ttlNanos,
            Consumer<String> warner) {
        this.maxMapCount = maxMapCount;
        this.currentMapCount = currentMapCount;
        this.threshold = threshold;
        this.nanoClock = nanoClock;
        this.ttlNanos = ttlNanos;
        this.warner = warner;
    }

    public static boolean useNIOFS(VmMapCountGuard guard) {
        return !FeatureToggles.flag(DirectoryFactory.class, "default_directory_factory", true) || guard.pressureHigh();
    }

    private synchronized boolean pressureHigh() {
        long max = maxMapCount.getAsLong();
        if (max == VALUE_UNAVAILABLE) {
            return false;
        }
        long now = nanoClock.getAsLong();
        if (cachedCount == VALUE_UNAVAILABLE || now - cachedAt >= ttlNanos) {
            cachedCount = currentMapCount.getAsLong();
            cachedAt = now;
        }
        if (cachedCount == VALUE_UNAVAILABLE || cachedCount < threshold * max) {
            return false;
        }
        if (!warned) {
            warned = true;
            warner.accept("Memory map count "
                    + cachedCount + " has reached " + Math.round(threshold * 100) + "% of vm.max_map_count (" + max
                    + "); opening new Lucene index directories with NIOFSDirectory instead of mmap to avoid"
                    + " running out of memory mappings.");
        }
        return true;
    }
}
