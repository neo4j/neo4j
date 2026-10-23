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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.neo4j.io.os.VmMapCountUtil.VALUE_UNAVAILABLE;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.neo4j.configuration.Config;
import org.neo4j.io.os.VmMapCountUtil;
import org.neo4j.kernel.api.impl.index.storage.DirectoryFactory;
import org.neo4j.util.FeatureToggles;

@Isolated
class VmMapCountGuardTest {
    private static final long TTL_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final long MAX = 1000;

    private final AtomicLong current = new AtomicLong();
    private final AtomicLong probeCalls = new AtomicLong();
    private final AtomicLong nanoTime = new AtomicLong();
    private final List<String> warnings = new ArrayList<>();

    private final VmMapCountGuard guard = new VmMapCountGuard(
            () -> MAX,
            () -> {
                probeCalls.incrementAndGet();
                return current.get();
            },
            0.8,
            nanoTime::get,
            TTL_NANOS,
            warnings::add);

    @AfterEach
    void clearToggles() {
        FeatureToggles.clear(DirectoryFactory.class, "default_directory_factory");
    }

    @Test
    void shouldPermitMmapWhenBelowThreshold() {
        current.set(799);
        assertThat(VmMapCountGuard.useNIOFS(guard)).isFalse();
        assertThat(warnings).isEmpty();
    }

    @Test
    void shouldSwitchToNiofsWhenThresholdIsReached() {
        current.set(800);
        assertThat(VmMapCountGuard.useNIOFS(guard)).isTrue();
        assertThat(warnings).hasSize(1);
    }

    @Test
    void shouldOnlyWarnOnce() {
        current.set(900);
        VmMapCountGuard.useNIOFS(guard);
        VmMapCountGuard.useNIOFS(guard);
        nanoTime.addAndGet(TTL_NANOS);
        VmMapCountGuard.useNIOFS(guard);
        assertThat(warnings).hasSize(1);
    }

    @Test
    void shouldPermitMmapWhenLimitDoesNotExist() {
        VmMapCountGuard noLimit = new VmMapCountGuard(
                () -> VALUE_UNAVAILABLE,
                () -> fail("must not probe when the limit does not exist"),
                0.8,
                nanoTime::get,
                TTL_NANOS,
                warnings::add);
        assertThat(VmMapCountGuard.useNIOFS(noLimit)).isFalse();
        assertThat(warnings).isEmpty();
    }

    @Test
    void shouldPermitMmapWhenCurrentCountCannotBeRead() {
        VmMapCountGuard uncountable =
                new VmMapCountGuard(() -> MAX, () -> VALUE_UNAVAILABLE, 0.8, nanoTime::get, TTL_NANOS, warnings::add);
        assertThat(VmMapCountGuard.useNIOFS(uncountable)).isFalse();
        assertThat(warnings).isEmpty();
    }

    @Test
    void shouldCacheCurrentCountForTheTtl() {
        current.set(100);
        VmMapCountGuard.useNIOFS(guard);
        VmMapCountGuard.useNIOFS(guard);
        assertThat(probeCalls).hasValue(1);

        nanoTime.addAndGet(TTL_NANOS);
        VmMapCountGuard.useNIOFS(guard);
        assertThat(probeCalls).hasValue(2);
    }

    @Test
    void shouldDefaultToTheConfiguredThreshold() {
        assertThat(Config.defaults().get(LuceneSettings.lucene_map_count_threshold))
                .isEqualTo(VmMapCountGuard.DEFAULT_THRESHOLD);
    }

    @Test
    void shouldKeepHonouringTheExplicitToggle() {
        FeatureToggles.set(DirectoryFactory.class, "default_directory_factory", false);
        assertThat(VmMapCountGuard.useNIOFS(guard)).isTrue();
    }

    @Test
    void shouldPermitMmapWithDefaultToggleAndRealProbe() {
        VmMapCountGuard hugeLimit = new VmMapCountGuard(
                () -> Long.MAX_VALUE, VmMapCountUtil::getCurrentMapCount, 0.8, nanoTime::get, TTL_NANOS, warnings::add);
        assertThat(VmMapCountGuard.useNIOFS(hugeLimit)).isFalse();
    }
}
