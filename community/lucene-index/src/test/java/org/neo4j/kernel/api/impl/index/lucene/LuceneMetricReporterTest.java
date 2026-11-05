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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import org.junit.jupiter.api.Test;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricsMonitor.IndexMetricKey;

class LuceneMetricReporterTest {
    private static final IndexMetricKey INDEX_KEY = new IndexMetricKey(IndexType.FULLTEXT, "index");

    @Test
    void shouldFailIfNotConfigured() {
        assertThatThrownBy(() -> new LuceneMetricReporter(null, INDEX_KEY)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new LuceneMetricReporter(mock(LuceneMetricsMonitor.class), null))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldNotReportAnyMetricsIfSegmentMergeAborted() {
        // given
        var monitor = mock(LuceneMetricsMonitor.class);

        // when
        new LuceneMetricReporter(monitor, INDEX_KEY).reportMetrics(true, 100, 10);

        // then
        verifyNoInteractions(monitor);
    }

    @Test
    void shouldSuccessfullyReportMetrics() {
        // given
        var monitor = mock(LuceneMetricsMonitor.class);

        // when
        new LuceneMetricReporter(monitor, INDEX_KEY).reportMetrics(false, 100, 10);

        // then
        verify(monitor).incrementSegmentMerged(INDEX_KEY);
        verify(monitor).addBytesReclaimed(INDEX_KEY, 90);
        verifyNoMoreInteractions(monitor);
    }

    @Test
    void shouldNotReportBytesReclaimedIfSizeAfterMergeIsUnknown() {
        // given
        var monitor = mock(LuceneMetricsMonitor.class);

        // when
        new LuceneMetricReporter(monitor, INDEX_KEY).reportMetrics(false, 100, 0);

        // then
        verify(monitor).incrementSegmentMerged(INDEX_KEY);
        verifyNoMoreInteractions(monitor);
    }
}
