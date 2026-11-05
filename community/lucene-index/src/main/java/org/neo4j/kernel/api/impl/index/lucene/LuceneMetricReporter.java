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

import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricsMonitor.IndexMetricKey;

public class LuceneMetricReporter {
    public static final LuceneMetricReporter NO_OP =
            new LuceneMetricReporter(new LuceneMetricsMonitor.NoAction(), new IndexMetricKey(null, null));

    private final LuceneMetricsMonitor metricsMonitor;
    private final IndexMetricKey indexKey;

    public LuceneMetricReporter(LuceneMetricsMonitor metricsMonitor, IndexMetricKey indexKey) {
        this.metricsMonitor = metricsMonitor;
        this.indexKey = indexKey;
        if (metricsMonitor == null || indexKey == null) {
            throw new IllegalStateException("Metric reporter is not configured correctly");
        }
    }

    public void reportMetrics(boolean mergeAborted, long bytesBeforeMerge, long bytesAfterMerge) {
        if (!mergeAborted) {
            metricsMonitor.incrementSegmentMerged(indexKey);
            if (bytesAfterMerge > 0) {
                metricsMonitor.addBytesReclaimed(indexKey, Math.max(0, bytesBeforeMerge - bytesAfterMerge));
            }
        }
    }
}
