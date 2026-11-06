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
package org.neo4j.internal.blockformat.importer;

import org.neo4j.batchimport.api.Monitor;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;

public class ExternalProgressMonitor implements ProgressMonitorFactory.IndicatorListener {
    private final long total;
    private final Monitor monitor;
    private long previousProgress;
    private long currentProgress;
    private int lastReportedPercentage;

    public ExternalProgressMonitor(long total, Monitor monitor) {
        this.total = Math.max(total, 1);
        this.monitor = monitor;
    }

    public ExternalProgressMonitor next() {
        previousProgress += currentProgress;
        currentProgress = 0;
        return this;
    }

    @Override
    public void update(long localProgress, long localTotal) {
        currentProgress = localProgress;
        int percentage = Math.toIntExact((long) ((previousProgress + currentProgress) * 100D / total));
        if (percentage > lastReportedPercentage) {
            monitor.percentageCompleted(percentage);
            lastReportedPercentage = percentage;
        }
    }
}
