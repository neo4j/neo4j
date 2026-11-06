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

import static java.lang.String.format;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import jdk.jfr.Recording;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.logging.InternalLog;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;

public interface BlockImportProfileRecorder extends Closeable {

    void runProfile();

    static BlockImportProfileRecorder create(
            FileSystemAbstraction fileSystem,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            InternalLog log,
            Path instrumentationDir,
            JobScheduler jobScheduler)
            throws IOException {
        return new Impl(fileSystem, importConfiguration, log, instrumentationDir, jobScheduler);
    }

    BlockImportProfileRecorder NOOP = new BlockImportProfileRecorder() {
        @Override
        public void runProfile() {}

        @Override
        public void close() {}
    };

    class Impl implements BlockImportProfileRecorder {

        private final InternalLog log;
        private final JobScheduler jobScheduler;
        private final Path jfrDir;
        private volatile JobHandle<?> jfrJob;
        private final String importRecordingStartTimeStamp = DateTimeFormatter.ofPattern("yyyy-MM-dd.HH.mm.ss")
                .withZone(ZoneId.systemDefault())
                .format(Instant.now());
        private final AtomicInteger numberOfJFRs = new AtomicInteger(0);
        private Recording activeRecording;

        // Pre-built JFR configuration and settings (built once)
        private jdk.jfr.Configuration jfrConfiguration;
        private Map<String, String> jfrSettings;
        private boolean closed;

        Impl(
                FileSystemAbstraction fileSystem,
                org.neo4j.batchimport.api.Configuration importConfiguration,
                InternalLog log,
                Path instrumentationDir,
                JobScheduler jobScheduler)
                throws IOException {
            this.log = log;
            this.jobScheduler = jobScheduler;
            this.jfrDir =
                    Objects.requireNonNullElse(importConfiguration.captureProfileResultPath(), instrumentationDir);
            fileSystem.mkdirs(jfrDir);
        }

        @Override
        public void runProfile() {
            try {
                // Build JFR configuration and settings once
                this.jfrConfiguration = jdk.jfr.Configuration.getConfiguration("profile");
                Map<String, String> baseSettings = new HashMap<>(this.jfrConfiguration.getSettings());
                baseSettings.put("jdk.ThreadDump#period", "120s");
                this.jfrSettings = Collections.unmodifiableMap(baseSettings);
            } catch (Exception e) {
                log.error("Failed to configure JFR settings for --profile recording, skipping profile capture", e);
                return;
            }
            // Start it immediately
            startJFRCapture();
            jfrJob = jobScheduler.scheduleRecurring(
                    Group.STORAGE_MAINTENANCE, this::startJFRCapture, 60, 60, TimeUnit.MINUTES);
        }

        private synchronized void startJFRCapture() {
            if (closed) {
                return;
            }
            try {
                killActiveRecording();
                Recording recording = new Recording(jfrConfiguration);
                recording.setSettings(jfrSettings);
                Path jfrPath = jfrDir.resolve(format(
                        "profile-result-%s-%d.jfr", importRecordingStartTimeStamp, numberOfJFRs.incrementAndGet()));
                recording.setDestination(jfrPath);
                recording.setDuration(Duration.of(60, ChronoUnit.MINUTES));
                recording.start();
                activeRecording = recording;
                log.info(
                        "Profile capture started. Resulting JFR file can be found here: " + recording.getDestination());
            } catch (IOException e) {
                log.error("Failed to start profile capture.", e);
            }
        }

        private void killActiveRecording() {
            Recording recording = activeRecording;
            if (recording != null) {
                try (recording) {
                    recording.stop();
                }
            }
            activeRecording = null;
        }

        @Override
        public void close() throws IOException {
            JobHandle<?> job = jfrJob;
            if (job != null) {
                job.cancel();
            }
            synchronized (this) {
                closed = true;
                killActiveRecording();
            }
        }
    }
}
