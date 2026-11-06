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
import static oshi.util.PlatformEnum.WINDOWS;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.text.ParseException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import org.neo4j.batchimport.api.DetailedProgressReportBase.Timer;
import org.neo4j.internal.batchimport.staging.MovingAverage;
import org.neo4j.internal.helpers.Format;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.util.VisibleForTesting;
import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;
import oshi.hardware.GlobalMemory;
import oshi.util.PlatformEnum;

/** Import progress monitor that captures thread dumps when significant slow down is found
 * Thread dumps are placed in the provided logsDir (set in constructor call)
 * To be used wrapped in {@link WrappedExternalProgressMonitor}
 */
class ReportingImportPerformanceInstrumentation implements Closeable, ImportPerformanceInstrumentation {
    private static final int SHORT_TERM_CONSECUTIVE_BAD_SAMPLES_THRESHOLD = 5;
    private static final int NUMBER_OF_SHORT_TERM_SAMPLES = 120;
    private static final int NUMBER_OF_LONG_TERM_SAMPLES = 1200;
    // Minimum sample amount for detection
    private static final int MINIMUM_SAMPLES = 60;
    private static final int NUMBER_OF_BACKOFF_SAMPLES = 30;
    private static final int LONG_TERM_AVERAGE_CADENCE_MAX = 10;
    private static final double LONG_TERM_DEGRADATION_REPORTING_THRESHOLD = 0.7;
    private static final Duration JFR_DURATION = Duration.ofSeconds(20);

    // Samples progress at a set period
    private static final int period = 1;
    private static final TimeUnit periodTimeUnit = TimeUnit.SECONDS;

    private static final DateTimeFormatter SPACELESS_DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd.HH.mm.ss").withZone(ZoneId.systemDefault());
    private static final String INSTRUMENTATION_FILE_NAME_TEMPLATE = "neo4j-admin-import-%s-%s%s";
    private static final DateTimeFormatter THREAD_DUMP_DATE_TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final double reportingThreshold;

    private final JobHandle<?> progressMonitoringJob;
    private final JobHandle<?> systemMonitoringJob;
    private final String importStepName;
    private final JobScheduler scheduler;
    private final Timer timer;
    private final Path instrumentationDir;
    private final FileSystemAbstraction fs;
    private final AtomicBoolean hasCapturedSomething;
    private final AtomicBoolean extraInfoToReport = new AtomicBoolean(false);

    // there is usually a slight delay until we reach a steady performance rate, let's try not to over report by
    // waiting with instrumentation until 10 % progress has been made
    private final AtomicBoolean tenPercentProgressMade = new AtomicBoolean(false);

    private final MovingAverage[] shortTermMovingAveragesByPhase;
    private final MovingAverage[] longTermMovingAveragesByPhase;

    private final MovingAverage cpuMovingAveragePercentTimesHundred;
    private final MovingAverage memoryMovingAverage;

    private final AtomicInteger currentPhaseIndex = new AtomicInteger(0);
    private final boolean verboseProgressOutput;
    private final boolean captureJFRs;
    private final boolean captureThreadDumps;
    private final boolean multiPhase;
    private final InstrumentationContext shortTerm;
    private final InstrumentationContext longTerm;
    private final GlobalMemory memory;

    // counter to determine when we take long term average measurements
    private int longTermAverageCadence;

    private PrintStream threadDumpStream;
    private volatile long targetProgress;
    private int shortTermObservedConsecutiveBad = 0;
    private volatile long currentReportedProgress;
    private volatile long prevReportedShortTermProgress;
    private int threadDumpPerIntervalCadence = 0;
    private long[] systemCpuLoadTicks;
    private CentralProcessor cpu;

    private final AtomicBoolean currentlyCapturingJFR = new AtomicBoolean(false);
    private volatile Recording activeJfrRecording = null;
    private boolean closed = false;

    ReportingImportPerformanceInstrumentation(
            String importStepName,
            JobScheduler scheduler,
            Timer timer,
            Path instrumentationDir,
            FileSystemAbstraction fs,
            AtomicBoolean hasCapturedSomething,
            double reportingThreshold,
            boolean verboseProgressOutput,
            boolean captureJFRs,
            boolean captureThreadDumps,
            int phaseCount) {
        this(
                importStepName,
                scheduler,
                timer,
                instrumentationDir,
                fs,
                hasCapturedSomething,
                reportingThreshold,
                verboseProgressOutput,
                captureJFRs,
                captureThreadDumps,
                phaseCount,
                new SystemInfo());
    }

    ReportingImportPerformanceInstrumentation(
            String importStepName,
            JobScheduler scheduler,
            Timer timer,
            Path instrumentationDir,
            FileSystemAbstraction fs,
            AtomicBoolean hasCapturedSomething,
            double reportingThreshold,
            boolean verboseProgressOutput,
            boolean captureJFRs,
            boolean captureThreadDumps) {
        this(
                importStepName,
                scheduler,
                timer,
                instrumentationDir,
                fs,
                hasCapturedSomething,
                reportingThreshold,
                verboseProgressOutput,
                captureJFRs,
                captureThreadDumps,
                1);
    }

    @VisibleForTesting
    ReportingImportPerformanceInstrumentation(
            String importStepName,
            JobScheduler scheduler,
            Timer timer,
            Path instrumentationDir,
            FileSystemAbstraction fs,
            AtomicBoolean hasCapturedSomething,
            double reportingThreshold,
            boolean verboseProgressOutput,
            boolean captureJFRs,
            boolean captureThreadDumps,
            int phaseCount,
            SystemInfo si) {
        this.importStepName = importStepName;
        this.scheduler = scheduler;
        this.timer = timer;
        this.instrumentationDir = instrumentationDir;
        this.fs = fs;
        this.hasCapturedSomething = hasCapturedSomething;
        this.verboseProgressOutput = verboseProgressOutput;
        this.captureJFRs = captureJFRs;
        this.captureThreadDumps = captureThreadDumps;
        this.multiPhase = phaseCount > 1;
        this.reportingThreshold = reportingThreshold;

        if (captureJFRs || captureThreadDumps) {
            this.shortTermMovingAveragesByPhase = new MovingAverage[phaseCount];
            this.longTermMovingAveragesByPhase = new MovingAverage[phaseCount];
            for (int i = 0; i < phaseCount; i++) {
                shortTermMovingAveragesByPhase[i] = new MovingAverage(NUMBER_OF_SHORT_TERM_SAMPLES);
                longTermMovingAveragesByPhase[i] = new MovingAverage(NUMBER_OF_LONG_TERM_SAMPLES);
            }

            this.progressMonitoringJob = scheduler.scheduleRecurring(
                    Group.STORAGE_MAINTENANCE, this::sampleAndMaybeReport, period, periodTimeUnit);
            this.shortTerm = new InstrumentationContext("Short term", NUMBER_OF_BACKOFF_SAMPLES);
            this.longTerm = new InstrumentationContext("Long term", NUMBER_OF_BACKOFF_SAMPLES * 10);
        } else {
            // We will not act on the progress sampling, let's not do any busy work
            this.shortTerm = null;
            this.longTerm = null;
            this.shortTermMovingAveragesByPhase = null;
            this.longTermMovingAveragesByPhase = null;
            this.progressMonitoringJob = null;
        }

        if (verboseProgressOutput && supportsMemoryAndCpuReporting()) {
            this.cpu = si.getHardware().getProcessor();
            this.cpuMovingAveragePercentTimesHundred = new MovingAverage(NUMBER_OF_SHORT_TERM_SAMPLES);
            this.memoryMovingAverage = new MovingAverage(NUMBER_OF_SHORT_TERM_SAMPLES);
            this.memory = si.getHardware().getMemory();
            this.systemMonitoringJob = scheduler.scheduleRecurring(
                    Group.STORAGE_MAINTENANCE, this::sampleSystemResources, 5, TimeUnit.SECONDS);
        } else {
            this.memory = null;
            this.systemMonitoringJob = null;
            this.cpuMovingAveragePercentTimesHundred = null;
            this.memoryMovingAverage = null;
        }
    }

    private void sampleAndMaybeReport() {
        if (tenPercentProgressMade.get()) {
            long shortTermDelta = currentReportedProgress - prevReportedShortTermProgress;
            int phaseIndex = currentPhaseIndex.get();
            MovingAverage shortTermAverage = shortTermMovingAveragesByPhase[phaseIndex];
            if (shortTermAverage.numberOfCurrentlyTrackedValues() > MINIMUM_SAMPLES
                    && shortTermAverage.average() * reportingThreshold > shortTermDelta) {
                if (++shortTermObservedConsecutiveBad >= SHORT_TERM_CONSECUTIVE_BAD_SAMPLES_THRESHOLD) {
                    shortTerm.maybeCapture(phaseIndex);
                }
            } else {
                shortTermObservedConsecutiveBad = 0;
            }

            MovingAverage longTermAverage = longTermMovingAveragesByPhase[phaseIndex];
            if (longTermAverage.numberOfCurrentlyTrackedValues() > MINIMUM_SAMPLES
                    && shortTermAverage.average()
                            < longTermAverage.average() * LONG_TERM_DEGRADATION_REPORTING_THRESHOLD) {
                longTerm.maybeCapture(phaseIndex);
            }

            shortTermAverage.add(shortTermDelta);
            if (longTermAverageCadence-- <= 0) {
                longTermAverage.add(shortTermDelta);
                longTermAverageCadence = LONG_TERM_AVERAGE_CADENCE_MAX;
            }
            prevReportedShortTermProgress = currentReportedProgress;
            if (threadDumpPerIntervalCadence-- <= 0) {
                shortTerm.startInterval();
                longTerm.startInterval();
                threadDumpPerIntervalCadence = 600;
            }
        }
    }

    private synchronized void sampleSystemResources() {
        if (systemCpuLoadTicks != null) {
            double cpuLoad = cpu.getSystemCpuLoadBetweenTicks(systemCpuLoadTicks) * 100 * 100;
            cpuMovingAveragePercentTimesHundred.add(((long) cpuLoad));
        }
        systemCpuLoadTicks = cpu.getSystemCpuLoadTicks(); // update for next call

        long totalMem = memory.getTotal();
        long usedMem = totalMem - memory.getAvailable();
        memoryMovingAverage.add(usedMem);
    }

    @SuppressWarnings("DurationToLongTimeUnit")
    private void captureThreadDump(String entryHeader) {
        double percent = ((double) targetProgress) / 100;
        threadDumpStream.printf(
                "~~~~~ %s time stamp: %s, at %s%%, relative time: %s ~~~~~%n",
                entryHeader,
                LocalTime.now().format(THREAD_DUMP_DATE_TIME_FORMATTER),
                percent,
                Format.duration(timer.snapshot().toMillis(), TimeUnit.DAYS, TimeUnit.SECONDS));
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            threadDumpStream.println("Thread: " + t.getName());
            for (StackTraceElement ste : t.getStackTrace()) {
                threadDumpStream.println("\t" + ste);
            }
        }
    }

    private void ensureOutputStream() {
        if (threadDumpStream == null) {
            try {
                Path threadDumpFile = instrumentationDir.resolve(format(
                        INSTRUMENTATION_FILE_NAME_TEMPLATE,
                        importStepName,
                        SPACELESS_DATE_FORMATTER.format(Instant.now()),
                        "-thread-dumps.txt"));
                fs.mkdirs(threadDumpFile.getParent());
                threadDumpStream =
                        new PrintStream(new BufferedOutputStream(new FileOutputStream(threadDumpFile.toFile())));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void close() {
        if (progressMonitoringJob != null) {
            progressMonitoringJob.cancel();
        }
        if (systemMonitoringJob != null) {
            systemMonitoringJob.cancel();
        }
        if (threadDumpStream != null) {
            threadDumpStream.close();
        }
        synchronized (this) {
            closed = true;
            stopAndCloseJFR();
        }
    }

    @Override
    public void setCurrentProgress(long updatedProgress, long targetProgress) {
        this.targetProgress = targetProgress;
        if (!tenPercentProgressMade.get() && updatedProgress > targetProgress / 10) {
            tenPercentProgressMade.set(true);
            prevReportedShortTermProgress = currentReportedProgress;
        }
        currentReportedProgress = updatedProgress;
    }

    @Override
    public String getExtraInfo() {
        String extraInfo = "";
        if (memory != null) {
            if (systemCpuLoadTicks == null) {
                // get a sample to kick things off
                sampleSystemResources();
            }
            final var totalMem = memory.getTotal();
            final var cpuLoad = (double) cpuMovingAveragePercentTimesHundred.average() / 100;
            final var usedMem = memoryMovingAverage.average();
            extraInfo += format("[CPU: %.1f%% RAM: %.1f%%]", cpuLoad, (double) 100 * usedMem / totalMem);
        }
        if (verboseProgressOutput && extraInfoToReport.getAndSet(false)) {
            extraInfo += captureThreadDumps ? " [Thread dump captured]" : "";
            extraInfo += captureJFRs ? " [Java flight recording captured]" : "";
        }
        return extraInfo;
    }

    @Override
    public void setPhaseIndex(int phaseIndex) {
        currentPhaseIndex.set(phaseIndex);
    }

    /** Holds state for the two averages of the instrumentation
     */
    private class InstrumentationContext {
        private static final int MAX_DUMPS_PER_INTERVAL = 10;
        int backoff = 0;
        int dumpsThisInterval = 0;
        private final String name;
        private final int backoffMax;

        public InstrumentationContext(String name, int backoffMax) {
            this.name = name;
            this.backoffMax = backoffMax;
        }

        void maybeCapture(int phaseIndex) {
            if (backoff-- <= 0 && dumpsThisInterval <= MAX_DUMPS_PER_INTERVAL) {
                if (captureJFRs) {
                    startJFRCapture();
                }
                if (captureThreadDumps) {
                    ensureOutputStream();
                    captureThreadDump(name + " slow down" + (multiPhase ? " in phase: " + phaseIndex : ""));
                }
                dumpsThisInterval++;
                extraInfoToReport.set(true);
                hasCapturedSomething.set(true);
                // since long term is slower to change, lets have more back off samples to not spam
                backoff = backoffMax;
            }
        }

        void startInterval() {
            dumpsThisInterval = 0;
        }
    }

    private synchronized void startJFRCapture() {
        if (closed || !currentlyCapturingJFR.compareAndSet(false, true)) {
            return;
        }

        try {
            Configuration config = Configuration.getConfiguration("profile");
            Recording recording = new Recording(config);
            recording.setDuration(JFR_DURATION);
            var settings = recording.getSettings();
            settings.put("jdk.ThreadDump#period", "4s");
            recording.setSettings(settings);
            Path jfrPath = instrumentationDir.resolve(format(
                    INSTRUMENTATION_FILE_NAME_TEMPLATE,
                    importStepName,
                    SPACELESS_DATE_FORMATTER.format(Instant.now()),
                    ".jfr"));
            fs.mkdirs(jfrPath.getParent());
            recording.setDestination(jfrPath);
            recording.start();
            activeJfrRecording = recording;
            scheduler.schedule(
                    Group.STORAGE_MAINTENANCE, this::stopAndCloseJFR, JFR_DURATION.toSeconds(), TimeUnit.SECONDS);
        } catch (IOException e) {
            // Log/handle the error and reset the flag since we failed to start
            currentlyCapturingJFR.set(false);
            throw new UncheckedIOException(e);
        } catch (ParseException e) {
            // Log/handle the error and reset the flag since we failed to start
            currentlyCapturingJFR.set(false);
            throw new RuntimeException("unexpected error when getting JFR configuration", e);
        }
    }

    private void stopAndCloseJFR() {
        Recording recording = activeJfrRecording;
        if (recording != null) {
            try {
                if (recording.getStopTime() == null) {
                    recording.stop();
                }
                recording.close();
            } catch (Throwable e) {
                System.err.println("Error closing JFR recording after duration expired: " + e.getMessage());
            } finally {
                // Reset the flag and clear the reference
                currentlyCapturingJFR.set(false);
                activeJfrRecording = null;
            }
        }
    }

    private static boolean supportsMemoryAndCpuReporting() {
        return PlatformEnum.getCurrentPlatform() != WINDOWS;
    }
}
