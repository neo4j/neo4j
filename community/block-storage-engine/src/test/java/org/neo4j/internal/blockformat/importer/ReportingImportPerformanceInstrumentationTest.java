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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.DetailedProgressReportBase.Timer;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemUtils;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.OnDemandJobScheduler;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;
import oshi.hardware.GlobalMemory;
import oshi.hardware.HardwareAbstractionLayer;
import oshi.util.PlatformEnum;

@TestDirectoryExtension
public class ReportingImportPerformanceInstrumentationTest {
    OnDemandJobScheduler onDemandJobScheduler;

    public static Stream<Arguments> capturingSettings() {
        return Stream.of(Arguments.of(false, true), Arguments.of(true, false), Arguments.of(true, true));
    }

    @BeforeEach
    void setup() {
        onDemandJobScheduler = new OnDemandJobScheduler(false);
    }

    @AfterEach
    void tearDown() {
        onDemandJobScheduler.close();
    }

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @ParameterizedTest
    @MethodSource("capturingSettings")
    void shouldReportSlowDownIfWayBelowAverage(boolean captureJFRs, boolean captureThreadDumps) throws IOException {
        AtomicBoolean hasThreadDumps = new AtomicBoolean(false);
        Path outputPath = directory.homePath().resolve("logs");
        try (var instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                outputPath,
                fs,
                hasThreadDumps,
                0.4,
                false,
                captureJFRs,
                captureThreadDumps)) {
            int totalProgress = 3000;
            for (long i = 0; i < totalProgress; ++i) {
                instrumentation.setCurrentProgress(100 * i, totalProgress);
                onDemandJobScheduler.runJob();
            }

            // no progress
            for (int i = 0; i < 5; i++) {
                onDemandJobScheduler.runJob();
            }
        }
        if (captureJFRs) {
            assertJfrFilesContainEvents(outputPath);
        }

        if (captureThreadDumps) {
            assertSingleThreadDumpWithContent(outputPath, "slow down", "Thread");
            assertThat(hasThreadDumps.get()).isTrue();
        }
    }

    @Test
    void shouldNotReportIfSteadyProgress() {
        AtomicBoolean hasThreadDumps = new AtomicBoolean(false);
        Path logsPath = directory.homePath().resolve("logs");
        // instrumentation with default settings
        try (var instrumentation = new ReportingImportPerformanceInstrumentation(
                "test", onDemandJobScheduler, new Timer(), logsPath, fs, hasThreadDumps, 0.4, false, true, false)) {
            int totalProgress = 3000;
            for (long i = 0; i < totalProgress; ++i) {
                instrumentation.setCurrentProgress(100 * i, totalProgress);
                onDemandJobScheduler.runJob();
            }
        }

        assertThatThrownBy(() -> fs.listFiles(logsPath)).isInstanceOf(NoSuchFileException.class);
        assertThat(hasThreadDumps.get()).isFalse();
    }

    @ParameterizedTest
    @MethodSource("capturingSettings")
    void shouldReportLongTermSlowDown(boolean captureJFRs, boolean captureThreadDumps) throws IOException {
        AtomicBoolean hasThreadDumps = new AtomicBoolean(false);
        Path outputPath = directory.homePath().resolve("logs");
        try (var instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                outputPath,
                fs,
                hasThreadDumps,
                0.4,
                false,
                captureJFRs,
                captureThreadDumps)) {
            int delta = 100;
            int total = 0;
            int totalProgress = 6000;
            for (long i = 0; i < totalProgress / 2; ++i) {
                total += delta;
                instrumentation.setCurrentProgress(total, totalProgress / 2);
                onDemandJobScheduler.runJob();
            }

            for (int i = 0; i < totalProgress / 2; i++) {
                total += delta * 6 / 10;
                instrumentation.setCurrentProgress(total, totalProgress);
                onDemandJobScheduler.runJob();
            }
        }

        if (captureJFRs) {
            assertJfrFilesContainEvents(outputPath);
        }
        if (captureThreadDumps) {
            assertSingleThreadDumpWithContent(outputPath, "Long term slow down", "Thread");
        }
    }

    @ParameterizedTest
    @MethodSource("capturingSettings")
    void shouldReportLongTermSlowDownOnceThenStop(boolean captureJFRs, boolean captureThreadDumps) throws IOException {
        AtomicBoolean hasThreadDumps = new AtomicBoolean(false);
        Path outputPath = directory.homePath().resolve("logs");
        try (var instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                outputPath,
                fs,
                hasThreadDumps,
                0.4,
                false,
                captureJFRs,
                captureThreadDumps)) {
            int totalProgress = 3000;
            int progress = 0;
            int delta = 100;
            for (long i = 0; i < totalProgress / 2; ++i) {
                progress += delta;
                instrumentation.setCurrentProgress(progress, totalProgress / 2);
                onDemandJobScheduler.runJob();
            }

            for (int i = 0; i < 120; ++i) {
                progress += delta * 6 / 10;
                instrumentation.setCurrentProgress(progress, totalProgress);
                onDemandJobScheduler.runJob();
            }
        }

        if (captureJFRs) {
            assertJfrFilesContainEvents(outputPath);
        }
        if (captureThreadDumps) {
            assertSingleThreadDumpWithContent(outputPath, "Long term slow down", "Thread");
        }
    }

    // OSHI (the library we use for system resource usage statistics) is unwell on TC windows, so let's skip that
    // for the Windows users.
    @ParameterizedTest
    @MethodSource("capturingSettings")
    void shouldReportSystemResourceUsageUnlessOnWindowsAndAlwaysReportSlowDowns(
            boolean captureJFRs, boolean captureThreadDumps) throws IOException {
        final var hasThreadDumps = new AtomicBoolean(false);
        final var outputPath = directory.homePath().resolve("logs");
        try (var instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                outputPath,
                fs,
                hasThreadDumps,
                0.4,
                true,
                captureJFRs,
                captureThreadDumps)) {
            var totalProgress = 3000;
            for (var i = 0L; i < totalProgress; ++i) {
                instrumentation.setCurrentProgress(100 * i, totalProgress);
                onDemandJobScheduler.runJob();
            }

            // no progress
            for (var i = 0; i < 5; i++) {
                onDemandJobScheduler.runJob();
            }

            final var extraInfo = instrumentation.getExtraInfo();
            if (PlatformEnum.getCurrentPlatform() == PlatformEnum.WINDOWS) {
                assertThat(extraInfo).doesNotContain("[CPU: ", "% RAM: ", "%]");
            } else {
                assertThat(extraInfo).isNotNull().contains("[CPU: ", "% RAM: ", "%]");
            }

            if (captureJFRs) {
                assertThat(extraInfo).contains("[Java flight recording captured]");
            }

            if (captureThreadDumps) {
                assertThat(extraInfo).contains("[Thread dump captured]");
            }
        }

        if (captureJFRs) {
            assertJfrFilesContainEvents(outputPath);
        }
        if (captureThreadDumps) {
            assertSingleThreadDumpWithContent(outputPath, "Short term slow down", "Thread");
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void shouldReportSystemResourceUsage() {
        // When system resources report usage
        CentralProcessor cpuMock = mock(CentralProcessor.class);
        GlobalMemory memoryMock = mock(GlobalMemory.class);
        HardwareAbstractionLayer halMock = mock(HardwareAbstractionLayer.class);
        SystemInfo siMock = mock(SystemInfo.class);

        setupOshiMock(siMock, halMock, cpuMock, memoryMock, 1000L * 1024 * 1024, 750L * 1024 * 1024, 0.50);

        String extraInfo;
        String extraInfo2;
        // instrumentation with default settings
        try (ReportingImportPerformanceInstrumentation instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                directory.homePath().resolve("logs"),
                fs,
                new AtomicBoolean(false),
                0.4,
                true,
                true,
                false,
                1,
                siMock)) {

            int systemMonitoringPeriod = 5;
            int samplesToCollect = 10;

            for (int i = 0; i < samplesToCollect * systemMonitoringPeriod; i++) {
                onDemandJobScheduler.runJob();
            }

            extraInfo = instrumentation.getExtraInfo();
            // Then extraInfo should reflect the system resource values
            assertThat(extraInfo).contains("[CPU: 50.0% RAM: 75.0%]");

            when(cpuMock.getSystemCpuLoadBetweenTicks(any())).thenReturn(1.00);
            // Mock new values: 100% RAM
            when(memoryMock.getAvailable()).thenReturn(0L);

            // When ran enough times for the average to converge close to the new values
            // 120 samples is the size of the moving average window, so running 120 times
            int numberOfRunsToConverge = 120 * systemMonitoringPeriod;
            for (int i = 0; i < numberOfRunsToConverge; i++) {
                onDemandJobScheduler.runJob();
            }

            // Then extraInfo should reflect the system resource values
            extraInfo2 = instrumentation.getExtraInfo();
        }
        assertThat(extraInfo2).contains("[CPU: 100.0% RAM: 100.0%]");

        // Finally the system resource monitoring should not affect thread dumping
        assertThat(extraInfo).doesNotContain("thread dump captured", "Java flight recording captured");
        assertThat(extraInfo2).doesNotContain("thread dump captured", "Java flight recording captured");
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void shouldNotReportSystemResourceUsageWhenNotVerbose() {
        CentralProcessor cpuMock = mock(CentralProcessor.class);
        GlobalMemory memoryMock = mock(GlobalMemory.class);
        HardwareAbstractionLayer halMock = mock(HardwareAbstractionLayer.class);
        SystemInfo siMock = mock(SystemInfo.class);

        setupOshiMock(siMock, halMock, cpuMock, memoryMock, 1001L * 1024 * 1024, 999L * 1024 * 1024, 0.42);
        // instrumentation with default settings
        try (ReportingImportPerformanceInstrumentation instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                directory.homePath().resolve("logs"),
                fs,
                new AtomicBoolean(false),
                0.4,
                false, // When not verbose
                true,
                false,
                1,
                siMock)) {

            for (int i = 0; i < 50; i++) {
                instrumentation.setCurrentProgress(100 * i, 100 * 50);
                onDemandJobScheduler.runJob();
            }

            assertThat(instrumentation.getExtraInfo())
                    .as("getExtraInfo must return an empty string when verboseProgressOutput is false.")
                    .isEmpty();
        }

        verify(cpuMock, never()).getSystemCpuLoadBetweenTicks(any());
        verify(memoryMock, never()).getTotal();
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void shouldReportCorrectSystemResourcesAfterMinimalNbrOfMeasurements() {
        CentralProcessor cpuMock = mock(CentralProcessor.class);
        GlobalMemory memoryMock = mock(GlobalMemory.class);
        HardwareAbstractionLayer halMock = mock(HardwareAbstractionLayer.class);
        SystemInfo siMock = mock(SystemInfo.class);

        setupOshiMock(siMock, halMock, cpuMock, memoryMock, 1000L, 1000L, 0.90);

        String extraInfo2;
        // instrumentation with default settings
        try (ReportingImportPerformanceInstrumentation instrumentation = new ReportingImportPerformanceInstrumentation(
                "test",
                onDemandJobScheduler,
                new Timer(),
                directory.homePath().resolve("logs"),
                fs,
                new AtomicBoolean(false),
                0.4,
                true,
                true,
                false,
                1,
                siMock)) {

            // one baseline sample
            onDemandJobScheduler.runJob();
            // one delta sample
            onDemandJobScheduler.runJob();

            // Then extraInfo should reflect the system resource values
            extraInfo2 = instrumentation.getExtraInfo();
        }
        assertThat(extraInfo2).contains("[CPU: 90.0% RAM: 100.0%]");
    }

    @Test
    void shouldNotReportIfBothReportingOptionsDisabled() {
        AtomicBoolean hasThreadDumps = new AtomicBoolean(false);
        Path outputPath = directory.homePath().resolve("logs");
        try (ReportingImportPerformanceInstrumentation instrumentation = new ReportingImportPerformanceInstrumentation(
                "test", onDemandJobScheduler, new Timer(), outputPath, fs, hasThreadDumps, 0.4, false, false, false)) {
            int totalProgress = 3000;
            for (int i = 0; i < totalProgress; ++i) {
                instrumentation.setCurrentProgress(100 * i, totalProgress);
                onDemandJobScheduler.runJob();
            }
            // no progress
            for (int i = 0; i < 5; i++) {
                onDemandJobScheduler.runJob();
            }
        }
        assertThatThrownBy(() -> fs.listFiles(outputPath)).isInstanceOf(NoSuchFileException.class);
        assertThat(hasThreadDumps.get()).isFalse();
    }

    private static void setupOshiMock(
            SystemInfo siMock,
            HardwareAbstractionLayer halMock,
            CentralProcessor cpuMock,
            GlobalMemory memoryMock,
            Long totalMemory,
            Long usedMemory,
            Double desiredCpuLoadRatio) {
        when(siMock.getHardware()).thenReturn(halMock);
        when(halMock.getProcessor()).thenReturn(cpuMock);
        when(halMock.getMemory()).thenReturn(memoryMock);

        long[] initialTicks = new long[CentralProcessor.TickType.values().length];
        when(cpuMock.getSystemCpuLoadTicks()).thenReturn(initialTicks);

        when(cpuMock.getSystemCpuLoadBetweenTicks(any())).thenReturn(desiredCpuLoadRatio);

        when(memoryMock.getTotal()).thenReturn(totalMemory);
        when(memoryMock.getAvailable()).thenReturn(totalMemory - usedMemory); // Available = 250 MB
    }

    private void assertJfrFilesContainEvents(Path outputPath) throws IOException {
        var jfrPaths = Arrays.stream(fs.listFiles(outputPath))
                .filter(path -> path.toString().endsWith(".jfr"))
                .toArray(Path[]::new);
        for (Path jfrPath : jfrPaths) {
            List<RecordedEvent> recordedEvents = RecordingFile.readAllEvents(jfrPath);
            assertThat(recordedEvents)
                    .as("JFR file must contain recorded events")
                    .isNotEmpty();
        }
    }

    private void assertSingleThreadDumpWithContent(Path outputPath, String... substrings) throws IOException {
        var logPath = Arrays.stream(fs.listFiles(outputPath))
                .filter(path -> path.toString().endsWith(".txt"))
                .toArray(Path[]::new);
        assertThat(logPath.length).isEqualTo(1);
        var content = FileSystemUtils.readString(fs, logPath[0], EmptyMemoryTracker.INSTANCE);
        assertThat(content).isNotNull();
        assertThat(content).contains(substrings);
    }
}
