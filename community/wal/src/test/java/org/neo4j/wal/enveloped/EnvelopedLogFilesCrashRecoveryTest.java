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
package org.neo4j.wal.enveloped;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.adversaries.Adversary;
import org.neo4j.adversaries.fs.AdversarialFileSystemAbstraction;
import org.neo4j.configuration.DatabaseConfig;
import org.neo4j.io.fs.ChannelNativeAccessor;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.filename.SequentialFileNameHelper;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.time.FakeClock;
import org.neo4j.wal.LogTracers;
import org.neo4j.wal.pruning.ThresholdFactory;

/**
 * Runs a fixed workload that drives every write-path branch of the enveloped log, crashing it at each file system
 * operation in turn, and checks that recovery yields a valid prefix of what was written and that the recovered log
 * can be appended to and recovered again.
 */
class EnvelopedLogFilesCrashRecoveryTest {
    private static final int SEGMENT_SIZE = 256;
    private static final int TOTAL_SEGMENTS = 3;
    private static final int FILE_SIZE = SEGMENT_SIZE * TOTAL_SEGMENTS;
    private static final int FIRST_DATA_SEGMENT = SEGMENT_SIZE;
    private static final int LAST_DATA_SEGMENT = FILE_SIZE - SEGMENT_SIZE;
    private static final Path LOGS_DIR = Path.of("raft-logs").toAbsolutePath();

    enum CrashMode {
        /** The process dies: every write that returned survives. */
        PROCESS,
        /** The machine loses power: only forced writes survive. */
        POWER_LOSS
    }

    enum Preallocation {
        /** Files grow as they are written, as when native preallocation is unavailable. */
        NONE,
        /** New files are zero-filled to their full size, as posix_fallocate does. */
        ZERO_FILLED
    }

    static Stream<Arguments> modes() {
        return Stream.of(CrashMode.values())
                .flatMap(
                        mode -> Stream.of(Preallocation.values()).map(preallocation -> arguments(mode, preallocation)));
    }

    @ParameterizedTest
    @MethodSource("modes")
    void shouldRecoverAfterCrashAtEveryFileSystemOperation(CrashMode mode, Preallocation preallocation)
            throws Exception {
        long totalOperations = runAndRecover(Long.MAX_VALUE, mode, preallocation);
        assertThat(totalOperations).isPositive();
        for (long crashAt = 1; crashAt <= totalOperations; crashAt++) {
            runAndRecover(crashAt, mode, preallocation);
        }
    }

    /**
     * @return the number of file system operations the workload performed
     */
    private static long runAndRecover(long crashAt, CrashMode mode, Preallocation preallocation) throws Exception {
        var crash = new CrashAtOperation(crashAt);
        try (var fs = new EphemeralFileSystemAbstraction()) {
            fs.mkdirs(LOGS_DIR);
            var workload = new Workload(new AdversarialFileSystemAbstraction(crash, fs), preallocation);
            try {
                workload.run();
                workload.close();
            } catch (Throwable t) {
                if (!crash.crashed()) {
                    throw t;
                }
            }
            if (!crash.crashed()) {
                assertThat(workload.lastAcknowledged()).containsExactlyElementsOf(workload.current());
                if (preallocation == Preallocation.ZERO_FILLED) {
                    var repository = new LogsRepository(fs, new SequentialFileNameHelper(LOGS_DIR, "raft.log"));
                    assertThat(fs.getFileSize(repository.pathFor(repository.latestVersion())))
                            .as("the file being written to is preallocated")
                            .isEqualTo(FILE_SIZE);
                }
            } else if (mode == CrashMode.POWER_LOSS) {
                fs.crash();
            }
            try {
                // the crashed instance stays open until recovery is verified: closing would flush its buffer
                verifyRecovery(fs, workload, preallocation);
                if (crash.crashed()) {
                    try {
                        workload.close();
                    } catch (Exception ignored) {
                        // every operation still fails, so closing cannot change the disk
                    }
                }
                assertThat(workload.memoryTracker.usedNativeMemory())
                        .as("native memory still allocated after close")
                        .isZero();
                assertThat(workload.memoryTracker.estimatedHeapMemory())
                        .as("heap memory still allocated after close")
                        .isZero();
            } catch (Throwable t) {
                var failure = new AssertionError(
                        "Recovery failed after a " + mode + " crash with " + preallocation
                                + " preallocation at file system operation " + crashAt + " of " + crash.operations,
                        t);
                crash.crashSite().ifPresent(failure::addSuppressed);
                throw failure;
            }
        }
        return crash.operations;
    }

    private static void verifyRecovery(FileSystemAbstraction fs, Workload crashed, Preallocation preallocation)
            throws IOException {
        List<Integer> recovered;
        try (var log = new Workload(fs, preallocation)) {
            long lastIndex = log.open();
            recovered = log.readAllEntryChecksums();
            assertThat(lastIndex).isEqualTo(recovered.size() - 1L);
            crashed.assertValidRecovery(recovered);

            // appending to the recovered log, including across a rotation, must leave it recoverable
            log.adopt(recovered);
            log.append(Write.INT, Write.LONG);
            log.flush();
            log.files.getLogFile().forceRotate();
            log.append(Write.INT, Write.bytes(SEGMENT_SIZE), Write.LONG);
            log.flush();
        }
        // the appended entries must have reached disk for the next recovery
        var expected = new ArrayList<>(recovered);
        try (var log = new Workload(fs, preallocation)) {
            log.open();
            var entries = log.readAllEntryChecksums();
            assertThat(entries).hasSize(expected.size() + 2);
            assertThat(entries.subList(0, expected.size())).isEqualTo(expected);
        }
    }

    /**
     * Drives an {@link EnvelopedLogFiles} and records, for every entry appended, the checksum the writer gave it.
     * The checksum chain means equal checksums at an index imply identical log contents up to it.
     */
    private static final class Workload implements AutoCloseable {
        private final FileSystemAbstraction fs;
        private final Preallocation preallocation;
        private final LocalMemoryTracker memoryTracker = new LocalMemoryTracker();
        private EnvelopedLogFiles files;
        private long serial;
        // every state the log has been in, in order; states from the acknowledged one onwards may be on disk
        private final List<List<Integer>> states = new ArrayList<>();
        private int acknowledged;
        // measured from the writer, so the workload follows the envelope header size of the log format in use
        private int headerSize;

        Workload(FileSystemAbstraction fs, Preallocation preallocation) {
            this.fs = fs;
            this.preallocation = preallocation;
            states.add(List.of());
        }

        long open() throws IOException {
            files = newLogFiles(fs, memoryTracker, preallocation);
            return files.initialise();
        }

        void run() throws IOException {
            open();
            acknowledge();

            long firstEntryStart = files.currentWriteLogPosition().getByteOffset();
            append(Write.INT);
            headerSize = (int) (files.currentWriteLogPosition().getByteOffset() - firstEntryStart) - Integer.BYTES;

            // each case leaves a number of bytes in the segment, relative to the header size, then appends an entry
            // that crosses the boundary; where that entry ends in the next segment shows which path the writer took
            int smallEntry = headerSize + Integer.BYTES + Long.BYTES;
            for (int segment : new int[] {FIRST_DATA_SEGMENT, LAST_DATA_SEGMENT}) {
                // an entry ends exactly on the boundary
                crossBoundary(segment, 0, smallEntry, Write.INT, Write.LONG);

                // too little room left for an envelope header: the next entry pads the rest of the segment
                crossBoundary(segment, 1, smallEntry, Write.INT, Write.LONG);
                crossBoundary(segment, headerSize, smallEntry, Write.INT, Write.LONG);

                // the header fits but the first putInt/putLong does not: the empty envelope is discarded and padded
                crossBoundary(segment, headerSize + Integer.BYTES - 1, smallEntry, Write.INT, Write.LONG);
                crossBoundary(segment, headerSize + Long.BYTES - 1, smallEntry, Write.LONG, Write.INT);

                // the first putLong exactly fills the segment and the entry continues in the next
                crossBoundary(segment, headerSize + Long.BYTES, headerSize + Integer.BYTES, Write.LONG, Write.INT);

                // a putLong or putInt inside an entry overflows the segment: zero padded early, entry continues
                crossBoundary(
                        segment,
                        headerSize + Integer.BYTES + Long.BYTES - 1,
                        headerSize + Long.BYTES + 10,
                        Write.INT,
                        Write.LONG,
                        Write.bytes(10));
                crossBoundary(
                        segment,
                        headerSize + 2 * Integer.BYTES - 1,
                        headerSize + Integer.BYTES + Long.BYTES,
                        Write.INT,
                        Write.INT,
                        Write.LONG);
                flush();
            }

            // an entry spanning several segments and files
            append(Write.INT, Write.bytes(2 * FILE_SIZE), Write.LONG);
            flush();

            // truncation mid-segment, which opens the new file with a START_OFFSET filler
            moveTo(FIRST_DATA_SEGMENT);
            append(Write.INT, Write.LONG);
            long midSegment = append(Write.INT, Write.LONG);
            append(Write.INT, Write.LONG);
            flush();
            truncate(midSegment);
            append(Write.INT, Write.LONG);
            flush();

            // truncation on a segment boundary
            moveTo(LAST_DATA_SEGMENT);
            long onBoundary = append(Write.INT, Write.LONG);
            append(Write.INT, Write.LONG);
            flush();
            truncate(onBoundary);
            append(Write.INT, Write.LONG);
            flush();

            // truncation back into an earlier file
            long earlierFile = append(Write.INT, Write.LONG);
            append(Write.INT, Write.bytes(FILE_SIZE), Write.LONG);
            flush();
            truncate(earlierFile);

            // restart before anything is appended to the file the truncation created
            restart();
            append(Write.INT, Write.LONG);
            flush();
            files.getLogFile().forceRotate();
            acknowledge();
            append(Write.INT, Write.bytes(SEGMENT_SIZE), Write.LONG);
            flush();

            // restart with unflushed entries in the buffer
            append(Write.INT, Write.LONG);
            append(Write.INT, Write.LONG);
            restart();
            append(Write.INT, Write.LONG);
            flush();
        }

        long append(Write... writes) throws IOException {
            var channel = files.getLogFile().currentWriteChannel();
            long entrySerial = serial++;
            channel.beginChecksumForWriting();
            channel.putVersion(KernelVersion.V2026_01.version());
            channel.putContentType(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
            for (var write : writes) {
                write.apply(channel, entrySerial);
            }
            channel.endCurrentEntry();
            var next = new ArrayList<>(current());
            next.add(channel.currentChecksum());
            assertThat(channel.currentIndex()).isEqualTo(next.size() - 1L);
            states.add(next);
            return channel.currentIndex();
        }

        void flush() throws IOException {
            files.getLogFile().currentWriteChannel().prepareForFlush().flush();
            acknowledge();
        }

        void truncate(long fromIndex) throws IOException {
            states.add(List.copyOf(current().subList(0, (int) fromIndex)));
            files.truncate(fromIndex);
            acknowledge();
        }

        void restart() throws IOException {
            files.close();
            acknowledge();
            assertThat(open()).isEqualTo(current().size() - 1L);
        }

        /**
         * Fills the given data segment until {@code left} bytes remain, then appends {@code entry} and checks that it
         * ended {@code expectedEnd} bytes into the following segment, in a new file if the segment was the last.
         */
        void crossBoundary(int segment, int left, int expectedEnd, Write... entry) throws IOException {
            moveTo(segment);
            append(Write.bytes(SEGMENT_SIZE - headerSize - left));
            assertThat(SEGMENT_SIZE - offsetInSegment()).isEqualTo(left == 0 ? SEGMENT_SIZE : left);
            long version = files.currentWriteLogPosition().getLogVersion();
            append(entry);
            assertThat(offsetInSegment())
                    .as("end of an entry crossing the boundary with %d bytes left", left)
                    .isEqualTo(expectedEnd);
            assertThat(files.currentWriteLogPosition().getLogVersion())
                    .as("rotated when crossing out of the last segment")
                    .isEqualTo(segment == LAST_DATA_SEGMENT ? version + 1 : version);
        }

        private int offsetInSegment() throws IOException {
            return (int) (files.currentWriteLogPosition().getByteOffset() % SEGMENT_SIZE);
        }

        /** Pads the log with entries until the next entry starts at the given offset of a data segment. */
        void moveTo(int segmentOffset) throws IOException {
            while (true) {
                long offset = files.currentWriteLogPosition().getByteOffset();
                long left = SEGMENT_SIZE - offset % SEGMENT_SIZE;
                if (left <= headerSize) {
                    // the next entry will pad to the following segment, rotating if this was the file's last
                    offset += left;
                    left = SEGMENT_SIZE;
                }
                if (offset == FILE_SIZE) {
                    offset = FIRST_DATA_SEGMENT;
                }
                if (offset == segmentOffset) {
                    return;
                }
                append(Write.bytes((int) (left - headerSize)));
            }
        }

        void adopt(List<Integer> entries) {
            states.add(List.copyOf(entries));
            acknowledge();
        }

        List<Integer> readAllEntryChecksums() throws IOException {
            var checksums = new ArrayList<Integer>();
            try (var reader = files.openReadChannel()) {
                while (true) {
                    try {
                        reader.goToEndOfEntry();
                    } catch (ReadPastEndException e) {
                        return checksums;
                    }
                    assertThat(reader.entryIndex()).isEqualTo(checksums.size());
                    checksums.add(reader.getChecksum());
                }
            }
        }

        /**
         * The recovered log must be a prefix of a state at least as recent as the last acknowledged one, and may
         * only lose acknowledged entries to a truncation that was in flight.
         */
        void assertValidRecovery(List<Integer> recovered) {
            var acknowledgedState = lastAcknowledged();
            var candidates = states.subList(acknowledged, states.size());
            int mustSurvive = candidates.stream()
                    .mapToInt(state -> commonPrefixLength(acknowledgedState, state))
                    .min()
                    .orElseThrow();
            assertThat(recovered)
                    .as("recovered entries must keep the first %d acknowledged entries", mustSurvive)
                    .hasSizeGreaterThanOrEqualTo(mustSurvive);
            assertThat(candidates)
                    .as(
                            "recovered entries %s must be a prefix of a state written since the last acknowledged one",
                            recovered)
                    .anyMatch(state -> state.size() >= recovered.size()
                            && state.subList(0, recovered.size()).equals(recovered));
        }

        List<Integer> current() {
            return states.get(states.size() - 1);
        }

        List<Integer> lastAcknowledged() {
            return states.get(acknowledged);
        }

        private void acknowledge() {
            acknowledged = states.size() - 1;
        }

        @Override
        public void close() throws IOException {
            if (files != null) {
                files.close();
                acknowledge();
            }
        }

        private static int commonPrefixLength(List<Integer> a, List<Integer> b) {
            int i = 0;
            while (i < a.size() && i < b.size() && a.get(i).equals(b.get(i))) {
                i++;
            }
            return i;
        }

        private static EnvelopedLogFiles newLogFiles(
                FileSystemAbstraction fs, MemoryTracker memoryTracker, Preallocation preallocation) {
            return new EnvelopedLogFiles(
                    new LogsRepository(fs, new SequentialFileNameHelper(LOGS_DIR, "raft.log")),
                    new BaseLogHeaderFactory(
                            new DatabaseConfig(DatabaseConfig.defaults()),
                            LatestVersions.LATEST_KERNEL_VERSION,
                            StoreIdentifier.newStoreIdentifier(12345),
                            new FakeClock()),
                    SEGMENT_SIZE,
                    2,
                    TOTAL_SEGMENTS,
                    memoryTracker,
                    ThresholdFactory.KEEP_ALL,
                    preallocation == Preallocation.ZERO_FILLED
                            ? new ZeroFillingPreallocator()
                            : ChannelNativeAccessor.EMPTY_ACCESSOR,
                    NullLogProvider.getInstance(),
                    LogTracers.NULL,
                    new EnvelopedLogHeaderCacheImpl());
        }
    }

    /**
     * Preallocates like posix_fallocate: the file is extended with zeros and the channel position is unchanged. The
     * zeros go through the channel, so the preallocation is itself a file system operation that can crash.
     */
    private static final class ZeroFillingPreallocator extends ChannelNativeAccessor.EmptyChannelNativeAccessor {
        @Override
        public void preallocateSpace(StoreChannel channel, long bytes, Path file) {
            try {
                long size = channel.size();
                if (size < bytes) {
                    channel.writeAll(ByteBuffer.allocate((int) (bytes - size)), size);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    @FunctionalInterface
    private interface Write {
        Write INT = (channel, serial) -> channel.putInt((int) serial);
        Write LONG = (channel, serial) -> channel.putLong(serial);

        static Write bytes(int length) {
            if (length < 0) {
                throw new IllegalArgumentException("Segment size " + SEGMENT_SIZE + " is too small for the case");
            }
            return (channel, serial) -> {
                var bytes = new byte[length];
                new Random(serial).nextBytes(bytes);
                channel.put(bytes, length);
            };
        }

        void apply(EnvelopeWriteChannel channel, long serial) throws IOException;
    }

    /**
     * Fails the given file system operation and every one after it, so nothing more reaches the disk.
     */
    private static final class CrashAtOperation implements Adversary {
        private final long crashAt;
        private final Random random = new Random(0);
        private long operations;
        private SimulatedCrash crashSite;

        CrashAtOperation(long crashAt) {
            this.crashAt = crashAt;
        }

        @SafeVarargs
        @Override
        public final void injectFailure(Class<? extends Throwable>... failureTypes) {
            if (crashSite != null) {
                throw new SimulatedCrash("Operation after simulated crash");
            }
            operations++;
            if (operations == crashAt) {
                crashSite = new SimulatedCrash("Simulated crash at file system operation " + crashAt);
                throw crashSite;
            }
        }

        @SafeVarargs
        @Override
        public final boolean injectFailureOrMischief(Class<? extends Throwable>... failureTypes) {
            injectFailure(failureTypes);
            return false;
        }

        @Override
        public Optional<Throwable> getLastAdversaryException() {
            return Optional.ofNullable(crashSite);
        }

        @Override
        public Random random() {
            return random;
        }

        boolean crashed() {
            return crashSite != null;
        }

        Optional<Throwable> crashSite() {
            return Optional.ofNullable(crashSite);
        }
    }

    private static final class SimulatedCrash extends RuntimeException {
        SimulatedCrash(String message) {
            super(message);
        }
    }
}
