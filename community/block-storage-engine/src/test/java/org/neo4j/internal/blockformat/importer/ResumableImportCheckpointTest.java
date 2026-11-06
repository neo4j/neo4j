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
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.neo4j.internal.batchimport.input.BadCollector.COLLECT_ALL;
import static org.neo4j.internal.batchimport.input.BadCollector.UNLIMITED_TOLERANCE;
import static org.neo4j.internal.blockformat.importer.ResumableImportCheckpoint.Step.NODE_ID_MAPPING;
import static org.neo4j.internal.blockformat.importer.ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING;
import static org.neo4j.io.fs.DefaultFileSystemAbstraction.APPEND_OPTIONS;
import static org.neo4j.io.fs.DefaultFileSystemAbstraction.TRUNCATE_OPTIONS;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.batchimport.api.input.RelationshipsIrRangeData;
import org.neo4j.batchimport.api.input.ResumableState;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.internal.batchimport.input.BadCollector;
import org.neo4j.internal.batchimport.input.ProblemReporters;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class ResumableImportCheckpointTest {
    private static final Group GROUP = new Group(0, "group");

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    private Path checkpoint;
    private Path report;
    private ResumableStateAccessor resumableStateAccessor;

    @BeforeEach
    void setUp() {
        checkpoint = directory.file("checkpoint");
        report = directory.file("import-report");
        resumableStateAccessor = new CheckpointingResumableStateAccessor();
    }

    @Test
    void shouldNotResumeWhenNoCheckpointWasWritten() throws IOException {
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isNull();
            assertThat(badCollector.badEntries()).isZero();
        }
    }

    @Test
    void shouldDiscardEntriesReportedBeforeTheFirstCheckpointWasReached() throws IOException {
        // given an attempt that reported bad entries but crashed before it got to checkpoint anything
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            badCollector.collectDuplicateNode(2, 2, GROUP, "source", 2);
        }
        assertThat(reportLineCount()).isEqualTo(2);

        // when resuming, which redoes the step that reported them
        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isNull();

            // then they are gone from the report, so redoing the step cannot double-report them
            assertThat(badCollector.badEntries()).isZero();
            assertThat(reportLineCount()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource(ResumableImportCheckpoint.Step.class)
    void shouldReadBackTheCheckpointedStep(ResumableImportCheckpoint.Step step) throws IOException {
        ResumableImportCheckpoint.checkpoint(step, resumableStateAccessor, Collector.EMPTY);

        assertThat(resumeFromLastCheckpoint(Collector.EMPTY)).isEqualTo(step);
    }

    @Test
    void shouldFailOnAnEmptyCheckpointRatherThanTreatItAsAbsent() throws IOException {
        fs.openAsOutputStream(checkpoint, false).close();

        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() -> resumeFromLastCheckpoint(Collector.EMPTY))
                .withMessageContaining("is incomplete");
    }

    @Test
    void shouldFailOnACheckpointTruncatedAfterItsStep() throws IOException {
        // a checkpoint whose step survived, but whose collector state is cut short
        try (var out = new DataOutputStream(fs.openAsOutputStream(checkpoint, false))) {
            out.writeByte(NODE_ID_MAPPING.ordinal());
            out.writeLong(1);
        }

        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThatExceptionOfType(IOException.class)
                    .isThrownBy(() -> resumeFromLastCheckpoint(badCollector))
                    .withMessageContaining("is incomplete");
        }
    }

    @Test
    void shouldFailOnACheckpointFromAnUnknownStep() throws IOException {
        writeCheckpointWithStepOrdinal((byte) ResumableImportCheckpoint.Step.values().length);

        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() -> resumeFromLastCheckpoint(Collector.EMPTY))
                .withMessageContaining("unknown import step");
    }

    @Test
    void shouldFailOnACheckpointWithANegativeStep() throws IOException {
        writeCheckpointWithStepOrdinal((byte) 0x80);

        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() -> resumeFromLastCheckpoint(Collector.EMPTY))
                .withMessageContaining("unknown import step");
    }

    private void writeCheckpointWithStepOrdinal(byte stepOrdinal) throws IOException {
        try (var out = new DataOutputStream(fs.openAsOutputStream(checkpoint, false))) {
            out.writeByte(stepOrdinal);
            out.writeLong(0);
            out.writeLong(0);
            out.writeBoolean(false);
            out.writeInt(0);
            out.writeByte(0);
        }
    }

    @Test
    void shouldResumeBadCollectorFromTheCheckpoint() throws IOException {
        // given a checkpoint taken after two bad entries, with a third one reported before the crash
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            badCollector.collectDuplicateNode(2, 2, GROUP, "source", 2);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.NODE_ID_MAPPING, resumableStateAccessor, badCollector);
            badCollector.collectDuplicateNode(3, 3, GROUP, "source", 3);
        }
        assertThat(reportLineCount()).isEqualTo(3);

        // when
        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isEqualTo(NODE_ID_MAPPING);

            // then the entry reported after the checkpoint is discarded, so redoing the step cannot double-report it
            assertThat(badCollector.badEntries()).isEqualTo(2);
            assertThat(reportLineCount()).isEqualTo(2);
        }
    }

    @Test
    void shouldResumeProgressReportFromTheCheckpoint() throws IOException {
        var report = new DetailedProgressReportBase(42, 69, true);
        report.registerNodeStats(ApplicationMode.CREATE, IntSets.immutable.of(1, 2));
        report.registerRelationshipStats(ApplicationMode.CREATE, 5);
        report.nodeIdMappingTimer().start();
        report.nodeIdMappingTimer().end();
        ResumableImportCheckpoint.checkpoint(NODE_ID_MAPPING, resumableStateAccessor, report);
        var expected = report.resumableSnapshot();

        var resumedReport = new DetailedProgressReportBase(42, 69, true);
        assertThat(resumeFromLastCheckpoint(resumedReport)).isEqualTo(NODE_ID_MAPPING);

        assertThat(resumedReport.resumableSnapshot()).isEqualTo(expected);
    }

    @Test
    void shouldResumeFromTheCheckpointThatReplacedAnEarlierOne() throws IOException {
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.NODE_ID_MAPPING, resumableStateAccessor, badCollector);
            badCollector.collectDuplicateNode(2, 2, GROUP, "source", 2);
            badCollector.collectDuplicateNode(3, 3, GROUP, "source", 3);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING, resumableStateAccessor, badCollector);
            badCollector.collectDuplicateNode(4, 4, GROUP, "source", 4);
        }

        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isEqualTo(RELATIONSHIP_IR_WRITING);

            assertThat(badCollector.badEntries()).isEqualTo(3);
            assertThat(reportLineCount()).isEqualTo(3);
        }
    }

    @Test
    void shouldCheckpointAgainAfterResuming() throws IOException {
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.NODE_ID_MAPPING, resumableStateAccessor, badCollector);
        }

        try (var badCollector = collector(APPEND_OPTIONS)) {
            this.resumeFromLastCheckpoint(badCollector);
            badCollector.collectDuplicateNode(2, 2, GROUP, "source", 2);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING, resumableStateAccessor, badCollector);
        }

        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isEqualTo(RELATIONSHIP_IR_WRITING);
            assertThat(badCollector.badEntries()).isEqualTo(2);
            assertThat(reportLineCount()).isEqualTo(2);
        }
    }

    @Test
    void shouldCheckpointAndResumeSeveralStatesTogether() throws IOException {
        var originalRanges = List.of(
                new RelationshipsIrRangeData(
                        Map.of(RelationshipsIRPhase.INITIAL_PASS, true, RelationshipsIRPhase.FINAL_PASS, false),
                        false,
                        10,
                        false),
                new RelationshipsIrRangeData(
                        Map.of(RelationshipsIRPhase.INITIAL_PASS, false, RelationshipsIRPhase.FINAL_PASS, false),
                        true,
                        20,
                        true));
        List<RelationshipsIrRangeData> resumedRanges = new ArrayList<>();
        ResumableState relationshipsIrState = new ResumableState() {
            @Override
            public void checkpoint(ResumableStateDataBuilder checkpointDataBuilder) {
                originalRanges.forEach(checkpointDataBuilder::addRelationshipsIrRange);
            }

            @Override
            public void resumeFromCheckpoint(ResumableStateData resumableStateData) {
                resumedRanges.addAll(resumableStateData.relationshipsIrRanges());
            }

            @Override
            public void resumeFromStart() {}
        };

        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.RELATIONSHIP_IR_WRITING,
                    resumableStateAccessor,
                    badCollector,
                    relationshipsIrState);
        }

        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector, relationshipsIrState))
                    .isEqualTo(RELATIONSHIP_IR_WRITING);

            // then the collector's state and the other state's ranges both survive the round trip through one
            // checkpoint
            assertThat(badCollector.badEntries()).isEqualTo(1);
            assertThat(resumedRanges).containsExactlyElementsOf(originalRanges);
        }
    }

    @Test
    void shouldLeaveThePreviousCheckpointIntactWhenTheNextOneCannotBeAssembled() throws IOException {
        try (var badCollector = collector(TRUNCATE_OPTIONS)) {
            badCollector.collectDuplicateNode(1, 1, GROUP, "source", 1);
            ResumableImportCheckpoint.checkpoint(
                    ResumableImportCheckpoint.Step.NODE_ID_MAPPING, resumableStateAccessor, badCollector);
        }

        // when a later checkpoint fails after the step made it into the checkpoint, but before the collector state did
        var failing = mock(Collector.class);
        doThrow(new IOException("No space left on device")).when(failing).checkpoint(any());
        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() ->
                        ResumableImportCheckpoint.checkpoint(RELATIONSHIP_IR_WRITING, resumableStateAccessor, failing));

        // then the checkpoint that is on record is still the complete earlier one, and still resumable
        try (var badCollector = collector(APPEND_OPTIONS)) {
            assertThat(resumeFromLastCheckpoint(badCollector)).isEqualTo(NODE_ID_MAPPING);
            assertThat(badCollector.badEntries()).isEqualTo(1);
            assertThat(reportLineCount()).isEqualTo(1);
        }
    }

    private ResumableImportCheckpoint.Step resumeFromLastCheckpoint(ResumableState... states) throws IOException {
        ResumableImportCheckpoint.Resumer resumer = ResumableImportCheckpoint.resumer(resumableStateAccessor);
        ResumableImportCheckpoint.Step lastCompletedStep = resumer.getLastCompletedStep();
        resumer.resume(states);
        return lastCompletedStep;
    }

    private Collector collector(Set<OpenOption> options) throws IOException {
        return BadCollector.create(
                ProblemReporters.jsonOutputProblemHandler(fs.open(report, options)),
                UNLIMITED_TOLERANCE,
                COLLECT_ALL,
                false);
    }

    private int reportLineCount() throws IOException {
        try (var input = fs.openAsInputStream(report)) {
            String contents = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            return contents.isEmpty() ? 0 : (int) contents.lines().count();
        }
    }

    /**
     * Replaces the checkpoint on every write, like {@code ImportContext} does.
     */
    private class CheckpointingResumableStateAccessor implements ResumableStateAccessor {

        @Override
        public void persistNodesPerRange(long nodesPerRange) {}

        @Override
        public long lastNodesPerRange() {
            return NO_PREVIOUS_NODES_PER_RANGE;
        }

        @Override
        public void writeCheckpoint(ResumableStateData resumableStateData) throws IOException {
            try (var out = fs.openAsOutputStream(checkpoint, false)) {
                out.write(resumableStateData.asByteArray());
            }
        }

        @Override
        public DataInputStream lastCheckpoint() {
            try {
                if (!fs.fileExists(checkpoint)) {
                    return null;
                }
                return new DataInputStream(fs.openAsInputStream(checkpoint));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public Duration resumableImportCheckpointInterval() {
            return Duration.ofSeconds(0);
        }
    }
}
