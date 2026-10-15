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
package org.neo4j.wal.files.checkpoint;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.kernel.KernelVersionProviders.fixed;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_COMMIT_TIMESTAMP;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.wal.checkpoint.LogCheckPointEvent.NULL;
import static org.neo4j.wal.entry.LogSegments.DEFAULT_LOG_SEGMENT_SIZE;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.TestCommandReaderFactory;
import org.neo4j.kernel.impl.transaction.SimpleTransactionIdStore;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.Neo4jLayoutExtension;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.CheckpointInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.WALService;
import org.neo4j.wal.checkpoint.CheckpointFile;
import org.neo4j.wal.checkpoint.DetachedCheckpointAppender;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11;
import org.neo4j.wal.files.LogFilesBuilder;

@Neo4jLayoutExtension
@ExtendWith(LifeExtension.class)
class CheckpointSegmentAlignmentTest {
    private static final KernelVersion KERNEL_VERSION = KernelVersion.VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED;

    @Inject
    private DatabaseLayout databaseLayout;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private LifeSupport life;

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V9", "V10", "V11"})
    void checkpointsAreWrittenBackToBackAcrossSegmentBoundaries(LogFormat logFormat) throws IOException {
        CheckpointFile checkpointFile = startCheckpointFile(logFormat);
        var appender = (DetachedCheckpointAppender) checkpointFile.getCheckpointAppender();
        int recordSize = DetachedCheckpointLogEntrySerializerV2026_11.checkPointRecordSizeDependingOnVersion(logFormat);

        long startPosition = appender.getCurrentPosition();
        if (logFormat.usesSegments()) {
            assertThat(startPosition % DEFAULT_LOG_SEGMENT_SIZE).isZero();
            assertThat(DEFAULT_LOG_SEGMENT_SIZE % recordSize).isZero();
        }

        int checkpoints = 3 * DEFAULT_LOG_SEGMENT_SIZE / recordSize + 3;
        for (int i = 1; i <= checkpoints; i++) {
            appender.checkPoint(
                    NULL,
                    new TransactionId(i, i, 3),
                    new AppendBatchInfo(i, new LogPosition(1, i), UNKNOWN_CONSENSUS_INDEX, i, KERNEL_VERSION),
                    KERNEL_VERSION,
                    new LogPosition(1, i),
                    Instant.now(),
                    reason(i));
            assertThat(appender.getCurrentPosition())
                    .withFailMessage("Checkpoint %d was padded or misaligned", i)
                    .isEqualTo(startPosition + (long) i * recordSize);
        }
        assertThat(checkpointFile.getCurrentLogVersion()).isZero();

        List<CheckpointInfo> read = checkpointFile.reachableCheckpoints();
        assertThat(read).hasSize(checkpoints);
        for (int i = 1; i <= checkpoints; i++) {
            CheckpointInfo checkpoint = read.get(i - 1);
            assertThat(checkpoint.appendIndex()).isEqualTo(i);
            assertThat(checkpoint.checkpointEntryPosition().getByteOffset())
                    .isEqualTo(startPosition + (long) (i - 1) * recordSize);
            assertThat(checkpoint.reason()).isEqualTo(reason(i));
        }
    }

    private static String reason(int i) {
        // Varied lengths, all within the smallest description size
        return "checkpoint " + i + " " + "r".repeat(i % 200);
    }

    private CheckpointFile startCheckpointFile(LogFormat logFormat) throws IOException {
        var config = Config.newBuilder()
                .set(GraphDatabaseInternalSettings.allow_new_log_format_on_upgrade_or_create, logFormat.usesSegments())
                .set(GraphDatabaseInternalSettings.merged_log, logFormat == LogFormat.V11)
                .build();
        WALService walService = LogFilesBuilder.writeableBuilder(
                        databaseLayout, fileSystem, fixed(KERNEL_VERSION), () -> logFormat)
                .withConfig(config)
                .withTransactionIdStore(new SimpleTransactionIdStore(
                        2L, 3L, KERNEL_VERSION, 0, BASE_TX_COMMIT_TIMESTAMP, UNKNOWN_CONSENSUS_INDEX, 0, 0))
                .withCommandReaderFactory(TestCommandReaderFactory.INSTANCE)
                .withStoreId(new StoreId(1, 2, "engine-1", "format-1", 3, 4))
                .build();
        life.add(walService);
        life.start();
        return walService.getCheckpointFile();
    }
}
