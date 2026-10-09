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
package org.neo4j.wal.checkpoint;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.test.LatestVersions.LATEST_KERNEL_VERSION;
import static org.neo4j.wal.checkpoint.CheckpointLogSerializationHelper.ACTUAL_ROTATION_THRESHOLD;
import static org.neo4j.wal.checkpoint.CheckpointLogSerializationHelper.fillWithCheckpointsWithCallback;
import static org.neo4j.wal.checkpoint.LogCheckPointEvent.NULL;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.test.LatestVersions;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;

@EnabledOnOs(OS.LINUX)
class PreallocatedCheckpointLogFileRotationIT extends CheckpointLogFileRotationIT {
    @Override
    protected boolean preallocateLogs() {
        return true;
    }

    @Override
    protected long expectedNewFileSize() {
        return ACTUAL_ROTATION_THRESHOLD;
    }

    @Test
    void writeCheckpointsIntoPreallocatedFile() throws IOException {
        var checkpointFile = walService.getCheckpointFile();
        var checkpointAppender = checkpointFile.getCheckpointAppender();
        LogPosition logPosition = new LogPosition(1000, 12345);
        var transactionId = new TransactionId(100, 101, 102);
        var reason = "checkpoints in preallocated file";
        for (int i = 0; i < 2; i++) {
            checkpointAppender.checkPoint(
                    NULL,
                    transactionId,
                    new AppendBatchInfo(
                            transactionId.id() + 7,
                            logPosition,
                            UNKNOWN_CONSENSUS_INDEX,
                            UNKNOWN_CHECKSUM,
                            LATEST_KERNEL_VERSION),
                    LatestVersions.LATEST_KERNEL_VERSION,
                    logPosition,
                    Instant.now(),
                    reason);
        }
        var matchedFiles = checkpointFile.getMatchedFiles();
        assertThat(matchedFiles).hasSize(1);
    }

    @Test
    void writeCheckpointsIntoSeveralPreallocatedFiles() throws IOException {
        var checkpointFile = walService.getCheckpointFile();
        var checkpointAppender = checkpointFile.getCheckpointAppender();

        checkpointFile.rotate();

        fillWithCheckpointsWithCallback(
                5,
                checkpointAppender,
                index -> assertThat(getMatchedFilesUnchecked(checkpointFile))
                        .hasSize(index + 2)
                        .allMatch(this::sizeEqualsToPreallocatedFile));

        assertThat(checkpointFile.getMatchedFiles()).hasSize(6).allMatch(this::sizeEqualsToPreallocatedFile);
    }

    private Path[] getMatchedFilesUnchecked(CheckpointFile checkpointFile) {
        try {
            return checkpointFile.getMatchedFiles();
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    private boolean sizeEqualsToPreallocatedFile(Path path) {
        try {
            return Files.size(path) <= CheckpointLogSerializationHelper.getMaxCheckpointFileSize();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
