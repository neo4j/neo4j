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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.logging.NullLog;
import org.neo4j.test.OnDemandJobScheduler;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@TestDirectoryExtension
class BlockImportProfileRecorderTest {
    private static final Logger log = LoggerFactory.getLogger(BlockImportProfileRecorderTest.class);
    private Configuration config;
    private OnDemandJobScheduler scheduler;
    private BlockImportProfileRecorder recorder;
    private Path logsDir;

    @Inject
    TestDirectory testDirectory;

    @Inject
    protected FileSystemAbstraction fileSystem;

    @BeforeEach
    void setUp() throws IOException {
        scheduler = new OnDemandJobScheduler(false);
        logsDir = testDirectory.directory("logs");
        config = new Configuration.Overridden(Configuration.DEFAULT) {
            @Override
            public Path captureProfileResultPath() {
                return logsDir;
            }
        };
        recorder = BlockImportProfileRecorder.create(fileSystem, config, NullLog.getInstance(), logsDir, scheduler);
    }

    @AfterEach
    void tearDown() throws IOException {
        try (var ignored = scheduler;
                var ignored2 = recorder) {}
    }

    @Test
    void shouldTriggerJfrCaptureOnDemandAndCreateFiles() throws Exception {
        // run profile creates first jfr (in the main thread of the importer)
        recorder.runProfile();
        // first scheduled run (background thread)
        scheduler.runJob();
        // second scheduled run (background thread)
        scheduler.runJob();

        try (Stream<Path> s = Files.walk(logsDir)) {
            List<Path> jfrList = s.filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".jfr"))
                    .collect(Collectors.toList());
            assertThat(jfrList).hasSize(3);
        }
    }
}
