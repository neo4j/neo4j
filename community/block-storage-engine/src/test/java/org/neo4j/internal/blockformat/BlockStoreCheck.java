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
package org.neo4j.internal.blockformat;

import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.nio.file.Path;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.NullLog;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.wal.LogFormatVersionProvider;
import org.neo4j.wal.files.LogFilesBuilder;

/**
 * Runs the block format's own consistency checker over a store directory.
 * <p>
 * Everything sleipnir asserts about its output, it asserts by reading back its own bytes, which cannot catch a
 * misunderstanding of the format that the encoder and the reader share. This is the independent opinion.
 * <p>
 * Argument: the database directory, as {@code BlockDatabaseLayout.ofFlat} lays it out.
 */
public class BlockStoreCheck {
    public static void main(String[] args) throws Exception {
        Path db = Path.of(args.length > 0 ? args[0] : System.getProperty("user.home") + "/import/tmp/finish/store");
        FileSystemAbstraction fs = new DefaultFileSystemAbstraction();
        JobScheduler scheduler = new ThreadPoolJobScheduler();
        var summary = new ConsistencySummaryStatistics();
        var logs = new AssertableLogProvider();
        var life = new org.neo4j.kernel.lifecycle.LifeSupport();
        try (var pageCache = new MuninnPageCache(fs, scheduler, MuninnPageCache.forPages(20_000))) {
            BlockDatabaseLayout layout = BlockDatabaseLayout.ofFlat(db);
            Config config = Config.defaults();
            // Real providers, not IndexProviderMap.EMPTY: a store with a token index in it cannot be checked
            // without them, and one with property indexes is only half checked. See BlockIndexProviders.
            var tokenHolders = new BlockStorageEngineFactory()
                    .loadReadOnlyTokens(
                            fs, layout, config, pageCache, PageCacheTracer.NULL, true, NULL_CONTEXT_FACTORY, INSTANCE);
            var indexProviders = BlockIndexProviders.create(
                    life,
                    config,
                    layout,
                    fs,
                    pageCache,
                    scheduler,
                    new org.neo4j.logging.internal.SimpleLogService(logs),
                    tokenHolders,
                    NULL_CONTEXT_FACTORY,
                    PageCacheTracer.NULL);
            life.start();
            var logTail = LogFilesBuilder.readableBuilder(
                            layout,
                            fs,
                            KernelVersionProvider.THROWING_PROVIDER,
                            LogFormatVersionProvider.THROWING_PROVIDER)
                    .build()
                    .getTailMetadata();
            System.out.printf("checking %s%n", db);
            long start = System.nanoTime();
            new BlockStorageEngineFactory()
                    .consistencyCheck(
                            fs,
                            layout,
                            config,
                            pageCache,
                            indexProviders,
                            logs.getLog("checker"),
                            NullLog.getInstance(),
                            summary,
                            Runtime.getRuntime().availableProcessors(),
                            mebiBytes(500),
                            System.out,
                            true,
                            ConsistencyFlags.ALL,
                            NULL_CONTEXT_FACTORY,
                            PageCacheTracer.NULL,
                            logTail,
                            INSTANCE,
                            ConsistencyCheckMonitor.NO_MONITOR);
            System.out.printf("%nchecked in %.1f s%n", (System.nanoTime() - start) / 1e9);
            System.out.printf("inconsistencies %d%n", summary.getTotalInconsistencyCount());
            System.out.println(summary);
            if (summary.getTotalInconsistencyCount() > 0) {
                // Bounded: a store where every record is wrong produces one message per record, and
                // serialising twenty million of them into one string runs the JVM out of memory before
                // anybody gets to read the first.
                String[] lines = logs.serialize().split("\n");
                // -DcomplaintsFile=<path> writes all of them. Twenty-five is enough to recognise a familiar
                // failure and useless for an unfamiliar one, where the question is always which entities are
                // affected rather than what the first one says.
                String complaintsFile = System.getProperty("complaintsFile");
                if (complaintsFile != null) {
                    java.nio.file.Files.write(java.nio.file.Path.of(complaintsFile), java.util.List.of(lines));
                    System.out.printf("%,d complaints written to %s%n", lines.length, complaintsFile);
                }
                for (int i = 0; i < Math.min(lines.length, 25); i++) {
                    System.out.println(lines[i]);
                }
                if (lines.length > 25) {
                    System.out.printf("... and %,d more%n", lines.length - 25);
                }
            }
        } finally {
            life.shutdown();
            scheduler.close();
        }
        System.out.flush();
        System.exit(summary.getTotalInconsistencyCount() == 0 ? 0 : 1);
    }
}
