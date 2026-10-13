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
package org.neo4j.kernel.impl.index.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.common.EntityType;
import org.neo4j.internal.helpers.collection.BoundedIterable;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StandalonePageCacheFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.scheduler.JobSchedulerFactory;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;

@EphemeralPageCacheExtension
class TokenIndexImporterTest {
    private static final IndexDescriptor INDEX = IndexPrototype.forSchema(
                    SchemaDescriptors.forAnyEntityTokens(EntityType.NODE))
            .withIndexType(IndexType.LOOKUP)
            .withIndexProvider(AllIndexProviderDescriptors.TOKEN_DESCRIPTOR)
            .withName("labels")
            .materialise(1);

    @Inject
    private EphemeralFileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    private final DatabaseLayout layout = DatabaseLayout.ofFlat(Path.of("db"));

    /**
     * What a crash after a checkpoint leaves: the entries written before it, none written after - even with the later
     * pages flushed to the file, and one of them a range the checkpoint already held - and an importer opened again
     * over it that writes those entities again ends with each exactly once.
     */
    @Test
    void comesBackAsItWasCheckpointedAfterACrash() throws Exception {
        EphemeralFileSystemAbstraction crashed;
        IndexImporter importer = importer(fs, pageCache);
        write(importer, 0, 100, 1);
        importer.checkpoint();
        write(importer, 100, 200, 2);
        pageCache.flushAndForce(org.neo4j.io.pagecache.tracing.DatabaseFlushEvent.NULL);
        crashed = fs.snapshot();
        importer.close();

        try (JobScheduler scheduler = JobSchedulerFactory.createInitialisedScheduler();
                EphemeralFileSystemAbstraction after = crashed;
                PageCache cache = StandalonePageCacheFactory.createPageCache(after, scheduler)) {
            assertThat(entries(after, cache)).isEqualTo(expected(0, 100, 1));

            IndexImporter again = importer(after, cache);
            write(again, 100, 200, 2);
            again.close();
            Map<Long, Integer> both = expected(0, 100, 1);
            both.putAll(expected(100, 200, 2));
            assertThat(entries(after, cache)).isEqualTo(both);
        }
    }

    @Test
    void refusesToCheckpointWhileAWriterIsOpen() throws Exception {
        try (IndexImporter importer = importer(fs, pageCache)) {
            try (IndexImporter.Writer writer = importer.writer(true)) {
                writer.add(0, new int[] {1});
                assertThatThrownBy(importer::checkpoint).isInstanceOf(IllegalStateException.class);
            }
            importer.checkpoint();
        }
    }

    private IndexImporter importer(EphemeralFileSystemAbstraction fileSystem, PageCache cache) {
        return new TokenIndexImporter(
                INDEX,
                layout,
                fileSystem,
                cache,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                Sets.immutable.empty(),
                StorageEngineIndexingBehaviour.EMPTY);
    }

    private static void write(IndexImporter importer, long from, long to, int label) throws IOException {
        try (IndexImporter.Writer writer = importer.writer(true)) {
            for (long entity = from; entity < to; entity++) {
                writer.add(entity, new int[] {label});
            }
        }
    }

    private static Map<Long, Integer> expected(long from, long to, int label) {
        Map<Long, Integer> entries = new TreeMap<>();
        for (long entity = from; entity < to; entity++) {
            entries.put(entity, label);
        }
        return entries;
    }

    /** @return every entity the index holds, with its one label. */
    private Map<Long, Integer> entries(EphemeralFileSystemAbstraction fileSystem, PageCache cache) throws Exception {
        Map<Long, Integer> entries = new TreeMap<>();
        try (TokenIndexAccessor<?> accessor = TokenIndexImporter.tokenIndexAccessor(
                        INDEX,
                        layout,
                        fileSystem,
                        cache,
                        NULL_CONTEXT_FACTORY,
                        PageCacheTracer.NULL,
                        Sets.immutable.empty(),
                        StorageEngineIndexingBehaviour.EMPTY);
                BoundedIterable<EntityTokenRange> ranges = accessor.newAllEntriesTokenReader(0, 1_000, NULL_CONTEXT)) {
            for (EntityTokenRange range : ranges) {
                for (long entity : range.entities()) {
                    int[] tokens = range.tokens(entity);
                    if (tokens.length > 0) {
                        assertThat(tokens).as("entity %d", entity).hasSize(1);
                        assertThat(entries.put(entity, tokens[0])).isNull();
                    }
                }
            }
        }
        return entries;
    }
}
