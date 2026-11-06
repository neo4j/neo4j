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
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.csv.reader.Configuration.COMMAS;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeRange;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipRange;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.IndexImporterFactoryImpl;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.scheduler.JobSchedulerExtension;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.wal.EmptyLogTailMetadata;

@ExtendWith({JobSchedulerExtension.class, PageCacheSupportExtension.class})
@TestDirectoryExtension
class SchemaRecordWritingStepTest {

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private JobScheduler jobScheduler;

    @Test
    void shouldWriteSchemaRecordsAndTokens() throws IOException {
        var index1 = "Index1";
        var index2 = "Index2";
        var index3 = "Index3";

        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        var dbConfig = Config.defaults();
        var logMetadataProvider = new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig));

        try (var stores = Stores.blockStores(fs, layout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider)
                .build()) {
            stores.start();
            var writingStep = new SchemaRecordWritingStep(
                    fs,
                    layout,
                    estimates(List.of()),
                    stores,
                    pageCache,
                    jobScheduler,
                    dbConfig,
                    DEFAULT,
                    new IndexImporterFactoryImpl(),
                    logMetadataProvider,
                    Collector.EMPTY,
                    NullLogService.getInstance(),
                    ProgressMonitorFactory.NONE,
                    new PrintStream(OutputStream.nullOutputStream()),
                    new DetailedProgressReportBase(0, 0, false),
                    INSTANCE,
                    PageCacheTracer.NULL,
                    NULL_CONTEXT_FACTORY);
            writingStep.writeSchemaRecords(List.of(
                    new NodeRange(index1, "Thing1", List.of("prop1"), true),
                    new RelationshipRange(index2, "TYPE_2", List.of("prop2"), true),
                    new NodeRange(index3, "Thing3", List.of("prop3", "prop4"), true)));

            stores.reloadSchemaCacheUnchecked();
            var tokenHolders = stores.loadTokens(CursorContext.NULL_CONTEXT);
            int thing1 = tokenHolders.labelForName("Thing1");
            int thing3 = tokenHolders.labelForName("Thing3");
            assertThat(thing1).isIn(0, 1);
            assertThat(thing3).isIn(0, 1);
            assertThat(thing1).isNotEqualTo(thing3);
            assertThat(tokenHolders.relationshipForName("TYPE_2")).isEqualTo(0);

            int prop1 = tokenHolders.propertyForName("prop1");
            int prop2 = tokenHolders.propertyForName("prop2");
            int prop3 = tokenHolders.propertyForName("prop3");
            int prop4 = tokenHolders.propertyForName("prop4");

            assertThat(tokenHolders.propertyForName("prop5"))
                    .as("Relationship IRs not yet scanned so type not created")
                    .isEqualTo(TokenConstants.NO_TOKEN);

            assertThat(stores.schemaCache.indexForName(index1)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.NODE);
                assertThat(schema.getPropertyId()).isEqualTo(prop1);
            });
            assertThat(stores.schemaCache.indexForName(index2)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.RELATIONSHIP);
                assertThat(schema.getPropertyId()).isEqualTo(prop2);
            });
            assertThat(stores.schemaCache.indexForName(index3)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.NODE);
                assertThat(schema.getPropertyIds()).isEqualTo(new int[] {prop3, prop4});
            });
        }
    }

    private Estimates estimates(List<SchemaCommand> schemaCommands) throws IOException {
        var csvInput = new CsvInput(
                DataFactories.datas(),
                DataFactories.defaultFormatNodeFileHeader(),
                DataFactories.datas(),
                DataFactories.defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                COMMAS,
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE);
        return csvInput.validateAndEstimate(new BlockPropertySizeCalculator(), DEFAULT.maxNumberOfWorkerThreads());
    }
}
