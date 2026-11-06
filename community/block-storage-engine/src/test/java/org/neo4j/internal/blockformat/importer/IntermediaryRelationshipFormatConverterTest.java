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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.io.IOException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.configuration.Config;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
@ExtendWith(LifeExtension.class)
class IntermediaryRelationshipFormatConverterTest {
    private static final String TEST_SOURCE = "data.csv";
    private static final long TEST_LINE = 44;
    private static final String VALID_TYPE = "KNOWS";

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private LifeSupport life;

    private Stores stores;
    private BlockBatchImporterLogic.BatchingTokens propertyKeyTokens;
    private BlockBatchImporterLogic.BatchingTokens typeTokens;
    private RelationshipsToImportLater relationshipsToImportLater;

    @BeforeEach
    void setUp() throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        stores = life.add(blockStoresForLatestKernelVersion(directory.getFileSystem(), layout, pageCache)
                .build());
        KernelVersion kernelVersion = KernelVersion.getLatestVersion(Config.defaults());
        propertyKeyTokens = new BlockBatchImporterLogic.BatchingTokens(
                stores.propertyKeyTokenStore, kernelVersion, NULL_CONTEXT_FACTORY);
        typeTokens = new BlockBatchImporterLogic.BatchingTokens(
                stores.relationshipTypeTokenStore, kernelVersion, NULL_CONTEXT_FACTORY);
        relationshipsToImportLater = new RelationshipsToImportLater(
                directory.getFileSystem(),
                directory.file("laters"),
                BlockCommandReaderFactory.INSTANCE.get(kernelVersion).versionCustomizations(),
                NodeIdRange.fromNumRangesUnchecked(1000, 1),
                (int) kibiBytes(100),
                EmptyMemoryTracker.INSTANCE);
    }

    @AfterEach
    void teardown() {
        stores.shutdown();
    }

    @Test
    void shouldReportBadRelationshipWhenStringTypeIsNull() throws IOException {
        Collector collector = mock(Collector.class);
        try (var converter = newConverter(collector)) {
            converter.startId(0);
            converter.endId(1);
            converter.type(null);
            converter.sourceDescription(TEST_SOURCE);
            converter.lineNumber(TEST_LINE);
            converter.endOfEntity();
        }

        verify(collector)
                .collectBadRelationship(
                        eq(0L), eq(null), eq(null), eq(1L), eq(null), eq(null), eq(TEST_SOURCE), eq(TEST_LINE));
        assertThat(relationshipsToImportLater.count()).isZero();
    }

    @Test
    void shouldReportBadRelationshipWhenIntTypeIsNoToken() throws IOException {
        Collector collector = mock(Collector.class);
        try (var converter = newConverter(collector)) {
            converter.startId(0);
            converter.endId(1);
            converter.type(NO_TOKEN);
            converter.sourceDescription(TEST_SOURCE);
            converter.lineNumber(TEST_LINE);
            converter.endOfEntity();
        }

        verify(collector)
                .collectBadRelationship(
                        eq(0L), eq(null), eq(null), eq(1L), eq(null), eq(null), eq(TEST_SOURCE), eq(TEST_LINE));
        assertThat(relationshipsToImportLater.count()).isZero();
    }

    @Test
    void shouldProcessValidRelationshipAfterBadOne() throws IOException {
        Collector collector = mock(Collector.class);
        try (var converter = newConverter(collector)) {
            converter.startId(0);
            converter.endId(1);
            converter.type(null);
            converter.sourceDescription(TEST_SOURCE);
            converter.lineNumber(TEST_LINE);
            converter.endOfEntity();

            converter.startId(2);
            converter.endId(3);
            converter.type(VALID_TYPE);
            converter.sourceDescription(TEST_SOURCE);
            converter.lineNumber(TEST_LINE + 1);
            converter.endOfEntity();
        }

        verify(collector)
                .collectBadRelationship(
                        eq(0L), eq(null), eq(null), eq(1L), eq(null), eq(null), eq(TEST_SOURCE), eq(TEST_LINE));
        verify(collector, never())
                .collectBadRelationship(any(), any(), any(), any(), any(), any(), eq(TEST_SOURCE), eq(TEST_LINE + 1));
        assertThat(relationshipsToImportLater.count()).isOne();
    }

    @Test
    void shouldReportBadRelationshipWhenStringTypeIsNullAndStartIdIsExternal() throws IOException {
        Collector collector = mock(Collector.class);
        var idMapper = mock(IdMapper.class);
        var idMapperGetter = mock(IdMapper.Getter.class);
        when(idMapper.newGetter(anyInt())).thenReturn(idMapperGetter);
        when(idMapperGetter.get(any(Object[].class), any(Group[].class)))
                .thenAnswer(invocation -> new long[] {10L, 11L});
        Group startGroup = mock(Group.class);
        Group endGroup = mock(Group.class);
        try (var converter = new IntermediaryRelationshipFormatConverter(
                0,
                relationshipsToImportLater,
                idMapper,
                typeTokens,
                propertyKeyTokens,
                collector,
                Configuration.DEFAULT)) {
            converter.startId("a", startGroup);
            converter.endId("b", endGroup);
            converter.type(null);
            converter.sourceDescription(TEST_SOURCE);
            converter.lineNumber(TEST_LINE);
            converter.endOfEntity();
        }

        verify(collector)
                .collectBadRelationship(
                        eq("a"),
                        eq(startGroup),
                        eq(null),
                        eq("b"),
                        eq(endGroup),
                        eq(null),
                        eq(TEST_SOURCE),
                        eq(TEST_LINE));
        assertThat(relationshipsToImportLater.count()).isZero();
    }

    private IntermediaryRelationshipFormatConverter newConverter(Collector collector) {
        var idMapper = mock(IdMapper.class);
        var idMapperGetter = mock(IdMapper.Getter.class);
        when(idMapper.newGetter(anyInt())).thenReturn(idMapperGetter);
        return new IntermediaryRelationshipFormatConverter(
                0,
                relationshipsToImportLater,
                idMapper,
                typeTokens,
                propertyKeyTokens,
                collector,
                Configuration.DEFAULT);
    }
}
