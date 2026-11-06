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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.store_segment_size;
import static org.neo4j.configuration.GraphDatabaseSettings.preallocate_store_files;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.BIG_PROPERTY_STORE;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.kernel.api.index.IndexDirectoryStructure.directoriesByProvider;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.graphdb.schema.IndexDefinition;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions.SegmentedOpenOption;
import org.neo4j.kernel.impl.coreapi.schema.IndexDefinitionImpl;
import org.neo4j.wal.checkpoint.CheckPointer;
import org.neo4j.wal.checkpoint.SimpleTriggerInfo;

class BlockSegmentedStoreIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("Doc");
    private static final String KEY = "content";

    private static final int BATCHES = 20;
    private static final int NODES_PER_BATCH = 1_000;
    private static final long CREATION_SEGMENT_SIZE = mebiBytes(16);

    private long configuredSegmentSize = CREATION_SEGMENT_SIZE;

    @Override
    protected Map<Setting<?>, Object> settings() {
        var settings = super.settings();
        settings.put(store_segment_size, configuredSegmentSize);
        settings.put(preallocate_store_files, false);
        return settings;
    }

    @Test
    void segmentedStoreAndIndexFilesWhenSegmentationEnabled() throws IOException {
        assertThat(storageEngine().getOpenOptions()).anyMatch(SegmentedOpenOption.class::isInstance);

        IndexDefinition indexDefinition = createIndex();
        run(tx -> tx.schema().awaitIndexesOnline(5, TimeUnit.MINUTES));
        writeData("abcde12345".repeat(250));

        dependencies.resolveDependency(CheckPointer.class).forceCheckPoint(new SimpleTriggerInfo("segmentation test"));

        Path databaseDirectory = layout.databaseDirectory();
        var fs = testDirectory.getFileSystem();

        Path indexPath = directoriesByProvider(layout.databaseDirectory())
                .forProvider(AllIndexProviderDescriptors.RANGE_DESCRIPTOR)
                .directoryForIndex(((IndexDefinitionImpl) indexDefinition)
                        .getIndexReference()
                        .getId());
        Path[] indexFiles = fs.listFiles(indexPath);

        assertThat(indexFiles).hasSize(8);
        for (Path indexFile : indexFiles) {
            assertThat(fs.getFileSize(indexFile)).isLessThanOrEqualTo(mebiBytes(16));
        }

        assertThat(fs.listFiles(databaseDirectory, (DirectoryStream.Filter<Path>) entry -> {
                    String fileName = entry.getFileName().toString();
                    return fileName.contains(BIG_PROPERTY_STORE.getName()) && !fileName.contains(".slog");
                }))
                .hasSize(5);
    }

    @Test
    void retainEntityCountsAndIndexDataAfterRestart() throws IOException {
        assertThat(storageEngine().getOpenOptions()).anyMatch(SegmentedOpenOption.class::isInstance);

        createIndex();
        run(tx -> tx.schema().awaitIndexesOnline(5, TimeUnit.MINUTES));

        String value = RandomStringUtils.insecure().nextAscii(2000);
        writeData(value);
        long expectedNodeCount = (long) BATCHES * NODES_PER_BATCH;

        dependencies.resolveDependency(CheckPointer.class).forceCheckPoint(new SimpleTriggerInfo("before restart"));

        restartDbms();

        assertThat(storageEngine().getOpenOptions()).anyMatch(SegmentedOpenOption.class::isInstance);

        try (var tx = beginTx()) {
            var ktx = tx.kernelTransaction();
            int labelId = ktx.tokenRead().nodeLabel(LABEL.name());
            assertThat(ktx.dataRead().countsForNode(labelId)).isEqualTo(expectedNodeCount);
            tx.commit();
        }

        run(tx -> assertThat(Iterators.count(tx.findNodes(LABEL))).isEqualTo(expectedNodeCount));

        run(tx -> assertThat(Iterators.count(tx.findNodes(LABEL, KEY, value))).isEqualTo(expectedNodeCount));
    }

    @Test
    void keepCreationSegmentSizeWhenRestartedWithDifferentConfiguredValue() {
        var pageCache = dependencies.resolveDependency(PageCache.class);
        var creationSegmentOption = new SegmentedOpenOption(CREATION_SEGMENT_SIZE / pageCache.pageSize());
        assertThat(storageEngine().getOpenOptions()).contains(creationSegmentOption);

        createIndex();
        run(tx -> tx.schema().awaitIndexesOnline(5, TimeUnit.MINUTES));

        String value = RandomStringUtils.insecure().nextAscii(2000);
        writeData(value);
        long expectedNodeCount = (long) BATCHES * NODES_PER_BATCH;

        configuredSegmentSize = 0;
        restartDbms();
        assertThat(storageEngine().getOpenOptions()).contains(creationSegmentOption);
        run(tx -> assertThat(Iterators.count(tx.findNodes(LABEL, KEY, value))).isEqualTo(expectedNodeCount));

        configuredSegmentSize = mebiBytes(64);
        restartDbms();
        assertThat(storageEngine().getOpenOptions()).contains(creationSegmentOption);
        run(tx -> assertThat(Iterators.count(tx.findNodes(LABEL, KEY, value))).isEqualTo(expectedNodeCount));
    }

    private void writeData(String data) {
        for (int batch = 0; batch < BATCHES; batch++) {
            run(tx -> {
                for (int i = 0; i < NODES_PER_BATCH; i++) {
                    tx.createNode(LABEL).setProperty(KEY, data);
                }
            });
        }
    }

    private IndexDefinition createIndex() {
        IndexDefinition indexDefinition;
        try (Transaction tx = blockDb.beginTx()) {
            indexDefinition = tx.schema()
                    .indexFor(LABEL)
                    .on(KEY)
                    .withIndexType(IndexType.RANGE)
                    .create();
            tx.commit();
        }
        return indexDefinition;
    }
}
