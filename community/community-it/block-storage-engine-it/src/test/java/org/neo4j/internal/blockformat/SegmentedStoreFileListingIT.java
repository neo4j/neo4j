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
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.kernel.api.index.IndexDirectoryStructure.directoriesByProvider;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.graphdb.Vector;
import org.neo4j.graphdb.config.Setting;
import org.neo4j.graphdb.schema.IndexDefinition;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.impl.coreapi.schema.IndexDefinitionImpl;
import org.neo4j.kernel.impl.index.schema.IndexFiles;
import org.neo4j.kernel.impl.store.StoreFileListing;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.checkpoint.CheckPointer;
import org.neo4j.wal.checkpoint.SimpleTriggerInfo;

class SegmentedStoreFileListingIT extends BlockBaseIT {
    private static final Label LABEL = Label.label("Doc");
    private static final String KEY = "content";

    private static final int PROPERTY_SIZE = 2000;
    private static final int NODE_BATCHES = 20;
    private static final int NODES_PER_BATCH = 1_000;

    private static final Vector.CoordinateType VECTOR_TYPE = Vector.CoordinateType.FLOAT32;
    private static final int VECTOR_DIMENSIONS = 4096;
    private static final int VECTOR_BATCHES = 6;
    private static final int VECTORS_PER_BATCH = 500;

    private static final int HUGE_NODE_PROPERTY_COUNT = 5_000;
    private static final int HUGE_NODES_PER_ROUND = 100;
    private static final int MAX_HUGE_ROUNDS = 30;

    @Override
    protected Map<Setting<?>, Object> settings() {
        var settings = super.settings();
        settings.put(store_segment_size, mebiBytes(16));
        return settings;
    }

    @Test
    void listingIncludesAllPropertyStoreSegments() throws IOException {
        writeNodesWithLargeProperties();
        checkpoint();

        assertAllSegmentsListed(
                layout.bigPropertyStore(),
                database().getStoreFileListing().builder().excludeAll().includeReplayableStorageFiles());
    }

    @Test
    void listingIncludesAllNativeIndexSegments() throws IOException {
        writeNodesWithLargeProperties();
        IndexDefinition index = execute(tx -> tx.schema()
                .indexFor(LABEL)
                .on(KEY)
                .withIndexType(IndexType.RANGE)
                .create());
        run(tx -> tx.schema().awaitIndexesOnline(5, TimeUnit.MINUTES));
        checkpoint();

        assertAllSegmentsListed(
                nativeIndexStoreFile(index),
                database().getStoreFileListing().builder().excludeAll().includeSchemaIndexStoreFiles());
    }

    @Test
    void listingIncludesAllVectorStoreSegments() throws IOException {
        writeNodesWithVectorProperties();
        checkpoint();

        assertAllSegmentsListed(
                layout.vectorStore(VECTOR_TYPE, VECTOR_DIMENSIONS),
                database().getStoreFileListing().builder().excludeAll().includeReplayableStorageFiles());
    }

    @Test
    void listingIncludesAllHugeEntityStoreSegments() throws IOException {
        String[] keys = new String[HUGE_NODE_PROPERTY_COUNT];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = "p" + i;
        }

        StoreFile hugeEntityStore = layout.hugeEntityStore();
        int round = 0;
        while (hugeEntityStore.allSegments(fileSystem).size() < 2 && round++ < MAX_HUGE_ROUNDS) {
            run(tx -> {
                for (int node = 0; node < HUGE_NODES_PER_ROUND; node++) {
                    var hugeNode = tx.createNode(LABEL);
                    for (int property = 0; property < keys.length; property++) {
                        hugeNode.setProperty(keys[property], property);
                    }
                }
            });
            checkpoint();
        }

        assertAllSegmentsListed(
                hugeEntityStore,
                database().getStoreFileListing().builder().excludeAll().includeAtomicStorageFiles());
    }

    @Test
    void listingIncludesAllIdFileSegments() throws IOException {
        // Id files are fake
        skipConsistencyCheckOnTearDown();

        StoreFile idFile = layout.idFile(BlockDatabaseFile.SHARED_X1_STORE).orElseThrow();
        Path base = idFile.baseSegment();
        assertThat(fileSystem.fileExists(base))
                .as("id file %s must exist before fabricating extra segments", base)
                .isTrue();

        Path firstSegment = StoreFile.segmentPath(base, 1);
        Path secondSegment = StoreFile.segmentPath(base, 2);
        fileSystem.write(firstSegment).close();
        fileSystem.write(secondSegment).close();

        Set<Path> listed =
                list(database().getStoreFileListing().builder().excludeAll().includeIdFiles());
        assertThat(listed).contains(base, firstSegment, secondSegment);
    }

    private void assertAllSegmentsListed(StoreFile store, StoreFileListing.Builder builder) throws IOException {
        List<Path> segments = List.copyOf(store.allSegments(fileSystem));
        assertThat(segments)
                .as("store %s should be split across multiple segment files", store.storeBaseFileName())
                .hasSizeGreaterThan(1);

        assertThat(list(builder)).containsAll(segments);
    }

    private Set<Path> list(StoreFileListing.Builder builder) throws IOException {
        try (ResourceIterator<Path> files = builder.build()) {
            return files.stream().collect(Collectors.toSet());
        }
    }

    private StoreFile nativeIndexStoreFile(IndexDefinition index) {
        long indexId = ((IndexDefinitionImpl) index).getIndexReference().getId();
        Path indexDirectory = directoriesByProvider(layout.databaseDirectory())
                .forProvider(AllIndexProviderDescriptors.RANGE_DESCRIPTOR)
                .directoryForIndex(indexId);
        return new StoreFile(indexDirectory.resolve(IndexFiles.INDEX_FILE_PREFIX + indexId));
    }

    private void writeNodesWithLargeProperties() {
        String value = RandomStringUtils.insecure().nextAscii(PROPERTY_SIZE);
        for (int batch = 0; batch < NODE_BATCHES; batch++) {
            run(tx -> {
                for (int i = 0; i < NODES_PER_BATCH; i++) {
                    tx.createNode(LABEL).setProperty(KEY, value);
                }
            });
        }
    }

    private void writeNodesWithVectorProperties() {
        int[] counter = {0};
        for (int batch = 0; batch < VECTOR_BATCHES; batch++) {
            run(tx -> {
                for (int i = 0; i < VECTORS_PER_BATCH; i++) {
                    float[] coordinates = new float[VECTOR_DIMENSIONS];
                    coordinates[0] = counter[0]++; // keep every vector distinct so none are folded together
                    tx.createNode(LABEL).setProperty(KEY, Values.float32Vector(coordinates));
                }
            });
        }
    }

    private Database database() {
        return dependencies.resolveDependency(Database.class);
    }

    private void checkpoint() throws IOException {
        dependencies
                .resolveDependency(CheckPointer.class)
                .forceCheckPoint(new SimpleTriggerInfo("segment file listing test"));
    }
}
