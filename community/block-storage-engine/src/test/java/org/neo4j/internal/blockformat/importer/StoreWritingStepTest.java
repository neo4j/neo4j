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
import static org.assertj.core.api.Assertions.tuple;
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.batchimport.input.InputEntityDecorators.NO_DECORATOR;
import static org.neo4j.internal.batchimport.input.InputEntityDecorators.defaultRelationshipType;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.NO_INDICATOR_LISTENER;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.DatabaseCreationOptions.EMPTY_CREATION_OPTIONS;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;
import java.util.function.LongPredicate;
import java.util.stream.IntStream;
import org.assertj.core.api.ThrowingConsumer;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.batchimport.input.csv.DataFactory;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCursorFactory;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockLimitations;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.ImportStoresContext;
import org.neo4j.internal.blockformat.importer.NodeIdMappingStepTest.CsvSetup;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.progress.Indicator;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory.IndicatorListener;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.api.index.IndexAccessor;
import org.neo4j.logging.NullLog;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.scheduler.JobSchedulerExtension;
import org.neo4j.storageengine.api.EagerValueIndexEntryUpdate;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.values.storable.Value;
import org.neo4j.wal.EmptyLogTailMetadata;

/**
 * Drives {@link StoreWritingStep} in isolation (id mapping then store applying) and reads the resulting nodes,
 * properties and counts straight off the still-open {@link Stores}. Covers both the parallel structure of
 * {@link StoreWritingStep#applyToStore(IndicatorListener)} — same result for any {@code maxNumberOfWorkerThreads} and range count —
 * and the store-applying pass itself: what it writes and which rows it drops on a malformed property or composite-id
 * parse failure. Relationship import is driven too: relationships are first divided into ranges by
 * {@link RelationshipsIRWritingStep} and then applied by {@link StoreWritingStep#applyToStore(IndicatorListener)}, reading
 * back stored relationships and their counts off the live store. Pure id-mapping concerns (malformed/duplicate external
 * ids, integer-id parsing) live in {@link NodeIdMappingStepTest}; end-to-end schema and token handling in
 * {@link ResumableBlockImporterLogicTest}.
 */
@ExtendWith({JobSchedulerExtension.class, PageCacheSupportExtension.class})
@TestDirectoryExtension
class StoreWritingStepTest {

    private static final Charset ENCODING = StandardCharsets.UTF_8;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private JobScheduler jobScheduler;

    private final Config dbConfig = Config.defaults();
    private final LogMetadataProviderImpl logMetadataProvider =
            new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig));

    @Test
    void shouldApplyCleanInput() throws Exception {
        ApplyResult result = applyNodes(nodeCsv(4), 4, 2);

        assertThat(result.names()).containsExactlyInAnyOrderElementsOf(expectedNames(4));
        assertThat(result.nodeCount()).isEqualTo(4);
    }

    // 0 exercises the constructor's clamp to a single thread.
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 4, 16})
    void shouldApplyDeterministicallyRegardlessOfWorkerThreadCount(int maxWorkerThreads) throws Exception {
        int nodeCount = 12;
        ApplyResult result = applyNodes(nodeCsv(nodeCount), nodeCount, 4, maxWorkerThreads);

        assertThat(result.names()).containsExactlyInAnyOrderElementsOf(expectedNames(nodeCount));
        assertThat(result.nodeCount()).isEqualTo(nodeCount);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 12})
    void shouldApplyDeterministicallyRegardlessOfRangeCount(int numRanges) throws Exception {
        int nodeCount = 12;
        ApplyResult result = applyNodes(nodeCsv(nodeCount), nodeCount, numRanges);

        assertThat(result.names()).containsExactlyInAnyOrderElementsOf(expectedNames(nodeCount));
        assertThat(result.nodeCount()).isEqualTo(nodeCount);
    }

    // Even/Odd alternate per id so each label spans every range; correct totals require cross-range count aggregation.
    @Test
    void shouldAggregateLabelCountsAcrossParallelRanges() throws Exception {
        int nodeCount = 12;
        StringBuilder csv = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < nodeCount; i++) {
            csv.append(i)
                    .append(',')
                    .append(i % 2 == 0 ? "Even" : "Odd")
                    .append(",node")
                    .append(i)
                    .append('\n');
        }

        ApplyResult result = applyNodes(csv.toString(), nodeCount, 3);

        assertThat(result.nodeCount()).isEqualTo(nodeCount);
        assertThat(result.labelCounts().get("Even")).isEqualTo(nodeCount / 2);
        assertThat(result.labelCounts().get("Odd")).isEqualTo(nodeCount / 2);
    }

    // The skipped duplicate carries a label, so its absence from both the total and the per-label count is asserted.
    @Test
    void shouldSkipDuplicateAndExcludeItFromCounts() throws Exception {
        ApplyResult result = applyNodes("""
            :ID,:LABEL,name
            1,Person,Alice
            1,Person,Alice2
            2,Person,Bob
            """, 3, 2);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Bob");
        assertThat(result.nodeCount()).isEqualTo(2);
        assertThat(result.labelCounts().get("Person")).isEqualTo(2);
    }

    /**
     * A property that fails to parse aborts its whole row (re-read parse error -> {@code abortRow}); a duplicate
     * external id is skipped. Integer ids assign one slot per row including duplicates (Alice=0, Bob=1, Charlie=2,
     * dup=3, Dave=4), so Bob (bad "two") and the duplicate drop out and 0, 2, 4 win.
     */
    @Test
    void shouldSkipMalformedPropertyAndDuplicateRows() throws Exception {
        ApplyResult result = applyNodes("""
            id:ID,name,favorite_number:int
            100,Alice,1
            200,Bob,two
            300,Charlie,3
            300,Charlie,3
            400,Dave,4
            """, 5, 2);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Charlie", "Dave");
        assertThat(result.nodeCount()).isEqualTo(3);
    }

    /**
     * All three failure modes interleaved: malformed :ID (no slot, rejected in id mapping), malformed property (slot
     * assigned, row aborted) and duplicate id (slot assigned, second occurrence flagged). Only fully-valid,
     * first-occurrence rows survive; slots go only to parseable-id rows, so the node high id is the parseable-id count.
     */
    @Test
    void shouldSkipMalformedIdsPropertiesAndDuplicatesInterleaved() throws Exception {
        ApplyResult result = applyNodes("""
            id:ID,name,favorite_number:int
            100,Alice,1
            NotANumber,Zoe,2
            200,Bob,two
            300,Charlie,3
            300,Chuck,4
            400,Dave,5
            Banana,Yan,6
            400,Dan,7
            500,Eve,eight
            600,Frank,9
            """, 8, 3);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Charlie", "Dave", "Frank");
        assertThat(result.nodeCount()).isEqualTo(4);
    }

    @Test
    void shouldSkipMalformedIsPropertiesAndDuplicatesInterleavedIdLast() throws Exception {
        ApplyResult result = applyNodes("""
            name,favorite_number:int,id:ID
            Alice,1,100
            Zoe,2,NotANumber
            Bob,two,200
            Charlie,3,300
            Chuck,4,300
            Dave,5,400
            Yan,6,Banana
            Dan,7,400
            Eve,eight,500
            Frank,9,600
            """, 8, 3);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Charlie", "Dave", "Frank");
        assertThat(result.nodeCount()).isEqualTo(4);
    }

    // Multiple :ID columns combine into one external id, one node per row. String parts need --id-type string;
    // under integer they'd be rejected as non-numeric.
    @Test
    void shouldImportNodesWithCompositeIds() throws Exception {
        ApplyResult result = applyNodes("""
            id1:ID,id2:ID,name
            a1,a2,Alice
            b1,b2,Bob
            c1,c2,Charlie
            """, 3, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Bob", "Charlie");
        assertThat(result.nodeCount()).isEqualTo(3);
    }

    /**
     * {@code {id-type: long}} parts keep their declared type: each id column is stored as a long (not a string). Ids are
     * assigned in row order, so node i holds id == i + 1.
     */
    @Test
    void shouldImportNodesWithCompositeIdsTyped() throws Exception {
        ApplyResult result = applyNodes("""
            id1:ID{id-type: long},id2:ID{id-type: long},name
            1,1,Alice
            2,2,Bob
            3,3,Charlie
            """, 3, 2);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Bob", "Charlie");
        assertThat(result.nodeCount()).isEqualTo(3);

        Map<Long, Map<String, Value>> properties = result.propertiesByInternalId();
        for (int i = 0; i < 3; i++) {
            long expectedId = i + 1;
            Map<String, Value> nodeProperties = properties.get((long) i);
            assertThat(nodeProperties.get("id1").asObject())
                    .as("node %d id1", i)
                    .isInstanceOf(Long.class)
                    .isEqualTo(expectedId);
            assertThat(nodeProperties.get("id2").asObject())
                    .as("node %d id2", i)
                    .isInstanceOf(Long.class)
                    .isEqualTo(expectedId);
        }
    }

    // A bad part in any composite-id column (first, middle or last) drops the whole row.
    @Test
    void shouldDropCompositeIdRowOnParseFailureInAnyPart() throws Exception {
        ApplyResult result = applyNodes("""
            k1:ID,k2:ID,k3:ID,name
            a1,a2,a3,Alice
            b"x"1,b2,b3,FailFirstPart
            c1,c"x"2,c3,FailMiddlePart
            d1,d2,d"x"3,FailLastPart
            e1,e2,e3,Eve
            """, 2, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Eve");
        assertThat(result.nodeCount()).isEqualTo(2);
    }

    @Test
    void shouldDropCompositeIdRowOnParseFailureWithIdColumnsAtBeginning() throws Exception {
        ApplyResult result = applyNodes("""
            id1:ID,id2:ID,name
            a1,a2,Alice
            b"x"1,b2,FailFirstPart
            c1,c"x"2,FailLastPart
            d1,d2,Dave
            """, 2, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Dave");
        assertThat(result.nodeCount()).isEqualTo(2);
    }

    @Test
    void shouldDropCompositeIdRowOnParseFailureWithIdColumnsAtEnd() throws Exception {
        ApplyResult result = applyNodes("""
            name,id1:ID,id2:ID
            Alice,a1,a2
            FailFirstPart,b"x"1,b2
            FailLastPart,c1,c"x"2
            Dave,d1,d2
            """, 2, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Dave");
        assertThat(result.nodeCount()).isEqualTo(2);
    }

    @Test
    void shouldDropCompositeIdRowOnParseFailureWithIdColumnsInMiddle() throws Exception {
        ApplyResult result = applyNodes("""
            lead:int,id1:ID,id2:ID,name
            1,a1,a2,Alice
            2,b"x"1,b2,FailFirstPart
            3,c1,c"x"2,FailLastPart
            4,d1,d2,Dave
            """, 2, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Dave");
        assertThat(result.nodeCount()).isEqualTo(2);
    }

    @Test
    void shouldDropCompositeIdRowOnParseFailureWithIdColumnsSpreadOut() throws Exception {
        ApplyResult result = applyNodes("""
            id1:ID,name,id2:ID,trail:int
            a1,Alice,a2,1
            b"x"1,FailFirstPart,b2,2
            c1,FailLastPart,c"x"2,3
            d1,Dave,d2,4
            """, 2, 2, IdType.STRING);

        assertThat(result.names()).containsExactlyInAnyOrder("Alice", "Dave");
        assertThat(result.nodeCount()).isEqualTo(2);
    }

    // External integer ids equal row order, so node i's internal id is i and relationships can name endpoints directly.
    @Test
    void shouldImportRelationships() throws Exception {
        RelApplyResult result = applyRelationships(nodeCsv(4), """
                        :START_ID,:END_ID,:TYPE
                        0,1,KNOWS
                        1,2,KNOWS
                        2,3,LIKES
                        """, 4, 2);

        assertThat(result.relationshipCount()).isEqualTo(3);
        assertThat(result.typeCounts().get("LIKES")).isEqualTo(1);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(2);
        assertThat(result.relationships())
                .extracting(RelData::startNode, RelData::endNode, RelData::type)
                .containsExactlyInAnyOrder(tuple(0L, 1L, "KNOWS"), tuple(1L, 2L, "KNOWS"), tuple(2L, 3L, "LIKES"));
    }

    @Test
    void shouldImportRelationshipsWithDefaultType() throws Exception {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), nodeCsv(4));
        Path relationshipFile = Files.writeString(directory.file("relationships.csv"), """
                        :START_ID,:END_ID
                        0,1
                        1,2
                        2,3
                        """);

        RelApplyResult result = apply(
                new FileGroup(new NumberedFile(0, nodeFile)),
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, nodeFile)),
                Iterables.iterable(DataFactories.data(defaultRelationshipType("KNOWS"), ENCODING, relationshipFile)),
                4,
                2,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                SchemaMonitors.NO_SCHEMA,
                SchemaMonitors.NO_SCHEMA,
                ProgressMonitorFactory.NONE,
                this::readBackRelationships);

        assertThat(result.relationshipCount()).isEqualTo(3);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(3);
        assertThat(result.relationships())
                .extracting(RelData::startNode, RelData::endNode, RelData::type)
                .containsExactlyInAnyOrder(tuple(0L, 1L, "KNOWS"), tuple(1L, 2L, "KNOWS"), tuple(2L, 3L, "KNOWS"));
    }

    @Test
    void shouldImportRelationshipProperties() throws Exception {
        RelApplyResult result = applyRelationships(nodeCsv(3), """
            :START_ID,:END_ID,:TYPE,since:int,weight:double
            0,1,KNOWS,2020,1.5
            1,2,KNOWS,2021,2.5
            """, 3, 1);

        assertThat(result.relationshipCount()).isEqualTo(2);
        assertThat(relationshipBetween(result, 0, 1, "KNOWS").properties())
                .containsOnlyKeys("since", "weight")
                .satisfies(properties -> {
                    assertThat(properties.get("since").asObject()).isEqualTo(2020);
                    assertThat(properties.get("weight").asObject()).isEqualTo(1.5);
                });
        assertThat(relationshipBetween(result, 1, 2, "KNOWS").properties())
                .containsOnlyKeys("since", "weight")
                .satisfies(properties -> {
                    assertThat(properties.get("since").asObject()).isEqualTo(2021);
                    assertThat(properties.get("weight").asObject()).isEqualTo(2.5);
                });
    }

    // Endpoints deliberately land in different node ranges so the relationship is noticed on its lower-id side in the
    // initial pass and deferred (via writeFinal) to its higher-id side for the final pass; correctness must hold for
    // any range count, including the single-range case where both sides are applied together.
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 6})
    void shouldImportRelationshipsSpanningRanges(int numRanges) throws Exception {
        RelApplyResult result = applyRelationships(nodeCsv(12), """
            :START_ID,:END_ID,:TYPE
            0,11,SPANS
            11,0,SPANS
            3,8,SPANS
            8,3,SPANS
            """, 12, numRanges);

        assertThat(result.relationshipCount()).isEqualTo(4);
        assertThat(result.typeCounts().get("SPANS")).isEqualTo(4);
        assertThat(result.relationships())
                .extracting(RelData::startNode, RelData::endNode, RelData::type)
                .containsExactlyInAnyOrder(
                        tuple(0L, 11L, "SPANS"),
                        tuple(11L, 0L, "SPANS"),
                        tuple(3L, 8L, "SPANS"),
                        tuple(8L, 3L, "SPANS"));
    }

    @Test
    void shouldImportSelfLoopRelationship() throws Exception {
        RelApplyResult result = applyRelationships(nodeCsv(3), """
            :START_ID,:END_ID,:TYPE
            0,0,SELF
            1,2,KNOWS
            """, 3, 1);

        assertThat(result.relationships())
                .extracting(RelData::startNode, RelData::endNode, RelData::type)
                .containsExactlyInAnyOrder(tuple(0L, 0L, "SELF"), tuple(1L, 2L, "KNOWS"));
        assertThat(result.relationshipCount())
                .as("loop included in global count")
                .isEqualTo(2);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(1);
        assertThat(result.typeCounts().get("SELF"))
                .as("loop included in per-type count")
                .isEqualTo(1);
    }

    @Test
    void shouldBoundRelationshipBufferByHeapBudget() throws Exception {
        int relationshipCount = 1_000;
        StringBuilder csv = new StringBuilder(":START_ID,:END_ID,:TYPE,number:int\n");
        for (int i = 0; i < relationshipCount; i++) {
            csv.append("0,1,KNOWS,").append(i).append('\n');
        }

        RelApplyResult result = applyRelationships(nodeCsv(2), csv.toString(), 2, 1);

        List<Integer> expectedNumbers =
                IntStream.range(0, relationshipCount).boxed().toList();
        assertThat(result.relationshipCount()).isEqualTo(relationshipCount);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(relationshipCount);
        assertThat(result.relationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("number").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedNumbers);
        assertThat(result.incomingRelationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("number").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedNumbers);
    }

    // An offloaded (big) relationship property lives in its own store, so the buffer holds only a small reference and a
    // tiny budget still flushes mid-node.
    @Test
    void shouldRetainOffloadedRelationshipPropertyFlushedAcrossThreshold() throws Exception {
        int relationshipCount = 1_000;
        // Comfortably past the threshold at which the importer offloads a property to the large-properties store
        // instead of carrying its bytes inline, so the on-heap buffer only ever holds a small reference.
        int valueSize = 2 * BatchCollector.Sorter.LARGE_PROPERTIES_THRESHOLD;
        List<String> expectedData = IntStream.range(0, relationshipCount)
                .mapToObj(i -> "rel" + i + "-" + "x".repeat(valueSize))
                .toList();
        StringBuilder csv = new StringBuilder(":START_ID,:END_ID,:TYPE,number:int,data\n");
        for (int i = 0; i < relationshipCount; i++) {
            csv.append("0,1,KNOWS,")
                    .append(i)
                    .append(',')
                    .append(expectedData.get(i))
                    .append('\n');
        }

        RelApplyResult result = applyRelationships(nodeCsv(2), csv.toString(), 2, 1);

        assertThat(result.relationshipCount()).isEqualTo(relationshipCount);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(relationshipCount);
        assertThat(result.relationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("data").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedData);
        // The shared big value is stored independently on the end node; verify its copy round-trips intact too.
        assertThat(result.incomingRelationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("data").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedData);
    }

    @Test
    void shouldHandleLargeNumberOfProperties() throws Exception {
        int relationshipCount = 20;
        int nodeCount = relationshipCount + 1;
        // Comfortably past the threshold at which the importer offloads a property to the large-properties store
        // instead of carrying its bytes inline, so the on-heap buffer only ever holds a small reference.
        int valueSize = 7;
        int propCount = 42;
        var repeatedX = "x".repeat(valueSize);

        StringBuilder csv = new StringBuilder(":START_ID,:END_ID,:TYPE");
        for (int prop = 1; prop <= propCount; prop++) {
            csv.append(",data").append(prop);
        }
        csv.append('\n');

        for (int i = 0; i < relationshipCount; i++) {
            csv.append(i).append(',').append(i + 1).append(",KNOWS");
            for (int prop = 1; prop <= propCount; prop++) {
                csv.append(',').append(repeatedX).append(prop);
            }
            csv.append('\n');
        }

        RelApplyResult result = applyRelationships(nodeCsv(nodeCount), csv.toString(), nodeCount, 3);

        assertThat(result.relationshipCount()).isEqualTo(relationshipCount);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(relationshipCount);
        var relationshipsChecker = (ThrowingConsumer<Collection<? extends RelData>>) relationships -> {
            for (var rel : relationships) {
                // System.out.printf("REL: (%d)-[%s]->(%d) {%d}%n", rel.startNode, rel.type, rel.endNode,
                // rel.properties.size());
                var properties = rel.properties();
                for (int prop = 1; prop <= propCount; prop++) {
                    assertThat(properties.get("data" + prop).asObject()).isEqualTo(repeatedX + prop);
                }
            }
        };
        assertThat(result.relationships()).hasSize(relationshipCount).satisfies(relationshipsChecker);
        assertThat(result.incomingRelationships()).hasSize(relationshipCount).satisfies(relationshipsChecker);
    }

    @Test
    void shouldHandleHugeProperties() throws Exception {
        int relationshipCount = 10;
        // properties will always be offloaded at this size
        int valueSize = BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE + 13;
        List<String> expectedData = IntStream.range(0, relationshipCount)
                .mapToObj(i -> "rel" + i + "-" + "x".repeat(valueSize))
                .toList();
        StringBuilder csv = new StringBuilder(":START_ID,:END_ID,:TYPE,number:int,data\n");
        for (int i = 0; i < relationshipCount; i++) {
            csv.append("0,1,KNOWS,")
                    .append(i)
                    .append(',')
                    .append(expectedData.get(i))
                    .append('\n');
        }

        RelApplyResult result = applyRelationships(nodeCsv(2), csv.toString(), 2, 1);

        assertThat(result.relationshipCount()).isEqualTo(relationshipCount);
        assertThat(result.typeCounts().get("KNOWS")).isEqualTo(relationshipCount);
        assertThat(result.relationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("data").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedData);
        // The shared big value is stored independently on the end node; verify its copy round-trips intact too.
        assertThat(result.incomingRelationships())
                .hasSize(relationshipCount)
                .extracting(rel -> rel.properties().get("data").asObject())
                .containsExactlyInAnyOrderElementsOf(expectedData);
    }

    @Test
    void shouldReportIndexCompletionUnderASingleCompleteIndexesBar() throws Exception {
        var progressFactory = new RecordingProgressMonitorFactory();
        var monitors = new IndexAffectingSchemaMonitors();

        applyNodes(
                nodeCsv(2),
                2,
                1,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                monitors,
                monitors,
                progressFactory);

        assertThat(progressFactory.parts)
                .containsExactly("Writing the node and relationship stores", "Complete indexes");
    }

    @Test
    void shouldNotReportIndexCompletionProgressWhenThereAreNoAffectedIndexes() throws Exception {
        var progressFactory = new RecordingProgressMonitorFactory();

        applyNodes(
                nodeCsv(2),
                2,
                1,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                SchemaMonitors.NO_SCHEMA,
                SchemaMonitors.NO_SCHEMA,
                progressFactory);

        assertThat(progressFactory.parts).containsExactly("Writing the node and relationship stores");
    }

    @Test
    void shouldAccountForBothDirectionsWhenCrossRangeRelationshipIsSkipped() throws Throwable {
        // With 2 ranges of 2 (0-1, 2-3) both relationships span the two ranges.
        var relationshipData = """
                :START_ID,:END_ID,:TYPE,prop:String
                0,3,KNOWS,"foo"
                1,2,LIKES,"bar"
                """;

        RelApplyResult result =
                applyRelationships(nodeCsv(4), relationshipData, 4, 2, new AlwaysViolatingSchemaMonitors());
        assertThat(result.relationshipCount()).isZero();
    }

    private static String nodeCsv(int nodeCount) {
        StringBuilder csv = new StringBuilder("id:ID,name\n");
        for (int i = 0; i < nodeCount; i++) {
            csv.append(i).append(",node").append(i).append('\n');
        }
        return csv.toString();
    }

    private static List<String> expectedNames(int nodeCount) {
        return IntStream.range(0, nodeCount).mapToObj(i -> "node" + i).toList();
    }

    private ApplyResult applyNodes(String csvContent, int nodeHighId, int numRanges) throws Exception {
        return applyNodes(csvContent, nodeHighId, numRanges, DEFAULT.maxNumberOfWorkerThreads(), IdType.INTEGER);
    }

    private ApplyResult applyNodes(String csvContent, int nodeHighId, int numRanges, IdType idType) throws Exception {
        return applyNodes(csvContent, nodeHighId, numRanges, DEFAULT.maxNumberOfWorkerThreads(), idType);
    }

    private ApplyResult applyNodes(String csvContent, int nodeHighId, int numRanges, int maxWorkerThreads)
            throws Exception {
        return applyNodes(csvContent, nodeHighId, numRanges, maxWorkerThreads, IdType.INTEGER);
    }

    private ApplyResult applyNodes(
            String csvContent, int nodeHighId, int numRanges, int maxWorkerThreads, IdType idType) throws Exception {
        return applyNodes(
                csvContent,
                nodeHighId,
                numRanges,
                maxWorkerThreads,
                idType,
                SchemaMonitors.NO_SCHEMA,
                SchemaMonitors.NO_SCHEMA,
                ProgressMonitorFactory.NONE);
    }

    /**
     * Runs id mapping then {@link StoreWritingStep} over {@code csvContent} with the given thread cap and range count,
     * reading back the imported nodes from the live store. {@code nodeHighId} is the number of rows that receive an
     * internal-id slot (rows minus malformed-id rows); it sizes the {@link NodeIdRange} like the production importer.
     * {@code idType} is the configured {@code --id-type}: it both selects the store-applying reader and types untyped
     * {@code :ID} columns, so composite string ids need {@link IdType#STRING} (under {@link IdType#INTEGER} a
     * non-numeric part is rejected).
     */
    private ApplyResult applyNodes(
            String csvContent,
            int nodeHighId,
            int numRanges,
            int maxWorkerThreads,
            IdType idType,
            SchemaMonitors nodeSchemaMonitors,
            SchemaMonitors relationshipSchemaMonitors,
            ProgressMonitorFactory progressFactory)
            throws Exception {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csvContent);
        return apply(
                new FileGroup(new NumberedFile(0, nodeFile)),
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, nodeFile)),
                Iterables.iterable(),
                nodeHighId,
                numRanges,
                maxWorkerThreads,
                idType,
                nodeSchemaMonitors,
                relationshipSchemaMonitors,
                progressFactory,
                this::readBack);
    }

    /** Reads every property of each node (keyed by name), the total node count and per-label counts off the store. */
    private ApplyResult readBack(Stores stores, long nodeHighId) {
        TokenHolders tokenHolders = stores.loadTokens(NULL_CONTEXT);
        Map<Long, Map<String, Value>> propertiesByInternalId = new HashMap<>();
        BlockCursorFactory cursorFactory =
                new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, CursorAccessPatternTracer.NO_TRACING);
        try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockPropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (int nodeId = 0; nodeId < nodeHighId; nodeId++) {
                nodeCursor.single(nodeId);
                if (!nodeCursor.next()) {
                    continue;
                }
                nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                Map<String, Value> properties = new HashMap<>();
                while (propertyCursor.next()) {
                    properties.put(
                            tokenHolders.propertyKeyGetName(propertyCursor.propertyKey()),
                            propertyCursor.propertyValue());
                }
                propertiesByInternalId.put((long) nodeId, properties);
            }
        }

        List<String> names = propertiesByInternalId.values().stream()
                .map(properties -> properties.get("name"))
                .filter(Objects::nonNull)
                .map(value -> (String) value.asObject())
                .toList();
        Map<String, Long> labelCounts = new HashMap<>();
        for (NamedToken label : tokenHolders.labelTokens().getAllTokens()) {
            labelCounts.put(label.name(), stores.countsStore.nodeCount(label.id(), NULL_CONTEXT));
        }
        return new ApplyResult(
                names, stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT), labelCounts, propertiesByInternalId);
    }

    private record ApplyResult(
            Collection<String> names,
            long nodeCount,
            Map<String, Long> labelCounts,
            Map<Long, Map<String, Value>> propertiesByInternalId) {}

    private RelApplyResult applyRelationships(Path nodeFile, Path relationshipFile, int nodeHighId, int numRanges)
            throws Exception {
        FileGroup fileGroup = new FileGroup(new NumberedFile(0, nodeFile));

        return apply(
                fileGroup,
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, nodeFile)),
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, relationshipFile)),
                nodeHighId,
                numRanges,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                SchemaMonitors.NO_SCHEMA,
                SchemaMonitors.NO_SCHEMA,
                ProgressMonitorFactory.NONE,
                this::readBackRelationships);
    }

    private RelApplyResult applyRelationships(
            String nodeCsvContent, String relationshipCsvContent, int nodeHighId, int numRanges) throws Exception {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), nodeCsvContent);
        Path relationshipFile = Files.writeString(directory.file("relationships.csv"), relationshipCsvContent);
        FileGroup fileGroup = new FileGroup(new NumberedFile(0, nodeFile));

        return apply(
                fileGroup,
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, nodeFile)),
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, relationshipFile)),
                nodeHighId,
                numRanges,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                SchemaMonitors.NO_SCHEMA,
                SchemaMonitors.NO_SCHEMA,
                ProgressMonitorFactory.NONE,
                this::readBackRelationships);
    }

    private RelApplyResult applyRelationships(
            String nodeCsvContent,
            String relationshipCsvContent,
            int nodeHighId,
            int numRanges,
            SchemaMonitors schemaMonitors)
            throws Exception {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), nodeCsvContent);
        Path relationshipFile = Files.writeString(directory.file("relationships.csv"), relationshipCsvContent);
        FileGroup fileGroup = new FileGroup(new NumberedFile(0, nodeFile));

        return apply(
                fileGroup,
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, nodeFile)),
                Iterables.iterable(DataFactories.data(NO_DECORATOR, ENCODING, relationshipFile)),
                nodeHighId,
                numRanges,
                DEFAULT.maxNumberOfWorkerThreads(),
                IdType.INTEGER,
                SchemaMonitors.NO_SCHEMA,
                schemaMonitors,
                ProgressMonitorFactory.NONE,
                this::readBackRelationships);
    }

    private <RESULT> RESULT apply(
            FileGroup nodeFileGroup,
            Iterable<DataFactory> nodeCsvContent,
            Iterable<DataFactory> relationshipCsvContent,
            int nodeHighId,
            int numRanges,
            int maxWorkerThreads,
            IdType idType,
            SchemaMonitors nodeSchemaMonitors,
            SchemaMonitors relationshipSchemaMonitors,
            ProgressMonitorFactory progressFactory,
            BiFunction<Stores, Long, RESULT> convertor)
            throws Exception {
        Map<Set<String>, List<FileGroup>> nodeFileGroups = Map.of(Set.of(), List.of(nodeFileGroup));
        NodeIdRange nodeIdRange = NodeIdRange.fromNumRanges(nodeHighId, numRanges);

        BlockDatabaseLayout layout =
                BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);

        var filesDataManager = ImportFilesDataManager.create(fs, directory.homePath());

        CsvInput csvInput = sampleDisabledNodeInput(nodeCsvContent, relationshipCsvContent, nodeHighId, idType);
        Estimates estimates = csvInput.validateAndEstimate(new BlockPropertySizeCalculator(), 1);
        CsvSetup setup = new CsvSetup(csvInput.config(), csvInput, nodeFileGroup, estimates, filesDataManager);

        try (csvInput;
                var idMappingStep = NodeIdMappingStepTest.buildStep(
                        jobScheduler,
                        setup,
                        Collector.EMPTY,
                        ProgressMonitorFactory.NONE,
                        nodeIdRange.numNodesPerRange());
                var idMapping = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER);
                ImportStoresContext importStoresContext = BlockImportLogicHelpers.openStores(
                        fs,
                        layout,
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        logMetadataProvider,
                        NULL_CONTEXT_FACTORY,
                        PageCacheTracer.NULL,
                        dbConfig,
                        EMPTY_CREATION_OPTIONS,
                        jobScheduler)) {
            IdMapper idMapper = idMapping.idMapper();

            // Divide the relationship input into ranges (resolving relationship-type and property-key tokens against
            // the live store) before the store-applying pass reads them back range by range.
            try (RelationshipsIR relationshipsIR = new RelationshipsIR(
                    filesDataManager,
                    BlockCommandReaderFactory.INSTANCE
                            .get(logMetadataProvider.kernelVersion())
                            .versionCustomizations(),
                    nodeIdRange,
                    DEFAULT.intermediaryBufferSize(),
                    DEFAULT.intermediaryBufferSize(),
                    INSTANCE)) {
                var relationshipsIRWritingStep = new RelationshipsIRWritingStep(
                        importStoresContext.stores(),
                        csvInput,
                        idMapper,
                        DEFAULT,
                        Collector.EMPTY,
                        logMetadataProvider,
                        NULL_CONTEXT_FACTORY,
                        ResumableStateAccessor.NOOP,
                        new DetailedProgressReportBase(0, 0, false));
                relationshipsIRWritingStep.writeIR(relationshipsIR, ProgressListener.NONE);

                StoreWritingStep storeWritingStep = new StoreWritingStep(
                        filesDataManager,
                        estimates,
                        nodeIdRange,
                        relationshipsIR,
                        ENCODING,
                        csvInput.headersByPath(),
                        csvInput.config(),
                        csvInput.idType(),
                        nodeFileGroups,
                        importStoresContext,
                        IndexImporterFactory.EMPTY,
                        nodeSchemaMonitors,
                        relationshipSchemaMonitors,
                        SchemaMonitors.NO_SCHEMA,
                        logMetadataProvider,
                        OffHeapImportSettings.offHeapImportSettings(
                                nodeHighId,
                                estimates.numberOfRelationships(),
                                estimates.sizeOfRelationshipProperties(),
                                Long.MAX_VALUE,
                                maxWorkerThreads,
                                (int) nodeIdRange.numNodesPerRange()),
                        csvInput.delimitIds(),
                        Collector.EMPTY,
                        idMapper,
                        progressFactory,
                        new DetailedProgressReportBase(
                                estimates.numberOfNodes(), estimates.numberOfRelationships(), false),
                        NullLog.getInstance(),
                        INSTANCE,
                        NULL_CONTEXT_FACTORY);
                storeWritingStep.applyToStore(NO_INDICATOR_LISTENER);

                return convertor.apply(importStoresContext.stores(), idMapping.highId());
            }
        }
    }

    /**
     * Reads relationships off the store from both endpoints — once from each start node (OUTGOING) and once from each
     * end node (INCOMING) — along with the global and per-type relationship counts. The two endpoints store independent
     * copies, so reading both verifies the start- and end-node sides of the import separately.
     */
    private RelApplyResult readBackRelationships(Stores stores, long nodeHighId) {
        TokenHolders tokenHolders = stores.loadTokens(NULL_CONTEXT);
        Map<Integer, String> typeNameById = new HashMap<>();
        for (NamedToken type : tokenHolders.relationshipTypeTokens().getAllTokens()) {
            typeNameById.put(type.id(), type.name());
        }

        Set<RelData> outgoing = traverse(stores, tokenHolders, typeNameById, nodeHighId, Direction.OUTGOING);
        Set<RelData> incoming = traverse(stores, tokenHolders, typeNameById, nodeHighId, Direction.INCOMING);

        Map<String, Long> typeCounts = new HashMap<>();
        for (NamedToken type : tokenHolders.relationshipTypeTokens().getAllTokens()) {
            typeCounts.put(
                    type.name(), stores.countsStore.relationshipCount(ANY_LABEL, type.id(), ANY_LABEL, NULL_CONTEXT));
        }
        long relationshipCount =
                stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT);
        return new RelApplyResult(relationshipCount, typeCounts, outgoing, incoming);
    }

    private Set<RelData> traverse(
            Stores stores,
            TokenHolders tokenHolders,
            Map<Integer, String> typeNameById,
            long nodeHighId,
            Direction direction) {
        Set<RelData> relationships = new HashSet<>();
        BlockCursorFactory cursorFactory =
                new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, CursorAccessPatternTracer.NO_TRACING);
        try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockRelationshipTraversalCursor relationshipCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockPropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (int nodeId = 0; nodeId < nodeHighId; nodeId++) {
                nodeCursor.single(nodeId);
                if (!nodeCursor.next()) {
                    continue;
                }
                nodeCursor.relationships(relationshipCursor, RelationshipSelection.selection(direction));
                while (relationshipCursor.next()) {
                    Map<String, Value> properties = new HashMap<>();
                    relationshipCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                    while (propertyCursor.next()) {
                        properties.put(
                                tokenHolders.propertyKeyGetName(propertyCursor.propertyKey()),
                                propertyCursor.propertyValue());
                    }
                    relationships.add(new RelData(
                            relationshipCursor.sourceNodeReference(),
                            relationshipCursor.targetNodeReference(),
                            typeNameById.get(relationshipCursor.type()),
                            properties));
                }
            }
        }
        return relationships;
    }

    private static RelData relationshipBetween(RelApplyResult result, long startNode, long endNode, String type) {
        return result.relationships().stream()
                .filter(rel -> rel.startNode() == startNode
                        && rel.endNode() == endNode
                        && rel.type().equals(type))
                .findFirst()
                .orElseThrow(() ->
                        new AssertionError("No %s relationship from %d to %d".formatted(type, startNode, endNode)));
    }

    private record RelApplyResult(
            long relationshipCount,
            Map<String, Long> typeCounts,
            Set<RelData> relationships,
            Set<RelData> incomingRelationships) {}

    private record RelData(long startNode, long endNode, String type, Map<String, Value> properties) {}

    /**
     * {@link CsvInput} of the given {@code idType} that skips data sampling and reports fixed estimates, so malformed
     * property values don't blow up estimation and a tiny input doesn't need padding to push bad rows out of the sample
     * window. {@code relationshipData} may be empty for node-only inputs.
     */
    private static CsvInput sampleDisabledNodeInput(
            Iterable<DataFactory> nodeData, Iterable<DataFactory> relationshipData, int knownNodeCount, IdType idType) {
        return SamplingDisabledCsvInputs.create(nodeData, relationshipData, idType, knownNodeCount);
    }

    /** Records the name of every progress part opened directly on this factory. */
    private static final class RecordingProgressMonitorFactory extends ProgressMonitorFactory {
        private final List<String> parts = new CopyOnWriteArrayList<>();

        @Override
        protected Indicator newIndicator(String process, IndicatorListener listener) {
            parts.add(process);
            return Indicator.NONE;
        }
    }

    /**
     * A {@link SchemaMonitors} that reports having affected indexes and mimics {@code ImportIndexBuilder} by opening a
     * "Validate indexes" / "Write indexes into target" part on whatever factory it is handed. That lets a test observe
     * whether {@code validate()}/{@code writeToTarget()} receive the raw factory (their parts show up on it) or a
     * fraction-mapped one (they don't).
     */
    private static final class IndexAffectingSchemaMonitors implements SchemaMonitors {
        @Override
        public LongSet validate(Collector collector, ProgressMonitorFactory progressMonitorFactory) {
            try (var progress = progressMonitorFactory.singlePart("Validate indexes", 1)) {
                progress.add(1);
            }
            return LongSets.immutable.empty();
        }

        @Override
        public void writeToTarget(
                LongPredicate violatingIdMapperEntityIds,
                LongSet otherViolatingEntityIds,
                ProgressMonitorFactory progressMonitorFactory) {
            try (var progress = progressMonitorFactory.singlePart("Write indexes into target", 1)) {
                progress.add(1);
            }
        }

        @Override
        public LongSet affectedIndexes() {
            return LongSets.immutable.of(1);
        }

        @Override
        public Optional<IndexDescriptor> indexDescriptor(long indexId) {
            return Optional.empty();
        }

        @Override
        public Optional<IndexAccessor> openTempIndexAccessor(long indexId) {
            return Optional.empty();
        }

        @Override
        public Optional<IndexAccessor> openTargetIndexAccessor(long indexId) {
            return Optional.empty();
        }

        @Override
        public void close() {}

        @Override
        public SchemaMonitor newMonitor(int workerId) {
            return SchemaMonitor.NO_MONITOR;
        }
    }

    private static final class AlwaysViolatingSchemaMonitors implements SchemaMonitors {
        @Override
        public LongSet validate(Collector collector, ProgressMonitorFactory progressMonitorFactory) {
            return LongSets.immutable.empty();
        }

        @Override
        public void writeToTarget(
                LongPredicate violatingIdMapperEntityIds,
                LongSet otherViolatingEntityIds,
                ProgressMonitorFactory progressMonitorFactory) {}

        @Override
        public LongSet affectedIndexes() {
            return LongSets.immutable.of(1);
        }

        @Override
        public Optional<IndexDescriptor> indexDescriptor(long indexId) {
            return Optional.empty();
        }

        @Override
        public Optional<IndexAccessor> openTempIndexAccessor(long indexId) {
            return Optional.empty();
        }

        @Override
        public Optional<IndexAccessor> openTargetIndexAccessor(long indexId) {
            return Optional.empty();
        }

        @Override
        public void close() {}

        @Override
        public SchemaMonitor newMonitor(int workerId) {
            return new SchemaMonitor() {
                @Override
                public boolean handle(
                        Entity entity,
                        ExistingPropertyKeysLookup existingPropertyKeysLookup,
                        ViolationVisitor violationVisitor,
                        UniquenessIndexUpdatesListener uniquenessIndexUpdatesListener) {
                    return false;
                }

                @Override
                public void indexUpdate(IndexEntryUpdate indexUpdate) {}

                @Override
                public boolean directIndexUpdate(IndexEntryUpdate indexUpdate) {
                    return true;
                }

                @Override
                public boolean checkUniqueness(EagerValueIndexEntryUpdate[] checks) {
                    return true;
                }

                @Override
                public void close() {}
            };
        }
    }
}
