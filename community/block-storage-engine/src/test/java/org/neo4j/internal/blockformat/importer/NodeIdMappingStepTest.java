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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
import static org.neo4j.internal.blockformat.importer.CsvIdColumnReaderTest.parseIdAtNodeRange;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.NO_INDICATOR_LISTENER;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.stubbing.Answer;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.string.LongEncoder;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntityDecorators;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.batchimport.input.csv.DataFactory;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@RandomSupportExtension
class NodeIdMappingStepTest {
    private static final Charset ENCODING = StandardCharsets.UTF_8;
    private static final org.neo4j.batchimport.api.Configuration IMPORT_CONFIG =
            org.neo4j.batchimport.api.Configuration.DEFAULT;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private TestDirectory testDirectory;

    @Inject
    RandomSupport random;

    private final Groups groups = new Groups();
    private final Group globalGroup = groups.getOrCreate(null);
    private static final String CSV_HEADER = ":ID\n";

    protected sealed interface IdColType {
        IdType idType();

        Object randValue(RandomSupport random);
    }

    protected record IntegerIdColType() implements IdColType {
        @Override
        public IdType idType() {
            return IdType.INTEGER;
        }

        @Override
        public Object randValue(RandomSupport random) {
            return random.nextLong(0, LongEncoder.ID_BITS);
        }
    }

    protected record StringIdColType() implements IdColType {
        @Override
        public IdType idType() {
            return IdType.STRING;
        }

        @Override
        public Object randValue(RandomSupport random) {
            return random.nextAlphaNumericString(10);
        }
    }

    static IdColType[] idColTypes() {
        return new IdColType[] {new StringIdColType(), new IntegerIdColType()};
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldMapIdsFromCsvIdColumnReader(IdColType idColType) throws Exception {
        // GIVEN a csv file with 1000 unique ids in the :ID column
        int count = 1000;
        StringBuilder sb = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        for (int i = 0; i < count; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            sb.append(externalId).append("\n");
        }
        Path csv = Files.writeString(testDirectory.file("somefile.csv"), sb.toString());
        CsvSetup setup = buildCsvInput(idColType.idType(), csv);

        try (var idMappingStep = buildStep(setup, Collector.EMPTY, ProgressMonitorFactory.NONE, count)) {
            // WHEN
            try (var idMapping = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                var idMapper = idMapping.idMapper();

                // THEN
                try (var getter = idMapper.newGetter(0)) {
                    Set<Long> nodeIds = new HashSet<>();
                    externalIds.forEach(externalId -> {
                        long nodeId = getter.get(externalId, globalGroup);
                        assertThat(nodeIds.add(nodeId)).isTrue();
                    });
                    // Assert that we get consecutive ids starting from 0.
                    assertThat(nodeIds.toArray())
                            .containsExactlyInAnyOrder(
                                    Stream.iterate(0L, i -> i + 1).limit(count).toArray(Long[]::new));
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldWriteNodeMarkers(IdColType idColType) throws Exception {
        // GIVEN a csv file with 1000 unique ids in the :ID column
        int count = 1000;
        // 100 ranges with 10 nodes each.
        NodeIdRange nodeIdRange = NodeIdRange.fromNumRanges(count, 100);
        StringBuilder sb = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        List<Object> rangeStartIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            if (i % 10 == 0) {
                rangeStartIds.add(externalId);
            }
            sb.append(externalId).append("\n");
        }
        Path csv = Files.writeString(testDirectory.file("somefile.csv"), sb.toString());
        CsvSetup setup = buildCsvInput(idColType.idType(), csv);

        try (var idMappingStep =
                buildStep(setup, Collector.EMPTY, ProgressMonitorFactory.NONE, nodeIdRange.numNodesPerRange())) {
            // WHEN doing id mapping, which also writes the node markers
            try (var ignored = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                // THEN
                for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
                    Path path = setup.filesDataManager.nodeMarker(rangeIndex);
                    try (DataInputStream inputStream = new DataInputStream(fileSystem.openAsInputStream(path))) {
                        // Read the 1 marker
                        RelationshipsToImportLater.NodeMarker marker =
                                RelationshipsToImportLater.NodeMarker.read(inputStream);
                        assertThat(parseIdAtNodeRange(marker, 0, Charset.defaultCharset(), csv))
                                .isEqualTo(String.valueOf(rangeStartIds.get(rangeIndex)));
                        // assert that there are no more markers
                        assertThat(inputStream.read()).isEqualTo(-1);
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldWriteMultipleNodeMarkersPerRange(IdColType idColType) throws Exception {
        // GIVEN 100 csv files with a sum of 1000 unique ids in the :ID column
        int count = 1000;
        // 10 ranges with 100 nodes each.
        NodeIdRange nodeIdRange = NodeIdRange.fromNumRanges(count, 10);
        StringBuilder sb = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        List<Object> rangeOrFileStartIds = new ArrayList<>();
        Path[] csvs = new Path[100];
        int csvsIndex = 0;
        for (int i = 0; i < count; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            if (i % 10 == 0) {
                rangeOrFileStartIds.add(externalId);
            }
            sb.append(externalId).append("\n");
            if (i % 10 == 9) {
                String content = sb.toString();
                sb = new StringBuilder();
                Path csv = Files.writeString(testDirectory.file("somefile%d.csv".formatted(csvsIndex)), content);
                csvs[csvsIndex] = csv;
                csvsIndex++;
            }
        }
        CsvSetup setup = buildCsvInput(idColType.idType(), csvs);

        try (var idMappingStep =
                buildStep(setup, Collector.EMPTY, ProgressMonitorFactory.NONE, nodeIdRange.numNodesPerRange())) {
            // WHEN doing id mapping, which also writes the node markers
            try (var ignored = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                // THEN
                for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
                    Path path = setup.filesDataManager.nodeMarker(rangeIndex);
                    try (DataInputStream inputStream = new DataInputStream(fileSystem.openAsInputStream(path))) {
                        // Read all 10 markers
                        for (int i = 0; i < 10; i++) {
                            RelationshipsToImportLater.NodeMarker marker =
                                    RelationshipsToImportLater.NodeMarker.read(inputStream);
                            assertThat(parseIdAtNodeRange(marker, 0, Charset.defaultCharset(), csvs))
                                    .isEqualTo(String.valueOf(rangeOrFileStartIds.get(rangeIndex * 10 + i)));
                        }
                        // assert that there are no more markers
                        assertThat(inputStream.read()).isEqualTo(-1);
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldReportIdConflictsToBadCollector(IdColType idColType) throws Exception {
        // GIVEN a csv file with 1000 ids with some conflicts in the :ID column
        record Conflict(Object id, long actualId, long lineNumber) {}
        int count = 1000;
        StringBuilder sb = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        List<Conflict> expectedConflicts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Object externalId;
            if (!externalIds.isEmpty() && random.nextDouble() < 0.1) {
                // 10% chance of generating a conflicting id
                // Pick a random existing id to create a conflict
                externalId = externalIds.stream()
                        .skip(random.nextInt(externalIds.size()))
                        .findFirst()
                        .orElseThrow();
                // Since we detect conflicts only in prepare step when using EncodingIdMapper,
                // we don't get any line numbers.
                expectedConflicts.add(new Conflict(externalId, i, 0));
            } else {
                do {
                    externalId = idColType.randValue(random);
                } while (!externalIds.add(externalId));
            }
            sb.append(externalId).append("\n");
        }
        Path csv = Files.writeString(testDirectory.file("somefile.csv"), sb.toString());
        CsvSetup setup = buildCsvInput(idColType.idType(), csv);

        // Collector will be used by multiple threads, so we need to synchronize access to the list.
        List<Conflict> actualConflicts = Collections.synchronizedList(new ArrayList<>());
        Collector collector = new Collector.Adapter() {
            @Override
            public void collectDuplicateNode(Object id, long actualId, Group group, String source, long lineNumber) {
                actualConflicts.add(new Conflict(id, actualId, lineNumber));
            }
        };

        try (var idMappingStep = buildStep(setup, collector, ProgressMonitorFactory.NONE, count)) {
            // WHEN
            try (var idMapping = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                var idMapper = idMapping.idMapper();

                // THEN
                try (var getter = idMapper.newGetter(0)) {
                    Set<Long> nodeIds = new HashSet<>();
                    externalIds.forEach(externalId -> {
                        long nodeId = getter.get(externalId, globalGroup);
                        assertThat(nodeIds.add(nodeId)).isTrue();
                    });
                    // Assert that we get consecutive ids starting from 0.
                    var allActualIds = Stream.concat(
                                    nodeIds.stream(), actualConflicts.stream().map(Conflict::actualId))
                            .toArray();
                    assertThat(allActualIds)
                            .containsExactlyInAnyOrder(
                                    Stream.iterate(0L, i -> i + 1).limit(count).toArray(Long[]::new));
                }

                // AND THEN
                assertThat(actualConflicts).containsExactlyInAnyOrderElementsOf(expectedConflicts);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldReportProgressToProgressFactory(IdColType idColType) throws Exception {
        // GIVEN a csv file with 1000 unique ids in the :ID column
        int totalCount = 1000;
        StringBuilder sb = new StringBuilder(CSV_HEADER);
        for (int i = 0; i < totalCount; i++) {
            sb.append(idColType.randValue(random)).append("\n");
        }
        Path csv = Files.writeString(testDirectory.file("somefile.csv"), sb.toString());
        CsvSetup setup = buildCsvInput(idColType.idType(), csv);

        var indicatorCount = new MutableInt();
        Answer<ProgressListener.WithProgressGetter> singleCall = call -> {
            indicatorCount.increment();
            return ProgressListener.NONE;
        };
        var progressMonitorFactory = mock(ProgressMonitorFactory.class);
        when(progressMonitorFactory.singlePart(any(), anyLong())).thenAnswer(singleCall);
        when(progressMonitorFactory.singlePart(any(), anyLong(), any())).thenAnswer(singleCall);
        when(progressMonitorFactory.singlePartSingleThreaded(any(), anyLong())).thenAnswer(singleCall);
        when(progressMonitorFactory.singlePartSingleThreaded(any(), anyLong(), any()))
                .thenAnswer(singleCall);

        // WHEN we run the id mapping step
        try (var idMappingStep = buildStep(setup, Collector.EMPTY, progressMonitorFactory, totalCount)) {
            try (var ignored = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {}
            assertThat(indicatorCount.intValue()).isEqualTo(2);
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldMapIdsFromMultipleFileGroups(IdColType idColType) throws Exception {
        // GIVEN two CSV files, each with 500 unique ids, provided as separate file groups
        int countPerGroup = 500;
        int totalCount = countPerGroup * 2;
        StringBuilder sb1 = new StringBuilder(CSV_HEADER);
        StringBuilder sb2 = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        for (int i = 0; i < countPerGroup; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            sb1.append(externalId).append("\n");
        }
        for (int i = 0; i < countPerGroup; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            sb2.append(externalId).append("\n");
        }
        Path csv1 = Files.writeString(testDirectory.file("group1.csv"), sb1.toString());
        Path csv2 = Files.writeString(testDirectory.file("group2.csv"), sb2.toString());
        // Each file gets its own DataFactory so its header line is recognized as a header, not data
        Configuration csvConfiguration = Configuration.newBuilder()
                .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                .build();
        DataFactory data1 = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csv1);
        DataFactory data2 = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csv2);
        CsvInput csvInput = new CsvInput(
                Iterables.iterable(data1, data2),
                DataFactories.defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                DataFactories.defaultFormatRelationshipFileHeader(),
                idColType.idType(),
                csvConfiguration,
                false,
                CsvInput.NO_MONITOR,
                EmptyMemoryTracker.INSTANCE);
        Estimates estimates = csvInput.validateAndEstimate(
                new BlockPropertySizeCalculator(), IMPORT_CONFIG.maxNumberOfWorkerThreads());

        var filesDataManager = ImportFilesDataManager.create(testDirectory.getFileSystem(), testDirectory.homePath());

        // WHEN the two files are provided as separate file groups under the same label set
        FileGroup fileGroup1 = new FileGroup(new FileGroup.NumberedFile(0, csv1));
        FileGroup fileGroup2 = new FileGroup(new FileGroup.NumberedFile(1, csv2));
        try (NodeIdMappingStep idMappingStep = new NodeIdMappingStep(
                filesDataManager,
                new ThreadPoolJobScheduler(),
                Config.newBuilder().build(),
                PageCacheTracer.NULL,
                IMPORT_CONFIG,
                NullLogService.getInstance(),
                EmptyMemoryTracker.INSTANCE,
                csvConfiguration,
                ENCODING,
                Map.of(Collections.emptySet(), List.of(fileGroup1, fileGroup2)),
                csvInput.headersByPath(),
                csvInput.delimitIds(),
                csvInput.idType(),
                estimates,
                csvInput.groups(),
                Collector.EMPTY,
                ProgressMonitorFactory.NONE,
                totalCount,
                ResumableStateAccessor.NOOP,
                new DetailedProgressReportBase(0, 0, false))) {
            try (var idMapping = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                IdMapper idMapper = idMapping.idMapper();

                // THEN all ids get consecutive internal ids starting from 0
                try (IdMapper.Getter getter = idMapper.newGetter(0)) {
                    Set<Long> nodeIds = new HashSet<>();
                    externalIds.forEach(externalId -> {
                        long nodeId = getter.get(externalId, globalGroup);
                        assertThat(nodeId)
                                .as("external id '%s' not found in id mapper (got -1)", externalId)
                                .isNotEqualTo(-1L);
                        assertThat(nodeIds.add(nodeId))
                                .as(
                                        "internal id %d (mapped from external id '%s') already assigned to a different external id",
                                        nodeId, externalId)
                                .isTrue();
                    });
                    assertThat(nodeIds.toArray())
                            .as("mapped internal ids should be consecutive starting from 0")
                            .containsExactlyInAnyOrder(Stream.iterate(0L, i -> i + 1)
                                    .limit(totalCount)
                                    .toArray(Long[]::new));
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    public void shouldMapIdsAcrossMultipleLabelSets(IdColType idColType) throws Exception {
        // GIVEN two CSV files with 500 unique ids each, each under a different label set
        int countPerGroup = 500;
        int totalCount = countPerGroup * 2;
        StringBuilder sb1 = new StringBuilder(CSV_HEADER);
        StringBuilder sb2 = new StringBuilder(CSV_HEADER);
        Set<Object> externalIds = new HashSet<>();
        for (int i = 0; i < countPerGroup; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            sb1.append(externalId).append("\n");
        }
        for (int i = 0; i < countPerGroup; i++) {
            Object externalId;
            do {
                externalId = idColType.randValue(random);
            } while (!externalIds.add(externalId));
            sb2.append(externalId).append("\n");
        }
        Path csv1 = Files.writeString(testDirectory.file("labelset1.csv"), sb1.toString());
        Path csv2 = Files.writeString(testDirectory.file("labelset2.csv"), sb2.toString());
        // Each file gets its own DataFactory so its header line is recognized as a header, not data
        Configuration csvConfiguration = Configuration.newBuilder()
                .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                .build();
        DataFactory data1 = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csv1);
        DataFactory data2 = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csv2);
        CsvInput csvInput = new CsvInput(
                Iterables.iterable(data1, data2),
                DataFactories.defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                DataFactories.defaultFormatRelationshipFileHeader(),
                idColType.idType(),
                csvConfiguration,
                false,
                CsvInput.NO_MONITOR,
                EmptyMemoryTracker.INSTANCE);
        Estimates estimates = csvInput.validateAndEstimate(
                new BlockPropertySizeCalculator(), IMPORT_CONFIG.maxNumberOfWorkerThreads());

        var filesDataManager = ImportFilesDataManager.create(testDirectory.getFileSystem(), testDirectory.homePath());

        FileGroup fileGroup1 = new FileGroup(new FileGroup.NumberedFile(0, csv1));
        FileGroup fileGroup2 = new FileGroup(new FileGroup.NumberedFile(1, csv2));
        // WHEN the two file groups are under different label sets — a bug that created a new id visitor
        // per label-set entry would reset nextInternalId to 0 for the second group, causing collisions
        Map<Set<String>, List<FileGroup>> fileGroupsByLabelSet = new LinkedHashMap<>();
        fileGroupsByLabelSet.put(Collections.emptySet(), List.of(fileGroup1));
        fileGroupsByLabelSet.put(Set.of("LabelA"), List.of(fileGroup2));
        try (NodeIdMappingStep idMappingStep = new NodeIdMappingStep(
                filesDataManager,
                new ThreadPoolJobScheduler(),
                Config.newBuilder().build(),
                PageCacheTracer.NULL,
                IMPORT_CONFIG,
                NullLogService.getInstance(),
                EmptyMemoryTracker.INSTANCE,
                csvConfiguration,
                ENCODING,
                fileGroupsByLabelSet,
                csvInput.headersByPath(),
                csvInput.delimitIds(),
                csvInput.idType(),
                estimates,
                csvInput.groups(),
                Collector.EMPTY,
                ProgressMonitorFactory.NONE,
                totalCount,
                ResumableStateAccessor.NOOP,
                new DetailedProgressReportBase(0, 0, false))) {
            try (var idMapping = idMappingStep.doIdMapping(NO_INDICATOR_LISTENER)) {
                IdMapper idMapper = idMapping.idMapper();

                // THEN all ids across both label sets get consecutive internal ids starting from 0
                try (IdMapper.Getter getter = idMapper.newGetter(0)) {
                    Set<Long> nodeIds = new HashSet<>();
                    externalIds.forEach(externalId -> {
                        long nodeId = getter.get(externalId, globalGroup);
                        assertThat(nodeId)
                                .as("external id '%s' not found in id mapper (got -1)", externalId)
                                .isNotEqualTo(-1L);
                        assertThat(nodeIds.add(nodeId))
                                .as(
                                        "internal id %d (mapped from external id '%s') already assigned to a different external id",
                                        nodeId, externalId)
                                .isTrue();
                    });
                    assertThat(nodeIds.toArray())
                            .as("mapped internal ids should be consecutive starting from 0")
                            .containsExactlyInAnyOrder(Stream.iterate(0L, i -> i + 1)
                                    .limit(totalCount)
                                    .toArray(Long[]::new));
                }
            }
        }
    }

    @Test
    void shouldRejectMalformedExternalId() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                NotANumber,Alice
                100,Bob
                200,Charlie
                """, 2, 100, 200);

        assertThat(mapping.internalIds()).hasSize(2);
        assertThat(mapping.invalidIds()).containsExactly("NotANumber");
    }

    @Test
    void shouldDetectDuplicateExternalIds() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                10,Alice
                10,Balice
                20,Bob
                20,Bobert
                30,Charlie
                """, 5, 10, 20, 30);

        assertThat(mapping.internalIds()).hasSize(3);
        assertThat(mapping.duplicateIds()).hasSize(2);
    }

    // Leading zeros stripped and surrounding whitespace trimmed by LongParser, so all three parse to distinct ids.
    @Test
    void shouldParseIdsWithLeadingZerosAndSurroundingWhitespace() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                007,Alice
                 8 ,Bob
                0000000000000042,Charlie
                """, 3, 7, 8, 42);

        assertThat(mapping.internalIds()).hasSize(3);
        assertThat(mapping.invalidIds()).isEmpty();
        assertThat(mapping.duplicateIds()).isEmpty();
    }

    /**
     * Every shape LongParser rejects: leading {@code +}, decimal point, hex/scientific notation, embedded or lone
     * non-digits, a value past {@link Long#MAX_VALUE}, internal whitespace and a lone {@code -}. Only the three valid
     * rows get an internal id.
     */
    @Test
    void shouldRejectEveryUnparseableIntegerIdShape() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                100,Alice
                +5,Plus
                1.5,Decimal
                0x1F,Hex
                1e3,Scientific
                200,Bob
                9223372036854775808,Overflow
                abc,Letters
                1 2,InnerSpace
                -,LoneMinus
                300,Charlie
                """, 3, 100, 200, 300);

        assertThat(mapping.internalIds()).hasSize(3);
        assertThat(mapping.invalidIds()).hasSize(8);
    }

    @Test
    void shouldTreatEmptyIntegerIdAsAnonymousNode() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                100,Alice
                ,Anon
                200,Bob
                """, 3, 100, 200);

        assertThat(mapping.internalIds()).hasSize(2);
        assertThat(mapping.invalidIds()).isEmpty();
        assertThat(mapping.duplicateIds()).isEmpty();
    }

    // Max valid id parses exactly; values past the reserved-bit limit (see LongEncoder) are rejected.
    @Test
    void shouldKeepLongMaxValueIdAndRejectOverflow() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                72057594037927935,Max
                9223372036854775807,biggerThanMaxAllowedButStillALong
                9223372036854775808,TooBig
                5,Five
                """, 2, 72057594037927935L, 5);

        assertThat(mapping.internalIds()).hasSize(2);
        assertThat(mapping.invalidIds()).hasSize(2);
    }

    // 42, 0042 and 00042 collapse to the same id, so the first wins and the later two are flagged as duplicates.
    @Test
    void shouldTreatLeadingZeroVariantsAsDuplicateIds() throws Exception {
        IntegerIdMapping mapping = mapIntegerIds("""
                id:ID,name
                42,First
                0042,Second
                00042,Third
                43,Other
                """, 4, 42, 43);

        assertThat(mapping.internalIds()).hasSize(2);
        assertThat(mapping.duplicateIds()).hasSize(2);
    }

    private record IntegerIdMapping(Set<Long> internalIds, List<String> invalidIds, List<Object> duplicateIds) {}

    /**
     * Runs id mapping over an integer-{@code :ID} CSV and reports the distinct internal ids assigned to
     * {@code validExternalIds}, the id-column values rejected as invalid, and the external ids flagged as duplicates.
     */
    private IntegerIdMapping mapIntegerIds(String csvContent, int slotCount, long... validExternalIds)
            throws Exception {
        Path csv = Files.writeString(testDirectory.file("integer-ids.csv"), csvContent);
        // Sampling is disabled so estimation doesn't trip over the malformed ids the row reader is meant to reject.
        CsvInput csvInput = sampleDisabledIntegerInput(csv, slotCount);
        Estimates estimates = csvInput.validateAndEstimate(
                new BlockPropertySizeCalculator(), IMPORT_CONFIG.maxNumberOfWorkerThreads());

        var filesDataManager = ImportFilesDataManager.create(testDirectory.getFileSystem(), testDirectory.homePath());

        CsvSetup setup = new CsvSetup(
                csvInput.config(),
                csvInput,
                new FileGroup(new FileGroup.NumberedFile(0, csv)),
                estimates,
                filesDataManager);
        List<String> invalidIds = Collections.synchronizedList(new ArrayList<>());
        List<Object> duplicateIds = Collections.synchronizedList(new ArrayList<>());
        Collector collector = new Collector.Adapter() {
            @Override
            public void collectInvalidID(String source, long row, String value, EntityType entityType) {
                invalidIds.add(value);
            }

            @Override
            public void collectDuplicateNode(Object id, long actualId, Group group, String source, long lineNumber) {
                duplicateIds.add(id);
            }
        };
        Set<Long> internalIds = new HashSet<>();
        try (NodeIdMappingStep step = buildStep(setup, collector, ProgressMonitorFactory.NONE, slotCount);
                var idMapping = step.doIdMapping(NO_INDICATOR_LISTENER);
                IdMapper.Getter getter = idMapping.idMapper().newGetter()) {
            for (long externalId : validExternalIds) {
                internalIds.add(getter.get(externalId, globalGroup));
            }
        }
        return new IntegerIdMapping(internalIds, invalidIds, duplicateIds);
    }

    /** Integer-id {@link CsvInput} that skips data sampling and reports fixed estimates, so malformed ids in the data
     * don't blow up estimation before the row reader gets to reject them. */
    private CsvInput sampleDisabledIntegerInput(Path csv, int knownNodeCount) {
        DataFactory data = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csv);
        return SamplingDisabledCsvInputs.create(
                Iterables.iterable(data), Iterables.iterable(), IdType.INTEGER, knownNodeCount);
    }

    record CsvSetup(
            Configuration csvConfiguration,
            CsvInput csvInput,
            FileGroup fileGroup,
            Estimates estimates,
            ImportFilesDataManager filesDataManager) {}

    private CsvSetup buildCsvInput(IdType idType, Path... csvs) throws Exception {
        return buildCsvInput(testDirectory, idType, csvs);
    }

    static CsvSetup buildCsvInput(TestDirectory testDirectory, IdType idType, Path... csvs) throws Exception {
        return buildCsvInput(
                testDirectory,
                Configuration.newBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                idType,
                csvs);
    }

    static CsvSetup buildCsvInput(
            TestDirectory testDirectory, Configuration csvConfiguration, IdType idType, Path... csvs) throws Exception {
        DataFactory data = DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, csvs);
        CsvInput csvInput = new CsvInput(
                Iterables.iterable(data),
                DataFactories.defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                DataFactories.defaultFormatRelationshipFileHeader(),
                idType,
                csvConfiguration,
                false,
                CsvInput.NO_MONITOR,
                EmptyMemoryTracker.INSTANCE);

        FileGroup.NumberedFile[] files = new FileGroup.NumberedFile[csvs.length];
        for (int i = 0; i < csvs.length; i++) {
            files[i] = new FileGroup.NumberedFile(i, csvs[i]);
        }
        FileGroup fileGroup = new FileGroup(files);
        Estimates estimates = csvInput.validateAndEstimate(
                new BlockPropertySizeCalculator(), IMPORT_CONFIG.maxNumberOfWorkerThreads());
        var filesDataManager = ImportFilesDataManager.create(testDirectory.getFileSystem(), testDirectory.homePath());
        return new CsvSetup(csvConfiguration, csvInput, fileGroup, estimates, filesDataManager);
    }

    private NodeIdMappingStep buildStep(
            CsvSetup setup, Collector collector, ProgressMonitorFactory progressMonitorFactory, long rangeSize)
            throws IOException {
        return buildStep(new ThreadPoolJobScheduler(), setup, collector, progressMonitorFactory, rangeSize);
    }

    static NodeIdMappingStep buildStep(
            JobScheduler jobScheduler,
            CsvSetup setup,
            Collector collector,
            ProgressMonitorFactory progressMonitorFactory,
            long rangeSize)
            throws IOException {
        @SuppressWarnings("resource")
        var csvInput = setup.csvInput();
        return new NodeIdMappingStep(
                setup.filesDataManager,
                jobScheduler,
                Config.newBuilder().build(),
                PageCacheTracer.NULL,
                IMPORT_CONFIG,
                NullLogService.getInstance(),
                EmptyMemoryTracker.INSTANCE,
                setup.csvConfiguration(),
                ENCODING,
                Map.of(Collections.emptySet(), List.of(setup.fileGroup())),
                csvInput.headersByPath(),
                csvInput.delimitIds(),
                csvInput.idType(),
                setup.estimates(),
                csvInput.groups(),
                collector,
                progressMonitorFactory,
                rangeSize,
                ResumableStateAccessor.NOOP,
                new DetailedProgressReportBase(0, 0, false));
    }
}
