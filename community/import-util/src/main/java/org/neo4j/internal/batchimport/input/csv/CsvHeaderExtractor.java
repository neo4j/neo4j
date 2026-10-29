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
package org.neo4j.internal.batchimport.input.csv;

import static org.apache.commons.lang3.SystemUtils.IS_OS_LINUX;
import static org.neo4j.internal.batchimport.input.InputEntityDecorators.NO_DECORATOR;
import static org.neo4j.internal.batchimport.input.csv.CsvInputIterator.extractHeader;
import static org.neo4j.io.ByteUnit.mebiBytes;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import org.apache.logging.log4j.util.TriConsumer;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.collection.RawIterator;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.CharReadable;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractor;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.io.ByteUnit;
import org.neo4j.util.Preconditions;

/**
 * Extracts and validates the headers of csv input, sharing the per-source traversal and the node/relationship
 * header checks between {@link #extractHeadersAndValidate()} and {@link CsvInput#validateAndEstimate}.
 */
public class CsvHeaderExtractor {
    private static final String MIXED_COMPOSITE_ID_REFERRALS =
            "How to refer to composite IDs (multiple :ID columns) from :START_ID/:END_ID must be consistent: "
                    + "Either using a single :START_ID/:END_ID column, or a matching amount of :START_ID/:END_ID columns.";
    public static final long ESTIMATE_SAMPLE_SIZE = mebiBytes(1);

    private final Iterable<DataFactory> nodeDataFactory;

    private final Header.Factory nodeHeaderFactory;
    private final Iterable<DataFactory> relationshipDataFactory;
    private final Header.Factory relationshipHeaderFactory;
    private final IdType defaultIdType;
    private final Configuration config;
    private final Configuration samplingConfig;
    private final Groups groups;
    private final CsvInput.Monitor monitor;
    private boolean hasBeenValidated;

    private IdType idType;
    private boolean delimitIds;

    public CsvHeaderExtractor(
            Iterable<DataFactory> nodeDataFactory,
            Header.Factory nodeHeaderFactory,
            Iterable<DataFactory> relationshipDataFactory,
            Header.Factory relationshipHeaderFactory,
            IdType defaultIdType,
            Configuration config,
            Groups groups,
            CsvInput.Monitor monitor) {
        this.nodeDataFactory = nodeDataFactory;
        this.nodeHeaderFactory = nodeHeaderFactory;
        this.relationshipDataFactory = relationshipDataFactory;
        this.relationshipHeaderFactory = relationshipHeaderFactory;
        this.defaultIdType = defaultIdType;
        this.config = config;
        this.samplingConfig = config.toBuilder().withReadIsForSampling(true).build();
        this.groups = groups;
        this.monitor = monitor;
    }

    public Configuration config() {
        return config;
    }

    public Groups groups() {
        return groups;
    }

    public boolean hasBeenValidated() {
        return hasBeenValidated;
    }

    public IdType idType() {
        return idType;
    }

    public boolean delimitIds() {
        return delimitIds;
    }

    /**
     * Records the validation outcome, so that the extractor's owner can expose it after validating. Note that
     * callers which validate via {@link #extractHeadersAndValidate()} must read headers from the returned
     * {@link ValidatedHeaders}, since {@link CsvInput#headersByPath()} is only populated by
     * {@link CsvInput#validateAndEstimate}.
     */
    void markValidated(IdType idType, boolean delimitIds) {
        this.idType = idType;
        this.delimitIds = delimitIds;
        this.hasBeenValidated = true;
    }

    /** The config with sampling-mode reads enabled, for phases that read only parts of each file. */
    public Configuration samplingConfig() {
        return samplingConfig;
    }

    /** Extracts + validates all headers (all files of all factories; first file's header reused per factory). */
    public ValidatedHeaders extractHeadersAndValidate() throws IOException {
        final ValidationState state = new ValidationState();
        final Configuration sampleConfig = samplingConfig();
        Map<Path, Header> nodeHeaders = processFileGroups(
                nodeDataFactory,
                nodeHeaderFactory,
                EntityType.NODE,
                state,
                sampleConfig,
                (header, source, noDecorator) -> getNodes(header, source, noDecorator, state),
                (source, header, groupId, decorator) -> source.close());
        Map<Path, Header> relationshipHeaders = processFileGroups(
                relationshipDataFactory,
                relationshipHeaderFactory,
                EntityType.RELATIONSHIP,
                state,
                sampleConfig,
                (header, source, noDecorator) -> getRels(header, source, noDecorator, state),
                (source, header, groupId, decorator) -> source.close());

        final boolean delimitIds = delimitIds(state);
        final IdType idType = autoDetectIdType(defaultIdType, state.getCachedNodeHeaders());
        markValidated(idType, delimitIds);
        Map<Path, Header> headersByPath = new HashMap<>(nodeHeaders);
        headersByPath.putAll(relationshipHeaders);
        return new ValidatedHeaders(
                nodeHeaders,
                relationshipHeaders,
                headersByPath,
                idType,
                delimitIds,
                state.nodesHasAction(),
                state.relationshipsHasAction());
    }

    /**
     * Shared per-file-group processing: for each {@link DataFactory} (a group of files sharing a header), resolves the
     * header from the group's first file, reports duplicate source files, then hands each source file
     * ({@link CharReadable}) in the group to {@code sourceAction}.
     */
    Map<Path, Header> processFileGroups(
            Iterable<DataFactory> dataFactories,
            Header.Factory headerFactory,
            EntityType entityType,
            ValidationState state,
            Configuration sampleConfig,
            TriConsumer<Header, String, Boolean> headerChecker,
            SourceAction sourceAction)
            throws IOException {
        Map<Path, Header> headersByPath = new HashMap<>();
        int groupId = 0;
        for (var dataFactory : dataFactories) {
            groupId++;
            final var data = dataFactory.create(sampleConfig);
            RawIterator<CharReadable, IOException> stream = data.stream();
            Iterator<Path> originalFiles = Iterators.iterator(dataFactory.files());
            Header header = null;
            try (var decorator = data.decorator()) {
                while (stream.hasNext()) {
                    CharReadable sourceFile = stream.next();
                    // sourceFile.file() has undergone "adaptation", see Readables.FromFile.adaptPath.
                    // But for the headersByPath Map, we want the original file path.
                    Path originalFile = originalFiles.next();
                    try {
                        if (!state.addSeenSourceFile(sourceFile.sourceDescription())) {
                            monitor.duplicateSourceFile(sourceFile.sourceDescription());
                        }
                        if (header == null) {
                            // Parsing and constructing this header will create this group
                            // Extract the header from the first file in this group
                            // This is the only place we monitor type normalization because it's before import and
                            // it touches all headers
                            header = extractHeader(
                                    sourceFile,
                                    headerFactory,
                                    defaultIdType,
                                    sampleConfig,
                                    groups,
                                    monitor,
                                    entityType);
                            headerChecker.accept(header, sourceFile.sourceDescription(), decorator == NO_DECORATOR);
                        }
                        headersByPath.put(originalFile, header);
                        sourceAction.accept(sourceFile, header, groupId, decorator);
                    } catch (Throwable t) {
                        sourceFile.close();
                        throw t;
                    }
                }
            }
        }
        return headersByPath;
    }

    @FunctionalInterface
    interface SourceAction {
        void accept(CharReadable sourceFile, Header header, int groupId, Decorator decorator) throws IOException;
    }

    public static double extrapolationRatio(double fileSize, long bytesRead) {
        return bytesRead == 0 ? 1.0 : fileSize / bytesRead;
    }

    void getRels(Header header, String source, boolean noDecorator, ValidationState state) {
        // Merely parsing and constructing the header here will as a side effect verify that the id
        // groups already exists (relationship header isn't allowed to create groups)
        if (Arrays.stream(header.entries()).noneMatch(entry -> entry.type() == Type.TYPE) && noDecorator) {
            monitor.noRelationshipTypeSpecified(source);
        }
        checkRelationshipHeader(header, state);
    }

    private static void checkRelationshipHeader(Header header, ValidationState state) {
        if (Arrays.stream(header.entries()).anyMatch(e -> e.type() == Type.ACTION)) {
            state.markRelationshipsHasAction();
        }

        final var startIdHeaders = Arrays.stream(header.entries())
                .filter(e -> e.type() == Type.START_ID)
                .toList();
        final var endIdHeaders = Arrays.stream(header.entries())
                .filter(e -> e.type() == Type.END_ID)
                .toList();

        final var numStartIdColumnsGroups =
                startIdHeaders.stream().map(Header.Entry::group).distinct().count();
        Preconditions.checkState(
                numStartIdColumnsGroups <= 1,
                "There are multiple :START_ID columns, but they are referring to different groups");

        final var numEndIdColumnsGroups =
                endIdHeaders.stream().map(Header.Entry::group).distinct().count();
        Preconditions.checkState(
                numEndIdColumnsGroups <= 1,
                "There are multiple :END_ID columns, but they are referring to different groups");

        Preconditions.checkState(!startIdHeaders.isEmpty(), "Relationship header is missing a :START_ID column");
        Preconditions.checkState(!endIdHeaders.isEmpty(), "Relationship header is missing a :END_ID column");

        final var startIdGroup = startIdHeaders.getFirst().group();
        final var endIdGroup = endIdHeaders.getFirst().group();

        validateStartAndEndIdColumnAmounts(
                "START_ID", state.numberOfIdsForGroup(startIdGroup, 1), startIdHeaders.size(), startIdGroup, state);
        validateStartAndEndIdColumnAmounts(
                "END_ID", state.numberOfIdsForGroup(endIdGroup, 1), endIdHeaders.size(), endIdGroup, state);
    }

    void getNodes(Header header, String source, boolean noDecorator, ValidationState state) {
        state.addNodeHeader(header);
        if (Arrays.stream(header.entries()).noneMatch(entry -> entry.type() == Type.LABEL) && noDecorator) {
            monitor.noNodeLabelsSpecified(source);
        }
        getNodes(header, state);
    }

    private static void getNodes(Header header, ValidationState state) {
        if (Arrays.stream(header.entries()).anyMatch(e -> e.type() == Type.ACTION)) {
            state.markNodesHasAction();
        }

        final var idHeaders =
                Arrays.stream(header.entries()).filter(e -> e.type() == Type.ID).toList();
        final var numIdColumnsGroups =
                idHeaders.stream().map(Header.Entry::group).distinct().count();
        Preconditions.checkState(
                numIdColumnsGroups <= 1, "There are multiple :ID columns, but they are referring to different groups");

        if (!idHeaders.isEmpty()) {
            final var numIdColumns = idHeaders.size();
            if (numIdColumns > 1) {
                state.markHasCompositeIdColumns();
            }

            final var group = idHeaders.getFirst().group();
            if (state.numberOfIdsForGroup(group, numIdColumns) == numIdColumns) {
                // Either not set yet or already set to numIdColumns
                state.setNumberOfIdsForGroup(group, numIdColumns);
            } else {
                // Already set to a different value
                state.setNumberOfIdsForGroup(group, -1);
            }
        }
    }

    private static void validateStartAndEndIdColumnAmounts(
            String columnName, int numberOfIdColumnsForGroup, int numIdColumns, Group group, ValidationState state) {
        if (numberOfIdColumnsForGroup == 1) {
            Preconditions.checkState(
                    numberOfIdColumnsForGroup == numIdColumns,
                    "There are %d :%s columns for group '%s', but %d :%s columns is expected."
                            .formatted(numIdColumns, columnName, group.name(), numberOfIdColumnsForGroup, columnName));
        } else if (numIdColumns == 1) {
            state.markSingleStartEndIdColumnRefersToCompositeId();
            Preconditions.checkState(
                    !state.multipleStartEndIdColumnsRefersToCompositeId(), MIXED_COMPOSITE_ID_REFERRALS);
        } else {
            state.markMultipleStartEndIdColumnsRefersToCompositeId();
            final int expectedNumberOfStartIdColumns = numberOfIdColumnsForGroup == -1 ? 1 : numberOfIdColumnsForGroup;
            Preconditions.checkState(
                    expectedNumberOfStartIdColumns == numIdColumns,
                    "There are %d :%s columns for group '%s', but %d :%s columns is expected."
                            .formatted(
                                    numIdColumns,
                                    columnName,
                                    group.name(),
                                    expectedNumberOfStartIdColumns,
                                    columnName));
            Preconditions.checkState(!state.singleStartEndIdColumnRefersToCompositeId(), MIXED_COMPOSITE_ID_REFERRALS);
        }
    }

    static boolean delimitIds(ValidationState state) {
        return state.hasCompositeIdColumns() && !state.singleStartEndIdColumnRefersToCompositeId();
    }

    /**
     * @return the {@link IdType} of the {@code IdMapper} that suits the parsed node headers.
     * Returns {@link IdType#INTEGER} only if every parsed node header contains at most one {@link Type#ID} column
     * and every {@link Type#ID} column produces a value that can be cast to {@code long}.
     * Returns {@link IdType#ACTUAL} when the input is configured with that mode.
     * Falls back to {@code defaultIdType} when no ID column is present at all.
     */
    public static IdType autoDetectIdType(IdType defaultIdType, Iterable<Header> nodeHeaders) {
        if (defaultIdType == IdType.ACTUAL) {
            return IdType.ACTUAL;
        }
        int totalIdColumns = 0;
        for (Header header : nodeHeaders) {
            int idColumnsInHeader = 0;
            for (Header.Entry entry : header.entries()) {
                if (entry.type() != Type.ID) {
                    continue;
                }
                idColumnsInHeader++;
                if (!isLongCastable(entry.extractor())) {
                    return IdType.STRING;
                }
            }
            if (idColumnsInHeader > 1) {
                return IdType.STRING;
            }
            totalIdColumns += idColumnsInHeader;
        }
        return totalIdColumns == 0 ? defaultIdType : IdType.INTEGER;
    }

    private static boolean isLongCastable(Extractor<?> extractor) {
        if (extractor == null) {
            return false;
        }
        var type = extractor.extractedClass();
        return type == long.class || type == int.class || type == short.class || type == byte.class;
    }

    public static long propertyPreAllocateRounding(long initialEstimatedPropertyStoreSize) {
        if (!IS_OS_LINUX) {
            // Only linux systems does pre-allocation of store files, so the pre-allocation rounding is zero for all
            // other systems.
            return 0;
        }
        // By default, the page cache will grow large store files in 32 MiB sized chunks.
        long preAllocSize = ByteUnit.mebiBytes(32);
        if (initialEstimatedPropertyStoreSize < preAllocSize) {
            return 0;
        }
        long chunks = 1 + initialEstimatedPropertyStoreSize / preAllocSize;
        long estimatedFinalPropertyStoreSize = chunks * preAllocSize;
        // Compute the difference from the initial estimate, to what we anticipate when we account for pre-allocation.
        return estimatedFinalPropertyStoreSize - initialEstimatedPropertyStoreSize;
    }
}
