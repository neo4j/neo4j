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
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.assertj.core.api.MapAssert;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Value;

/**
 * Shared scaffolding for the CSV reader tests: {@link TestDirectory} injection, header-aware {@code writeCsv}
 * helpers, group construction, and a {@link CollectingBadCollector} that records every {@link Collector} callback.
 */
@TestDirectoryExtension
abstract class AbstractCsvReaderTestBase {

    protected static final String CSV_NAME = "nodes.csv";

    private static final AtomicLong fileId = new AtomicLong();

    @Inject
    protected TestDirectory directory;

    protected Path writeCsv(Entry[] entries, String rows) throws IOException {
        return writeCsv(entries, rows, Charset.defaultCharset());
    }

    protected Path writeCsv(Entry[] entries, String rows, Charset encoding) throws IOException {
        StringBuilder header = new StringBuilder();
        for (int i = 0; i < entries.length; i++) {
            if (i > 0) {
                header.append(",");
            }
            header.append(entries[i].name());
            if (entries[i].type() == Type.ID) {
                header.append(":ID");
            }
        }
        if (!header.isEmpty()) {
            header.append("\n");
        }
        String content = header + rows;
        String fileName = fileId.getAndIncrement() + "_" + CSV_NAME;
        return Files.writeString(directory.file(fileName), content, encoding);
    }

    protected Path writeCsvWithoutHeader(String rows, Charset encoding) throws IOException {
        return writeCsv(new Entry[0], rows, encoding);
    }

    protected Path writeCsvWithoutHeader(String rows) throws IOException {
        return writeCsvWithoutHeader(rows, Charset.defaultCharset());
    }

    // The compressed copy keeps the source's file name (in a subdirectory) because some assertions match
    // on it in error messages.
    protected Path gzip(Path source) throws IOException {
        Path gzipped = Files.createDirectories(directory.directory("gzip"))
                .resolve(source.getFileName().toString());
        try (var in = Files.newInputStream(source);
                var out = new GZIPOutputStream(Files.newOutputStream(gzipped))) {
            in.transferTo(out);
        }
        return gzipped;
    }

    protected Path zip(Path source) throws IOException {
        Path zipped = Files.createDirectories(directory.directory("zip"))
                .resolve(source.getFileName().toString());
        try (var out = new ZipOutputStream(Files.newOutputStream(zipped))) {
            out.putNextEntry(new ZipEntry("data.csv"));
            Files.copy(source, out);
            out.closeEntry();
        }
        return zipped;
    }

    protected record Prop(String key, Object value) {}

    protected static Prop prop(String key, Object value) {
        return new Prop(key, value);
    }

    // Helper for being able to use literals in tests, to avoid everything with Value.of()
    protected static MapAssert<String, Object> assertRowHasKeyValues(Map<String, Object> row, Prop... props) {
        Map<String, Object> unwrapped = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : row.entrySet()) {
            Object v = e.getValue();
            unwrapped.put(e.getKey(), v instanceof Value val ? val.asObject() : v);
        }
        MapAssert<String, Object> assertion = assertThat(unwrapped);
        for (Prop prop : props) {
            assertion = assertion.containsEntry(prop.key(), prop.value());
        }
        return assertion;
    }

    /**
     * Maps {@code defaultType} (may be {@code null}, meaning the file group has no default) to the given file group,
     * for the {@code relationshipFileGroupsByDefaultType} argument of the relationship column readers. The file group
     * instance must be the same one later passed to {@code processFileGroup}: its {@link FileGroup.NumberedFile}
     * instances are the reader's lookup keys.
     */
    protected static Map<String, List<FileGroup>> fileGroupsByDefaultType(String defaultType, FileGroup fileGroup) {
        Map<String, List<FileGroup>> fileGroupsByDefaultType = new HashMap<>();
        fileGroupsByDefaultType.put(defaultType, List.of(fileGroup));
        return fileGroupsByDefaultType;
    }

    protected Group groupFromNumber(int groupNumber) {
        if (groupNumber == 0) {
            return new Group(0, null);
        }
        return new Group(groupNumber, "group" + groupNumber);
    }

    protected Entry idEntry(String name, IdType idType) {
        return idEntry(name, idType, 0);
    }

    protected Entry idEntry(String name, IdType idType, int groupNumber) {
        return switch (idType) {
            case STRING -> new Entry(name, Type.ID, groupFromNumber(groupNumber), new Extractors().string());

            case INTEGER -> new Entry(name, Type.ID, groupFromNumber(groupNumber), new Extractors().long_());

            case ACTUAL -> throw new IllegalArgumentException("Not supported");
        };
    }

    static IdColType[] idColTypes() {
        return new IdColType[] {new StringIdColType(), new IntegerIdColType()};
    }

    protected sealed interface IdColType {
        IdType idType();

        Stream<Object> ids();

        Stream<Object> fixedSizeIds(int size);

        void assertIds(List<Object> ids, int amount);

        default void assertIds(List<Object> ids, List<Group> groups, int amount, Group group) {
            assertIds(ids, amount);
            assertThat(groups)
                    .containsExactly(Stream.generate(() -> group).limit(amount).toArray(Group[]::new));
        }

        void assertFixedSizeIds(List<Object> ids, int amount, int size);

        void assertOnlyTheseIds(List<Object> ids, int... idIndexes);
    }

    protected record StringIdColType() implements IdColType {
        @Override
        public IdType idType() {
            return IdType.STRING;
        }

        @Override
        public Stream<Object> ids() {
            return IntStream.iterate(1, i -> i + 1).mapToObj(i -> "Spiderman" + i);
        }

        @Override
        public Stream<Object> fixedSizeIds(int size) {
            return IntStream.iterate(1, i -> i + 1)
                    .mapToObj(i -> "X".repeat(size - String.valueOf(i).length()) + i);
        }

        @Override
        public void assertIds(List<Object> ids, int amount) {
            assertThat(ids).containsExactly(ids().limit(amount).toArray(String[]::new));
        }

        @Override
        public void assertFixedSizeIds(List<Object> ids, int amount, int size) {
            assertThat(ids).containsExactly(fixedSizeIds(size).limit(amount).toArray(String[]::new));
        }

        @Override
        public void assertOnlyTheseIds(List<Object> ids, int... idIndexes) {
            int maxId = Arrays.stream(idIndexes).max().orElseThrow();
            String[] idArray = ids().limit(maxId + 1).toArray(String[]::new);
            assertThat(ids)
                    .containsExactly(
                            Arrays.stream(idIndexes).mapToObj(i -> idArray[i]).toArray(String[]::new));
        }
    }

    protected record IntegerIdColType() implements IdColType {
        @Override
        public IdType idType() {
            return IdType.INTEGER;
        }

        @Override
        public Stream<Object> ids() {
            return IntStream.iterate(1, i -> i + 1).mapToObj(Long::valueOf);
        }

        @Override
        public Stream<Object> fixedSizeIds(int size) {
            // Generate numbers that have size digits
            return IntStream.iterate(1, i -> i + 1)
                    .mapToObj(i -> "9".repeat(size - String.valueOf(i).length()) + i)
                    .map(Long::valueOf);
        }

        @Override
        public void assertIds(List<Object> ids, int amount) {
            assertThat(ids).containsExactly(ids().limit(amount).toArray(Long[]::new));
        }

        @Override
        public void assertFixedSizeIds(List<Object> ids, int amount, int size) {
            assertThat(ids).containsExactly(fixedSizeIds(size).limit(amount).toArray(Long[]::new));
        }

        @Override
        public void assertOnlyTheseIds(List<Object> ids, int... idIndexes) {
            int maxId = Arrays.stream(idIndexes).max().orElseThrow();
            Long[] idArray = ids().limit(maxId + 1).toArray(Long[]::new);
            assertThat(ids)
                    .containsExactly(
                            Arrays.stream(idIndexes).mapToObj(i -> idArray[i]).toArray(Long[]::new));
        }
    }

    /**
     * Collects every {@link Collector} callback used by the CSV readers into typed lists keyed by row, so tests can
     * assert on what was reported. Reused by {@link CsvIdColumnReaderTestBase}, {@link
     * CsvPropertyColumnReaderTest}, {@link CsvRelationshipColumnReaderTest}, {@link
     * CsvRelationshipTypeColumnBehaviorTest} and {@link ResumableBlockImporterLogicTest}; the collect methods are
     * synchronized because the importer reports from its worker threads.
     */
    protected static class CollectingBadCollector extends Collector.Adapter {
        record InvalidId(long row, String value, EntityType entityType) {}

        record DataAfterQuote(long row, String value) {}

        record IllegalQuote(long row, String value) {}

        record ExtraColumn(long row, String value) {}

        record BadProperty(long row, String column, String value, String additionalInfo) {}

        record MissingRelationshipType(long row) {}

        final ArrayList<InvalidId> invalidIds = new ArrayList<>();
        final ArrayList<DataAfterQuote> dataAfterQuotes = new ArrayList<>();
        final ArrayList<IllegalQuote> illegalQuotes = new ArrayList<>();
        final ArrayList<ExtraColumn> extraColumns = new ArrayList<>();
        final ArrayList<BadProperty> badProperties = new ArrayList<>();
        final ArrayList<MissingRelationshipType> missingRelationshipTypes = new ArrayList<>();

        @Override
        public synchronized void collectInvalidID(String source, long row, String value, EntityType entityType) {
            invalidIds.add(new InvalidId(row, value, entityType));
        }

        @Override
        public synchronized void collectMissingRelationshipType(String source, long lineNumber) {
            missingRelationshipTypes.add(new MissingRelationshipType(lineNumber));
        }

        @Override
        public synchronized void collectDataAfterQuote(String source, long row, String value) {
            dataAfterQuotes.add(new DataAfterQuote(row, value));
        }

        @Override
        public synchronized void collectIllegalQuote(String source, long row, String value) {
            illegalQuotes.add(new IllegalQuote(row, value));
        }

        @Override
        public synchronized void collectExtraColumns(String source, long row, String value) {
            extraColumns.add(new ExtraColumn(row, value));
        }

        @Override
        public synchronized void collectBadProperty(
                String source, long row, String column, String value, String additionalInfo) {
            badProperties.add(new BadProperty(row, column, value, additionalInfo));
        }
    }

    /** Marks an anonymous node visit in {@link NodeRowCollectingVisitor#ids}: a row with no external id. */
    protected static final Object ANONYMOUS = new Object();

    /**
     * Entity-agnostic base for row-collecting visitors: records visited properties and abort signals per row.
     * Subclasses buffer entity-specific state and commit/discard it via {@link #commitRow()} and {@link #resetRow()}.
     */
    protected abstract static class AbstractRowCollectingVisitor implements CsvAllColumnsReader.RowVisitor {

        private final MutableIntObjectMap<String> propertyIdToName = IntObjectMaps.mutable.empty();

        final List<Map<String, Object>> rowProps = new ArrayList<>();
        private Map<String, Object> currentRowProps = new HashMap<>();
        int abortedRowCount;

        @Override
        public int[] propertyIdsForHeaderEntries(Entry[] entries) {
            var propertyIds = new int[entries.length];
            for (var i = 0; i < entries.length; i++) {
                var entry = entries[i];
                if (CsvNodePropertyColumnReader.isPropertyEntry(entry)) {
                    propertyIds[i] = propertyIdToName.size();
                    propertyIdToName.put(propertyIds[i], entry.name());
                } else {
                    propertyIds[i] = NO_TOKEN;
                }
            }
            return propertyIds;
        }

        @Override
        public void visitProperty(int propertyId, Value value) {
            var propertyName = propertyIdToName.get(propertyId);
            assertThat(propertyName)
                    .as("Unable to find the property name for key %d and value '%s'", propertyId, value)
                    .isNotNull();
            currentRowProps.put(propertyName, value);
        }

        @Override
        public final void endOfRow(String source, long lineNumber) {
            commitRow();
            rowProps.add(currentRowProps);
            internalResetRow();
        }

        @Override
        public final void abortRow() {
            abortedRowCount++;
            internalResetRow();
        }

        /** Commits any per-row buffered state (ids, type, ...) to the committed lists. */
        protected abstract void commitRow();

        /** Resets per-row buffered state shared by all subclasses. */
        protected abstract void resetRow();

        private void internalResetRow() {
            currentRowProps = new HashMap<>();
            resetRow();
        }
    }

    /**
     * Records every {@link CsvNodeAllColumnsReader.RowVisitor} callback for node CSV files so tests can assert on which
     * rows were visited, their properties, labels, and any abort signals.
     */
    protected static class NodeRowCollectingVisitor extends AbstractRowCollectingVisitor
            implements CsvNodeAllColumnsReader.RowVisitor {

        final List<Object> ids = new ArrayList<>();
        final List<Group> groups = new ArrayList<>();
        final List<LinkedHashSet<Object>> rowLabels = new ArrayList<>();

        private final List<Object> currentRowIds = new ArrayList<>();
        private final List<Group> currentRowGroups = new ArrayList<>();
        // Reader doesn't dedup (see RowVisitor#visitLabels contract) — visitor owns it.
        // So LinkedHashSet handles the de-dup for us.
        private LinkedHashSet<Object> currentRowLabels = new LinkedHashSet<>();

        @Override
        public void visitLabels(String[] labels) {
            currentRowLabels.addAll(Arrays.asList(labels));
        }

        @Override
        protected void commitRow() {
            ids.addAll(currentRowIds);
            groups.addAll(currentRowGroups);
            rowLabels.add(currentRowLabels);
        }

        @Override
        protected void resetRow() {
            currentRowIds.clear();
            currentRowGroups.clear();
            currentRowLabels = new LinkedHashSet<>();
        }

        @Override
        public void visit(String id, Group group) {
            currentRowIds.add(id);
            currentRowGroups.add(group);
        }

        @Override
        public void visit(long id, Group group) {
            currentRowIds.add(id);
            currentRowGroups.add(group);
        }

        @Override
        public void visitAnonymousNode(Group group) {
            currentRowIds.add(ANONYMOUS);
            currentRowGroups.add(group);
        }
    }

    /**
     * Collecting visitor for relationship CSV files: buffers the node ids and type per row and
     * commits them on {@link #commitRow()}, discards them on {@link #resetRow()}.
     */
    protected static class RelationshipRowCollectingVisitor extends AbstractRowCollectingVisitor
            implements CsvRelationshipAllColumnsReader.RowVisitor {

        final List<Object> startIds = new ArrayList<>();
        final List<Object> endIds = new ArrayList<>();
        final List<Group> startIdGroups = new ArrayList<>();
        final List<Group> endIdGroups = new ArrayList<>();
        final List<String> types = new ArrayList<>();

        private Object currStartId;
        private Object currEndId;
        private Group currStartIdGroup;
        private Group currEndIdGroup;
        private String currType;

        @Override
        protected void commitRow() {
            startIds.add(currStartId);
            endIds.add(currEndId);
            startIdGroups.add(currStartIdGroup);
            endIdGroups.add(currEndIdGroup);
            if (currType == null) {
                throw new IllegalArgumentException("Type cannot be null");
            }
            types.add(currType);
        }

        @Override
        protected void resetRow() {
            currStartId = null;
            currEndId = null;
            currStartIdGroup = null;
            currEndIdGroup = null;
            resetType();
        }

        private void resetType() {
            currType = null;
        }

        @Override
        public void visitType(String type) {
            if (type == null) {
                throw new IllegalArgumentException("Type cannot be null");
            }
            currType = type;
        }

        @Override
        public boolean hasVisitedTypeDuringCurrentRow() {
            return currType != null;
        }

        @Override
        public void visitStartId(String startId, Group group) {
            visitStart(startId, group);
        }

        @Override
        public void visitStartId(long startId, Group group) {
            visitStart(startId, group);
        }

        @Override
        public void visitEndId(String endId, Group group) {
            visitEnd(endId, group);
        }

        @Override
        public void visitEndId(long endId, Group group) {
            visitEnd(endId, group);
        }

        private void visitStart(Object startId, Group group) {
            if (currStartId != null) {
                throw new IllegalArgumentException("Multiple start ids in one row");
            }
            this.currStartId = startId;
            this.currStartIdGroup = group;
        }

        private void visitEnd(Object endId, Group group) {
            if (currEndId != null) {
                throw new IllegalArgumentException("Multiple end ids in one row");
            }
            this.currEndId = endId;
            this.currEndIdGroup = group;
        }
    }
}
