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

import static java.lang.String.format;
import static java.util.Arrays.stream;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.HUGE;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.X1;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.neo4j.common.EntityType;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.api.NamedToken;

public class BlockAnalysis implements AutoCloseable {
    private final Stores stores;
    private final PrintStream out;
    private final BlockCursorFactory cursorFactory;
    private final StoreCursors storeCursors;
    private final MemoryTracker memoryTracker;

    public BlockAnalysis(Stores stores) {
        this(stores, EmptyMemoryTracker.INSTANCE, new PrintStream(OutputStream.nullOutputStream()));
    }

    public BlockAnalysis(Stores stores, MemoryTracker memoryTracker, PrintStream out) {
        this.stores = stores;
        this.storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        this.memoryTracker = memoryTracker;
        this.out = out;
        this.cursorFactory = new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, NO_TRACING);
    }

    @SuppressWarnings("unused")
    public void dumpRelationship(long relId) {
        try (var cursor = allocateRelationshipScanCursor();
                var propertyCursor = allocatePropertyCursor()) {
            cursor.single(relId);
            if (cursor.next()) {
                out.printf(
                        "%d -[%d]-> %d %n", cursor.sourceNodeReference(), cursor.type(), cursor.targetNodeReference());
                cursor.properties(propertyCursor, ALL_PROPERTIES);
                dumpProperties(propertyCursor, 1);
            } else {
                out.println("Not found");
            }
        }
    }

    public void dumpNodes(String nodeIdSpec) {
        if (nodeIdSpec.equals("*")) {
            dumpAllNodes();
        } else if (nodeIdSpec.contains("-")) {
            var separatorIndex = nodeIdSpec.indexOf('-');
            var fromId = Long.parseLong(nodeIdSpec.substring(0, separatorIndex));
            var toId = Long.parseLong(nodeIdSpec.substring(separatorIndex + 1));
            dumpNodeRange(fromId, toId);
        } else if (nodeIdSpec.contains(",")) {
            dumpNodes(stream(nodeIdSpec.split(",")).mapToLong(Long::parseLong).toArray());
        } else {
            dumpNode(Long.parseLong(nodeIdSpec));
        }
    }

    void dumpAllNodes() {
        try (var nodeCursor = allocateNodeCursor();
                var propertyCursor = allocatePropertyCursor();
                var relationshipCursor = allocateRelationshipTraversalCursor()) {
            nodeCursor.scan();
            while (nodeCursor.next()) {
                dumpNode(nodeCursor, propertyCursor, relationshipCursor);
            }
        }
    }

    void dumpNode(long nodeId) {
        dumpNodes(nodeId);
    }

    void dumpNodes(long... nodeIds) {
        try (var nodeCursor = allocateNodeCursor();
                var propertyCursor = allocatePropertyCursor();
                var relationshipCursor = allocateRelationshipTraversalCursor()) {
            for (long nodeId : nodeIds) {
                dumpNode(nodeId, nodeCursor, propertyCursor, relationshipCursor);
            }
        }
    }

    void dumpNodeRange(long fromNodeId, long toNodeId) {
        try (var nodeCursor = allocateNodeCursor();
                var propertyCursor = allocatePropertyCursor();
                var relationshipCursor = allocateRelationshipTraversalCursor()) {
            for (long nodeId = fromNodeId; nodeId < toNodeId; nodeId++) {
                dumpNode(nodeId, nodeCursor, propertyCursor, relationshipCursor);
            }
        }
    }

    void dumpNode(
            long nodeId,
            BlockNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            BlockRelationshipTraversalCursor relationshipCursor) {
        nodeCursor.single(nodeId);
        if (!nodeCursor.next()) {
            out.println("Node " + nodeId + " not in use");
            return;
        }
        dumpNode(nodeCursor, propertyCursor, relationshipCursor);
    }

    void dumpNode(
            BlockNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            BlockRelationshipTraversalCursor relationshipCursor) {
        dumpLogicalRepresentation(nodeCursor, propertyCursor, relationshipCursor);
        dumpPhysicalRecordLayout(nodeCursor.entityReference());
    }

    public void dumpPhysicalRecordLayout(long nodeId) {
        visitPhysicalPartsLayout(nodeId, new PhysicalPartsLayoutPrinter(out));
    }

    private void visitPhysicalPartsLayout(long nodeId, PhysicalPartsLayoutVisitor visitor) {
        visitPhysicalNodePartsLayout(nodeId, visitor);
        visitPhysicalRelationshipPartsLayout(nodeId, visitor);
        visitor.done();
    }

    private static X1Record readRecord(long nodeId, SharedStore.Accessor x1Accessor, StoreCursors cursors) {
        var x1Record = x1Accessor.newRecord();
        if (!x1Accessor.read(cursors, x1Record, nodeId) || !x1Record.inUse()) {
            return null;
        }
        return x1Record;
    }

    private void visitPhysicalNodePartsLayout(long nodeId, PhysicalPartsLayoutVisitor visitor) {
        var x1 = readRecord(nodeId, stores.x1Store.node, storeCursors);
        if (x1 == null) {
            return;
        }
        var reader = new NodeFormat.Reader(x1);
        var labelsBuffer = reader.labelsBuffer();
        var propsBuffer = reader.propertiesBuffer();
        if (labelsBuffer != null) {
            visitor.part(X1, nodeId, PartType.LABELS, labelsBuffer.limit());
        }
        if (propsBuffer != null) {
            visitor.part(X1, nodeId, PartType.PROPERTIES, propsBuffer.limit());
        }
        if (reader.hasHugeLabels) {
            visitor.part(HUGE, nodeId, PartType.LABELS, -1);
        }
        if (reader.hasHugeProperties) {
            visitor.part(HUGE, nodeId, PartType.PROPERTIES, -1);
        }
        if (reader.xdId() == NULL) {
            return;
        }
        // Check xd record
        reader.ensureXdLoaded(stores.dynamicNodeStore, storeCursors, memoryTracker);
        labelsBuffer = labelsBuffer != null ? null : reader.labelsBuffer();
        if (labelsBuffer != null) {
            visitor.part(RecordType.XD, reader.xdId(), PartType.LABELS, labelsBuffer.limit());
        }
        propsBuffer = propsBuffer != null ? null : reader.propertiesBuffer();
        if (propsBuffer != null) {
            visitor.part(RecordType.XD, reader.xdId(), PartType.PROPERTIES, propsBuffer.limit());
        }
    }

    private void visitPhysicalRelationshipPartsLayout(long nodeId, PhysicalPartsLayoutVisitor visitor) {
        var x1 = readRecord(nodeId, stores.x1Store.relationships, storeCursors);
        if (x1 == null) {
            return;
        }
        var reader = NodeRelsFormat.reader(stores.recordSizes);
        reader.initialize(x1);
        if (reader.getDenseTypesFilter() != null) {
            visitor.part(RecordType.DENSE, NULL, PartType.RELATIONSHIPS, -1);
        }
        var sparseBuffer = reader.getSparseTypesBufferFromLoaded();
        if (sparseBuffer != null) {
            visitor.part(X1, nodeId, PartType.RELATIONSHIPS, sparseBuffer.limit());
            return;
        }
        if (reader.xdId() == NULL) {
            return;
        }
        // Check xd record
        reader.ensureXdLoaded(stores.dynamicRelationshipStore, storeCursors, memoryTracker);
        sparseBuffer = reader.getSparseTypesBufferFromLoaded();
        if (sparseBuffer != null) {
            visitor.part(RecordType.XD, reader.xdId(), PartType.RELATIONSHIPS, sparseBuffer.limit());
        }
    }

    void dumpLogicalRepresentation(
            BlockNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            BlockRelationshipTraversalCursor relationshipCursor) {
        var nodeId = nodeCursor.entityReference();
        out.printf("Node[%d]%n", nodeId);
        var labels = nodeCursor.labels();
        var singleIndent = indentation(1);
        var doubleIndent = indentation(2);
        if (labels.length > 0) {
            out.printf("%slabels:%s%n", singleIndent, Arrays.toString(labels));
        }

        nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
        dumpProperties(propertyCursor, 1);

        out.printf("%srelationship types:%s%n", singleIndent, Arrays.toString(nodeCursor.relationshipTypes()));
        nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);
        boolean first = true;
        while (relationshipCursor.next()) {
            if (first) {
                out.printf("%srelationships:%n", singleIndent);
                first = false;
            }

            var direction = relationshipCursor.sourceNodeReference() == relationshipCursor.targetNodeReference()
                    ? LOOP
                    : relationshipCursor.sourceNodeReference() == nodeId ? OUTGOING : INCOMING;
            out.printf(
                    "%s(%d)%s[:%d,%d]%s(%d) %s%n",
                    doubleIndent,
                    relationshipCursor.originNodeReference(),
                    direction == LOOP ? "--" : direction == OUTGOING ? "--" : "<-",
                    relationshipCursor.type(),
                    relationshipCursor.entityReference(),
                    direction == LOOP ? "--" : direction == OUTGOING ? "->" : "--",
                    relationshipCursor.neighbourNodeReference(),
                    RelationshipId.toString(relationshipCursor.entityReference()));

            relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
            dumpProperties(propertyCursor, 3);
        }
    }

    private void dumpProperties(StoragePropertyCursor propertyCursor, int indentation) {
        var indent = indentation(indentation);
        var indentPlusOne = indentation(indentation + 1);
        boolean first = true;
        while (propertyCursor.next()) {
            if (first) {
                out.println(indent + "properties:");
                first = false;
            }
            out.printf(indentPlusOne + "%d=%s%n", propertyCursor.propertyKey(), propertyCursor.propertyValue());
        }
    }

    private static String indentation(int indentation) {
        return "  ".repeat(indentation);
    }

    /**
     * E.g.
     *   - N123x1
     *   - R123x1
     *   - N456xd
     *   - R12xd
     */
    public void dumpRecord(String record) {
        String entityType = record.substring(0, 1);
        DynamicStore dynamicStore = null;
        SharedStore.Accessor accessor = null;
        if (entityType.equalsIgnoreCase("N")) {
            dynamicStore = stores.dynamicNodeStore;
            accessor = stores.x1Store.node;
        } else if (entityType.equalsIgnoreCase("R")) {
            dynamicStore = stores.dynamicRelationshipStore;
            accessor = stores.x1Store.relationships;
        } else {
            throw new IllegalArgumentException(
                    "Supply format <entityType><id>x<xType>, e.g. N123x1, R123x1, N456xd, R12xd");
        }

        Long id = null;
        if (record.contains("x")) {
            record = record.substring(1);
            id = Long.parseLong(record.substring(0, record.indexOf('x')));
        }

        if (id != null) {
            if (record.endsWith("x1")) {
                out.println(loadX1Record(id, stores.x1Store, accessor));
            } else if (record.endsWith("xd")) {
                out.println(loadXDRecord(id, dynamicStore));
            }
        }
    }

    private DynamicRecord loadXDRecord(long id, DynamicStore store) {
        var record = store.newRecord();
        store.read(storeCursors, record, id);
        return record;
    }

    private X1Record loadX1Record(long id, SharedStore store, SharedStore.Accessor accessor) {
        var record = accessor.newRecord();
        accessor.read(storeCursors, record, id);
        return record;
    }

    public void dumpStoreStats() {
        new BlockStatistics(stores, memoryTracker).print(out);
    }

    public void dumpTokens() {
        dumpTokens(stores.propertyKeyTokenStore, "Property key tokens");
        dumpTokens(stores.labelTokenStore, "Label tokens");
        dumpTokens(stores.relationshipTypeTokenStore, "Relationship type tokens");
    }

    void dumpTokens(GBPTreeTokenStore tokenStore, String name) {
        out.println(name);
        for (NamedToken token : tokenStore.loadTokens(NULL_CONTEXT)) {
            out.println("  " + token.id() + ": " + token.name());
        }
    }

    public void dumpSchema() {
        try {
            for (var rule : stores.schemaStore.loadRules(false, NULL_CONTEXT)) {
                out.println(rule);
            }
        } catch (MalformedSchemaRuleException e) {
            throw new RuntimeException(e);
        }
    }

    public void dumpVectorStoresStore() {
        for (var path : stores.vectorStores.listFiles(new StorageFileSelection(true, true, false))) {
            out.println(path);
        }
    }

    public void dumpCounts() {
        stores.countsStore.accept(
                new CountsVisitor() {
                    @Override
                    public void visitNodeCount(int labelId, long count) {
                        out.printf("(%d): %d%n", labelId, count);
                    }

                    @Override
                    public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                        out.printf("(%d)-[%d]-(%d): %d%n", startLabelId, typeId, endLabelId, count);
                    }
                },
                NULL_CONTEXT);
    }

    @Override
    public void close() {
        storeCursors.close();
    }

    public interface PhysicalPartsLayoutVisitor {
        default void part(RecordType recordType, long id, PartType partType, int partSize) {}

        default void done() {}
    }

    public static PhysicalLayout layout() {
        return new PhysicalLayout();
    }

    public boolean matchesPhysicalLayout(long nodeId, PhysicalLayout expectedLayout) {
        var actualLayout = capturePhysicalLayout(nodeId);
        for (var entry : expectedLayout.layout.entrySet()) {
            var actualRecords = actualLayout.layout.get(entry.getKey());
            if (actualRecords == null || !actualRecords.containsAll(entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private BlockNodeCursor allocateNodeCursor() {
        return cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, memoryTracker);
    }

    private BlockPropertyCursor allocatePropertyCursor() {
        return cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, memoryTracker);
    }

    private BlockRelationshipTraversalCursor allocateRelationshipTraversalCursor() {
        return cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, memoryTracker);
    }

    private BlockRelationshipScanCursor allocateRelationshipScanCursor() {
        return cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, memoryTracker);
    }

    public PhysicalLayout capturePhysicalLayout(long nodeId) {
        PhysicalLayout actualLayout = new PhysicalLayout();
        visitPhysicalPartsLayout(nodeId, new BlockAnalysis.PhysicalPartsLayoutVisitor() {
            @Override
            public void part(
                    BlockAnalysis.RecordType recordType, long id, BlockAnalysis.PartType partType, int partSize) {
                actualLayout.add(partType, recordType);
            }
        });
        return actualLayout;
    }

    public boolean relationshipHasPropertiesInHugeEntityStore(long relationshipId) {
        try (var cursor = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, memoryTracker)) {
            cursor.single(relationshipId);
            return cursor.next() && cursor.currentPropertiesOffloaded();
        }
    }

    public static class PhysicalLayout {
        private final Map<BlockAnalysis.PartType, Set<RecordType>> layout = new HashMap<>();
        private final Set<BlockAnalysis.PartType> ignoring = new HashSet<>();

        public PhysicalLayout add(BlockAnalysis.PartType partType, BlockAnalysis.RecordType... recordTypes) {
            MutableList<RecordType> types = Lists.mutable.of(recordTypes).without(RecordType.NONE);
            if (types.notEmpty()) {
                layout.computeIfAbsent(partType, t -> new HashSet<>()).addAll(types);
            }
            return this;
        }

        PhysicalLayout ignore(BlockAnalysis.PartType partType) {
            ignoring.add(partType);
            return this;
        }

        public boolean partHasRecordType(PartType partType, RecordType recordType) {
            Set<RecordType> recordTypes = layout.get(partType);
            return recordTypes != null && recordTypes.contains(recordType);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PhysicalLayout that = (PhysicalLayout) o;
            var totalIgnore = new HashSet<>(ignoring);
            totalIgnore.addAll(that.ignoring);
            return Objects.equals(filteredLayout(totalIgnore), that.filteredLayout(totalIgnore));
        }

        private Map<BlockAnalysis.PartType, Set<RecordType>> filteredLayout(Set<BlockAnalysis.PartType> filter) {
            var cpy = new HashMap<>(layout);
            filter.forEach(cpy::remove);
            return cpy;
        }

        @Override
        public int hashCode() {
            return Objects.hash(layout);
        }

        @Override
        public String toString() {
            return "PhysicalLayout{" + "layout=" + layout + ", ignoring=" + ignoring + '}';
        }
    }

    // e.g. X1(12):L<12>
    //         -[:RELATIONSHIP]-> XD(19):R
    //         -[:RELATIONSHIP]-> DENSE
    //         -[:NODE]-> XD(21):P<26>
    static class PhysicalPartsLayoutPrinter implements PhysicalPartsLayoutVisitor {
        private final PrintStream out;
        private final List<Pair<PartType, Integer>> x1Parts = new ArrayList<>();
        private final Map<EntityType, Map<Pair<RecordType, Long>, List<Pair<PartType, Integer>>>> otherParts =
                new HashMap<>();
        private long x1Id;

        PhysicalPartsLayoutPrinter(PrintStream out) {
            this.out = out;
        }

        @Override
        public void part(RecordType recordType, long id, PartType partType, int partSize) {
            if (recordType == X1) {
                x1Id = id;
                x1Parts.add(Pair.of(partType, partSize));
            } else {
                otherParts
                        .computeIfAbsent(partType.section, s -> new HashMap<>())
                        .computeIfAbsent(Pair.of(recordType, id), r -> new ArrayList<>())
                        .add(Pair.of(partType, partSize));
            }
        }

        @Override
        public void done() {
            var builder = new StringBuilder(recordToString(RecordType.X1, x1Id, x1Parts));
            otherParts.forEach((section, records) -> records.forEach((record, parts) -> builder.append(
                    format("%n  -[:%s]-> %s", section, recordToString(record.getKey(), record.getRight(), parts)))));
            out.println(builder);
        }

        private String recordToString(RecordType recordType, long id, List<Pair<PartType, Integer>> parts) {
            return format("%s(%d):%s", recordType, id, partsWithSizes(parts));
        }

        private String partsWithSizes(List<Pair<PartType, Integer>> parts) {
            return StringUtils.join(
                    parts.stream()
                            .map(p -> String.format("%s<%d>", p.getKey().name().substring(0, 1), p.getValue()))
                            .toList(),
                    ", ");
        }
    }

    public enum RecordType {
        NONE,
        X1,
        XD,
        DENSE,
        HUGE
    }

    public enum PartType {
        LABELS(EntityType.NODE),
        PROPERTIES(EntityType.NODE),
        RELATIONSHIPS(EntityType.RELATIONSHIP);

        final EntityType section;

        PartType(EntityType section) {
            this.section = section;
        }
    }
}
