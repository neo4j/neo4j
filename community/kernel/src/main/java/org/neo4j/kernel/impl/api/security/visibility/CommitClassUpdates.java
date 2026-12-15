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
package org.neo4j.kernel.impl.api.security.visibility;

import java.util.Arrays;
import java.util.concurrent.locks.Lock;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;
import org.eclipse.collections.impl.set.mutable.primitive.IntHashSet;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.neo4j.exceptions.KernelException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.NodeState;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;
import org.neo4j.storageengine.api.txstate.RelationshipState;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * The class changes of one committing transaction.
 *
 * <p>Protocol, which keeps the class stores from ever deciding with a class that disagrees with the properties a
 * reader can see:
 * <ol>
 *   <li>{@link #prepare}, before the commit: work out each changed node's and relationship's new class and set its
 *       entry to {@code UNKNOWN}. Readers that meet {@code UNKNOWN} decide from the properties they read.</li>
 *   <li>The storage engine applies the transaction.</li>
 *   <li>{@link #publish}, after the commit: set the new classes and update the counts. Or {@link #abort} if the
 *       commit failed: restore the old classes.</li>
 * </ol>
 *
 * <p>Relationship counts are kept per class of the relationship and of its two end nodes. A node whose class
 * changes therefore moves the count cells of its committed relationships, which costs a walk over them. The
 * relationships' own classes do not change, so their entries stay readable.
 */
public final class CommitClassUpdates {
    private final FilterBinding binding;
    private final Lock commitLock;
    private final NodeUpdates nodes;
    private final RelationshipUpdates relationships;

    /** Per changed node: old and new class, old and new labels. */
    private record NodeUpdates(
            long[] ids,
            int[] classesBefore,
            int[] classesAfter, // UNKNOWN for a deleted node
            int[][] labelsBefore, // null for a created node
            int[][] labelsAfter) { // null for a deleted node
        static final NodeUpdates NONE =
                new NodeUpdates(new long[0], new int[0], new int[0], new int[0][], new int[0][]);
    }

    /** Per affected relationship: old and new class, and the count cell it leaves and joins. */
    private record RelationshipUpdates(
            long[] ids,
            boolean[] classChanges, // false where only an end node's class changed
            int[] classesBefore,
            int[] classesAfter, // UNKNOWN for a deleted relationship
            int[][] cellsBefore, // {type, class, start class, end class}; null for a created relationship
            int[][] cellsAfter) { // null for a deleted relationship
        static final RelationshipUpdates NONE = new RelationshipUpdates(
                new long[0], new boolean[0], new int[0], new int[0], new int[0][], new int[0][]);
    }

    private CommitClassUpdates(
            FilterBinding binding, Lock commitLock, NodeUpdates nodes, RelationshipUpdates relationships) {
        this.binding = binding;
        this.commitLock = commitLock;
        this.nodes = nodes;
        this.relationships = relationships;
    }

    static CommitClassUpdates none(Lock commitLock) {
        return new CommitClassUpdates(null, commitLock, NodeUpdates.NONE, RelationshipUpdates.NONE);
    }

    static CommitClassUpdates prepare(
            FilterBinding binding,
            Lock commitLock,
            ReadableTransactionState txState,
            StorageReader reader,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker)
            throws KernelException {
        int[] nodeKeyIds = binding.nodeKeyIds();
        MutableLongSet touchedNodes = touchedNodes(txState, new IntHashSet(nodeKeyIds));
        MutableLongSet touchedRelationships =
                touchedRelationships(txState, new IntHashSet(binding.relationshipKeyIds()));
        if (touchedNodes.isEmpty() && touchedRelationships.isEmpty()) {
            return none(commitLock);
        }
        NodeUpdates nodes;
        RelationshipUpdates relationships;
        try (StorageNodeCursor nodeCursor = reader.allocateNodeCursor(cursorContext, storeCursors, memoryTracker);
                StorageRelationshipScanCursor relationshipCursor =
                        reader.allocateRelationshipScanCursor(cursorContext, storeCursors, memoryTracker);
                StorageRelationshipTraversalCursor traversalCursor =
                        reader.allocateRelationshipTraversalCursor(cursorContext, storeCursors, memoryTracker);
                StoragePropertyCursor propertyCursor =
                        reader.allocatePropertyCursor(cursorContext, storeCursors, memoryTracker)) {
            nodes = nodeUpdates(binding, txState, touchedNodes, nodeKeyIds, nodeCursor, propertyCursor);
            relationships = relationshipUpdates(
                    binding,
                    txState,
                    touchedRelationships,
                    nodes,
                    nodeCursor,
                    relationshipCursor,
                    traversalCursor,
                    propertyCursor);
        }
        if (nodes.ids().length == 0 && relationships.ids().length == 0) {
            return none(commitLock);
        }
        // Only now, with every old class read, hide the entries that are about to change
        NodeClassStore nodeStore = binding.classStore();
        for (long nodeId : nodes.ids()) {
            nodeStore.set(nodeId, ClassTable.UNKNOWN);
        }
        RelationshipClassStore relationshipStore = binding.relationshipClassStore();
        for (int i = 0; i < relationships.ids().length; i++) {
            if (relationships.classChanges()[i]) {
                relationshipStore.set(relationships.ids()[i], ClassTable.UNKNOWN);
            }
        }
        return new CommitClassUpdates(binding, commitLock, nodes, relationships);
    }

    private static MutableLongSet touchedNodes(ReadableTransactionState txState, MutableIntSet declaredKeys)
            throws KernelException {
        MutableLongSet touched = new LongHashSet();
        txState.accept(new TxStateVisitor.Adapter() {
            @Override
            public void visitCreatedNode(long id) {
                touched.add(id);
            }

            @Override
            public void visitDeletedNode(long id) {
                touched.add(id);
            }

            @Override
            public void visitNodePropertyChanges(long id, Iterable<StorageProperty> added, IntIterable removed) {
                if (changesDeclared(added, removed, declaredKeys)) {
                    touched.add(id);
                }
            }

            @Override
            public void visitNodeLabelChanges(long id, IntSet added, IntSet removed) {
                touched.add(id); // labels do not change the class, but they move the node between count cells
            }
        });
        return touched;
    }

    private static MutableLongSet touchedRelationships(ReadableTransactionState txState, MutableIntSet declaredKeys) {
        MutableLongSet touched = new LongHashSet();
        touched.addAll(txState.addedAndRemovedRelationships().getAdded());
        touched.addAll(txState.addedAndRemovedRelationships().getRemoved());
        for (RelationshipState state : txState.modifiedRelationships()) {
            if (changesDeclared(state.addedProperties(), state.removedProperties(), declaredKeys)) {
                touched.add(state.getId());
            }
        }
        return touched;
    }

    private static boolean changesDeclared(
            Iterable<StorageProperty> added, IntIterable removed, MutableIntSet declaredKeys) {
        for (StorageProperty property : added) {
            if (declaredKeys.contains(property.propertyKeyId())) {
                return true;
            }
        }
        return removed.anySatisfy(declaredKeys::contains);
    }

    private static NodeUpdates nodeUpdates(
            FilterBinding binding,
            ReadableTransactionState txState,
            MutableLongSet touched,
            int[] keyIds,
            StorageNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor) {
        int n = touched.size();
        long[] ids = touched.toSortedArray();
        int[] classesBefore = new int[n];
        int[] classesAfter = new int[n];
        int[][] labelsBefore = new int[n][];
        int[][] labelsAfter = new int[n][];
        PropertySelection selection = FilterBinding.selection(keyIds);
        NodeClassStore store = binding.classStore();
        int kept = 0;
        for (long nodeId : ids) {
            boolean created = txState.nodeIsAddedInThisBatch(nodeId);
            boolean deleted = txState.nodeIsDeletedInThisBatch(nodeId);
            if (created && deleted) {
                continue;
            }
            int[] before = null;
            Value[] inputs;
            if (created) {
                inputs = noValues(keyIds.length);
            } else {
                nodeCursor.single(nodeId);
                if (!nodeCursor.next()) {
                    continue; // not in the store: nothing to keep in step
                }
                before = nodeCursor.labels();
                inputs = FilterBinding.read(nodeCursor, propertyCursor, keyIds, selection);
            }
            int[] after = null;
            int classAfter = ClassTable.UNKNOWN;
            if (!deleted) {
                NodeState state = txState.getNodeState(nodeId);
                MutableIntSet labels = new IntHashSet(before == null ? new int[0] : before);
                labels.removeAll(state.labelDiffSets().getRemoved());
                labels.addAll(state.labelDiffSets().getAdded());
                after = labels.toSortedArray();
                applyChanges(inputs, keyIds, state::propertyValue);
                classAfter = binding.nodeClasses().idFor(inputs);
            }
            ids[kept] = nodeId;
            classesBefore[kept] = created ? ClassTable.UNKNOWN : store.get(nodeId);
            classesAfter[kept] = classAfter;
            labelsBefore[kept] = before;
            labelsAfter[kept] = after;
            kept++;
        }
        return new NodeUpdates(
                Arrays.copyOf(ids, kept),
                Arrays.copyOf(classesBefore, kept),
                Arrays.copyOf(classesAfter, kept),
                Arrays.copyOf(labelsBefore, kept),
                Arrays.copyOf(labelsAfter, kept));
    }

    private static RelationshipUpdates relationshipUpdates(
            FilterBinding binding,
            ReadableTransactionState txState,
            MutableLongSet touched,
            NodeUpdates nodes,
            StorageNodeCursor nodeCursor,
            StorageRelationshipScanCursor relationshipCursor,
            StorageRelationshipTraversalCursor traversalCursor,
            StoragePropertyCursor propertyCursor) {
        NodeClassStore nodeStore = binding.classStore();
        LongIntHashMap nodeClassAfter = new LongIntHashMap();
        MutableLongSet moved = new LongHashSet();
        for (int i = 0; i < nodes.ids().length; i++) {
            long nodeId = nodes.ids()[i];
            nodeClassAfter.put(nodeId, nodes.classesAfter()[i]);
            boolean existsBeforeAndAfter = nodes.labelsBefore()[i] != null && nodes.labelsAfter()[i] != null;
            if (existsBeforeAndAfter
                    && nodes.classesBefore()[i] != nodes.classesAfter()[i]
                    && binding.relationshipCounts().isReliable()) {
                // The node's committed relationships change count cells
                nodeCursor.single(nodeId);
                if (nodeCursor.next()) {
                    nodeCursor.relationships(traversalCursor, RelationshipSelection.ALL_RELATIONSHIPS);
                    while (traversalCursor.next()) {
                        long relationshipId = traversalCursor.entityReference();
                        if (!touched.contains(relationshipId)) {
                            moved.add(relationshipId);
                        }
                    }
                }
            }
        }

        int[] keyIds = binding.relationshipKeyIds();
        PropertySelection selection = FilterBinding.selection(keyIds);
        RelationshipClassStore store = binding.relationshipClassStore();
        int n = touched.size() + moved.size();
        long[] ids = new long[n];
        boolean[] classChanges = new boolean[n];
        int[] classesBefore = new int[n];
        int[] classesAfter = new int[n];
        int[][] cellsBefore = new int[n][];
        int[][] cellsAfter = new int[n][];
        int kept = 0;
        long[] all = new long[n];
        System.arraycopy(touched.toSortedArray(), 0, all, 0, touched.size());
        System.arraycopy(moved.toSortedArray(), 0, all, touched.size(), moved.size());
        long[] endpoints = new long[2];
        int[] type = new int[1];
        for (int index = 0; index < n; index++) {
            long relationshipId = all[index];
            boolean classChange = index < touched.size();
            boolean created = txState.relationshipIsAddedInThisBatch(relationshipId);
            boolean deleted = txState.relationshipIsDeletedInThisBatch(relationshipId);
            if (created && deleted) {
                continue;
            }
            Value[] inputs;
            if (created) {
                txState.relationshipVisit(relationshipId, (id, typeId, source, target) -> {
                    type[0] = typeId;
                    endpoints[0] = source;
                    endpoints[1] = target;
                });
                inputs = noValues(keyIds.length);
            } else {
                relationshipCursor.single(relationshipId);
                if (!relationshipCursor.next()) {
                    continue; // not in the store: nothing to keep in step
                }
                type[0] = relationshipCursor.type();
                endpoints[0] = relationshipCursor.sourceNodeReference();
                endpoints[1] = relationshipCursor.targetNodeReference();
                inputs = classChange ? FilterBinding.read(relationshipCursor, propertyCursor, keyIds, selection) : null;
            }
            int classBefore = created ? ClassTable.UNKNOWN : store.get(relationshipId);
            int classAfter = classBefore;
            if (deleted) {
                classAfter = ClassTable.UNKNOWN;
            } else if (classChange) {
                applyChanges(inputs, keyIds, txState.getRelationshipState(relationshipId)::propertyValue);
                classAfter = binding.relationshipClasses().idFor(inputs);
            }
            ids[kept] = relationshipId;
            classChanges[kept] = classChange;
            classesBefore[kept] = classBefore;
            classesAfter[kept] = classAfter;
            cellsBefore[kept] = created
                    ? null
                    : new int[] {type[0], classBefore, nodeStore.get(endpoints[0]), nodeStore.get(endpoints[1])};
            cellsAfter[kept] = deleted
                    ? null
                    : new int[] {
                        type[0],
                        classAfter,
                        nodeClassAfter.getIfAbsent(endpoints[0], nodeStore.get(endpoints[0])),
                        nodeClassAfter.getIfAbsent(endpoints[1], nodeStore.get(endpoints[1]))
                    };
            kept++;
        }
        return new RelationshipUpdates(
                Arrays.copyOf(ids, kept),
                Arrays.copyOf(classChanges, kept),
                Arrays.copyOf(classesBefore, kept),
                Arrays.copyOf(classesAfter, kept),
                Arrays.copyOf(cellsBefore, kept),
                Arrays.copyOf(cellsAfter, kept));
    }

    private interface ChangedValues {
        Value propertyValue(int propertyKey);
    }

    private static void applyChanges(Value[] inputs, int[] keyIds, ChangedValues changes) {
        for (int i = 0; i < keyIds.length; i++) {
            Value changed = changes.propertyValue(keyIds[i]);
            if (changed != null) {
                inputs[i] = changed;
            }
        }
    }

    private static Value[] noValues(int length) {
        Value[] values = new Value[length];
        Arrays.fill(values, Values.NO_VALUE);
        return values;
    }

    /** After a successful commit: the new classes become visible to readers, and the counts move. */
    public void publish() {
        try {
            if (binding == null) {
                return;
            }
            NodeClassStore nodeStore = binding.classStore();
            ClassCounts counts = binding.counts();
            for (int i = 0; i < nodes.ids().length; i++) {
                nodeStore.set(nodes.ids()[i], nodes.classesAfter()[i]);
                if (nodes.labelsBefore()[i] != null) {
                    counts.add(nodes.labelsBefore()[i], nodes.classesBefore()[i], -1);
                }
                if (nodes.labelsAfter()[i] != null) {
                    counts.add(nodes.labelsAfter()[i], nodes.classesAfter()[i], 1);
                }
            }
            RelationshipClassStore relationshipStore = binding.relationshipClassStore();
            RelationshipClassCounts relationshipCounts = binding.relationshipCounts();
            for (int i = 0; i < relationships.ids().length; i++) {
                if (relationships.classChanges()[i]) {
                    relationshipStore.set(relationships.ids()[i], relationships.classesAfter()[i]);
                }
                int[] before = relationships.cellsBefore()[i];
                if (before != null) {
                    relationshipCounts.add(before[0], before[1], before[2], before[3], -1);
                }
                int[] after = relationships.cellsAfter()[i];
                if (after != null) {
                    relationshipCounts.add(after[0], after[1], after[2], after[3], 1);
                }
            }
        } finally {
            commitLock.unlock();
        }
    }

    /** After a failed commit: the old classes come back. */
    public void abort() {
        try {
            if (binding == null) {
                return;
            }
            NodeClassStore nodeStore = binding.classStore();
            for (int i = 0; i < nodes.ids().length; i++) {
                nodeStore.set(nodes.ids()[i], nodes.classesBefore()[i]);
            }
            RelationshipClassStore relationshipStore = binding.relationshipClassStore();
            for (int i = 0; i < relationships.ids().length; i++) {
                if (relationships.classChanges()[i]) {
                    relationshipStore.set(relationships.ids()[i], relationships.classesBefore()[i]);
                }
            }
        } finally {
            commitLock.unlock();
        }
    }
}
