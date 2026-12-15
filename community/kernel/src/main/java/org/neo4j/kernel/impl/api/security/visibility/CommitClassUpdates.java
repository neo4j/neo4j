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
import org.eclipse.collections.impl.set.mutable.primitive.IntHashSet;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.neo4j.exceptions.KernelException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.NodeState;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * The class changes of one committing transaction.
 *
 * <p>Protocol, which keeps the class store from ever deciding with a class that disagrees with the properties a
 * reader can see:
 * <ol>
 *   <li>{@link #prepare}, before the commit: work out each changed node's new class and set its entry to
 *       {@code UNKNOWN}. Readers that meet {@code UNKNOWN} decide from the properties they read.</li>
 *   <li>The storage engine applies the transaction.</li>
 *   <li>{@link #publish}, after the commit: set the new classes and update the counts. Or {@link #abort} if the
 *       commit failed: restore the old classes.</li>
 * </ol>
 */
public final class CommitClassUpdates {
    private final FilterBinding binding;
    private final Lock commitLock;
    private final long[] nodeIds;
    private final int[] classesBefore;
    private final int[] classesAfter; // UNKNOWN for a deleted node
    private final int[][] labelsBefore; // null for a created node
    private final int[][] labelsAfter; // null for a deleted node

    private CommitClassUpdates(
            FilterBinding binding,
            Lock commitLock,
            long[] nodeIds,
            int[] classesBefore,
            int[] classesAfter,
            int[][] labelsBefore,
            int[][] labelsAfter) {
        this.binding = binding;
        this.commitLock = commitLock;
        this.nodeIds = nodeIds;
        this.classesBefore = classesBefore;
        this.classesAfter = classesAfter;
        this.labelsBefore = labelsBefore;
        this.labelsAfter = labelsAfter;
    }

    static CommitClassUpdates none(Lock commitLock) {
        return new CommitClassUpdates(
                null, commitLock, new long[0], new int[0], new int[0], new int[0][], new int[0][]);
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
        int[] keyIds = binding.nodeKeyIds();
        MutableIntSet declaredKeys = new IntHashSet(keyIds);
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
                for (StorageProperty property : added) {
                    if (declaredKeys.contains(property.propertyKeyId())) {
                        touched.add(id);
                        return;
                    }
                }
                if (removed.anySatisfy(declaredKeys::contains)) {
                    touched.add(id);
                }
            }

            @Override
            public void visitNodeLabelChanges(long id, IntSet added, IntSet removed) {
                touched.add(id); // labels do not change the class, but they move the node between count cells
            }
        });
        if (touched.isEmpty()) {
            return none(commitLock);
        }

        int n = touched.size();
        long[] nodeIds = touched.toSortedArray();
        int[] classesBefore = new int[n];
        int[] classesAfter = new int[n];
        int[][] labelsBefore = new int[n][];
        int[][] labelsAfter = new int[n][];
        PropertySelection selection = FilterBinding.selection(keyIds);
        NodeClassStore store = binding.classStore();
        int kept = 0;
        try (StorageNodeCursor nodeCursor = reader.allocateNodeCursor(cursorContext, storeCursors, memoryTracker);
                StoragePropertyCursor propertyCursor =
                        reader.allocatePropertyCursor(cursorContext, storeCursors, memoryTracker)) {
            for (long nodeId : nodeIds) {
                boolean created = txState.nodeIsAddedInThisBatch(nodeId);
                boolean deleted = txState.nodeIsDeletedInThisBatch(nodeId);
                if (created && deleted) {
                    continue;
                }
                int[] before = null;
                Value[] inputs;
                if (created) {
                    inputs = new Value[keyIds.length];
                    Arrays.fill(inputs, Values.NO_VALUE);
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
                    for (int i = 0; i < keyIds.length; i++) {
                        Value changed = state.propertyValue(keyIds[i]);
                        if (changed != null) {
                            inputs[i] = changed;
                        }
                    }
                    classAfter = binding.nodeClasses().idFor(inputs);
                }
                nodeIds[kept] = nodeId;
                classesBefore[kept] = created ? ClassTable.UNKNOWN : store.get(nodeId);
                classesAfter[kept] = classAfter;
                labelsBefore[kept] = before;
                labelsAfter[kept] = after;
                kept++;
            }
        }
        if (kept == 0) {
            return none(commitLock);
        }
        for (int i = 0; i < kept; i++) {
            store.set(nodeIds[i], ClassTable.UNKNOWN);
        }
        return new CommitClassUpdates(
                binding,
                commitLock,
                Arrays.copyOf(nodeIds, kept),
                Arrays.copyOf(classesBefore, kept),
                Arrays.copyOf(classesAfter, kept),
                Arrays.copyOf(labelsBefore, kept),
                Arrays.copyOf(labelsAfter, kept));
    }

    /** After a successful commit: the new classes become visible to readers, and the counts move. */
    public void publish() {
        try {
            NodeClassStore store = binding == null ? null : binding.classStore();
            ClassCounts counts = binding == null ? null : binding.counts();
            for (int i = 0; i < nodeIds.length; i++) {
                store.set(nodeIds[i], classesAfter[i]);
                if (labelsBefore[i] != null) {
                    counts.add(labelsBefore[i], classesBefore[i], -1);
                }
                if (labelsAfter[i] != null) {
                    counts.add(labelsAfter[i], classesAfter[i], 1);
                }
            }
        } finally {
            commitLock.unlock();
        }
    }

    /** After a failed commit: the old classes come back. */
    public void abort() {
        try {
            NodeClassStore store = binding == null ? null : binding.classStore();
            for (int i = 0; i < nodeIds.length; i++) {
                store.set(nodeIds[i], classesBefore[i]);
            }
        } finally {
            commitLock.unlock();
        }
    }
}
