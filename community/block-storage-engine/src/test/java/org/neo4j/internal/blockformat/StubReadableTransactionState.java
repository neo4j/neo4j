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

import java.util.Iterator;
import java.util.NavigableMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.UnmodifiableMap;
import org.neo4j.collection.diffset.DiffSets;
import org.neo4j.collection.diffset.IntDiffSets;
import org.neo4j.collection.diffset.LongDiffSets;
import org.neo4j.exceptions.KernelException;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexRemovalSnapshot;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.RelationshipVisitor;
import org.neo4j.storageengine.api.txstate.NodeState;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;
import org.neo4j.storageengine.api.txstate.RelationshipState;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.values.storable.ValueTuple;

class StubReadableTransactionState implements ReadableTransactionState {
    private final ThrowingConsumer<TxStateVisitor, Exception> data;
    private final boolean finalChunk;

    StubReadableTransactionState(ThrowingConsumer<TxStateVisitor, Exception> data) {
        this(data, true);
    }

    StubReadableTransactionState(ThrowingConsumer<TxStateVisitor, Exception> data, boolean finalChunk) {
        this.data = data;
        this.finalChunk = finalChunk;
    }

    @Override
    public void accept(TxStateVisitor visitor) throws KernelException {
        if (visitor instanceof LockHelper) {
            // On this level of testing we're skipping the kernel-level locks. So we ignore the commit locks also.
            // Mainly because the data lambda may modify
            // local state (for assertions), so we only want one visitor.
            return;
        }
        try {
            data.accept(visitor);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        visitor.finishVisit();
    }

    @Override
    public void accept(TxStateVisitor visitor, MemoryTracker memoryTracker) throws KernelException {
        accept(visitor);
    }

    @Override
    public boolean hasChanges() {
        return false;
    }

    @Override
    public LongDiffSets nodesWithLabelChanged(int label) {
        return null;
    }

    @Override
    public LongDiffSets addedAndRemovedNodes() {
        return LongDiffSets.EMPTY;
    }

    @Override
    public LongDiffSets relationshipsWithTypeChanged(int type) {
        return null;
    }

    @Override
    public LongDiffSets addedAndRemovedRelationships() {
        return LongDiffSets.EMPTY;
    }

    @Override
    public Iterable<NodeState> modifiedNodes() {
        return null;
    }

    @Override
    public Iterable<NodeState> modifiedNodesWithAnyOfAddedLabels(IntSet relevantLabels) {
        return null;
    }

    @Override
    public Iterable<RelationshipState> modifiedRelationships() {
        return null;
    }

    @Override
    public Iterable<RelationshipState> createdRelationshipsWithAnyOfRelationshipTypes(
            IntSet relevantRelationshipTypes) {
        return null;
    }

    @Override
    public boolean relationshipIsAddedInThisBatch(long relationshipId) {
        return false;
    }

    @Override
    public boolean relationshipIsDeletedInThisBatch(long relationshipId) {
        return false;
    }

    @Override
    public boolean relationshipsIsModifiedInThisBatch(long relationshipId) {
        return false;
    }

    @Override
    public IntDiffSets nodeStateLabelDiffSets(long nodeId) {
        return null;
    }

    @Override
    public boolean nodeIsAddedInThisBatch(long nodeId) {
        return false;
    }

    @Override
    public boolean nodeIsModifiedInThisBatch(long nodeId) {
        return false;
    }

    @Override
    public boolean nodeIsDeletedInThisBatch(long nodeId) {
        return false;
    }

    @Override
    public boolean hasConstraintIndexesCreatedInTx() {
        return false;
    }

    @Override
    public <EX extends Exception> boolean relationshipVisit(long relId, RelationshipVisitor<EX> visitor) {
        return false;
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsByLabel(int labelId) {
        return null;
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsByRelationshipType(int relationshipType) {
        return null;
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsBySchema(SchemaDescriptor schema) {
        return null;
    }

    @Override
    public DiffSets<IndexDescriptor> indexChanges() {
        return null;
    }

    @Override
    public Iterator<IndexDescriptor> constraintIndexesCreatedInTx() {
        return null;
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChanges() {
        return null;
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForLabel(int labelId) {
        return null;
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForSchema(SchemaDescriptor descriptor) {
        return null;
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForRelationshipType(int relTypeId) {
        return null;
    }

    @Override
    public boolean hasIndexUpdates(IndexDescriptor descriptor) {
        return false;
    }

    @Override
    public UnmodifiableMap<ValueTuple, MutableLongSet> getAddedIndexUpdates(IndexDescriptor descriptor) {
        return null;
    }

    @Override
    public NavigableMap<ValueTuple, MutableLongSet> getSortedAddedIndexUpdates(IndexDescriptor descriptor) {
        return null;
    }

    @Override
    public IndexRemovalSnapshot getRemovedFromIndex(IndexDescriptor descriptor) {
        return null;
    }

    @Override
    public NodeState getNodeState(long id) {
        return NodeState.EMPTY;
    }

    @Override
    public RelationshipState getRelationshipState(long id) {
        return null;
    }

    @Override
    public RelationshipState getRelationshipStateEvenDeleted(long id) {
        return null;
    }

    @Override
    public MutableIntSet augmentLabels(MutableIntSet labels, NodeState nodeState) {
        return null;
    }

    @Override
    public long getDataRevision() {
        return 0;
    }

    @Override
    public boolean hasDataChanges() {
        return false;
    }

    @Override
    public boolean isMultiChunk() {
        return false;
    }

    @Override
    public boolean isFinalChunk() {
        return finalChunk;
    }

    @Override
    public long calculateDegreeInTxState(long node, RelationshipSelection selection) {
        return 0;
    }
}
