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
package org.neo4j.kernel.impl.api.state;

import static org.neo4j.collection.diffset.TrackableDiffSets.newChangeCountingDiffSets;
import static org.neo4j.collection.diffset.TrackableDiffSets.newMutableDiffSets;
import static org.neo4j.collection.diffset.TrackableDiffSets.newMutableLongDiffSets;
import static org.neo4j.collection.diffset.TrackableDiffSets.newRemovalsCountingDiffSets;
import static org.neo4j.collection.trackable.HeapTrackingCollections.newIntObjectHashMap;
import static org.neo4j.collection.trackable.HeapTrackingCollections.newLongObjectMap;
import static org.neo4j.collection.trackable.HeapTrackingCollections.newMap;
import static org.neo4j.kernel.impl.api.state.StateNodeRelationshipIds.createStateNodeRelationshipIds;
import static org.neo4j.kernel.impl.api.state.TokenState.createTokenState;
import static org.neo4j.storageengine.api.txstate.EntityChange.ADDED;
import static org.neo4j.storageengine.api.txstate.EntityChange.REMOVED;
import static org.neo4j.storageengine.api.txstate.RelationshipModifications.IdDataDecorator.EMPTY_ID_DATA_DECORATOR;
import static org.neo4j.storageengine.api.txstate.RelationshipModifications.idsAsBatch;

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.function.IntPredicate;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.iterator.IntIterator;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.api.map.MutableMap;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.UnmodifiableMap;
import org.neo4j.collection.diffset.ChangeCountingDiffSet;
import org.neo4j.collection.diffset.DiffSets;
import org.neo4j.collection.diffset.IntDiffSets;
import org.neo4j.collection.diffset.LongDiffSets;
import org.neo4j.collection.diffset.MutableDiffSets;
import org.neo4j.collection.diffset.MutableIntDiffSets;
import org.neo4j.collection.diffset.MutableLongDiffSets;
import org.neo4j.collection.diffset.RemovalsCountingDiffSets;
import org.neo4j.collection.factory.CollectionsFactory;
import org.neo4j.collection.factory.OnHeapCollectionsFactory;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.collection.PrefetchingIterator;
import org.neo4j.internal.kernel.api.Upgrade;
import org.neo4j.internal.kernel.api.exceptions.DeletedNodeStillHasRelationshipsException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexRemovalSnapshot;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptorPredicates;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.kernel.api.txstate.TransactionState;
import org.neo4j.kernel.impl.api.chunk.ChunkedTransactionSink;
import org.neo4j.kernel.impl.transaction.tracing.TransactionEvent;
import org.neo4j.memory.DefaultScopedMemoryTracker;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.memory.ScopedMemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.RelationshipVisitor;
import org.neo4j.storageengine.api.RelationshipVisitorWithProperties;
import org.neo4j.storageengine.api.enrichment.ApplyEnrichmentStrategy;
import org.neo4j.storageengine.api.enrichment.EnrichmentMode;
import org.neo4j.storageengine.api.txstate.NodeState;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;
import org.neo4j.storageengine.api.txstate.RelationshipState;
import org.neo4j.storageengine.api.txstate.TransactionStateBehaviour;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.storageengine.api.txstate.memory.TxStateMemoryConsumer;
import org.neo4j.storageengine.util.SingleDegree;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueTuple;

/**
 * This class contains transaction-local changes to the graph. These changes can then be used to augment reads from the
 * committed state of the database (to make the local changes appear in local transaction read operations). At commit
 * time a visitor is sent into this class to convert the end result of the tx changes into a physical change-set.
 * <p>
 * See {@link org.neo4j.kernel.impl.api.KernelTransactionImplementation} for how this happens.
 * <p>
 * This class is very large, as it has been used as a gathering point to consolidate all transaction state knowledge
 * into one component. Now that that work is done, this class should be refactored to increase transparency in how it
 * works.
 */
public class TxState implements TransactionState {
    private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(TxState.class);
    /**
     * This factory must be used only for creating collections representing internal state that doesn't leak outside this class.
     */
    private final CollectionsFactory collectionsFactory;

    private MutableIntObjectMap<MutableLongDiffSets> labelStatesMap;
    private MutableLongObjectMap<NodeStateImpl> nodeStatesMap;
    private MutableIntObjectMap<MutableLongDiffSets> relationshipTypeStatesMap;
    private MutableLongObjectMap<RelationshipStateImpl> relationshipStatesMap;

    private MutableLongObjectMap<TokenState> createdLabelTokens;
    private MutableLongObjectMap<TokenState> createdPropertyKeyTokens;
    private MutableLongObjectMap<TokenState> createdRelationshipTypeTokens;

    private MutableDiffSets<IndexDescriptor> indexChanges;
    private MutableDiffSets<ConstraintDescriptor> constraintsChanges;

    private RemovalsCountingDiffSets nodes;
    private ChangeCountingDiffSet relationships;

    private MutableMap<IndexBackedConstraintDescriptor, IndexDescriptor> createdConstraintIndexesByConstraint;

    private MutableMap<IndexDescriptor, IndexUpdate> indexUpdates;
    private Upgrade.KernelUpgrade upgrade;
    private TxStateVisitor.VectorStoreIdType vectorStoreToCreate;
    private boolean ontologyChanged;
    private String ontology;
    private HeapTrackingArrayList<NodePair> lockIfBothDenseNodePairs;

    private final ScopedMemoryTracker stateMemoryTracker;
    private final TransactionStateBehaviour behaviour;
    private final ApplyEnrichmentStrategy enrichmentStrategy;
    private final ChunkedTransactionSink chunkWriter;
    private long revision;
    private long dataRevision;
    private final TransactionEvent transactionEvent;
    private boolean isMultiChunk;
    private boolean isFinalChunk;
    private final TxStateMemoryConsumer txStateMemoryConsumer;

    @VisibleForTesting
    public TxState() {
        this(
                OnHeapCollectionsFactory.INSTANCE,
                EmptyMemoryTracker.INSTANCE,
                TransactionStateBehaviour.DEFAULT_BEHAVIOUR,
                ApplyEnrichmentStrategy.NO_ENRICHMENT,
                ChunkedTransactionSink.EMPTY,
                TxStateMemoryConsumer.EMPTY_CONSUMER,
                TransactionEvent.NULL);
    }

    public TxState(
            CollectionsFactory collectionsFactory,
            MemoryTracker transactionTracker,
            TransactionStateBehaviour behaviour,
            ApplyEnrichmentStrategy enrichmentStrategy,
            ChunkedTransactionSink chunkWriter,
            TxStateMemoryConsumer txStateMemoryConsumer,
            TransactionEvent transactionEvent) {
        transactionTracker.allocateHeap(SHALLOW_SIZE);
        this.chunkWriter = chunkWriter;
        this.collectionsFactory = collectionsFactory;
        this.stateMemoryTracker = new DefaultScopedMemoryTracker(transactionTracker);
        this.behaviour = behaviour;
        this.enrichmentStrategy = enrichmentStrategy;
        this.txStateMemoryConsumer = txStateMemoryConsumer;
        this.transactionEvent = transactionEvent;
    }

    @Override
    public void accept(TxStateVisitor visitor) throws KernelException {
        accept(visitor, stateMemoryTracker);
    }

    @Override
    public void accept(final TxStateVisitor visitor, MemoryTracker memoryTracker) throws KernelException {
        if (nodes != null) {
            nodes.getAdded().each(visitor::visitCreatedNode);
        }

        if (relationships != null) {
            for (NodeStateImpl nodeState : nodeStatesMap.values()) {
                if (nodeState.isDeleted() && nodeState.hasAddedRelationships()) {
                    // The usual case for nodes created in previous tx is handled by
                    // IntegrityValidator/MutableRelationships, this is just for deleted nodes
                    // with added rels in this tx.
                    if (nodeState.isAddedInThisBatch()) {
                        throw DeletedNodeStillHasRelationshipsException.nodeCreatedInThisTxStillHasRelationships();
                    }
                    throw DeletedNodeStillHasRelationshipsException.nodeStillHasRelationships(nodeState.getId());
                }
            }

            try (RelationshipModificationsImpl modifications = new RelationshipModificationsImpl(
                    nodeStatesMap,
                    relationships,
                    this::relationshipVisitWithProperties,
                    behaviour.keepMetaDataForDeletedRelationship()
                            ? this::deletedRelationshipVisit
                            : EMPTY_ID_DATA_DECORATOR,
                    memoryTracker)) {
                visitor.visitRelationshipModifications(modifications);
            }
        }

        if (nodes != null) {
            nodes.getRemoved().each(visitor::visitDeletedNode);
        }

        for (NodeState node : modifiedNodes()) {
            if (node.hasPropertyChanges()) {
                visitor.visitNodePropertyChanges(node.getId(), node.addedProperties(), node.removedProperties());
            }

            final IntDiffSets labelDiffSets = node.labelDiffSets();
            if (!labelDiffSets.isEmpty()) {
                visitor.visitNodeLabelChanges(node.getId(), labelDiffSets.getAdded(), labelDiffSets.getRemoved());
            }
        }

        if (indexChanges != null) {
            indexChanges.getRemoved().forEach(visitor::visitRemovedIndex);
            for (IndexDescriptor indexDescriptor : indexChanges.getAdded()) {
                visitor.visitAddedIndex(indexDescriptor);
            }
        }

        if (constraintsChanges != null) {
            constraintsChanges.getRemoved().forEach(visitor::visitRemovedConstraint);
            for (ConstraintDescriptor added : constraintsChanges.getAdded()) {
                visitor.visitAddedConstraint(added);
            }
        }

        if (createdLabelTokens != null) {
            createdLabelTokens.forEachKeyValue(
                    (id, token) -> visitor.visitCreatedLabelToken(id, token.name, token.internal));
        }

        if (createdPropertyKeyTokens != null) {
            createdPropertyKeyTokens.forEachKeyValue(
                    (id, token) -> visitor.visitCreatedPropertyKeyToken(id, token.name, token.internal));
        }

        if (createdRelationshipTypeTokens != null) {
            createdRelationshipTypeTokens.forEachKeyValue(
                    (id, token) -> visitor.visitCreatedRelationshipTypeToken(id, token.name, token.internal));
        }

        if (behaviour.useIndexCommands() && indexUpdates != null) {
            indexUpdates.forEachKeyValue((indexDescriptor, indexUpdate) -> {
                indexUpdate
                        .getAddedValueEntries()
                        .forEach((values, entityIds) -> entityIds.forEach(
                                entityId -> visitor.visitValueIndexUpdate(indexDescriptor, entityId, values, ADDED)));
                indexUpdate
                        .getRemovedValueEntries()
                        .forEachKeyValue((entityId, values) ->
                                visitor.visitValueIndexUpdate(indexDescriptor, entityId, values.valueTuple(), REMOVED));
            });
        }

        if (vectorStoreToCreate != null) {
            visitor.visitCreateVectorStore(vectorStoreToCreate);
        }

        if (ontologyChanged) {
            visitor.visitOntologyChange(ontology);
        }

        if (upgrade != null) {
            visitor.visitKernelUpgrade(upgrade);
        }

        if (lockIfBothDenseNodePairs != null) {
            for (var pair : lockIfBothDenseNodePairs) {
                visitor.visitLockNodesIfBothDense(pair.nodeA(), pair.nodeB());
            }
        }

        visitor.finishVisit();
    }

    private static class RelationshipModificationsImpl implements RelationshipModifications, AutoCloseable {
        private final LongObjectMap<NodeStateImpl> nodes;
        private final ChangeCountingDiffSet relationships;
        private final IdDataDecorator visitChangedRelationships;
        private final IdDataDecorator visitDeletedRelationships;
        private final MemoryTracker memoryTracker;

        private HeapTrackingArrayList<NodeStateImpl> sortedNodeRelState;

        RelationshipModificationsImpl(
                LongObjectMap<NodeStateImpl> nodes,
                ChangeCountingDiffSet relationships,
                IdDataDecorator visitChangedRelationships,
                IdDataDecorator visitDeletedRelationships,
                MemoryTracker memoryTracker) {
            this.nodes = nodes;
            this.relationships = relationships;
            this.visitChangedRelationships = visitChangedRelationships;
            this.visitDeletedRelationships = visitDeletedRelationships;
            this.memoryTracker = memoryTracker;
        }

        @Override
        public void forEachSplit(IdsVisitor visitor) {
            for (NodeStateImpl nodeState : getOrCreateSortedNodeRelState()) {
                visitor.accept(createStateNodeRelationshipIds(nodeState, visitChangedRelationships));
            }
        }

        @Override
        public RelationshipBatch creations() {
            return idsAsBatch(relationships.getAdded(), visitChangedRelationships);
        }

        @Override
        public RelationshipBatch deletions() {
            return idsAsBatch(relationships.getRemoved(), visitDeletedRelationships);
        }

        @Override
        public RelationshipBatch updates() {
            return idsAsBatch(relationships.getChanged(), visitChangedRelationships);
        }

        private List<NodeStateImpl> getOrCreateSortedNodeRelState() {
            if (sortedNodeRelState == null) {
                sortedNodeRelState = HeapTrackingArrayList.newArrayList(nodes.size(), memoryTracker);
                for (NodeStateImpl nodeState : nodes.values()) {
                    // For nodes that were added and removed in this tx there is no need to try to figure
                    // out any
                    // relationship ids, there shouldn't be any.
                    if (!(nodeState.isDeleted() && nodeState.isAddedInThisBatch())) {
                        if (nodeState.hasRelationshipChanges()) {
                            sortedNodeRelState.add(nodeState);
                        }
                    }
                }
                sortedNodeRelState.sort(Comparator.comparingLong(NodeState::getId));
            }
            return sortedNodeRelState;
        }

        @Override
        public void close() {
            try (var state = sortedNodeRelState) {}
        }
    }

    @Override
    public boolean hasChanges() {
        return revision != 0;
    }

    @Override
    public boolean hasDataChanges() {
        return getDataRevision() != 0;
    }

    @Override
    public EnrichmentMode enrichmentMode() {
        return enrichmentStrategy.check();
    }

    @Override
    public void reset() {
        labelStatesMap = null;
        nodeStatesMap = null;
        relationshipTypeStatesMap = null;
        relationshipStatesMap = null;

        createdLabelTokens = null;
        createdPropertyKeyTokens = null;
        createdRelationshipTypeTokens = null;

        indexChanges = null;
        constraintsChanges = null;

        nodes = null;
        relationships = null;
        createdConstraintIndexesByConstraint = null;
        indexUpdates = null;

        ontologyChanged = false;
        ontology = null;
        lockIfBothDenseNodePairs = null;

        collectionsFactory.release();
        stateMemoryTracker.reset();
    }

    @Override
    public Iterable<NodeState> modifiedNodes() {
        if (nodeStatesMap == null) {
            return Iterables.empty();
        }
        Collection<NodeStateImpl> nodeStates = nodeStatesMap.values();
        return Iterables.cast(Iterables.filter(nodeStates, ns -> !ns.isDeleted()));
    }

    @Override
    public Iterable<NodeState> modifiedNodesWithAnyOfAddedLabels(IntSet relevantLabels) {
        if (labelStatesMap == null || relevantLabels.isEmpty()) {
            return Iterables.empty();
        }

        IntIterator labelIdIterator =
                relevantLabels.select(labelStatesMap.keySet()::contains).intIterator();
        MutableLongSet combinedNodeIds = LongSets.mutable.empty();
        while (labelIdIterator.hasNext()) {
            combinedNodeIds.addAll(labelStatesMap.get(labelIdIterator.next()).getAdded());
        }
        return () -> new PrefetchingIterator<>() {
            private final LongIterator nodeIds = combinedNodeIds.longIterator();

            @Override
            protected NodeState fetchNextOrNull() {
                return nodeIds.hasNext() ? getNodeState(nodeIds.next()) : null;
            }
        };
    }

    @Override
    public Iterable<RelationshipState> createdRelationshipsWithAnyOfRelationshipTypes(
            IntSet relevantRelationshipTypes) {
        if (relationshipTypeStatesMap == null || relevantRelationshipTypes.isEmpty()) {
            return Iterables.empty();
        }

        IntIterator relationshipTypeIdIterator = relevantRelationshipTypes
                .select(relationshipTypeStatesMap.keySet()::contains)
                .intIterator();
        MutableLongSet combinedRelationshipIds = LongSets.mutable.empty();
        while (relationshipTypeIdIterator.hasNext()) {
            combinedRelationshipIds.addAll(relationshipTypeStatesMap
                    .get(relationshipTypeIdIterator.next())
                    .getAdded());
        }
        return () -> new PrefetchingIterator<>() {
            private final LongIterator relationshipIds = combinedRelationshipIds.longIterator();

            @Override
            protected RelationshipState fetchNextOrNull() {
                return relationshipIds.hasNext() ? getRelationshipState(relationshipIds.next()) : null;
            }
        };
    }

    @VisibleForTesting
    MutableLongDiffSets getOrCreateLabelStateNodeDiffSets(int labelId) {
        if (labelStatesMap == null) {
            labelStatesMap = newIntObjectHashMap(stateMemoryTracker);
        }
        return labelStatesMap.getIfAbsentPut(
                labelId, () -> newMutableLongDiffSets(collectionsFactory, stateMemoryTracker));
    }

    private LongDiffSets getLabelStateNodeDiffSets(int labelId) {
        if (labelStatesMap == null) {
            return LongDiffSets.EMPTY;
        }
        final LongDiffSets nodeDiffSets = labelStatesMap.get(labelId);
        return nodeDiffSets == null ? LongDiffSets.EMPTY : nodeDiffSets;
    }

    @VisibleForTesting
    MutableLongDiffSets getOrCreateTypeStateRelationshipDiffSets(int relationshipType) {
        if (relationshipTypeStatesMap == null) {
            relationshipTypeStatesMap = newIntObjectHashMap(stateMemoryTracker);
        }
        return relationshipTypeStatesMap.getIfAbsentPut(
                relationshipType, () -> newMutableLongDiffSets(collectionsFactory, stateMemoryTracker));
    }

    @Override
    public IntDiffSets nodeStateLabelDiffSets(long nodeId) {
        return getNodeState(nodeId).labelDiffSets();
    }

    private MutableIntDiffSets getOrCreateNodeStateLabelDiffSets(long nodeId) {
        return getOrCreateNodeState(nodeId).getOrCreateLabelDiffSets();
    }

    @Override
    public boolean nodeIsAddedInThisBatch(long nodeId) {
        return nodes != null && nodes.isAdded(nodeId);
    }

    @Override
    public boolean relationshipIsAddedInThisBatch(long relationshipId) {
        return relationships != null && relationships.isAdded(relationshipId);
    }

    private void changed() {
        revision++;
    }

    private void dataChanged() {
        changed();
        dataRevision = revision;
        checkChunk();
    }

    private void checkChunk() {
        // A chunk commit releases the locks, and the exclusive ontology lock must be held until the real commit.
        if (ontologyChanged) {
            throw new IllegalStateException("cannot perform data changes after setting the ontology");
        }
        chunkWriter.write(this, transactionEvent);
    }

    @Override
    public void nodeDoCreate(long id) {
        nodes().add(id);
        dataChanged();
    }

    @Override
    public void nodeDoDelete(long nodeId) {
        nodes().remove(nodeId);
        txStateMemoryConsumer.consume(stateMemoryTracker);

        if (nodeStatesMap != null) {
            // Previously this node state was removed completely and its state cleared. Was that to reduce memory
            // footprint for large deletions?
            // We have changed this so that it still keeps the removed relationships for this node so that they can be
            // handed to command creation
            // grouped by type and direction.
            NodeStateImpl nodeState = nodeStatesMap.get(nodeId);
            if (nodeState != null) {
                final IntDiffSets diff = nodeState.labelDiffSets();
                diff.getAdded()
                        .each(label -> getOrCreateLabelStateNodeDiffSets(label).remove(nodeId));
                nodeState.markAsDeleted();
            }
        }
        dataChanged();
    }

    @Override
    public void relationshipDoCreate(long id, int relationshipTypeId, long startNodeId, long endNodeId) {
        relationships().add(id);

        if (startNodeId == endNodeId) {
            getOrCreateNodeState(startNodeId).addRelationship(id, relationshipTypeId, RelationshipDirection.LOOP);
        } else {
            getOrCreateNodeState(startNodeId).addRelationship(id, relationshipTypeId, RelationshipDirection.OUTGOING);
            getOrCreateNodeState(endNodeId).addRelationship(id, relationshipTypeId, RelationshipDirection.INCOMING);
        }

        getOrCreateRelationshipState(id, relationshipTypeId, startNodeId, endNodeId)
                .setCreated();
        getOrCreateTypeStateRelationshipDiffSets(relationshipTypeId).add(id);

        dataChanged();
    }

    @Override
    public boolean nodeIsModifiedInThisBatch(long nodeId) {
        if (nodeStatesMap == null) {
            return false;
        }
        final var nodeState = nodeStatesMap.get(nodeId);
        return nodeState != null
                && !nodeState.isAddedInThisBatch()
                && !nodeState.isDeleted()
                && (!nodeState.labelDiffSets().isEmpty() || nodeState.hasPropertyChanges());
    }

    @Override
    public boolean nodeIsDeletedInThisBatch(long nodeId) {
        return nodes != null && nodes.wasRemoved(nodeId);
    }

    @Override
    public void relationshipDoDelete(long id, int type, long startNodeId, long endNodeId) {
        RemovalsCountingDiffSets relationships = relationships();
        boolean wasAddedInThisBatch = relationships.isAdded(id);
        relationships.remove(id);
        txStateMemoryConsumer.consume(stateMemoryTracker);

        if (startNodeId == endNodeId) {
            getOrCreateNodeState(startNodeId).removeRelationship(id, type, RelationshipDirection.LOOP);
        } else {
            getOrCreateNodeState(startNodeId).removeRelationship(id, type, RelationshipDirection.OUTGOING);
            getOrCreateNodeState(endNodeId).removeRelationship(id, type, RelationshipDirection.INCOMING);
        }

        if (wasAddedInThisBatch || !behaviour.keepMetaDataForDeletedRelationship()) {
            if (relationshipStatesMap != null) {
                RelationshipStateImpl removed = relationshipStatesMap.remove(id);
                if (removed != null) {
                    removed.clear();
                }
            }
        } else {
            getOrCreateRelationshipState(id, type, startNodeId, endNodeId).setDeleted();
        }
        getOrCreateTypeStateRelationshipDiffSets(type).remove(id);

        dataChanged();
    }

    @Override
    public void relationshipDoDeleteAddedInThisBatch(long relationshipId) {
        getRelationshipState(relationshipId).accept(this::relationshipDoDelete);
    }

    @Override
    public boolean relationshipIsDeletedInThisBatch(long relationshipId) {
        return relationships != null && relationships.wasRemoved(relationshipId);
    }

    @Override
    public boolean relationshipsIsModifiedInThisBatch(long relationshipId) {
        if (relationshipStatesMap == null) {
            return false;
        }
        var state = relationshipStatesMap.get(relationshipId);
        return state != null && !state.isCreated() && !state.isDeleted() && state.hasPropertyChanges();
    }

    @Override
    public void nodeDoAddProperty(long nodeId, int newPropertyKeyId, Value value) {
        NodeStateImpl nodeState = getOrCreateNodeState(nodeId);
        nodeState.addProperty(newPropertyKeyId, value);
        dataChanged();
    }

    @Override
    public void relationshipDoAddProperty(
            long relationshipId, int type, long startNode, long endNode, int propertyKeyId, Value newValue) {
        RelationshipStateImpl relationshipState =
                getOrCreateRelationshipState(relationshipId, type, startNode, endNode);
        relationshipState.addProperty(propertyKeyId, newValue);

        updateRelationship(relationshipId, type, startNode, endNode, relationshipState);
        dataChanged();
    }

    @Override
    public void nodeDoRemoveProperty(long nodeId, int propertyKeyId, IntPredicate removeFromStore) {
        NodeStateImpl nodeState = getOrCreateNodeState(nodeId);
        boolean removedFromTx = nodeState.removePropertyFromTxState(propertyKeyId);
        if (!removedFromTx || removeFromStore.test(propertyKeyId)) {
            nodeState.removePropertyFromStore(propertyKeyId);
        }
        dataChanged();
    }

    @Override
    public void relationshipDoRemoveProperty(
            long relationshipId,
            int type,
            long startNode,
            long endNode,
            int propertyKeyId,
            IntPredicate removeFromStore) {
        RelationshipStateImpl relationshipState =
                getOrCreateRelationshipState(relationshipId, type, startNode, endNode);
        boolean removedFromTx = relationshipState.removePropertyFromTxState(propertyKeyId);
        if (!removedFromTx || removeFromStore.test(propertyKeyId)) {
            relationshipState.removePropertyFromStore(propertyKeyId);
        }

        updateRelationship(relationshipId, type, startNode, endNode, relationshipState);

        dataChanged();
    }

    private void updateRelationship(
            long relationshipId, int type, long startNode, long endNode, RelationshipStateImpl relationshipState) {
        if (!relationshipState.isCreated() && !relationshipState.isDeleted()) {
            boolean hasPropertyChanges = relationshipState.hasPropertyChanges();
            if (startNode == endNode) {
                getOrCreateNodeState(startNode)
                        .updateRelationship(relationshipId, type, RelationshipDirection.LOOP, hasPropertyChanges);
            } else {
                getOrCreateNodeState(startNode)
                        .updateRelationship(relationshipId, type, RelationshipDirection.OUTGOING, hasPropertyChanges);
                getOrCreateNodeState(endNode)
                        .updateRelationship(relationshipId, type, RelationshipDirection.INCOMING, hasPropertyChanges);
            }
            if (hasPropertyChanges) {
                relationships().change(relationshipId);
            } else {
                relationships().unchange(relationshipId);
                relationshipStatesMap.remove(relationshipId);
            }
        }
    }

    @Override
    public void nodeDoAddLabel(int labelId, long nodeId) {
        getOrCreateLabelStateNodeDiffSets(labelId).add(nodeId);
        getOrCreateNodeStateLabelDiffSets(nodeId).add(labelId);
        dataChanged();
    }

    @Override
    public void nodeDoRemoveLabel(int labelId, long nodeId) {
        getOrCreateLabelStateNodeDiffSets(labelId).remove(nodeId);
        getOrCreateNodeStateLabelDiffSets(nodeId).remove(labelId);
        dataChanged();
    }

    @Override
    public void nodesDoLockIfBothDense(long nodeA, long nodeB) {
        if (lockIfBothDenseNodePairs == null) {
            lockIfBothDenseNodePairs = HeapTrackingArrayList.newArrayList(stateMemoryTracker);
        }
        stateMemoryTracker.allocateHeap(NodePair.SHALLOW_SIZE);
        lockIfBothDenseNodePairs.add(new NodePair(nodeA, nodeB));
    }

    @Override
    public void labelDoCreateForName(String labelName, boolean internal, long id) {
        if (createdLabelTokens == null) {
            createdLabelTokens = newLongObjectMap(stateMemoryTracker);
        }
        createdLabelTokens.put(id, createTokenState(labelName, internal, stateMemoryTracker));
        changed();
    }

    @Override
    public void propertyKeyDoCreateForName(String propertyKeyName, boolean internal, int id) {
        if (createdPropertyKeyTokens == null) {
            createdPropertyKeyTokens = newLongObjectMap(stateMemoryTracker);
        }
        createdPropertyKeyTokens.put(id, createTokenState(propertyKeyName, internal, stateMemoryTracker));
        changed();
    }

    @Override
    public void relationshipTypeDoCreateForName(String labelName, boolean internal, int id) {
        if (createdRelationshipTypeTokens == null) {
            createdRelationshipTypeTokens = newLongObjectMap(stateMemoryTracker);
        }
        createdRelationshipTypeTokens.put(id, createTokenState(labelName, internal, stateMemoryTracker));
        changed();
    }

    @Override
    public NodeState getNodeState(long id) {
        if (nodeStatesMap == null) {
            return NodeState.EMPTY;
        }
        final NodeStateImpl nodeState = nodeStatesMap.get(id);
        return nodeState == null || nodeState.isDeleted() ? NodeState.EMPTY : nodeState;
    }

    @Override
    public RelationshipState getRelationshipState(long id) {
        if (relationshipStatesMap == null) {
            return RelationshipState.EMPTY;
        }
        final RelationshipStateImpl relationshipState = relationshipStatesMap.get(id);
        return relationshipState == null || relationshipState.isDeleted() ? RelationshipState.EMPTY : relationshipState;
    }

    @Override
    public RelationshipState getRelationshipStateEvenDeleted(long id) {
        if (relationshipStatesMap == null) {
            return RelationshipState.EMPTY;
        }
        final RelationshipStateImpl relationshipState = relationshipStatesMap.get(id);
        return relationshipState == null ? RelationshipState.EMPTY : relationshipState;
    }

    @Override
    public MutableIntSet augmentLabels(MutableIntSet labels, NodeState nodeState) {
        final IntDiffSets labelDiffSets = nodeState.labelDiffSets();
        if (!labelDiffSets.isEmpty()) {
            labelDiffSets.getRemoved().forEach(labels::remove);
            labelDiffSets.getAdded().forEach(labels::add);
        }
        return labels;
    }

    @Override
    public LongDiffSets nodesWithLabelChanged(int label) {
        return getLabelStateNodeDiffSets(label);
    }

    @Override
    public void indexDoAdd(IndexDescriptor descriptor) {
        MutableDiffSets<IndexDescriptor> diff = indexChangesDiffSets();
        if (!diff.unRemove(descriptor)) {
            diff.add(descriptor);
        }
        changed();
    }

    @Override
    public void indexDoDrop(IndexDescriptor index) {
        indexChangesDiffSets().remove(index);
        changed();
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsByLabel(int labelId) {
        return indexChangesDiffSets().filterAdded(SchemaDescriptorPredicates.hasLabel(labelId));
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsByRelationshipType(int relationshipType) {
        return indexChangesDiffSets().filterAdded(SchemaDescriptorPredicates.hasRelType(relationshipType));
    }

    @Override
    public DiffSets<IndexDescriptor> indexDiffSetsBySchema(SchemaDescriptor schema) {
        return indexChangesDiffSets()
                .filterAdded(indexDescriptor -> indexDescriptor.schema().equals(schema));
    }

    @Override
    public DiffSets<IndexDescriptor> indexChanges() {
        return DiffSets.Empty.ifNull(indexChanges);
    }

    private MutableDiffSets<IndexDescriptor> indexChangesDiffSets() {
        if (indexChanges == null) {
            indexChanges = newMutableDiffSets(stateMemoryTracker);
        }
        return indexChanges;
    }

    @Override
    public LongDiffSets addedAndRemovedNodes() {
        return nodes == null ? LongDiffSets.EMPTY : nodes;
    }

    private RemovalsCountingDiffSets nodes() {
        if (nodes == null) {
            nodes = newRemovalsCountingDiffSets(collectionsFactory, stateMemoryTracker);
        }
        return nodes;
    }

    @Override
    public LongDiffSets relationshipsWithTypeChanged(int type) {
        if (relationshipTypeStatesMap == null) {
            return LongDiffSets.EMPTY;
        }
        MutableLongDiffSets relationshipDiffSets = relationshipTypeStatesMap.get(type);
        return relationshipDiffSets == null ? LongDiffSets.EMPTY : relationshipDiffSets;
    }

    @Override
    public LongDiffSets addedAndRemovedRelationships() {
        return relationships == null ? LongDiffSets.EMPTY : relationships;
    }

    private ChangeCountingDiffSet relationships() {
        if (relationships == null) {
            relationships = newChangeCountingDiffSets(collectionsFactory, stateMemoryTracker);
        }
        return relationships;
    }

    @Override
    public Iterable<RelationshipState> modifiedRelationships() {
        return relationshipStatesMap == null
                ? Iterables.empty()
                : Iterables.cast(Iterables.filter(relationshipStatesMap.values(), rel -> !rel.isDeleted()));
    }

    @VisibleForTesting
    NodeStateImpl getOrCreateNodeState(long nodeId) {
        if (nodeStatesMap == null) {
            nodeStatesMap = newLongObjectMap(stateMemoryTracker);
        }
        return nodeStatesMap.getIfAbsentPut(nodeId, () -> newNodeState(nodeId));
    }

    private RelationshipStateImpl getOrCreateRelationshipState(
            long relationshipId, int type, long startNode, long endNode) {
        if (relationshipStatesMap == null) {
            relationshipStatesMap = newLongObjectMap(stateMemoryTracker);
        }
        return relationshipStatesMap.getIfAbsentPut(
                relationshipId, () -> newRelationshipState(relationshipId, type, startNode, endNode));
    }

    @Override
    public void constraintDoAdd(IndexBackedConstraintDescriptor constraint, IndexDescriptor index) {
        constraintsChangesDiffSets().add(constraint);
        if (index != null && index != IndexDescriptor.NO_INDEX) {
            createdConstraintIndexesByConstraint().put(constraint, index);
        }
        changed();
    }

    @Override
    public void constraintDoAdd(ConstraintDescriptor constraint) {
        if (!constraint.hasId()) {
            throw new IllegalStateException(constraint + " should have been assigned an ID at this point");
        }
        constraintsChangesDiffSets().add(constraint);
        changed();
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForLabel(int labelId) {
        return constraintsChangesDiffSets().filterAdded(SchemaDescriptorPredicates.hasLabel(labelId));
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForSchema(SchemaDescriptor descriptor) {
        return constraintsChangesDiffSets().filterAdded(SchemaDescriptors.equalTo(descriptor));
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChangesForRelationshipType(int relTypeId) {
        return constraintsChangesDiffSets().filterAdded(SchemaDescriptorPredicates.hasRelType(relTypeId));
    }

    @Override
    public DiffSets<ConstraintDescriptor> constraintsChanges() {
        return DiffSets.Empty.ifNull(constraintsChanges);
    }

    private MutableDiffSets<ConstraintDescriptor> constraintsChangesDiffSets() {
        if (constraintsChanges == null) {
            constraintsChanges = newMutableDiffSets(stateMemoryTracker);
        }
        return constraintsChanges;
    }

    @Override
    public void constraintDoDrop(ConstraintDescriptor constraint) {
        constraintsChangesDiffSets().remove(constraint);
        changed();
    }

    @Override
    public Iterator<IndexDescriptor> constraintIndexesCreatedInTx() {
        if (hasConstraintIndexesCreatedInTx()) {
            return createdConstraintIndexesByConstraint.values().iterator();
        }
        return Collections.emptyIterator();
    }

    @Override
    public boolean hasConstraintIndexesCreatedInTx() {
        return createdConstraintIndexesByConstraint != null && !createdConstraintIndexesByConstraint.isEmpty();
    }

    @Override
    public boolean hasIndexUpdates(IndexDescriptor descriptor) {
        return getIndexUpdate(descriptor) != null;
    }

    @Override
    public UnmodifiableMap<ValueTuple, MutableLongSet> getAddedIndexUpdates(IndexDescriptor descriptor) {
        IndexUpdate updates = getIndexUpdate(descriptor);
        return updates == null ? null : new UnmodifiableMap<>(updates.getAddedValueEntries());
    }

    @Override
    public NavigableMap<ValueTuple, MutableLongSet> getSortedAddedIndexUpdates(IndexDescriptor descriptor) {
        IndexUpdate updates = getIndexUpdate(descriptor);
        return updates == null ? null : Collections.unmodifiableNavigableMap(updates.getSortedAddedValueEntries());
    }

    @Override
    public IndexRemovalSnapshot getRemovedFromIndex(IndexDescriptor indexDescriptor) {
        IndexUpdate updates = getIndexUpdate(indexDescriptor);
        return updates == null ? null : updates.removedSnapshot();
    }

    private IndexUpdate getIndexUpdate(IndexDescriptor descriptor) {
        if (indexUpdates == null) {
            return null;
        }
        return indexUpdates.get(descriptor);
    }

    @Override
    public void indexDoUpdateEntry(
            IndexDescriptor descriptor, long entityIdId, ValueTuple propertiesBefore, ValueTuple propertiesAfter) {
        IndexUpdate updates = getOrCreateIndexUpdatesByDescriptor(descriptor);
        if (propertiesBefore != null) {
            updates.removeEntry(propertiesBefore, entityIdId);
        }
        if (propertiesAfter != null) {
            updates.addEntry(propertiesAfter, entityIdId);
        }
    }

    @Override
    public void kernelDoUpgrade(Upgrade.KernelUpgrade kernelUpgrade) {
        assert upgrade == null;
        upgrade = kernelUpgrade;
        changed();
    }

    @Override
    public void createVectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        assert vectorStoreToCreate == null;
        vectorStoreToCreate = new TxStateVisitor.VectorStoreIdType(coordinateType, dimensions);
        changed();
    }

    @Override
    public void setOntology(String value) {
        assert !isMultiChunk : "cannot set the ontology on a multi-chunk transaction";
        ontologyChanged = true;
        ontology = value == null || value.isEmpty() ? null : value;
        changed();
    }

    @Override
    public boolean hasOntologyChange() {
        return ontologyChanged;
    }

    @Override
    public String ontologyChange() {
        return ontology;
    }

    @Override
    public MemoryTracker memoryTracker() {
        return stateMemoryTracker;
    }

    private IndexUpdate getOrCreateIndexUpdatesByDescriptor(IndexDescriptor indexDescriptor) {
        if (indexUpdates == null) {
            indexUpdates = newMap(stateMemoryTracker);
        }
        return indexUpdates.getIfAbsentPut(
                indexDescriptor, () -> IndexUpdate.createIndexUpdate(behaviour, stateMemoryTracker));
    }

    private Map<IndexBackedConstraintDescriptor, IndexDescriptor> createdConstraintIndexesByConstraint() {
        if (createdConstraintIndexesByConstraint == null) {
            createdConstraintIndexesByConstraint = newMap(stateMemoryTracker);
        }
        return createdConstraintIndexesByConstraint;
    }

    @Override
    public <EX extends Exception> boolean relationshipVisit(long relId, RelationshipVisitor<EX> visitor) throws EX {
        return getRelationshipState(relId).accept(visitor);
    }

    public <EX extends Exception> boolean relationshipVisitWithProperties(
            long relId, RelationshipVisitorWithProperties<EX> visitor) throws EX {
        return getRelationshipState(relId).accept(visitor);
    }

    public <EX extends Exception> boolean deletedRelationshipVisit(
            long relId, RelationshipVisitorWithProperties<EX> visitor) throws EX {
        return getRelationshipStateEvenDeleted(relId).accept(visitor);
    }

    public boolean markAsMultiChunk() {
        boolean markedFirstTime = !isMultiChunk;
        isMultiChunk = true;
        return markedFirstTime;
    }

    @Override
    public boolean isMultiChunk() {
        return isMultiChunk;
    }

    @Override
    public void markAsFinalChunk() {
        isFinalChunk = true;
    }

    @Override
    public boolean isFinalChunk() {
        return isFinalChunk;
    }

    @Override
    public long calculateDegreeInTxState(long node, RelationshipSelection selection) {
        NodeState nodeState = getNodeState(node);
        if (nodeState == null) {
            return 0;
        } else {
            SingleDegree degrees = new SingleDegree();
            nodeState.fillDegrees(selection, degrees);
            return degrees.getTotal();
        }
    }

    @Override
    public long getDataRevision() {
        return dataRevision;
    }

    private NodeStateImpl newNodeState(long nodeId) {
        return NodeStateImpl.createNodeState(
                nodeId, nodeIsAddedInThisBatch(nodeId), collectionsFactory, stateMemoryTracker);
    }

    private RelationshipStateImpl newRelationshipState(long relationshipId, int type, long startNode, long endNode) {
        return RelationshipStateImpl.createRelationshipStateImpl(
                relationshipId, type, startNode, endNode, collectionsFactory, stateMemoryTracker);
    }

    private record NodePair(long nodeA, long nodeB) {
        static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(NodePair.class);
    }
}
