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
package org.neo4j.kernel.impl.newapi;

import static java.lang.String.format;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.apache.commons.lang3.ArrayUtils.contains;
import static org.apache.commons.lang3.ArrayUtils.indexOf;
import static org.apache.commons.lang3.ArrayUtils.remove;
import static org.neo4j.collection.PrimitiveArrays.intersect;
import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.additional_lock_verification;
import static org.neo4j.exceptions.EntityNotFoundException.createEntityNotFoundException;
import static org.neo4j.internal.helpers.collection.Iterators.filter;
import static org.neo4j.internal.helpers.collection.Iterators.singleOrNull;
import static org.neo4j.internal.kernel.api.IndexQueryConstraints.unconstrained;
import static org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException.Phase.VALIDATION;
import static org.neo4j.internal.kernel.api.exceptions.schema.SchemaKernelException.OperationContext.CONSTRAINT_CREATION;
import static org.neo4j.internal.kernel.api.exceptions.schema.SchemaKernelException.OperationContext.INDEX_CREATION;
import static org.neo4j.kernel.api.StatementConstants.NO_SUCH_LABEL;
import static org.neo4j.kernel.api.StatementConstants.NO_SUCH_NODE;
import static org.neo4j.kernel.api.StatementConstants.NO_SUCH_PROPERTY_KEY;
import static org.neo4j.kernel.api.StatementConstants.NO_SUCH_RELATIONSHIP;
import static org.neo4j.kernel.api.impl.schema.vector.VectorIndexConfigUtils.INDEX_SETTING_INTRODUCED_VERSIONS;
import static org.neo4j.kernel.impl.locking.ResourceIds.indexEntryResourceId;
import static org.neo4j.kernel.impl.newapi.IndexTxStateUpdater.LabelChangeType.ADDED_LABEL;
import static org.neo4j.kernel.impl.newapi.IndexTxStateUpdater.LabelChangeType.REMOVED_LABEL;
import static org.neo4j.lock.ResourceType.INDEX_ENTRY;
import static org.neo4j.lock.ResourceType.SCHEMA_NAME;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;
import static org.neo4j.values.storable.Values.NO_VALUE;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import org.eclipse.collections.api.RichIterable;
import org.eclipse.collections.api.iterator.IntIterator;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.dbms.DbmsRuntimeVersionProvider;
import org.neo4j.exceptions.ConstraintViolationException;
import org.neo4j.exceptions.InternalException;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.exceptions.KernelException;
import org.neo4j.function.Suppliers;
import org.neo4j.function.ThrowingLongConsumer;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Vector;
import org.neo4j.graphdb.schema.IndexSetting;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.kernel.api.CursorFactory;
import org.neo4j.internal.kernel.api.EntityCursor;
import org.neo4j.internal.kernel.api.IndexReadSession;
import org.neo4j.internal.kernel.api.InternalIndexState;
import org.neo4j.internal.kernel.api.MutatingEntityCursor;
import org.neo4j.internal.kernel.api.MutationCallback;
import org.neo4j.internal.kernel.api.NodeCursor;
import org.neo4j.internal.kernel.api.NodeLabelIndexCursor;
import org.neo4j.internal.kernel.api.NodeValueIndexCursor;
import org.neo4j.internal.kernel.api.PartitionedScan;
import org.neo4j.internal.kernel.api.PropertyCursor;
import org.neo4j.internal.kernel.api.PropertyIndexQuery;
import org.neo4j.internal.kernel.api.RelationshipCursor;
import org.neo4j.internal.kernel.api.RelationshipScanCursor;
import org.neo4j.internal.kernel.api.RelationshipTraversalCursor;
import org.neo4j.internal.kernel.api.RelationshipTypeIndexCursor;
import org.neo4j.internal.kernel.api.RelationshipValueIndexCursor;
import org.neo4j.internal.kernel.api.SchemaRead;
import org.neo4j.internal.kernel.api.SchemaWrite;
import org.neo4j.internal.kernel.api.Token;
import org.neo4j.internal.kernel.api.TokenPredicate;
import org.neo4j.internal.kernel.api.TokenReadSession;
import org.neo4j.internal.kernel.api.TokenSet;
import org.neo4j.internal.kernel.api.Upgrade;
import org.neo4j.internal.kernel.api.Write;
import org.neo4j.internal.kernel.api.exceptions.EntityNotFoundException;
import org.neo4j.internal.kernel.api.exceptions.PropertyKeyIdNotFoundKernelException;
import org.neo4j.internal.kernel.api.exceptions.TransactionFailureException;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.internal.kernel.api.exceptions.schema.CreateConstraintFailureException;
import org.neo4j.internal.kernel.api.exceptions.schema.IndexNotApplicableKernelException;
import org.neo4j.internal.kernel.api.exceptions.schema.IndexNotFoundKernelException;
import org.neo4j.internal.kernel.api.exceptions.schema.SchemaKernelException;
import org.neo4j.internal.kernel.api.helpers.RelationshipSelections;
import org.neo4j.internal.kernel.api.security.AccessMode;
import org.neo4j.internal.kernel.api.security.PrivilegeAction;
import org.neo4j.internal.kernel.api.security.StaticAccessMode;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.AnyTokenSchemaDescriptor;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.internal.schema.GraphTypeDependence;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexProviderDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.LabelSchemaDescriptor;
import org.neo4j.internal.schema.NodeLabelExistenceSchemaDescriptor;
import org.neo4j.internal.schema.RelationTypeSchemaDescriptor;
import org.neo4j.internal.schema.RelationshipEndpointLabelSchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptorImplementation;
import org.neo4j.internal.schema.SchemaDescriptorSupplier;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.SchemaNameUtil;
import org.neo4j.internal.schema.SettingsAccessor.IndexConfigAccessor;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.internal.schema.constraints.DefaultValue;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.internal.schema.constraints.KeyConstraintDescriptor;
import org.neo4j.internal.schema.constraints.NodeLabelExistenceConstraintDescriptor;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.RelationshipEndpointLabelConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.internal.schema.constraints.UniquenessConstraintDescriptor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.BinarySupportedKernelVersions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.api.AccessModeProvider;
import org.neo4j.kernel.api.ExecutionContext;
import org.neo4j.kernel.api.KernelTransaction.Revertable;
import org.neo4j.kernel.api.StatementConstants;
import org.neo4j.kernel.api.exceptions.Status;
import org.neo4j.kernel.api.exceptions.index.IndexEntryConflictException;
import org.neo4j.kernel.api.exceptions.schema.AlreadyConstrainedException;
import org.neo4j.kernel.api.exceptions.schema.AlreadyIndexedException;
import org.neo4j.kernel.api.exceptions.schema.ConflictingConstraintException;
import org.neo4j.kernel.api.exceptions.schema.ConflictingDefaultValuesException;
import org.neo4j.kernel.api.exceptions.schema.ConstraintWithNameAlreadyExistsException;
import org.neo4j.kernel.api.exceptions.schema.DropConstraintFailureException;
import org.neo4j.kernel.api.exceptions.schema.DropIndexFailureException;
import org.neo4j.kernel.api.exceptions.schema.EquivalentSchemaRuleAlreadyExistsException;
import org.neo4j.kernel.api.exceptions.schema.IncompatibleGraphTypeDependenceException;
import org.neo4j.kernel.api.exceptions.schema.IndexBelongsToConstraintException;
import org.neo4j.kernel.api.exceptions.schema.IndexBrokenKernelException;
import org.neo4j.kernel.api.exceptions.schema.IndexWithNameAlreadyExistsException;
import org.neo4j.kernel.api.exceptions.schema.NoSuchConstraintException;
import org.neo4j.kernel.api.exceptions.schema.RepeatedLabelInSchemaException;
import org.neo4j.kernel.api.exceptions.schema.RepeatedPropertyInSchemaException;
import org.neo4j.kernel.api.exceptions.schema.RepeatedRelationshipTypeInSchemaException;
import org.neo4j.kernel.api.exceptions.schema.RepeatedSchemaComponentException;
import org.neo4j.kernel.api.exceptions.schema.UnableToValidateConstraintException;
import org.neo4j.kernel.api.exceptions.schema.UniquePropertyValueValidationException;
import org.neo4j.kernel.api.impl.schema.vector.VectorIndexVersion;
import org.neo4j.kernel.api.txstate.TransactionState;
import org.neo4j.kernel.impl.api.KernelStatement;
import org.neo4j.kernel.impl.api.KernelTransactionImplementation;
import org.neo4j.kernel.impl.api.index.IndexingService;
import org.neo4j.kernel.impl.api.state.ConstraintIndexCreator;
import org.neo4j.kernel.impl.constraints.ConstraintSemantics;
import org.neo4j.kernel.impl.locking.ResourceIds;
import org.neo4j.lock.ResourceType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobHandles;
import org.neo4j.scheduler.JobMonitoringParams;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.OntologyNotSupportedException;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.NodeIdAllocator;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipIdAllocator;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageLocks;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.txstate.EntityState;
import org.neo4j.storageengine.api.txstate.NodeState;
import org.neo4j.storageengine.api.txstate.RelationshipState;
import org.neo4j.storageengine.api.txstate.TransactionStateBehaviour;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.Value;

/**
 * Collects all Kernel API operations and guards them from being used outside of transaction.
 * <p>
 * Many methods assume the transaction's {@link AmbientCursors} to be initialized before use in private methods,
 * even if they're not passed in explicitly.
 */
public class Operations implements Write, SchemaWrite, Upgrade, TransactionStateCompleter {
    private final KernelTransactionImplementation ktx;
    private final KernelRead kernelRead;
    private final SchemaRead schemaRead;
    private final AccessModeProvider accessModeProvider;
    private final StorageReader storageReader;
    private final CommandCreationContext commandCreationContext;
    private final DbmsRuntimeVersionProvider dbmsRuntimeVersionProvider;
    private final KernelVersionProvider kernelVersionProvider;
    private final BinarySupportedKernelVersions binarySupportedKernelVersions;
    private final StorageLocks storageLocks;
    private final KernelToken token;
    private final IndexTxStateUpdater updater;
    private final DefaultPooledCursors cursors;
    private final ConstraintIndexCreator constraintIndexCreator;
    private final ConstraintSemantics constraintSemantics;
    private final IndexingService indexingService;
    private final MemoryTracker memoryTracker;
    private final boolean additionLockVerification;
    private final boolean alwaysUseLatestIndexProvider;
    private final boolean noPropUpdateOnSameValue;
    private final TransactionStateBehaviour transactionStateBehaviour;
    private final AmbientCursors ambientCursors;
    private final JobScheduler jobScheduler;
    private final int indexWorkers;

    public Operations(
            KernelRead kernelRead,
            StorageReader storageReader,
            IndexTxStateUpdater updater,
            CommandCreationContext commandCreationContext,
            DbmsRuntimeVersionProvider dbmsRuntimeVersionProvider,
            KernelVersionProvider kernelVersionProvider,
            StorageLocks storageLocks,
            KernelTransactionImplementation ktx,
            SchemaRead schemaRead,
            KernelToken token,
            DefaultPooledCursors cursors,
            ConstraintIndexCreator constraintIndexCreator,
            ConstraintSemantics constraintSemantics,
            IndexingService indexingService,
            Config config,
            MemoryTracker memoryTracker,
            AccessModeProvider accessModeProvider,
            TransactionStateBehaviour transactionStateBehaviour,
            JobScheduler jobScheduler) {
        this.storageReader = storageReader;
        this.commandCreationContext = commandCreationContext;
        this.dbmsRuntimeVersionProvider = dbmsRuntimeVersionProvider;
        this.kernelVersionProvider = kernelVersionProvider;
        this.binarySupportedKernelVersions = new BinarySupportedKernelVersions(config);
        this.storageLocks = storageLocks;
        this.schemaRead = schemaRead;
        this.accessModeProvider = accessModeProvider;
        this.token = token;
        this.kernelRead = kernelRead;
        this.ktx = ktx;
        this.updater = updater;
        this.cursors = cursors;
        this.ambientCursors = cursors.createAmbientCursors(memoryTracker);
        this.constraintIndexCreator = constraintIndexCreator;
        this.constraintSemantics = constraintSemantics;
        this.indexingService = indexingService;
        this.memoryTracker = memoryTracker;
        this.additionLockVerification = config.get(additional_lock_verification);
        this.alwaysUseLatestIndexProvider = config.get(GraphDatabaseInternalSettings.always_use_latest_index_provider);
        this.noPropUpdateOnSameValue = config.get(GraphDatabaseInternalSettings.no_property_update_on_identical_value);
        this.transactionStateBehaviour = transactionStateBehaviour;
        this.jobScheduler = jobScheduler;
        int indexWorkers = config.get(GraphDatabaseInternalSettings.index_population_workers);
        this.indexWorkers = indexWorkers == 0 ? Runtime.getRuntime().availableProcessors() : indexWorkers;
    }

    public void initialize(CursorContext cursorContext) {
        ambientCursors.initialize(cursorContext);
    }

    private <E extends Exception> long internalNodeCreate(
            NodeIdAllocator idAllocator, ThrowingLongConsumer<E> checkAfterLocked) throws E {
        ktx.securityAuthorizationHandler().assertAllowsCreateNode(ktx.securityContext(), token::labelGetName, null);
        ktx.assertOpen();
        TransactionState txState = ktx.txState();
        long nodeId = idAllocator.reserveNode();
        storageLocks.acquireExclusiveNodeLock(ktx.lockTracer(), nodeId);
        if (checkAfterLocked != null) {
            checkAfterLocked.accept(nodeId);
        }
        txState.nodeDoCreate(nodeId);
        return nodeId;
    }

    @Override
    public long nodeCreate() {
        return internalNodeCreate(commandCreationContext, null);
    }

    @SuppressWarnings("resource")
    private <E extends Exception> long internalNodeCreateWithLabels(
            NodeIdAllocator idAllocator, int[] labels, ThrowingLongConsumer<E> checkAfterLocked)
            throws E, ConstraintValidationException {
        if (labels == null || labels.length == 0) {
            return internalNodeCreate(idAllocator, checkAfterLocked);
        }
        ktx.securityAuthorizationHandler().assertAllowsCreateNode(ktx.securityContext(), token::labelGetName, labels);

        // We don't need to check the node for existence, like we do in nodeAddLabel, because we just created it.
        // We also don't need to check if the node already has some of the labels, because we know it has none.
        // And we don't need to take the exclusive lock on the node, because it was created in this transaction and
        // isn't visible to anyone else yet.
        ktx.assertOpen();
        long[] lockingIds = acquireSharedLabelLocks(labels);
        sharedTokenSchemaLock(ResourceType.LABEL);

        TransactionState txState = ktx.txState();
        long nodeId = idAllocator.reserveNode();
        storageLocks.acquireExclusiveNodeLock(ktx.lockTracer(), nodeId);
        if (checkAfterLocked != null) {
            checkAfterLocked.accept(nodeId);
        }
        txState.nodeDoCreate(nodeId);
        ambientCursors.localNodeCursor().single(nodeId, kernelRead, ktx, accessModeProvider);
        ambientCursors.localNodeCursor().next();
        int prevLabel = NO_SUCH_LABEL;
        for (long lockingId : lockingIds) {
            int label = (int) lockingId;
            if (label != prevLabel) // Filter out duplicates.
            {
                checkConstraintsAndAddLabelToNode(
                        nodeId, label, ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
                prevLabel = label;
            }
        }
        return nodeId;
    }

    @Override
    public long nodeCreateWithLabels(int[] labels) throws ConstraintValidationException {
        return internalNodeCreateWithLabels(commandCreationContext, labels, null);
    }

    private long lockingNodeUniqueIndexSeek(
            IndexReadSession index, NodeValueIndexCursor cursor, PropertyIndexQuery.ExactPredicate[] predicates)
            throws IndexNotApplicableKernelException, IndexBrokenKernelException, IndexNotFoundKernelException,
                    UniquePropertyValueValidationException {
        AccessMode accessMode = ktx.securityContext().mode();
        SchemaDescriptor schema = index.reference().schema();
        // if we are allowed to see everything, just do a normal lockingNodeUniqueIndexSeek
        if (accessMode.allowsTraverseAndReadAllMatchingNodeProperties(
                schema.getEntityTokenIds(), schema.getPropertyIds())) {
            return kernelRead.lockingNodeUniqueIndexSeek(index, cursor, predicates);
        } else {
            // There are nodes we cannot see due to RBAC, we must figure out if the node is really missing or
            // just hidden. We do that by giving us full privileges and checking access after the fact.
            long node;
            DefaultNodeValueIndexCursor internalCursor = (DefaultNodeValueIndexCursor) cursor;
            try (Revertable ignore = ktx.overrideWith(ktx.securityContext().withMode(StaticAccessMode.FULL))) {
                node = kernelRead.lockingNodeUniqueIndexSeek(index, internalCursor, predicates);
            }
            if (node != NO_SUCH_NODE && !internalCursor.canAccessEntityAndProperties(node, accessMode, false)) {
                throw nodeUniquePropertyViolation(index, predicates);
            } else {
                return node;
            }
        }
    }

    @Override
    public long uniqueNodeMerge(
            IndexReadSession index,
            NodeValueIndexCursor cursor,
            PropertyIndexQuery.ExactPredicate[] predicates,
            IntObjectMap<Value> onMatchProperties,
            IntSet onMatchLabels,
            IntObjectMap<Value> onCreateProperties,
            IntSet onCreateLabels,
            MutationCallback onMutation)
            throws KernelException {
        ktx.assertOpen();

        long node = lockingNodeUniqueIndexSeek(index, cursor, predicates);
        if (node == NO_SUCH_NODE) { // the node is not there, let's create one
            int[] labels = index.reference().schema().getEntityTokenIds();
            node = internalNodeCreateWithLabels(commandCreationContext, labels, null);
            int[] allPropertyKeys = new int[predicates.length];
            for (int i = 0; i < predicates.length; i++) {
                PropertyIndexQuery.ExactPredicate predicate = predicates[i];
                int propertyKey = predicate.propertyKeyId();
                allPropertyKeys[i] = propertyKey;
                Value value = predicate.value();
                // adding of new property
                ktx.securityAuthorizationHandler()
                        .assertAllowsSetProperty(
                                ktx.securityContext(), this::resolvePropertyKey, Labels.from(labels), propertyKey);
                boolean hasRelatedSchema = storageReader.hasRelatedSchema(labels, propertyKey, NODE);
                if (hasRelatedSchema) {
                    // We are holding an exclusive index lock, we just checked that there wasn't any matching node
                    // and have just created the node, so we can't violate any uniqueness constraints at this point.
                    int[] existingProperties = i == 0 ? EMPTY_INT_ARRAY : Arrays.copyOfRange(allPropertyKeys, 0, i);
                    updater.onPropertyAdd(
                            ambientCursors.localNodeCursor(),
                            ambientCursors.localPropertyCursor(),
                            labels,
                            propertyKey,
                            existingProperties,
                            value);
                }
                ktx.txState().nodeDoAddProperty(node, propertyKey, value);
            }
            int addedLabels = countLabelsNotOnNode(node, onCreateLabels);
            if (!onCreateProperties.isEmpty() || !onCreateLabels.isEmpty()) {
                // we could probably do a bit better here since we know the node was just created,
                // for example this will do singleNode again etc
                // The ON CREATE labels deliberately go through nodeApplyChanges rather than being folded into the
                // node creation above, so that they are authorized as SET LABEL rather than as CREATE NODE, matching
                // what a non-rewritten MERGE ... ON CREATE SET n:L would do.
                nodeApplyChanges(node, onCreateLabels, IntSets.immutable.empty(), onCreateProperties);
            }
            onMutation.onMutation(1, 0, labels.length + addedLabels, predicates.length + onCreateProperties.size());
            return node;
        } else { // the node was there, let's return it
            int addedLabels = countLabelsNotOnNode(node, onMatchLabels);
            if (!onMatchProperties.isEmpty() || !onMatchLabels.isEmpty()) {
                nodeApplyChanges(node, onMatchLabels, IntSets.immutable.empty(), onMatchProperties);
            }
            onMutation.onMutation(0, 0, addedLabels, onMatchProperties.size());
            return node;
        }
    }

    /**
     * Counts how many of {@code labels} the node does not already have, i.e. how many labels a subsequent
     * {@link #nodeApplyChanges} would actually add. Must be called before those changes are applied.
     */
    @SuppressWarnings("resource")
    private int countLabelsNotOnNode(long node, IntSet labels) throws EntityNotFoundException {
        if (labels.isEmpty()) {
            return 0;
        }
        singleNode(node);
        int[] existingLabels = ambientCursors.localNodeCursor().labels().all();
        int count = 0;
        IntIterator iterator = labels.intIterator();
        while (iterator.hasNext()) {
            if (!contains(existingLabels, iterator.next())) {
                count++;
            }
        }
        return count;
    }

    private long[] acquireSharedLabelLocks(int[] labels) {
        int labelCount = labels.length;
        long[] lockingIds = new long[labelCount];
        for (int i = 0; i < labelCount; i++) {
            lockingIds[i] = labels[i];
        }
        Arrays.sort(lockingIds); // Sort to ensure labels are locked and assigned in order.
        ktx.lockClient().acquireShared(ktx.lockTracer(), ResourceType.LABEL, lockingIds);
        return lockingIds;
    }

    @Override
    public boolean nodeDelete(long node) {
        ktx.assertOpen();
        return nodeDelete(node, true);
    }

    @Override
    public int nodeDetachDelete(long nodeId) {
        ktx.assertOpen();
        storageLocks.acquireNodeDeletionLock(ktx.txState(), ktx.lockTracer(), nodeId);
        NodeCursor nodeCursor = ktx.ambientNodeCursor();
        ktx.dataRead().singleNode(nodeId, nodeCursor);
        int deletedRelationships = 0;
        if (nodeCursor.next()) {
            try (RelationshipTraversalCursor rels =
                    RelationshipSelections.allCursor(ktx.cursors(), nodeCursor, null, ktx.cursorContext())) {
                while (rels.next()) {
                    long relationshipReference = rels.relationshipReference();
                    boolean deleted = relationshipDelete(relationshipReference);
                    if (additionLockVerification && !deleted) {
                        throw InternalException.internalError(
                                getClass().getSimpleName(),
                                "Relationship chain modified even when node delete lock was held: " + rels);
                    }
                    deletedRelationships++;
                }
            }
        }

        // we are already holding the lock
        nodeDelete(nodeId, false);
        return deletedRelationships;
    }

    private <E extends Exception> long internalRelationshipCreate(
            RelationshipIdAllocator idAllocator,
            long sourceNode,
            int relationshipType,
            long targetNode,
            ThrowingLongConsumer<E> checkAfterLocked)
            throws E, EntityNotFoundException {
        // We have seen a case where a relationship of type -1 has been 'created' resulting in a
        // relationship group of type 65535 but no relationship (because there is a guard for that
        // for some reason). Throwing here in the hopes of getting to the bottom of how this can ever happen
        if (relationshipType < 0) {
            throw InternalException.internalError(
                    getClass().getSimpleName(),
                    "Tried to create relationship with invalid type '%d' between nodes with ids '%d' and '%d'"
                            .formatted(relationshipType, sourceNode, targetNode));
        }

        ktx.securityAuthorizationHandler()
                .assertAllowsCreateRelationship(
                        ktx.securityContext(), token::relationshipTypeGetName, relationshipType);
        ktx.assertOpen();

        sharedSchemaLock(ResourceType.RELATIONSHIP_TYPE, relationshipType);
        sharedTokenSchemaLock(ResourceType.RELATIONSHIP_TYPE);
        TransactionState txState = ktx.txState();
        boolean sourceNodeAddedInThisBatch = txState.nodeIsAddedInThisBatch(sourceNode);
        boolean targetNodeAddedInTx =
                sourceNode == targetNode ? sourceNodeAddedInThisBatch : txState.nodeIsAddedInThisBatch(targetNode);
        storageLocks.acquireRelationshipCreationLock(
                ktx.lockTracer(), sourceNode, targetNode, sourceNodeAddedInThisBatch, targetNodeAddedInTx);
        if (!sourceNodeAddedInThisBatch) {
            assertNodeExists(sourceNode);
        }
        if (targetNode != sourceNode && !targetNodeAddedInTx) {
            assertNodeExists(targetNode);
        }

        long id = idAllocator.reserveRelationship(
                sourceNode, targetNode, relationshipType, sourceNodeAddedInThisBatch, targetNodeAddedInTx);
        storageLocks.acquireExclusiveRelationshipLock(ktx.lockTracer(), id);
        if (checkAfterLocked != null) {
            checkAfterLocked.accept(id);
        }

        txState.relationshipDoCreate(id, relationshipType, sourceNode, targetNode);
        return id;
    }

    @Override
    public long relationshipCreate(long sourceNode, int relationshipType, long targetNode)
            throws EntityNotFoundException {
        return internalRelationshipCreate(commandCreationContext, sourceNode, relationshipType, targetNode, null);
    }

    @Override
    @SuppressWarnings("resource")
    public boolean relationshipDelete(long relationship) {
        ktx.assertOpen();
        TransactionState txState = ktx.txState();
        boolean relationshipIsAddedInThisBatch = txState.relationshipIsAddedInThisBatch(relationship);
        if (relationshipIsAddedInThisBatch) {
            try {
                singleRelationship(relationship);
            } catch (EntityNotFoundException e) {
                throw InternalException.internalError(
                        getClass().getSimpleName(),
                        "Relationship " + relationship
                                + " was created in this transaction, but was not found when deleting it");
            }
            updater.onDelete(ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor());
            txState.relationshipDoDeleteAddedInThisBatch(relationship);
            return true;
        }

        kernelRead.singleRelationship(relationship, ambientCursors.localRelationshipCursor()); // tx-state aware

        if (!ambientCursors.localRelationshipCursor().next()) {
            return false;
        }
        sharedSchemaLock(
                ResourceType.RELATIONSHIP_TYPE,
                ambientCursors.localRelationshipCursor().type());
        sharedTokenSchemaLock(ResourceType.RELATIONSHIP_TYPE);
        long sourceNode = ambientCursors.localRelationshipCursor().sourceNodeReference();
        long targetNode = ambientCursors.localRelationshipCursor().targetNodeReference();
        boolean sourceNodeAddedInBatch = txState.nodeIsAddedInThisBatch(sourceNode);
        boolean targetNodeAddedInBatch = txState.nodeIsAddedInThisBatch(targetNode);
        storageLocks.acquireRelationshipDeletionLock(
                ktx.lockTracer(),
                sourceNode,
                targetNode,
                relationship,
                relationshipIsAddedInThisBatch,
                sourceNodeAddedInBatch,
                targetNodeAddedInBatch);

        if (!kernelRead.relationshipExists(relationship)) {
            return false;
        }

        ktx.securityAuthorizationHandler()
                .assertAllowsDeleteRelationship(
                        ktx.securityContext(),
                        token::relationshipTypeGetName,
                        ambientCursors.localRelationshipCursor().type());
        updater.onDelete(ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor());
        txState.relationshipDoDelete(
                relationship, ambientCursors.localRelationshipCursor().type(), sourceNode, targetNode);
        return true;
    }

    @Override
    public MutatingEntityCursor relationshipMergeInto(
            NodeCursor nodeCursor,
            RelationshipTraversalCursor traversalCursor,
            PropertyCursor propertyCursor,
            long leftNode,
            int type,
            Direction direction,
            long rightNode,
            IntObjectMap<Value> onMatchProperties,
            IntObjectMap<Value> onCreateProperties)
            throws EntityNotFoundException {
        ktx.assertOpen();
        Preconditions.checkArgument(
                ktx.storageEngineCharacteristics().supportsFastExpandInto(),
                "Should only ever be called when running on block format");
        long sourceNode = leftNode;
        long targetNode = rightNode;
        RelationshipSelection selection = selection(type, direction);
        if (ktx.hasTxStateWithChanges()) {
            RelationshipSelection reversedSelection = selection(type, direction.reverse());
            long leftDegree = ktx.txState().calculateDegreeInTxState(leftNode, selection);
            long rightDegree = ktx.txState().calculateDegreeInTxState(rightNode, reversedSelection);
            if (leftDegree > rightDegree) {
                sourceNode = rightNode;
                targetNode = leftNode;
                selection = reversedSelection;
            }
        }
        singleNode(sourceNode, nodeCursor);
        nodeCursor.relationshipsTo(traversalCursor, selection, targetNode);
        return new MutatingRelationshipCursor(
                nodeCursor,
                traversalCursor,
                propertyCursor,
                targetNode,
                leftNode,
                type,
                direction,
                rightNode,
                selection,
                onMatchProperties,
                onCreateProperties);
    }

    @Override
    public void lockForRelationshipMerge(long nodeA, long nodeB) {
        ktx.assertOpen();
        if (ktx.storageEngineCharacteristics().isMultiVersioned()) {
            ktx.txState().nodesDoLockIfBothDense(nodeA, nodeB);
        } else {
            storageLocks.acquireExclusiveNodeLock(ktx.lockTracer(), Math.min(nodeA, nodeB), Math.max(nodeA, nodeB));
        }
    }

    private final class MutatingRelationshipCursor implements MutatingEntityCursor {
        private final NodeCursor nodeCursor;
        private final RelationshipTraversalCursor traversalCursor;
        private final PropertyCursor propertyCursor;
        private final long targetNode;
        private final long leftNode;
        private final int type;
        private final Direction direction;
        private final long rightNode;
        private final RelationshipSelection selection;
        private final IntObjectMap<Value> onMatchProperties;
        private final IntObjectMap<Value> onCreateProperties;
        private State state = State.FIRST;
        private long createdRelationship = NO_SUCH_RELATIONSHIP;

        private MutatingRelationshipCursor(
                NodeCursor nodeCursor,
                RelationshipTraversalCursor traversalCursor,
                PropertyCursor propertyCursor,
                long targetNode,
                long leftNode,
                int type,
                Direction direction,
                long rightNode,
                RelationshipSelection selection,
                IntObjectMap<Value> onMatchProperties,
                IntObjectMap<Value> onCreateProperties) {
            this.nodeCursor = nodeCursor;
            this.targetNode = targetNode;
            this.leftNode = leftNode;
            this.type = type;
            this.direction = direction;
            this.rightNode = rightNode;
            this.traversalCursor = traversalCursor;
            this.propertyCursor = propertyCursor;
            this.selection = selection;
            this.onMatchProperties = onMatchProperties;
            this.onCreateProperties = onCreateProperties;
        }

        private enum State {
            FIRST,
            SCANNING,
            CREATED
        }

        @Override
        public long reference() {
            if (createdRelationship == StatementConstants.NO_SUCH_RELATIONSHIP) {
                return traversalCursor.relationshipReference();
            } else {
                return createdRelationship;
            }
        }

        @Override
        public boolean next(MutationCallback mutationCallback) {
            return switch (state) {
                case FIRST -> {
                    boolean result = traversalCursor.next();
                    if (result) {
                        state = State.SCANNING;
                        onMatch(mutationCallback, true);
                    } else {
                        result = lockAndReRead();
                        if (!result) {
                            createdRelationship = createRelationship(mutationCallback);
                            state = State.CREATED;
                        } else {
                            onMatch(mutationCallback, false);
                            state = State.SCANNING;
                        }
                    }
                    yield true;
                }
                case SCANNING -> {
                    boolean result = traversalCursor.next();
                    if (result) {
                        onMatch(mutationCallback, true);
                    }
                    yield result;
                }
                case CREATED -> false;
            };
        }

        private boolean lockAndReRead() {
            lockForRelationshipMerge(leftNode, rightNode);
            nodeCursor.relationshipsTo(traversalCursor, selection, targetNode);
            return traversalCursor.next();
        }

        private long createRelationship(MutationCallback mutationCallback) {
            try {
                long source;
                long target;
                if (direction == Direction.INCOMING) {
                    source = rightNode;
                    target = leftNode;
                } else {
                    source = leftNode;
                    target = rightNode;
                }
                long newId = internalRelationshipCreate(commandCreationContext, source, type, target, null);

                RichIterable<IntObjectPair<Value>> propertiesKeyValueView = onCreateProperties.keyValuesView();
                for (IntObjectPair<Value> property : propertiesKeyValueView) {
                    int key = property.getOne();
                    Value value = property.getTwo();
                    // we can ignore NO_VALUES, since removing a property on a newly created relationship is a no op
                    if (value != NO_VALUE) {
                        ktx.securityAuthorizationHandler()
                                .assertAllowsSetProperty(
                                        ktx.securityContext(), Operations.this::resolvePropertyKey, type, key);
                        ktx.txState().relationshipDoAddProperty(newId, type, source, target, key, value);
                        boolean hasRelatedSchema = storageReader.hasRelatedSchema(new int[] {type}, key, RELATIONSHIP);
                        if (hasRelatedSchema) {
                            updater.onPropertyAdd(traversalCursor, propertyCursor, type, key, EMPTY_INT_ARRAY, value);
                        }
                    }
                }
                mutationCallback.onMutation(0, 1, 0, onCreateProperties.size());
                return newId;
            } catch (EntityNotFoundException e) {
                throw createEntityNotFoundException(e, e.getUserMessage(token));
            }
        }

        private void onMatch(MutationCallback mutationCallback, boolean checkRelationshipExistence) {
            if (onMatchProperties.isEmpty()) {
                mutationCallback.onMutation(0, 0, 0, 0);
                return;
            }
            // lock
            acquireExclusiveRelationshipLock(traversalCursor.relationshipReference());
            if (checkRelationshipExistence && !kernelRead.relationshipExists(traversalCursor.relationshipReference())) {
                // Relationship is no longer there, at this point the expected Cypher behaviour is just to ignore
                // and don't try to mutate the relationship. This means we may come out of a merge with 0 relationships.
                return;
            }
            mutationCallback.onMutation(0, 0, 0, onMatchProperties.size());
            try {
                internalRelationshipApply(traversalCursor, propertyCursor, onMatchProperties);
            } catch (ConstraintValidationException e) {
                throw new ConstraintViolationException(e, e.getUserMessage(token), e);
            }
        }
    }

    @Override
    @SuppressWarnings("resource")
    public boolean nodeAddLabel(long node, int nodeLabel)
            throws EntityNotFoundException, ConstraintValidationException {
        ktx.assertOpen();
        sharedSchemaLock(ResourceType.LABEL, nodeLabel);
        sharedTokenSchemaLock(ResourceType.LABEL);
        acquireExclusiveNodeLock(node);
        storageLocks.acquireNodeLabelChangeLock(ktx.lockTracer(), node, nodeLabel);

        singleNode(node);

        if (ambientCursors.localNodeCursor().hasLabel(nodeLabel)) {
            // label already there, nothing to do
            return false;
        }
        IntSet removed = ktx.txState().nodeStateLabelDiffSets(node).getRemoved();
        if (!removed.contains(nodeLabel)) {
            ktx.securityAuthorizationHandler()
                    .assertAllowsSetLabel(ktx.securityContext(), token::labelGetName, nodeLabel);
        }

        checkConstraintsAndAddLabelToNode(
                node, nodeLabel, ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
        return true;
    }

    private void checkConstraintsAndAddLabelToNode(
            long node, int nodeLabel, NodeCursor nodeCursor, PropertyCursor propertyCursor)
            throws UniquePropertyValueValidationException, UnableToValidateConstraintException {
        Collection<IndexDescriptor> indexes =
                checkConstraintsAndGetIndexes(node, nodeLabel, nodeCursor, propertyCursor);
        ktx.txState().nodeDoAddLabel(nodeLabel, node);
        updater.onLabelChange(nodeCursor, propertyCursor, ADDED_LABEL, nodeLabel, indexes);
    }

    private Collection<IndexDescriptor> checkConstraintsAndGetIndexes(
            long node, int nodeLabel, NodeCursor nodeCursor, PropertyCursor propertyCursor)
            throws UniquePropertyValueValidationException, UnableToValidateConstraintException {
        if (storageReader.hasRelatedSchema(nodeLabel, NODE)) {
            // Load the property key id list for this node. We may need it for constraint validation if there are any
            // related constraints,
            // but regardless we need it for tx state updating
            int[] existingPropertyKeyIds = loadSortedNodePropertyKeyList(nodeCursor, propertyCursor);

            // Check so that we are not breaking uniqueness constraints
            // We do this by checking if there is an existing node in the index that
            // with the same label and property combination.
            if (existingPropertyKeyIds.length > 0) {
                Collection<IndexDescriptor> indexes =
                        storageReader.valueIndexesGetRelated(new int[] {nodeLabel}, existingPropertyKeyIds, NODE);
                for (IndexDescriptor index : indexes) {
                    if (index.isUnique()) {
                        PropertyIndexQuery.ExactPredicate[] propertyValues =
                                getAllPropertyValues(nodeCursor, index.schema(), NO_SUCH_PROPERTY_KEY, NO_VALUE);
                        if (propertyValues != null) {
                            validateNoExistingNodeWithExactValues(
                                    (UniquenessConstraintDescriptor)
                                            storageReader.constraintGetForName(index.getName()),
                                    index,
                                    propertyValues,
                                    node);
                        }
                    }
                }

                return indexes;
            }
        }

        return Collections.emptyList();
    }

    private static int[] loadSortedNodePropertyKeyList(NodeCursor nodeCursor, PropertyCursor propertyCursor) {
        nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTY_KEYS);
        return doLoadSortedPropertyKeyListAndSingleValue(propertyCursor, NO_TOKEN)
                .propertyKeyIds();
    }

    private static int[] loadSortedRelationshipPropertyKeyList(
            RelationshipCursor relationshipCursor, PropertyCursor propertyCursor) {
        relationshipCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTY_KEYS);
        return doLoadSortedPropertyKeyListAndSingleValue(propertyCursor, NO_TOKEN)
                .propertyKeyIds();
    }

    private record LoadResult(int[] propertyKeyIds, Value propertyValue) {}

    private static LoadResult loadSortedNodePropertyKeyListAndSingleValue(
            NodeCursor nodeCursor, PropertyCursor propertyCursor, int propKeyToFetchValueFor) {
        nodeCursor.properties(
                propertyCursor, PropertySelection.selection(i -> i == propKeyToFetchValueFor, (int[]) null));
        return doLoadSortedPropertyKeyListAndSingleValue(propertyCursor, propKeyToFetchValueFor);
    }

    private static LoadResult loadSortedRelationshipPropertyKeyListAndSingleValue(
            RelationshipCursor relationshipCursor, PropertyCursor propertyCursor, int propKeyToFetchValueFor) {
        relationshipCursor.properties(
                propertyCursor, PropertySelection.selection(i -> i == propKeyToFetchValueFor, (int[]) null));
        return doLoadSortedPropertyKeyListAndSingleValue(propertyCursor, propKeyToFetchValueFor);
    }

    private static LoadResult doLoadSortedPropertyKeyListAndSingleValue(
            PropertyCursor propertyCursor, int propKeyToFetchValueFor) {
        Value value = NO_VALUE;

        if (!propertyCursor.next()) {
            return new LoadResult(EMPTY_INT_ARRAY, value);
        }

        int[] propertyKeyIds = new int[4]; // just some arbitrary starting point, it grows on demand
        int cursor = 0;
        boolean isSorted = true;
        do {
            if (propertyCursor.propertyKey() == propKeyToFetchValueFor) {
                value = propertyCursor.propertyValue();
            }
            if (cursor == propertyKeyIds.length) {
                propertyKeyIds = Arrays.copyOf(propertyKeyIds, cursor * 2);
            }
            int key = propertyCursor.propertyKey();
            propertyKeyIds[cursor] = key;
            if (cursor > 0 && key < propertyKeyIds[cursor - 1]) {
                isSorted = false;
            }
            cursor++;
        } while (propertyCursor.next());
        if (cursor != propertyKeyIds.length) {
            propertyKeyIds = Arrays.copyOf(propertyKeyIds, cursor);
        }
        if (!isSorted) {
            Arrays.sort(propertyKeyIds);
        }
        return new LoadResult(propertyKeyIds, value);
    }

    @SuppressWarnings("resource")
    private boolean nodeDelete(long node, boolean lock) {
        ktx.assertOpen();

        if (ktx.hasTxStateWithChanges()) {
            TransactionState state = ktx.txState();
            if (state.nodeIsAddedInThisBatch(node)) {
                try {
                    singleNode(node);
                } catch (EntityNotFoundException e) {
                    throw InternalException.internalError(
                            getClass().getSimpleName(),
                            "Node " + node
                                    + " was created in this transaction, but was not found when it was about to be deleted");
                }
                updater.onDelete(ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
                state.nodeDoDelete(node);
                return true;
            }
            if (state.nodeIsDeletedInThisBatch(node)) {
                // already deleted
                return false;
            }
        }

        if (lock) {
            storageLocks.acquireNodeDeletionLock(ktx.txState(), ktx.lockTracer(), node);
        }

        kernelRead.singleNode(node, ambientCursors.localNodeCursor());
        if (ambientCursors.localNodeCursor().next()) {
            acquireSharedNodeLabelLocks();
            sharedTokenSchemaLock(ResourceType.LABEL);

            ktx.securityAuthorizationHandler()
                    .assertAllowsDeleteNode(
                            ktx.securityContext(), token::labelGetName, ambientCursors.localNodeCursor()::labels);
            updater.onDelete(ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
            ktx.txState().nodeDoDelete(node);
            return true;
        }

        // tried to delete node that does not exist
        return false;
    }

    /**
     * Assuming that the nodeCursor has been initialized to the node that labels are retrieved from
     */
    @SuppressWarnings("resource")
    private int[] acquireSharedNodeLabelLocks() {
        int[] labels = ambientCursors.localNodeCursor().labels().all();
        acquireSharedLabelLocks(labels);
        return labels;
    }

    /**
     * Assuming that the relationshipCursor has been initialized to the relationship that the type is retrieved from
     */
    private int acquireSharedRelationshipTypeLock() {
        return acquireSharedRelationshipTypeLock(ambientCursors.localRelationshipCursor());
    }

    private int acquireSharedRelationshipTypeLock(RelationshipCursor relationshipCursor) {
        int relType = relationshipCursor.type();
        ktx.lockClient().acquireShared(ktx.lockTracer(), ResourceType.RELATIONSHIP_TYPE, relType);
        return relType;
    }

    private void singleNode(long node) throws EntityNotFoundException {
        singleNode(node, ambientCursors.localNodeCursor());
    }

    private void singleNode(long node, NodeCursor nodeCursor) throws EntityNotFoundException {
        kernelRead.singleNode(node, nodeCursor);
        if (!nodeCursor.next()) {
            throw EntityNotFoundException.internalError(
                    this.getClass().getSimpleName(),
                    NODE,
                    ktx.internalTransaction().elementIdMapper().nodeElementId(node));
        }
    }

    @SuppressWarnings("resource")
    private void singleRelationship(long relationship) throws EntityNotFoundException {
        kernelRead.singleRelationship(relationship, ambientCursors.localRelationshipCursor());
        if (!ambientCursors.localRelationshipCursor().next()) {
            throw EntityNotFoundException.internalError(
                    this.getClass().getSimpleName(),
                    RELATIONSHIP,
                    ktx.internalTransaction().elementIdMapper().relationshipElementId(relationship));
        }
    }

    /**
     * Fetch the property values for all properties in schema for a given entity. Return these as an exact predicate
     * array. This is run with no security check.
     */
    @SuppressWarnings("resource")
    private PropertyIndexQuery.ExactPredicate[] getAllPropertyValues(
            EntityCursor cursor, SchemaDescriptor schema, int changedPropertyKeyId, Value changedValue) {
        int[] schemaPropertyIds = schema.getPropertyIds();
        PropertyIndexQuery.ExactPredicate[] values = new PropertyIndexQuery.ExactPredicate[schemaPropertyIds.length];

        int nMatched = 0;

        // This is true if we are adding a property
        if (changedPropertyKeyId != NO_SUCH_PROPERTY_KEY) {
            int k = indexOf(schemaPropertyIds, changedPropertyKeyId);
            if (k >= 0) {
                values[k] = PropertyIndexQuery.exact(changedPropertyKeyId, changedValue);
                nMatched++;
            }
        }

        // Only read properties if we're missing some.
        if (nMatched < values.length) {
            cursor.properties(ambientCursors.localPropertyCursor(), PropertySelection.selection(schemaPropertyIds));
            while (ambientCursors.localPropertyCursor().next()) {
                int entityPropertyId = ambientCursors.localPropertyCursor().propertyKey();
                int k = indexOf(schemaPropertyIds, entityPropertyId);
                if (k >= 0 && values[k] == null) {
                    if (entityPropertyId != NO_SUCH_PROPERTY_KEY) {
                        values[k] = PropertyIndexQuery.exact(
                                entityPropertyId,
                                ambientCursors.localPropertyCursor().propertyValue());
                    }
                    nMatched++;
                }
            }
        }

        if (nMatched < values.length) {
            return null;
        }
        return values;
    }

    /**
     * Fetch the property values for all properties in schema for a given entity. Return these as an exact predicate
     * array. This is run with no security check.
     */
    @SuppressWarnings("resource")
    private PropertyIndexQuery.ExactPredicate[] getAllPropertyValues(
            EntityCursor cursor, SchemaDescriptor schema, IntObjectMap<Value> changedProperties) {
        int[] schemaPropertyIds = schema.getPropertyIds();
        PropertyIndexQuery.ExactPredicate[] values = new PropertyIndexQuery.ExactPredicate[schemaPropertyIds.length];

        int nMatched = 0;
        cursor.properties(ambientCursors.localPropertyCursor(), PropertySelection.selection(schemaPropertyIds));
        while (ambientCursors.localPropertyCursor().next()) {
            int entityPropertyId = ambientCursors.localPropertyCursor().propertyKey();
            int k = indexOf(schemaPropertyIds, entityPropertyId);
            if (k >= 0) {
                if (entityPropertyId != NO_SUCH_PROPERTY_KEY) {
                    values[k] = PropertyIndexQuery.exact(
                            entityPropertyId,
                            ambientCursors.localPropertyCursor().propertyValue());
                }
                nMatched++;
            }
        }

        // This is true if we are adding a property
        for (IntObjectPair<Value> changedProperty : changedProperties.keyValuesView()) {
            int changedPropertyKeyId = changedProperty.getOne();
            if (changedPropertyKeyId != NO_SUCH_PROPERTY_KEY) {
                int k = indexOf(schemaPropertyIds, changedPropertyKeyId);
                if (k >= 0) {
                    values[k] = PropertyIndexQuery.exact(changedPropertyKeyId, changedProperty.getTwo());
                    nMatched++;
                }
            }
        }

        if (nMatched < values.length) {
            return null;
        }
        return values;
    }

    /**
     * Check so that there is not an existing node with the exact match of label and property
     */
    private void validateNoExistingNodeWithExactValues(
            IndexBackedConstraintDescriptor constraint,
            IndexDescriptor index,
            PropertyIndexQuery.ExactPredicate[] propertyValues,
            long modifiedNode)
            throws UniquePropertyValueValidationException, UnableToValidateConstraintException {
        if (constraint == null || index == null) {
            return;
        }

        long existingNodeId = NO_SUCH_NODE;
        // we need to create unbounded context that shares the page cache cursors but have unlimited visibility to see
        // all
        // existing data even from non visible transactions
        CursorContext unboundedRelatedContext = ktx.cursorContext().createUnboundedRelatedContext();
        try (Revertable ignore = ktx.overrideWith(ktx.securityContext().withMode(StaticAccessMode.FULL));
                NodeValueIndexCursor valueCursor =
                        cursors.allocateNodeValueIndexCursor(unboundedRelatedContext, memoryTracker)) {
            assertOnlineAndLock(constraint, index, propertyValues);

            ((KernelRead) ktx.dataRead())
                    .indexSeekForExactProperty(
                            (EntityIndexSeekClient) valueCursor, unboundedRelatedContext, index, propertyValues);

            while (valueCursor.next()) {
                if (valueCursor.nodeReference() != modifiedNode) {
                    existingNodeId = valueCursor.nodeReference();
                    break;
                }
            }

        } catch (IndexNotFoundKernelException | IndexBrokenKernelException | IndexNotApplicableKernelException e) {
            throw UnableToValidateConstraintException.unableToValidateConstraintException(constraint, e, token);
        }

        if (existingNodeId != NO_SUCH_NODE) {
            int[] propertyKeys = getPropertyIds(propertyValues);
            // For nodes, we can grant read access based on property key AND values, so we need to check if we can read
            // all the properties with security context aware cursors
            boolean allowsReadAllProperties = false;
            try (DefaultNodeCursor nodeCursor = cursors.allocateNodeCursor(unboundedRelatedContext, memoryTracker);
                    PropertyCursor propertyCursor =
                            cursors.allocatePropertyCursor(unboundedRelatedContext, memoryTracker)) {
                nodeCursor.single(existingNodeId, kernelRead, ktx, accessModeProvider);
                // First check if the current access mode can read the node
                if (nodeCursor.next()) {
                    nodeCursor.properties(propertyCursor, PropertySelection.selection(propertyKeys));
                    // can we read all properties that the index has from the node
                    int nPropertiesRead = 0;
                    while (propertyCursor.next()) {
                        nPropertiesRead++;
                    }
                    if (nPropertiesRead == propertyKeys.length) {
                        allowsReadAllProperties = true;
                    }
                }
            }

            throw UniquePropertyValueValidationException.propertyUniquenessViolation(
                    constraint,
                    VALIDATION,
                    IndexEntryConflictException.indexEntryConflict(
                            index.schema(),
                            allowsReadAllProperties ? existingNodeId : NO_SUCH_NODE,
                            NO_SUCH_NODE,
                            token,
                            PropertyIndexQuery.asValueTuple(propertyValues)),
                    token);
        }
    }

    private static int[] getPropertyIds(PropertyIndexQuery[] queries) {
        int[] propertyIds = new int[queries.length];
        for (int i = 0; i < queries.length; i++) {
            propertyIds[i] = queries[i].propertyKeyId();
        }
        return propertyIds;
    }

    private void assertOnlineAndLock(
            IndexBackedConstraintDescriptor constraint,
            IndexDescriptor index,
            PropertyIndexQuery.ExactPredicate[] propertyValues)
            throws IndexNotFoundKernelException, IndexBrokenKernelException, UnableToValidateConstraintException {
        assertIndexOnline(index);
        SchemaDescriptor schema = index.schema();
        int[] entityTokenIds = schema.getEntityTokenIds();
        if (entityTokenIds.length != 1) {
            throw UnableToValidateConstraintException.unableToValidateConstraintException(
                    constraint,
                    new AssertionError(format(
                            "Constraint indexes are not expected to be multi-token indexes, "
                                    + "but the constraint %s was referencing an index with the following schema: %s.",
                            constraint.userDescription(token), schema.userDescription(token))),
                    token);
        }

        // Take a big fat lock, and check for existing entity in index
        ktx.lockClient()
                .acquireExclusive(
                        ktx.lockTracer(), INDEX_ENTRY, indexEntryResourceId(entityTokenIds[0], propertyValues));
    }

    /**
     * Check so that there is not an existing relationship with the exact match of type and property
     */
    private void validateNoExistingRelWithExactValues(
            IndexBackedConstraintDescriptor constraint,
            IndexDescriptor index,
            PropertyIndexQuery.ExactPredicate[] propertyValues,
            long modifiedRel)
            throws UniquePropertyValueValidationException, UnableToValidateConstraintException {
        if (constraint == null || index == null) {
            return;
        }
        long existingRelationshipId = NO_SUCH_RELATIONSHIP;
        // we need to create unbounded context that shares the page cache cursors but have unlimited visibility to see
        // all
        // existing data even from non visible transactions
        CursorContext unboundedRelatedContext = ktx.cursorContext().createUnboundedRelatedContext();
        try (Revertable r = ktx.overrideWith(ktx.securityContext().withMode(StaticAccessMode.FULL));
                RelationshipValueIndexCursor valueCursor =
                        cursors.allocateRelationshipValueIndexCursor(unboundedRelatedContext, memoryTracker)) {
            assertOnlineAndLock(constraint, index, propertyValues);

            ((KernelRead) ktx.dataRead())
                    .indexSeekForExactProperty(
                            (EntityIndexSeekClient) valueCursor, unboundedRelatedContext, index, propertyValues);

            while (valueCursor.next()) {
                if (valueCursor.relationshipReference() != modifiedRel) {
                    existingRelationshipId = valueCursor.relationshipReference();
                    break;
                }
            }

        } catch (IndexNotFoundKernelException | IndexBrokenKernelException | IndexNotApplicableKernelException e) {
            throw UnableToValidateConstraintException.unableToValidateConstraintException(constraint, e, token);
        }

        if (existingRelationshipId != NO_SUCH_RELATIONSHIP) {
            int[] propertyKeys = getPropertyIds(propertyValues);
            boolean allowsReadAllProperties = false;
            try (DefaultRelationshipScanCursor relCursor = (DefaultRelationshipScanCursor)
                            cursors.allocateRelationshipScanCursor(unboundedRelatedContext, memoryTracker);
                    PropertyCursor propertyCursor =
                            cursors.allocatePropertyCursor(unboundedRelatedContext, memoryTracker)) {
                relCursor.single(existingRelationshipId, kernelRead, ktx, accessModeProvider);
                //  First check if the current access mode can read the relationship
                if (relCursor.next()) {
                    relCursor.properties(propertyCursor, PropertySelection.selection(propertyKeys));
                    // can we read all properties that the index has from the relationship
                    int nPropertiesRead = 0;
                    while (propertyCursor.next()) {
                        nPropertiesRead++;
                    }
                    if (nPropertiesRead == propertyKeys.length) {
                        allowsReadAllProperties = true;
                    }
                }
            }

            throw UniquePropertyValueValidationException.propertyUniquenessViolation(
                    constraint,
                    VALIDATION,
                    IndexEntryConflictException.indexEntryConflict(
                            index.schema(),
                            allowsReadAllProperties ? existingRelationshipId : NO_SUCH_RELATIONSHIP,
                            NO_SUCH_RELATIONSHIP,
                            token,
                            PropertyIndexQuery.asValueTuple(propertyValues)),
                    token);
        }
    }

    private void assertIndexOnline(IndexDescriptor descriptor)
            throws IndexNotFoundKernelException, IndexBrokenKernelException {
        if (schemaRead.indexGetState(descriptor) != InternalIndexState.ONLINE) {
            throw IndexBrokenKernelException.indexBroken(descriptor.getName(), schemaRead.indexGetFailure(descriptor));
        }
    }

    @Override
    @SuppressWarnings("resource")
    public boolean nodeRemoveLabel(long node, int labelId) throws EntityNotFoundException {
        acquireExclusiveNodeLock(node);
        storageLocks.acquireNodeLabelChangeLock(ktx.lockTracer(), node, labelId);
        ktx.assertOpen();
        singleNode(node);

        if (!ambientCursors.localNodeCursor().hasLabel(labelId)) {
            // the label wasn't there, nothing to do
            return false;
        }
        IntSet added = ktx.txState().nodeStateLabelDiffSets(node).getAdded();
        if (!added.contains(labelId)) {
            ktx.securityAuthorizationHandler()
                    .assertAllowsRemoveLabel(ktx.securityContext(), token::labelGetName, labelId);
        }

        sharedSchemaLock(ResourceType.LABEL, labelId);
        sharedTokenSchemaLock(ResourceType.LABEL);
        ktx.txState().nodeDoRemoveLabel(labelId, node);
        if (storageReader.hasRelatedSchema(labelId, NODE)) {
            int[] existingPropertyKeyIds = loadSortedNodePropertyKeyList(
                    ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
            updater.onLabelChange(
                    ambientCursors.localNodeCursor(),
                    ambientCursors.localPropertyCursor(),
                    REMOVED_LABEL,
                    labelId,
                    storageReader.valueIndexesGetRelated(new int[] {labelId}, existingPropertyKeyIds, NODE));
        }
        return true;
    }

    @Override
    @SuppressWarnings("resource")
    public void nodeSetProperty(long node, int propertyKey, Value value)
            throws EntityNotFoundException, ConstraintValidationException {
        assert value != NO_VALUE;
        acquireExclusiveNodeLock(node);
        ktx.assertOpen();
        singleNode(node);
        int[] labels = ambientCursors.localNodeCursor().labels().all();
        acquireSharedLabelLocks(labels);

        ktx.securityAuthorizationHandler()
                .assertAllowsSetProperty(
                        ktx.securityContext(), this::resolvePropertyKey, Labels.from(labels), propertyKey);

        LoadResult loadResult = null;
        if (noPropUpdateOnSameValue) {
            loadResult = loadSortedNodePropertyKeyListAndSingleValue(
                    ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor(), propertyKey);
            if (!propertyHasChanged(value, loadResult.propertyValue())) {
                return;
            }
        }

        if (storageReader.hasRelatedSchema(labels, propertyKey, NODE)) {
            if (loadResult == null) {
                loadResult = loadSortedNodePropertyKeyListAndSingleValue(
                        ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor(), propertyKey);
            }
            int[] existingPropertyKeyIds = loadResult.propertyKeyIds();
            Value existingValue = loadResult.propertyValue();

            if (propertyHasChanged(value, existingValue)) {
                checkUniquenessConstraints(node, propertyKey, value, labels, existingPropertyKeyIds);
            }

            if (existingValue == NO_VALUE) {
                updater.onPropertyAdd(
                        ambientCursors.localNodeCursor(),
                        ambientCursors.localPropertyCursor(),
                        labels,
                        propertyKey,
                        existingPropertyKeyIds,
                        value);
            } else {
                updater.onPropertyChange(
                        ambientCursors.localNodeCursor(),
                        ambientCursors.localPropertyCursor(),
                        labels,
                        propertyKey,
                        existingPropertyKeyIds,
                        existingValue,
                        value);
            }
        }
        ktx.txState().nodeDoAddProperty(node, propertyKey, value);
    }

    @Override
    @SuppressWarnings("resource")
    public void nodeApplyChanges(long node, IntSet addedLabels, IntSet removedLabels, IntObjectMap<Value> properties)
            throws EntityNotFoundException, ConstraintValidationException {
        // TODO there are some aspects that could be improved, e.g. index tx state updates are done per label/property
        // change and could
        //      benefit from being done more bulky on the whole change instead.

        assert intersect(addedLabels.toSortedArray(), removedLabels.toSortedArray()).length == 0;
        ktx.assertOpen();

        // lock
        if (!addedLabels.isEmpty() || !removedLabels.isEmpty()) {
            addedLabels.forEach(addedLabelId -> {
                sharedSchemaLock(ResourceType.LABEL, addedLabelId);
                storageLocks.acquireNodeLabelChangeLock(ktx.lockTracer(), node, addedLabelId);
            });
            removedLabels.forEach(removedLabelId -> {
                sharedSchemaLock(ResourceType.LABEL, removedLabelId);
                storageLocks.acquireNodeLabelChangeLock(ktx.lockTracer(), node, removedLabelId);
            });
            sharedTokenSchemaLock(ResourceType.LABEL);
        }
        acquireExclusiveNodeLock(node);
        singleNode(node);

        int[] existingLabels;
        MutableIntObjectMap<Value> existingValuesForChangedProperties = null;
        if (!properties.isEmpty()) {
            // read all affected property values in one go, to speed up changes below
            existingLabels = ambientCursors
                    .localNodeCursor()
                    .labelsAndProperties(
                            ambientCursors.localPropertyCursor(),
                            PropertySelection.selection(properties.keySet().toArray()))
                    .all();
            existingValuesForChangedProperties = IntObjectMaps.mutable.empty();
            while (ambientCursors.localPropertyCursor().next()) {
                existingValuesForChangedProperties.put(
                        ambientCursors.localPropertyCursor().propertyKey(),
                        ambientCursors.localPropertyCursor().propertyValue());
            }
        } else {
            existingLabels = ambientCursors.localNodeCursor().labels().all();
        }
        acquireSharedLabelLocks(existingLabels);

        // create a view of labels/properties as it will look after the changes would have been applied
        int[] labelsAfter = combineTokenIds(existingLabels, addedLabels, removedLabels);
        int[] existingPropertyKeyIds =
                loadSortedNodePropertyKeyList(ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
        MutableIntSet afterPropertyKeyIdsSet = IntSets.mutable.of(existingPropertyKeyIds);
        RichIterable<IntObjectPair<Value>> propertiesKeyValueView = properties.keyValuesView();
        MutableIntSet removedPropertyKeyIdsSet = null;
        MutableIntSet addedPropertyKeyIdsSet = null;
        // Only kept for checking uniqueness constraints:
        MutableIntSet changedPropertyKeyIdsSet = null;
        for (IntObjectPair<Value> property : propertiesKeyValueView) {
            int key = property.getOne();
            Value value = property.getTwo();
            if (value == NO_VALUE) {
                if (removedPropertyKeyIdsSet == null) {
                    removedPropertyKeyIdsSet = IntSets.mutable.empty();
                }
                removedPropertyKeyIdsSet.add(key);
                afterPropertyKeyIdsSet.remove(key);
            } else {
                afterPropertyKeyIdsSet.add(key);
                if (addedPropertyKeyIdsSet == null) {
                    addedPropertyKeyIdsSet = IntSets.mutable.empty();
                }
                addedPropertyKeyIdsSet.add(key);

                Value existingValue = existingValuesForChangedProperties.get(key);
                if (existingValue == null || propertyHasChanged(value, existingValue)) {
                    if (changedPropertyKeyIdsSet == null) {
                        changedPropertyKeyIdsSet = IntSets.mutable.empty();
                    }
                    changedPropertyKeyIdsSet.add(key);
                }
            }
        }
        int[] afterPropertyKeyIds = afterPropertyKeyIdsSet.toSortedArray();
        int[] addedPropertyKeyIds =
                addedPropertyKeyIdsSet != null ? addedPropertyKeyIdsSet.toSortedArray() : EMPTY_INT_ARRAY;
        int[] changedPropertyKeyIds =
                changedPropertyKeyIdsSet != null ? changedPropertyKeyIdsSet.toSortedArray() : EMPTY_INT_ARRAY;

        // Check uniqueness constraints for the added labels and _actually_ changed properties
        // TODO Due to previous assumptions around very specific use cases for the schema "get related" lookups and its
        // inherent accidental
        //  complexity we have to provide very specific argument to get it to do what we want it to do.
        //  The schema cache lookup methods should be revisited to naturally accomodate this new scenario.
        int[] uniquenessPropertiesCheck = addedLabels.isEmpty() ? changedPropertyKeyIds : afterPropertyKeyIds;
        Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                storageReader.uniquenessConstraintsGetRelated(
                        combineTokenIds(EMPTY_INT_ARRAY, addedLabels, IntSets.immutable.empty()),
                        labelsAfter,
                        uniquenessPropertiesCheck,
                        false,
                        NODE);
        SchemaMatcher.onMatchingSchema(
                uniquenessConstraints.iterator(),
                TokenConstants.ANY_PROPERTY_KEY,
                afterPropertyKeyIds,
                transactionStateBehaviour,
                constraint -> validateNoExistingNodeWithExactValues(
                        constraint,
                        storageReader.indexGetForName(constraint.getName()),
                        getAllPropertyValues(ambientCursors.localNodeCursor(), constraint.schema(), properties),
                        node));

        // remove labels
        if (!removedLabels.isEmpty()) {
            IntSet added = ktx.txState().nodeStateLabelDiffSets(node).getAdded();
            IntIterator removedLabelsIterator = removedLabels.intIterator();
            while (removedLabelsIterator.hasNext()) {
                int removedLabelId = removedLabelsIterator.next();
                if (!added.contains(removedLabelId)) {
                    ktx.securityAuthorizationHandler()
                            .assertAllowsRemoveLabel(ktx.securityContext(), token::labelGetName, removedLabelId);
                }
                if (contains(existingLabels, removedLabelId)) {
                    ktx.txState().nodeDoRemoveLabel(removedLabelId, node);
                    if (storageReader.hasRelatedSchema(removedLabelId, NODE)) {
                        updater.onLabelChange(
                                ambientCursors.localNodeCursor(),
                                ambientCursors.localPropertyCursor(),
                                REMOVED_LABEL,
                                removedLabelId,
                                storageReader.valueIndexesGetRelated(
                                        new int[] {removedLabelId}, existingPropertyKeyIds, NODE));
                    }
                }
            }
        }
        // remove properties
        if (removedPropertyKeyIdsSet != null) {
            int[] existingLabelsMinusRemovedArray = removedLabels.isEmpty()
                    ? existingLabels
                    : combineTokenIds(existingLabels, IntSets.immutable.empty(), removedLabels);
            TokenSet existingLabelsMinusRemoved = Labels.from(existingLabelsMinusRemovedArray);
            for (int key : removedPropertyKeyIdsSet.toArray()) {
                int existingPropertyKeyIdIndex = indexOf(existingPropertyKeyIds, key);
                if (existingPropertyKeyIdIndex >= 0) {
                    // removal of existing property
                    Value existingValue = existingValuesForChangedProperties.getIfAbsent(key, () -> NO_VALUE);
                    ktx.securityAuthorizationHandler()
                            .assertAllowsSetProperty(
                                    ktx.securityContext(), this::resolvePropertyKey, existingLabelsMinusRemoved, key);
                    ktx.txState().nodeDoRemoveProperty(node, key, k -> readNodeProperty(k) != NO_VALUE);
                    existingPropertyKeyIds = remove(existingPropertyKeyIds, existingPropertyKeyIdIndex);
                    if (storageReader.hasRelatedSchema(existingLabelsMinusRemovedArray, key, NODE)) {
                        updater.onPropertyRemove(
                                ambientCursors.localNodeCursor(),
                                ambientCursors.localPropertyCursor(),
                                existingLabelsMinusRemovedArray,
                                key,
                                existingPropertyKeyIds,
                                existingValue);
                    }
                }
            }
        }

        // add labels
        if (!addedLabels.isEmpty()) {
            IntIterator addedLabelsIterator = addedLabels.intIterator();
            while (addedLabelsIterator.hasNext()) {
                int addedLabelId = addedLabelsIterator.next();
                if (!contains(existingLabels, addedLabelId)) {
                    IntSet removed = ktx.txState().nodeStateLabelDiffSets(node).getRemoved();
                    if (!removed.contains(addedLabelId)) {
                        ktx.securityAuthorizationHandler()
                                .assertAllowsSetLabel(ktx.securityContext(), token::labelGetName, addedLabelId);
                    }
                    ktx.txState().nodeDoAddLabel(addedLabelId, node);
                    if (storageReader.hasRelatedSchema(addedLabelId, NODE)) {
                        updater.onLabelChange(
                                ambientCursors.localNodeCursor(),
                                ambientCursors.localPropertyCursor(),
                                ADDED_LABEL,
                                addedLabelId,
                                storageReader.valueIndexesGetRelated(
                                        new int[] {addedLabelId}, existingPropertyKeyIds, NODE));
                    }
                }
            }
        }
        // add/change properties
        if (addedPropertyKeyIdsSet != null) {
            Labels labelsAfterSet = Labels.from(labelsAfter);
            MutableIntSet existingPropertyKeyIdsBeforeChange = IntSets.mutable.of(existingPropertyKeyIds);
            for (int key : addedPropertyKeyIds) {
                ktx.securityAuthorizationHandler()
                        .assertAllowsSetProperty(ktx.securityContext(), this::resolvePropertyKey, labelsAfterSet, key);
                if (noPropUpdateOnSameValue
                        && (changedPropertyKeyIdsSet == null || !changedPropertyKeyIdsSet.contains(key))) {
                    continue;
                }
                Value value = properties.get(key);
                ktx.txState().nodeDoAddProperty(node, key, value);
                if (storageReader.hasRelatedSchema(labelsAfter, key, NODE)) {
                    Value existingValue = existingValuesForChangedProperties.getIfAbsent(key, () -> NO_VALUE);
                    if (existingValue == NO_VALUE) {
                        updater.onPropertyAdd(
                                ambientCursors.localNodeCursor(),
                                ambientCursors.localPropertyCursor(),
                                labelsAfter,
                                key,
                                existingPropertyKeyIdsBeforeChange.toSortedArray(),
                                value);
                    } else {
                        updater.onPropertyChange(
                                ambientCursors.localNodeCursor(),
                                ambientCursors.localPropertyCursor(),
                                labelsAfter,
                                key,
                                existingPropertyKeyIdsBeforeChange.toSortedArray(),
                                existingValue,
                                value);
                    }
                }
                existingPropertyKeyIdsBeforeChange.add(key);
            }
        }
    }

    @Override
    public void relationshipApplyChanges(long relationship, IntObjectMap<Value> properties)
            throws EntityNotFoundException, ConstraintValidationException {
        // TODO there are some aspects that could be improved, e.g. index tx state updates are done per property change
        // and could
        //      benefit from being done more bulky on the whole change instead.

        ktx.assertOpen();
        // lock
        acquireExclusiveRelationshipLock(relationship);
        if (properties.isEmpty()) {
            return;
        }
        singleRelationship(relationship);
        internalRelationshipApply(
                ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor(), properties);
    }

    private void internalRelationshipApply(
            RelationshipCursor relationshipCursor, PropertyCursor propertyCursor, IntObjectMap<Value> properties)
            throws ConstraintValidationException {
        // read all affected property values in one go, to speed up changes below
        long relationship = relationshipCursor.relationshipReference();
        int type = acquireSharedRelationshipTypeLock(relationshipCursor);

        MutableIntObjectMap<Value> existingValuesForChangedProperties = IntObjectMaps.mutable.empty();
        relationshipCursor.properties(
                propertyCursor, PropertySelection.selection(properties.keySet().toArray()));
        while (propertyCursor.next()) {
            existingValuesForChangedProperties.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
        }

        // create a view of properties as it will look after the changes would have been applied
        int[] existingPropertyKeyIds = loadSortedRelationshipPropertyKeyList(relationshipCursor, propertyCursor);
        MutableIntSet afterPropertyKeyIdsSet = IntSets.mutable.of(existingPropertyKeyIds);
        boolean hasPropertyRemovals = false;
        MutableIntSet addedPropertyKeyIdsSet = null;
        // Only kept for checking uniqueness constraints:
        MutableIntSet changedPropertyKeyIdsSet = null;
        RichIterable<IntObjectPair<Value>> propertiesKeyValueView = properties.keyValuesView();
        for (IntObjectPair<Value> property : propertiesKeyValueView) {
            int key = property.getOne();
            Value value = property.getTwo();
            if (value == NO_VALUE) {
                hasPropertyRemovals = true;
                afterPropertyKeyIdsSet.remove(key);
            } else {
                afterPropertyKeyIdsSet.add(key);
                if (addedPropertyKeyIdsSet == null) {
                    addedPropertyKeyIdsSet = IntSets.mutable.empty();
                }
                addedPropertyKeyIdsSet.add(key);

                Value existingValue = existingValuesForChangedProperties.get(key);
                if (existingValue == null || propertyHasChanged(value, existingValue)) {
                    if (changedPropertyKeyIdsSet == null) {
                        changedPropertyKeyIdsSet = IntSets.mutable.empty();
                    }
                    changedPropertyKeyIdsSet.add(key);
                }
            }
        }

        int[] addedPropertyKeyIds =
                addedPropertyKeyIdsSet != null ? addedPropertyKeyIdsSet.toSortedArray() : EMPTY_INT_ARRAY;

        // Check uniqueness constraints for the _actually_ changed properties
        if (changedPropertyKeyIdsSet != null) {
            int[] changedPropertyKeyIds = changedPropertyKeyIdsSet.toSortedArray();
            int[] afterPropertyKeyIds = afterPropertyKeyIdsSet.toSortedArray();

            Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                    storageReader.uniquenessConstraintsGetRelated(
                            new int[] {type}, changedPropertyKeyIds, RELATIONSHIP);
            SchemaMatcher.onMatchingSchema(
                    uniquenessConstraints.iterator(),
                    TokenConstants.ANY_PROPERTY_KEY,
                    afterPropertyKeyIds,
                    transactionStateBehaviour,
                    constraint -> validateNoExistingRelWithExactValues(
                            constraint,
                            storageReader.indexGetForName(constraint.getName()),
                            getAllPropertyValues(relationshipCursor, constraint.schema(), properties),
                            relationship));
        }

        // remove properties
        if (hasPropertyRemovals) {
            for (IntObjectPair<Value> property : propertiesKeyValueView) {
                int key = property.getOne();
                Value value = property.getTwo();
                if (value != NO_VALUE) {
                    continue;
                }
                int existingPropertyKeyIdIndex = indexOf(existingPropertyKeyIds, key);
                if (existingPropertyKeyIdIndex >= 0) {
                    // removal of existing property
                    Value existingValue = existingValuesForChangedProperties.getIfAbsent(key, () -> NO_VALUE);
                    ktx.securityAuthorizationHandler()
                            .assertAllowsSetProperty(ktx.securityContext(), this::resolvePropertyKey, type, key);
                    ktx.txState()
                            .relationshipDoRemoveProperty(
                                    relationship,
                                    type,
                                    relationshipCursor.sourceNodeReference(),
                                    relationshipCursor.targetNodeReference(),
                                    key,
                                    k -> readRelationshipProperty(k, relationshipCursor, propertyCursor) != NO_VALUE);
                    existingPropertyKeyIds = remove(existingPropertyKeyIds, existingPropertyKeyIdIndex);
                    if (storageReader.hasRelatedSchema(new int[] {type}, key, RELATIONSHIP)) {
                        updater.onPropertyRemove(
                                relationshipCursor, propertyCursor, type, key, existingPropertyKeyIds, existingValue);
                    }
                }
            }
        }

        // add/change properties
        if (addedPropertyKeyIdsSet != null) {
            MutableIntSet existingPropertyKeyIdsBeforeChange = IntSets.mutable.of(existingPropertyKeyIds);
            for (int key : addedPropertyKeyIds) {
                ktx.securityAuthorizationHandler()
                        .assertAllowsSetProperty(ktx.securityContext(), this::resolvePropertyKey, type, key);
                if (noPropUpdateOnSameValue
                        && (changedPropertyKeyIdsSet == null || !changedPropertyKeyIdsSet.contains(key))) {
                    continue;
                }
                Value value = properties.get(key);
                ktx.txState()
                        .relationshipDoAddProperty(
                                relationship,
                                relationshipCursor.type(),
                                relationshipCursor.sourceNodeReference(),
                                relationshipCursor.targetNodeReference(),
                                key,
                                value);
                boolean hasRelatedSchema = storageReader.hasRelatedSchema(new int[] {type}, key, RELATIONSHIP);
                if (hasRelatedSchema) {
                    Value existingValue = existingValuesForChangedProperties.getIfAbsent(key, () -> NO_VALUE);

                    if (existingValue == NO_VALUE) {
                        updater.onPropertyAdd(
                                relationshipCursor,
                                this.ambientCursors.localPropertyCursor(),
                                type,
                                key,
                                existingPropertyKeyIdsBeforeChange.toSortedArray(),
                                value);
                    } else {
                        updater.onPropertyChange(
                                relationshipCursor,
                                this.ambientCursors.localPropertyCursor(),
                                type,
                                key,
                                existingPropertyKeyIdsBeforeChange.toSortedArray(),
                                existingValue,
                                value);
                    }
                }
                existingPropertyKeyIdsBeforeChange.add(key);
            }
        }
    }

    private static int[] combineTokenIds(int[] existing, IntSet added, IntSet removed) {
        if (added.isEmpty() && removed.isEmpty()) {
            return existing;
        }

        MutableIntSet result = IntSets.mutable.of(existing);
        added.forEach(result::add);
        removed.forEach(result::remove);
        return result.toSortedArray();
    }

    private String resolvePropertyKey(int propertyKey) {
        String propKeyName;
        try {
            propKeyName = token.propertyKeyName(propertyKey);
        } catch (PropertyKeyIdNotFoundKernelException e) {
            propKeyName = "<unknown>";
        }
        return propKeyName;
    }

    private UniquePropertyValueValidationException nodeUniquePropertyViolation(
            IndexReadSession index, PropertyIndexQuery.ExactPredicate[] predicates) {
        int[] labels = index.reference().schema().getEntityTokenIds();
        int[] properties = new int[predicates.length];
        for (int i = 0; i < predicates.length; i++) {
            properties[i] = predicates[i].propertyKeyId();
        }
        IndexBackedConstraintDescriptor constraint =
                Iterables.single(storageReader.uniquenessConstraintsGetRelated(labels, properties, NODE));
        return UniquePropertyValueValidationException.propertyUniquenessViolation(
                constraint,
                VALIDATION,
                IndexEntryConflictException.indexEntryConflict(
                        storageReader.indexGetForName(constraint.getName()).schema(),
                        NO_SUCH_NODE,
                        NO_SUCH_NODE,
                        token,
                        PropertyIndexQuery.asValueTuple(predicates)),
                token);
    }

    private void checkUniquenessConstraints(
            long node, int propertyKey, Value value, int[] labels, int[] existingPropertyKeyIds)
            throws ConstraintValidationException {
        Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                storageReader.uniquenessConstraintsGetRelated(labels, propertyKey, NODE);
        SchemaMatcher.onMatchingSchema(
                uniquenessConstraints.iterator(),
                propertyKey,
                existingPropertyKeyIds,
                transactionStateBehaviour,
                constraint -> validateNoExistingNodeWithExactValues(
                        constraint,
                        storageReader.indexGetForName(constraint.getName()),
                        getAllPropertyValues(ambientCursors.localNodeCursor(), constraint.schema(), propertyKey, value),
                        node));
    }

    private void checkRelationshipUniquenessConstraints(
            long rel, int propertyKey, Value value, int type, int[] existingPropertyKeyIds)
            throws ConstraintValidationException {
        Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                storageReader.uniquenessConstraintsGetRelated(new int[] {type}, propertyKey, RELATIONSHIP);
        SchemaMatcher.onMatchingSchema(
                uniquenessConstraints.iterator(),
                propertyKey,
                existingPropertyKeyIds,
                transactionStateBehaviour,
                constraint -> validateNoExistingRelWithExactValues(
                        constraint,
                        storageReader.indexGetForName(constraint.getName()),
                        getAllPropertyValues(
                                ambientCursors.localRelationshipCursor(), constraint.schema(), propertyKey, value),
                        rel));
    }

    @Override
    public Value nodeRemoveProperty(long node, int propertyKey) throws EntityNotFoundException {
        acquireExclusiveNodeLock(node);
        ktx.assertOpen();
        singleNode(node);
        LoadResult loadResult = loadSortedNodePropertyKeyListAndSingleValue(
                ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor(), propertyKey);
        Value existingValue = loadResult.propertyValue();

        if (existingValue != NO_VALUE) {
            int[] labels = acquireSharedNodeLabelLocks();
            ktx.securityAuthorizationHandler()
                    .assertAllowsSetProperty(
                            ktx.securityContext(), this::resolvePropertyKey, Labels.from(labels), propertyKey);
            ktx.txState().nodeDoRemoveProperty(node, propertyKey, k -> readNodeProperty(k) != NO_VALUE);
            if (storageReader.hasRelatedSchema(labels, propertyKey, NODE)) {
                updater.onPropertyRemove(
                        ambientCursors.localNodeCursor(),
                        ambientCursors.localPropertyCursor(),
                        labels,
                        propertyKey,
                        loadResult.propertyKeyIds(),
                        existingValue);
            }
        }

        return existingValue;
    }

    @Override
    @SuppressWarnings("resource")
    public void relationshipSetProperty(long relationship, int propertyKey, Value value)
            throws EntityNotFoundException, ConstraintValidationException {
        acquireExclusiveRelationshipLock(relationship);
        ktx.assertOpen();
        singleRelationship(relationship);
        int type = acquireSharedRelationshipTypeLock();

        ktx.securityAuthorizationHandler()
                .assertAllowsSetProperty(ktx.securityContext(), this::resolvePropertyKey, type, propertyKey);

        LoadResult loadResult = null;
        if (noPropUpdateOnSameValue) {
            loadResult = loadSortedRelationshipPropertyKeyListAndSingleValue(
                    ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor(), propertyKey);
            if (!propertyHasChanged(value, loadResult.propertyValue())) {
                return;
            }
        }

        if (storageReader.hasRelatedSchema(new int[] {type}, propertyKey, RELATIONSHIP)) {
            if (loadResult == null) {
                loadResult = loadSortedRelationshipPropertyKeyListAndSingleValue(
                        ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor(), propertyKey);
            }
            int[] existingPropertyKeyIds = loadResult.propertyKeyIds();
            Value existingValue = loadResult.propertyValue();

            if (propertyHasChanged(value, existingValue)) {
                checkRelationshipUniquenessConstraints(relationship, propertyKey, value, type, existingPropertyKeyIds);
            }
            if (existingValue == NO_VALUE) {
                updater.onPropertyAdd(
                        ambientCursors.localRelationshipCursor(),
                        ambientCursors.localPropertyCursor(),
                        type,
                        propertyKey,
                        existingPropertyKeyIds,
                        value);
            } else {
                updater.onPropertyChange(
                        ambientCursors.localRelationshipCursor(),
                        ambientCursors.localPropertyCursor(),
                        type,
                        propertyKey,
                        existingPropertyKeyIds,
                        existingValue,
                        value);
            }
        }
        ktx.txState()
                .relationshipDoAddProperty(
                        relationship,
                        ambientCursors.localRelationshipCursor().type(),
                        ambientCursors.localRelationshipCursor().sourceNodeReference(),
                        ambientCursors.localRelationshipCursor().targetNodeReference(),
                        propertyKey,
                        value);
    }

    @Override
    @SuppressWarnings("resource")
    public Value relationshipRemoveProperty(long relationship, int propertyKey) throws EntityNotFoundException {
        acquireExclusiveRelationshipLock(relationship);
        ktx.assertOpen();
        singleRelationship(relationship);
        LoadResult loadResult = loadSortedRelationshipPropertyKeyListAndSingleValue(
                ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor(), propertyKey);
        Value existingValue = loadResult.propertyValue();

        if (existingValue != NO_VALUE) {
            int type = acquireSharedRelationshipTypeLock();
            ktx.securityAuthorizationHandler()
                    .assertAllowsSetProperty(ktx.securityContext(), this::resolvePropertyKey, type, propertyKey);
            ktx.txState()
                    .relationshipDoRemoveProperty(
                            relationship,
                            ambientCursors.localRelationshipCursor().type(),
                            ambientCursors.localRelationshipCursor().sourceNodeReference(),
                            ambientCursors.localRelationshipCursor().targetNodeReference(),
                            propertyKey,
                            k -> readRelationshipProperty(
                                            k,
                                            ambientCursors.localRelationshipCursor(),
                                            ambientCursors.localPropertyCursor())
                                    != NO_VALUE);
            if (storageReader.hasRelatedSchema(new int[] {type}, propertyKey, RELATIONSHIP)) {
                updater.onPropertyRemove(
                        ambientCursors.localRelationshipCursor(),
                        ambientCursors.localPropertyCursor(),
                        type,
                        propertyKey,
                        loadResult.propertyKeyIds(),
                        existingValue);
            }
        }

        return existingValue;
    }

    @SuppressWarnings("resource")
    private Value readNodeProperty(int propertyKey) {
        ambientCursors
                .localNodeCursor()
                .properties(ambientCursors.localPropertyCursor(), PropertySelection.selection(propertyKey));

        // Find out if the property had a value
        return ambientCursors.localPropertyCursor().next()
                ? ambientCursors.localPropertyCursor().propertyValue()
                : NO_VALUE;
    }

    private static Value readRelationshipProperty(
            int propertyKey, RelationshipCursor relationshipCursor, PropertyCursor propertyCursor) {
        relationshipCursor.properties(propertyCursor, PropertySelection.selection(propertyKey));

        // Find out if the property had a value
        return propertyCursor.next() ? propertyCursor.propertyValue() : NO_VALUE;
    }

    public CursorFactory cursors() {
        return cursors;
    }

    public void release() {
        ambientCursors.close();
        // Only checked-out query cursors are accounted by the pool; ambient cursors live in AmbientCursors.
        cursors.assertClosed();
        cursors.release();
    }

    public Token token() {
        return token;
    }

    public NodeCursor nodeCursor() {
        return ambientCursors.restrictedNodeCursor();
    }

    public RelationshipScanCursor relationshipCursor() {
        return ambientCursors.restrictedRelationshipCursor();
    }

    public PropertyCursor propertyCursor() {
        return ambientCursors.restrictedPropertyCursor();
    }

    @Override
    public IndexProviderDescriptor indexProviderByName(String providerName) {
        ktx.assertOpen();
        return indexingService.indexProviderByName(providerName);
    }

    @Override
    public IndexType indexTypeByProviderName(String providerName) {
        ktx.assertOpen();
        return indexingService.indexTypeByProviderName(providerName);
    }

    @Override
    public List<IndexProviderDescriptor> indexProvidersByType(IndexType indexType) {
        ktx.assertOpen();
        return indexingService.indexProvidersByType(indexType);
    }

    @Override
    public IndexDescriptor indexCreate(IndexPrototype prototype) throws KernelException {
        // can use index provider
        prototype = decideIndexProvider(prototype);

        // valid schema checks
        SchemaDescriptor schema = prototype.schema();
        IndexType indexType = prototype.getIndexType();
        if (indexType == IndexType.VECTOR) {
            IndexProviderDescriptor descriptor = prototype.getIndexProvider();
            VectorIndexVersion version = VectorIndexVersion.fromDescriptor(descriptor);

            switch (schema.entityType()) {
                case NODE ->
                    assertSupportedInVersion(
                            version.minimumRequiredKernelVersion(),
                            "Creating a node vector index with provider '%s'",
                            descriptor.name());

                case RELATIONSHIP -> {
                    if (version == VectorIndexVersion.V1_0) {
                        throw InvalidArgumentException.unsupportedOperation(
                                "Creating a relationship vector index with provider '%s'".formatted(descriptor.name()),
                                "Neo4j. Please use a newer index provider.");
                    }
                    KernelVersion minimumRequiredVersion = KernelVersion.getForVersion((byte) Math.max(
                            KernelVersion.VERSION_VECTOR_2_INTRODUCED.versionAsInt(),
                            version.minimumRequiredKernelVersion().versionAsInt()));
                    assertSupportedInVersion(
                            minimumRequiredVersion,
                            "Creating a relationship vector index with provider '%s'",
                            descriptor.name());
                }
            }
        }

        assertValidDescriptor(schema, INDEX_CREATION);

        if ((indexType == IndexType.TEXT || indexType == IndexType.POINT) && schema.getPropertyIds().length > 1) {
            throw InvalidArgumentException.unsupportedOperation("A composite " + indexType.name() + " index", "Neo4j");
        } else if (indexType == IndexType.VECTOR
                && (schema.getEntityTokenIds().length > 1 || schema.getPropertyIds().length > 1)) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_VECTOR_INDEX_SINGLE_STAGE_FILTERING,
                    "Creating a single stage filtering vector index");

            // todo: investigate incorporating capability into VectorIndexVersion
            //       and potentially also expose in IndexCapability
            IndexProviderDescriptor descriptor = prototype.getIndexProvider();
            VectorIndexVersion version = VectorIndexVersion.fromDescriptor(descriptor);
            VectorIndexVersion minimumRequiredVersion = VectorIndexVersion.latestSupportedVersion(
                    KernelVersion.VERSION_VECTOR_INDEX_SINGLE_STAGE_FILTERING);
            if (version.compareTo(minimumRequiredVersion) < 0) {
                throw InvalidArgumentException.unsupportedOperation(
                        "Creating a filtering vector index with provider '%s'".formatted(descriptor.name()),
                        "Neo4j. Please use a newer index provider.");
            }
        }

        // valid config settings
        if (indexType == IndexType.VECTOR) {
            KernelVersion minimumRequiredVersion = KernelVersion.EARLIEST;
            Set<IndexSetting> settings = new IndexConfigAccessor(prototype.getIndexConfig()).settings();
            for (IndexSetting setting : settings) {
                KernelVersion introducedVersion = INDEX_SETTING_INTRODUCED_VERSIONS.get(setting);
                if (introducedVersion != null && introducedVersion.isGreaterThan(minimumRequiredVersion)) {
                    minimumRequiredVersion = introducedVersion;
                }
            }
            assertSupportedInVersion(minimumRequiredVersion, "Creating a vector index with provided settings");
        }

        // ensure named
        prototype = ensureIndexPrototypeHasName(prototype);
        String name = prototype.getName().orElseThrow();

        // take locks
        ktx.assertOpen();
        exclusiveSchemaLock(prototype.schema());
        exclusiveSchemaNameLock(name);
        assertNoBlockingSchemaRulesExists(prototype);

        return indexDoCreate(prototype);
    }

    // Note: this will be sneakily executed by an internal transaction, so no additional locking is required.
    public IndexDescriptor indexUniqueCreate(IndexPrototype prototype) {
        return indexDoCreate(prototype);
    }

    private IndexDescriptor indexDoCreate(IndexPrototype prototype) {
        prototype = indexingService.validateIndexPrototype(prototype);
        TransactionState transactionState = ktx.txState();
        long schemaRecordId = commandCreationContext.reserveSchema();
        // in mvcc we need to ensure that index drop queue is processed to avoid race when index id is reused
        indexingService.indexDropMaintenance();
        IndexDescriptor index = prototype.materialise(schemaRecordId);
        index = indexingService.completeConfiguration(index);
        transactionState.indexDoAdd(index);
        return index;
    }

    @SuppressWarnings("OptionalIsPresent")
    private IndexPrototype ensureIndexPrototypeHasName(IndexPrototype prototype) {
        Optional<String> maybeName = prototype.getName();
        String name =
                maybeName.isPresent() ? SchemaNameUtil.sanitiseName(maybeName.get()) : generateNameFrom(prototype);
        return prototype.withName(name);
    }

    private IndexPrototype decideIndexProvider(IndexPrototype prototype) {
        if (alwaysUseLatestIndexProvider || prototype.getIndexProvider() == AllIndexProviderDescriptors.UNDECIDED) {
            return prototype.withIndexProvider(
                    switch (prototype.getIndexType()) {
                        case LOOKUP -> indexingService.getTokenIndexProvider();
                        case FULLTEXT -> indexingService.getFulltextProvider();
                        case TEXT -> indexingService.getTextIndexProvider();
                        case RANGE -> indexingService.getDefaultProvider();
                        case POINT -> indexingService.getPointIndexProvider();
                        case VECTOR -> indexingService.getVectorIndexProvider();
                    });
        }

        return prototype;
    }

    @Override
    public void indexDrop(IndexDescriptor index) throws SchemaKernelException {
        if (index == IndexDescriptor.NO_INDEX) {
            throw DropIndexFailureException.noIndexSpecified(this.getClass().getSimpleName());
        }
        exclusiveSchemaLock(index.schema());
        exclusiveSchemaNameLock(index.getName());
        assertIndexExistsForDrop(index);
        if (index.isUnique() && indexHasOwningConstraint(index)) {
            IndexBelongsToConstraintException cause =
                    IndexBelongsToConstraintException.indexBelongsToConstraint(index.schema(), token);
            throw DropIndexFailureException.cannotDrop(
                    index.getName(), "Unable to drop index: " + cause.getUserMessage(token), cause);
        }
        ktx.txState().indexDoDrop(index);
    }

    private boolean indexHasOwningConstraint(IndexDescriptor index) {
        // First check tx state
        for (Iterator<IndexDescriptor> it = ktx.txState().constraintIndexesCreatedInTx(); it.hasNext(); ) {
            IndexDescriptor constraintOwnedIndex = it.next();
            if (index.equals(constraintOwnedIndex)) {
                return true;
            }
        }
        // Otherwise check schema read - this call alone does not work since a constraint created in this TX
        // does not have an ID yet.
        return schemaRead.indexGetOwningUniquenessConstraintId(index) != null;
    }

    private void assertIndexExistsForDrop(IndexDescriptor index) throws DropIndexFailureException {
        try {
            schemaRead.assertIndexExists(index);
        } catch (IndexNotFoundKernelException e) {
            throw DropIndexFailureException.cannotDrop(
                    index.getName(), "Unable to drop index: " + e.getUserMessage(token), e);
        }
    }

    @Override
    public void indexDrop(String indexName) throws SchemaKernelException {
        String lockName = SchemaNameUtil.sanitiseName(indexName);
        exclusiveSchemaNameLock(lockName);
        IndexDescriptor index = schemaRead.indexGetForName(indexName);
        if (index == IndexDescriptor.NO_INDEX) {
            throw DropIndexFailureException.indexDoesNotExist(indexName);
        }
        exclusiveSchemaLock(index.schema());
        assertIndexExistsForDrop(index);
        if (index.isUnique() && indexHasOwningConstraint(index)) {
            IndexBelongsToConstraintException cause =
                    IndexBelongsToConstraintException.indexBelongsToConstraint(indexName);
            throw DropIndexFailureException.cannotDrop(
                    index.getName(), "Unable to drop index: " + cause.getUserMessage(token), cause);
        }
        ktx.txState().indexDoDrop(index);
    }

    @Override
    public ConstraintDescriptor uniquePropertyConstraintCreate(IndexPrototype prototype) throws KernelException {
        SchemaDescriptor schema = prototype.schema();

        if (schema.entityType() == RELATIONSHIP) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_REL_UNIQUE_CONSTRAINTS_INTRODUCED,
                    "Creating a relationship uniqueness constraint");
        }

        exclusiveSchemaLock(schema);
        ktx.assertOpen();
        prototype = decideIndexProvider(prototype);

        UniquenessConstraintDescriptor constraint =
                ConstraintDescriptorFactory.uniqueForSchema(schema, prototype.getIndexType());
        try {
            assertValidDescriptor(schema, CONSTRAINT_CREATION);
            if (prototype.getName().isEmpty()) {
                constraint = ensureConstraintHasName(constraint);
                prototype = prototype.withName(constraint.getName());
            } else {
                constraint = constraint.withName(prototype.getName().get());
            }
            exclusiveSchemaNameLock(constraint.getName());
            assertNoBlockingSchemaRulesExists(constraint);
        } catch (KernelException e) {
            exclusiveSchemaUnlock(
                    schema); // Try not to hold on to exclusive schema locks when we don't strictly need them.
            throw e;
        }

        // Create constraints
        constraint = indexBackedConstraintCreate(constraint, prototype, ignored -> {});
        return constraint;
    }

    private void assertNoBlockingSchemaRulesExists(IndexPrototype prototype)
            throws EquivalentSchemaRuleAlreadyExistsException, IndexWithNameAlreadyExistsException,
                    ConstraintWithNameAlreadyExistsException, AlreadyIndexedException, AlreadyConstrainedException {
        Optional<String> prototypeName = prototype.getName();
        if (prototypeName.isEmpty()) {
            throw InternalException.internalError(
                    getClass().getSimpleName(), "Expected index to always have a name by this point");
        }
        String name = prototypeName.get();

        // Equivalent index
        IndexDescriptor indexWithSameSchemaAndType = schemaRead.index(prototype.schema(), prototype.getIndexType());

        if (indexWithSameSchemaAndType.getName().equals(name)
                && indexWithSameSchemaAndType.isUnique() == prototype.isUnique()) {
            throw EquivalentSchemaRuleAlreadyExistsException.cannotCreateIndex(indexWithSameSchemaAndType, token);
        }

        // Name conflict with other schema rule
        assertSchemaRuleWithNameDoesNotExist(name);

        // Already constrained
        Iterator<ConstraintDescriptor> constraintWithSameSchema =
                schemaRead.constraintsGetForSchema(prototype.schema());
        while (constraintWithSameSchema.hasNext()) {
            ConstraintDescriptor constraint = constraintWithSameSchema.next();
            if (constraint.isIndexBackedConstraint()) {
                // Index-backed constraints only blocks indexes of the same type.
                if (constraint.asIndexBackedConstraint().indexType() == prototype.getIndexType()) {
                    throw AlreadyConstrainedException.cannotCreateIndex(constraint, token);
                }
            }
        }

        // Already indexed
        if (indexWithSameSchemaAndType != IndexDescriptor.NO_INDEX) {
            throw AlreadyIndexedException.cannotCreateIndex(prototype.schema(), token);
        }
    }

    private void assertNoBlockingSchemaRulesExists(ConstraintDescriptor constraint)
            throws EquivalentSchemaRuleAlreadyExistsException, IndexWithNameAlreadyExistsException,
                    ConstraintWithNameAlreadyExistsException, ConflictingConstraintException,
                    CreateConstraintFailureException, AlreadyConstrainedException, AlreadyIndexedException,
                    IncompatibleGraphTypeDependenceException {
        String name = constraint.getName();
        if (name == null) {
            throw InternalException.internalError(
                    getClass().getSimpleName(), "Expected constraint to always have a name by this point");
        }

        List<ConstraintDescriptor> constraintsWithSameSchema =
                Iterators.asList(schemaRead.constraintsGetForSchema(constraint.schema()));

        assertNoEquivalentConstraintExist(constraint, constraintsWithSameSchema);
        assertSchemaRuleWithNameDoesNotExist(name);
        assertNoConflictingConstraints(constraint, constraintsWithSameSchema);
        assertNotAlreadyIndexed(constraint);
        assertConstraintNotBackedBySimilarIndexDroppedInThisTx(constraint);
        assertNoIndexSimilarToBackingIndexDroppedInSameTx(constraint);
        assertNoConflictingGraphTypeDependence(constraint);
    }

    private void assertNoEquivalentConstraintExist(
            ConstraintDescriptor constraint, List<ConstraintDescriptor> constraintsWithSameSchema)
            throws EquivalentSchemaRuleAlreadyExistsException {

        for (ConstraintDescriptor constraintWithSameSchema : constraintsWithSameSchema) {
            if (constraint.equals(constraintWithSameSchema)) {
                throw EquivalentSchemaRuleAlreadyExistsException.cannotCreateConstraint(
                        constraintWithSameSchema, token);
            }
        }
    }

    private void assertSchemaRuleWithNameDoesNotExist(String name)
            throws IndexWithNameAlreadyExistsException, ConstraintWithNameAlreadyExistsException {
        // Check constraints first because some of them will also be backed by indexes
        ConstraintDescriptor constraintWithSameName = schemaRead.constraintGetForName(name);
        if (constraintWithSameName != null) {
            throw ConstraintWithNameAlreadyExistsException.duplicatedConstraintName(name);
        }
        IndexDescriptor indexWithSameName = schemaRead.indexGetForName(name);
        if (indexWithSameName != IndexDescriptor.NO_INDEX) {
            throw IndexWithNameAlreadyExistsException.duplicateIndexName(name);
        }
    }

    private void assertNoConflictingConstraints(
            ConstraintDescriptor constraint, List<ConstraintDescriptor> constraintsWithSameSchema)
            throws ConflictingConstraintException, AlreadyConstrainedException {
        List<ConstraintDescriptor> potentialConflicts = new ArrayList<>();
        Iterator<ConstraintDescriptor> allConstraintsItr = schemaRead.constraintsGetAll();
        if (constraint.isNodeLabelExistenceConstraint()) {
            while (allConstraintsItr.hasNext()) {
                ConstraintDescriptor otherConstraint = allConstraintsItr.next();
                if (otherConstraint.graphTypeDependence() == GraphTypeDependence.DEPENDENT) {
                    // Collect all other dependent constraints as potential conflicts,
                    // since they may conflict with each other.
                    potentialConflicts.add(otherConstraint);
                }
            }
        } else {
            // Check all constraints with the same schema as the new constraint
            potentialConflicts.addAll(constraintsWithSameSchema);
            if (constraint.graphTypeDependence() == GraphTypeDependence.DEPENDENT) {
                // Check all node label existence constraints, since they may be using the same label
                while (allConstraintsItr.hasNext()) {
                    ConstraintDescriptor otherConstraint = allConstraintsItr.next();
                    if (otherConstraint.isNodeLabelExistenceConstraint()) {
                        potentialConflicts.add(otherConstraint);
                    }
                }
            }
        }
        for (ConstraintDescriptor maybeConflictingConstraints : potentialConflicts) {
            // Do equal check first because ConflictingConstraint is a relaxation of equals
            if (constraint.equalsIgnoreName(maybeConflictingConstraints)) {
                throw AlreadyConstrainedException.cannotCreateConstraint(maybeConflictingConstraints, token);
            }

            if (constraint.conflictsWith(maybeConflictingConstraints)) {
                throw ConflictingConstraintException.conflictingConstraint(maybeConflictingConstraints, token);
            }
        }
    }

    private void assertNotAlreadyIndexed(ConstraintDescriptor constraint) throws AlreadyIndexedException {
        // A node-key or uniqueness constraint with relationship schema is not counted as index-backed so we don't check
        // blocking indexes for them. But that will fail later anyway since we don't support such constraints.
        if (constraint.isIndexBackedConstraint()) {
            IndexDescriptor existingIndex = schemaRead.index(
                    constraint.schema(), constraint.asIndexBackedConstraint().indexType());
            // An index of the same type on the schema blocks constraint creation.
            if (existingIndex != IndexDescriptor.NO_INDEX) {
                throw AlreadyIndexedException.cannotCreateConstraint(existingIndex.schema(), token);
            }
        }
    }

    private void assertConstraintNotBackedBySimilarIndexDroppedInThisTx(ConstraintDescriptor constraint)
            throws CreateConstraintFailureException {
        // We cannot allow this because if we crash while new backing index
        // is being populated we will end up with two indexes on the same schema and type.
        if (constraint.isIndexBackedConstraint() && ktx.hasTxStateWithChanges()) {
            for (ConstraintDescriptor droppedConstraint :
                    ktx.txState().constraintsChanges().getRemoved()) {
                // If dropped and new constraint have similar backing index we cannot allow this constraint creation
                if (droppedConstraint.isIndexBackedConstraint()
                        && constraint.schema().equals(droppedConstraint.schema())
                        && droppedConstraint.asIndexBackedConstraint().indexType()
                                == constraint.asIndexBackedConstraint().indexType()) {
                    throw CreateConstraintFailureException.droppingSimilarConstraint(
                            constraint, droppedConstraint, token);
                }
            }
        }
    }

    private void assertNoIndexSimilarToBackingIndexDroppedInSameTx(ConstraintDescriptor constraint)
            throws CreateConstraintFailureException {
        // We cannot allow this because the internal transaction for the constraint index breaks the schema cache state
        // - the cache assumes there can only be one index per schema and index type. If the outer tx succeeds it would
        // be temporarily invalid, but if it rollbacks the schema cache is left in an invalid state and will fail any
        // queries trying to use the index that still exist

        if (constraint.isIndexBackedConstraint() && ktx.hasTxStateWithChanges()) {
            for (IndexDescriptor droppedIndex : ktx.txState().indexChanges().getRemoved()) {
                // If dropped index is similar to backing constraint index we cannot allow this constraint creation
                if (droppedIndex.getIndexType()
                                == constraint.asIndexBackedConstraint().indexType()
                        && droppedIndex.schema().equals(constraint.schema())) {
                    throw CreateConstraintFailureException.droppingSimilarIndex(constraint, droppedIndex, token);
                }
            }
        }
    }

    private void assertNoConflictingGraphTypeDependence(ConstraintDescriptor constraint)
            throws IncompatibleGraphTypeDependenceException {
        GraphTypeDependence thisDependence = constraint.graphTypeDependence();
        if (thisDependence == GraphTypeDependence.UNDESIGNATED) {
            return;
        }
        SchemaDescriptor schema = constraint.schema();
        Iterator<ConstraintDescriptor> constraintsWithSameEntityToken =
                switch (schema.entityType()) {
                    case NODE -> schemaRead.constraintsGetForLabel(schema.getLabelId());
                    case RELATIONSHIP -> schemaRead.constraintsGetForRelationshipType(schema.getRelTypeId());
                };

        while (constraintsWithSameEntityToken.hasNext()) {
            ConstraintDescriptor constraintWithSameEntityToken = constraintsWithSameEntityToken.next();
            GraphTypeDependence thatDependence = constraintWithSameEntityToken.graphTypeDependence();
            if (thatDependence != GraphTypeDependence.UNDESIGNATED && thisDependence != thatDependence) {
                throw IncompatibleGraphTypeDependenceException.incompatibleGraphTypeDependence(
                        constraint, constraintWithSameEntityToken, token);
            }
        }
    }

    private void assertSupportedInVersion(KernelVersion minimumVersionForSupport, String operation, Object... args) {
        StringBuilder context = new StringBuilder();
        if (!checkSupportedInVersion(context, minimumVersionForSupport)) {
            throw InvalidArgumentException.unsupportedOperation(operation.formatted(args), context.toString());
        }
    }

    private boolean checkSupportedInVersion(StringBuilder context, KernelVersion minimumVersionForSupport) {
        KernelVersion currentStoreVersion = kernelVersionProvider.kernelVersion();
        if (currentStoreVersion.isAtLeast(minimumVersionForSupport)) {
            // New or upgraded store, good to go
            return true;
        }

        KernelVersion currentDbmsVersion =
                dbmsRuntimeVersionProvider.getVersion().kernelVersion();
        if (currentDbmsVersion.isAtLeast(minimumVersionForSupport)) {
            // Dbms runtime version is good, current transaction *should* trigger the upgrade transaction.
            // We will double-check the kernel version during commit.
            return true;
        }

        if (!context.isEmpty()) {
            context.append(' ');
        }
        context.append(currentDbmsVersion.name())
                .append(". Required version for operation is ")
                .append(minimumVersionForSupport.name())
                .append(". Please upgrade DBMS");
        if (binarySupportedKernelVersions.latestSupportedIsLessThan(
                KernelVersion.VERSION_AUTOMATIC_SYSTEM_DB_UPGRADE_INTRODUCED)) {
            context.append("using 'dbms.upgrade()'");
        }
        context.append('.');
        return false;
    }

    @Override
    public ConstraintDescriptor keyConstraintCreate(IndexPrototype prototype) throws KernelException {
        SchemaDescriptor schema = prototype.schema();

        if (schema.entityType() == RELATIONSHIP) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_REL_UNIQUE_CONSTRAINTS_INTRODUCED, "Creating a relationship key constraint");
        }

        exclusiveSchemaLock(schema);
        ktx.assertOpen();
        prototype = decideIndexProvider(prototype);
        KeyConstraintDescriptor constraint = ConstraintDescriptorFactory.keyForSchema(schema, prototype.getIndexType());

        try {
            // Check data integrity
            assertValidDescriptor(schema, CONSTRAINT_CREATION);

            if (prototype.getName().isEmpty()) {
                constraint = ensureConstraintHasName(constraint);
                prototype = prototype.withName(constraint.getName());
            } else {
                constraint = constraint.withName(prototype.getName().get());
            }

            exclusiveSchemaNameLock(constraint.getName());
            assertNoBlockingSchemaRulesExists(constraint);
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(schema);
            throw e;
        }

        // Check that key constraints are supported before we start doing any work
        constraintSemantics.assertKeyConstraintAllowed(constraint.schema(), token);

        // create constraint and enforce it after index population when we have the lock again
        constraint = indexBackedConstraintCreate(constraint, prototype, this::enforceKeyConstraint);
        return constraint;
    }

    private void enforceKeyConstraint(SchemaDescriptor schema) throws KernelException {
        if (schema.entityType() == NODE) {
            enforceNodeKeyConstraint(schema);
        } else {
            enforceRelKeyConstraint(schema);
        }
    }

    private void enforceNodeKeyConstraint(SchemaDescriptor schema) throws KernelException {
        if (!ktx.storageEngineCharacteristics().isMultiVersioned()) {
            // First, check if there is a backing uniqueness index (there really should be at this point),
            // and if so and that index has entry count tracking then use it as a way of instant verification.
            IndexDescriptor backingUniquenessIndex =
                    singleOrNull(filter(IndexDescriptor::isUnique, schemaRead.index(schema)));
            if (backingUniquenessIndex != null) {
                OptionalLong indexCount = kernelRead.indexExactNumberOfEntries(backingUniquenessIndex);
                if (indexCount.isPresent()) {
                    long storeCount = kernelRead.countsForNode(schema.getLabelId());
                    if (storeCount == indexCount.getAsLong()) {
                        return;
                    }
                }
            }
        }

        IndexDescriptor index = findUsableTokenIndex(NODE);
        if (index != IndexDescriptor.NO_INDEX) {
            try (DefaultNodeLabelIndexCursor cursor =
                    cursors.allocateFullAccessNodeLabelIndexCursor(ktx.cursorContext())) {
                TokenReadSession session = kernelRead.tokenReadSession(index);
                kernelRead.nodeLabelScan(
                        session, cursor, unconstrained(), new TokenPredicate(schema.getLabelId()), ktx.cursorContext());
                constraintSemantics.validateNodeKeyConstraint(
                        cursor,
                        ambientCursors.localNodeCursor(),
                        ambientCursors.localPropertyCursor(),
                        schema.asLabelSchemaDescriptor(),
                        token,
                        memoryTracker);
            }
        } else {
            try (DefaultNodeCursor cursor = cursors.allocateFullAccessNodeCursor(ktx.cursorContext(), memoryTracker)) {
                kernelRead.allNodesScan(cursor);
                constraintSemantics.validateNodeKeyConstraint(
                        new FilteringNodeCursorWrapper(cursor, CursorPredicates.hasLabel(schema.getLabelId())),
                        ambientCursors.localPropertyCursor(),
                        schema.asLabelSchemaDescriptor(),
                        token,
                        memoryTracker);
            }
        }
    }

    private void enforceRelKeyConstraint(SchemaDescriptor schema) throws KernelException {
        if (!ktx.storageEngineCharacteristics().isMultiVersioned()) {
            // First, check if there is a backing uniqueness index (there really should be at this point),
            // and if so and that index has entry count tracking then use it as a way of instant verification.
            IndexDescriptor backingUniquenessIndex =
                    singleOrNull(filter(IndexDescriptor::isUnique, schemaRead.index(schema)));
            if (backingUniquenessIndex != null) {
                OptionalLong indexCount = kernelRead.indexExactNumberOfEntries(backingUniquenessIndex);
                if (indexCount.isPresent()) {
                    long storeCount = kernelRead.countsForRelationship(ANY_LABEL, schema.getRelTypeId(), ANY_LABEL);
                    if (storeCount == indexCount.getAsLong()) {
                        return;
                    }
                }
            }
        }

        IndexDescriptor index = findUsableTokenIndex(RELATIONSHIP);
        if (index != IndexDescriptor.NO_INDEX) {
            try (RelationshipTypeIndexCursor cursor =
                    cursors.allocateFullAccessRelationshipTypeIndexCursor(ktx.cursorContext(), memoryTracker)) {
                TokenReadSession session = kernelRead.tokenReadSession(index);
                kernelRead.relationshipTypeScan(
                        session,
                        cursor,
                        unconstrained(),
                        new TokenPredicate(schema.getRelTypeId()),
                        ktx.cursorContext());
                constraintSemantics.validateRelKeyConstraint(
                        cursor,
                        ambientCursors.localRelationshipCursor(),
                        ambientCursors.localPropertyCursor(),
                        schema.asRelationshipTypeSchemaDescriptor(),
                        token,
                        memoryTracker);
            }
        } else {
            try (DefaultRelationshipScanCursor cursor =
                    cursors.allocateFullAccessRelationshipScanCursor(ktx.cursorContext(), memoryTracker)) {
                kernelRead.allRelationshipsScan(cursor);
                constraintSemantics.validateRelKeyConstraint(
                        new FilteringRelationshipScanCursorWrapper(
                                cursor, CursorPredicates.hasType(schema.getRelTypeId())),
                        ambientCursors.localPropertyCursor(),
                        schema.asRelationshipTypeSchemaDescriptor(),
                        token,
                        memoryTracker);
            }
        }
    }

    @Override
    public ConstraintDescriptor nodePropertyExistenceConstraintCreate(
            LabelSchemaDescriptor schema, String name, boolean isDependent) throws KernelException {
        ConstraintDescriptor constraint = lockAndValidatePropertyExistenceConstraint(schema, name, isDependent);

        // enforce constraints
        enforceNodePropertyExistenceConstraint(schema, isDependent);

        // create constraint
        constraint = constraint.withId(commandCreationContext.reserveSchema());
        ktx.txState().constraintDoAdd(constraint);
        return constraint;
    }

    private void enforceNodePropertyConstraint(
            LabelSchemaDescriptor schema,
            NodeValidatorWithIndex nodeValidatorWithIndex,
            NodeValidatorWithoutIndex nodeValidatorWithoutIndex)
            throws KernelException {
        IndexDescriptor index = findUsableTokenIndex(NODE);
        if (index != IndexDescriptor.NO_INDEX) {
            TokenReadSession session = kernelRead.tokenReadSession(index);
            PartitionedScan<NodeLabelIndexCursor> partitioning = kernelRead
                    .nodeLabelScans(session, indexWorkers, ktx.cursorContext(), new TokenPredicate(schema.getLabelId()))
                    .get(0);
            try (KernelStatement ignore = ktx.acquireStatement()) {
                AtomicBoolean doContinue = new AtomicBoolean(true);
                List<JobHandle<Void>> parts = new ArrayList<>();
                for (int i = 0; i < partitioning.getNumberOfPartitions(); i++) {
                    Callable<Void> task = () -> {
                        try (ExecutionContext ctx = ktx.createExecutionContext()) {
                            try (NodeLabelIndexCursor cursor =
                                            ctx.cursors().allocateFullAccessNodeLabelIndexCursor(ctx.cursorContext());
                                    NodeCursor nodeCursor = ctx.cursors()
                                            .allocateFullAccessNodeCursor(ctx.cursorContext(), ctx.memoryTracker());
                                    PropertyCursor propertyCursor = ctx.cursors()
                                            .allocateFullAccessPropertyCursor(
                                                    ctx.cursorContext(), ctx.memoryTracker()); ) {
                                boolean reserved = partitioning.reservePartition(cursor, ctx);
                                assert reserved;
                                nodeValidatorWithIndex.validate(
                                        cursor, nodeCursor, propertyCursor, token, doContinue::get);
                                return null;
                            } finally {
                                ctx.complete();
                            }
                        } catch (Exception e) {
                            doContinue.set(false);
                            throw e;
                        }
                    };
                    parts.add(jobScheduler.schedule(
                            Group.INDEX_POPULATION_WORK,
                            new JobMonitoringParams(
                                    ktx.securityContext().subject().userSubject(),
                                    "db",
                                    "Enforce node property constraint"),
                            task));
                }
                JobHandles.getAllResults(parts, KernelException.class, RuntimeException::new);
            }
        } else {
            try (DefaultNodeCursor cursor = cursors.allocateFullAccessNodeCursor(ktx.cursorContext(), memoryTracker)) {
                kernelRead.allNodesScan(cursor);
                nodeValidatorWithoutIndex.validate(
                        new FilteringNodeCursorWrapper(cursor, CursorPredicates.hasLabel(schema.getLabelId())),
                        ambientCursors.localPropertyCursor(),
                        token);
            }
        }
    }

    private void enforceNodePropertyExistenceConstraint(LabelSchemaDescriptor schema, boolean isDependent)
            throws KernelException {
        enforceNodePropertyConstraint(
                schema,
                (allNodes, nodeCursor, propertyCursor, tokenNameLookup, doContinue) ->
                        constraintSemantics.validateNodePropertyExistenceConstraint(
                                allNodes,
                                nodeCursor,
                                propertyCursor,
                                schema,
                                tokenNameLookup,
                                isDependent,
                                memoryTracker,
                                doContinue),
                (nodeCursor, propertyCursor, tokenNameLookup) ->
                        constraintSemantics.validateNodePropertyExistenceConstraint(
                                nodeCursor, propertyCursor, schema, tokenNameLookup, isDependent, memoryTracker));
    }

    private void enforceNodePropertyTypeConstraint(TypeConstraintDescriptor descriptor) throws KernelException {
        enforceNodePropertyConstraint(
                descriptor.schema().asLabelSchemaDescriptor(),
                (allNodes, nodeCursor, propertyCursor, tokenNameLookup, doContinue) ->
                        constraintSemantics.validateNodePropertyTypeConstraint(
                                allNodes, nodeCursor, propertyCursor, descriptor, tokenNameLookup, memoryTracker),
                (nodeCursor, propertyCursor, tokenNameLookup) -> constraintSemantics.validateNodePropertyTypeConstraint(
                        nodeCursor, propertyCursor, descriptor, tokenNameLookup, memoryTracker));
    }

    @Override
    public ConstraintDescriptor relationshipPropertyExistenceConstraintCreate(
            RelationTypeSchemaDescriptor schema, String name, boolean isDependent) throws KernelException {
        ConstraintDescriptor constraint = lockAndValidatePropertyExistenceConstraint(schema, name, isDependent);

        // enforce constraints
        enforceRelationshipPropertyExistenceConstraint(schema, isDependent);

        // Create
        constraint = constraint.withId(commandCreationContext.reserveSchema());
        ktx.txState().constraintDoAdd(constraint);
        return constraint;
    }

    private void enforceRelationshipPropertyConstraint(
            RelationTypeSchemaDescriptor schema,
            RelValidatorWithIndex relValidatorWithIndex,
            RelValidatorWithoutIndex relValidatorWithoutIndex)
            throws KernelException {
        IndexDescriptor index = findUsableTokenIndex(RELATIONSHIP);
        if (index != IndexDescriptor.NO_INDEX) {
            TokenReadSession session = kernelRead.tokenReadSession(index);
            PartitionedScan<RelationshipTypeIndexCursor> partitioning = kernelRead
                    .relationshipTypeScans(
                            session, indexWorkers, ktx.cursorContext(), new TokenPredicate(schema.getRelTypeId()))
                    .get(0);
            try (KernelStatement ignore = ktx.acquireStatement()) {
                AtomicBoolean doContinue = new AtomicBoolean(true);
                List<JobHandle<Void>> parts = new ArrayList<>();
                for (int i = 0; i < partitioning.getNumberOfPartitions(); i++) {
                    Callable<Void> task = () -> {
                        try (ExecutionContext ctx = ktx.createExecutionContext()) {
                            try (RelationshipTypeIndexCursor cursor = ctx.cursors()
                                            .allocateFullAccessRelationshipTypeIndexCursor(
                                                    ctx.cursorContext(), ctx.memoryTracker());
                                    PropertyCursor propertyCursor = ctx.cursors()
                                            .allocateFullAccessPropertyCursor(
                                                    ctx.cursorContext(), ctx.memoryTracker()); ) {
                                boolean reserved = partitioning.reservePartition(cursor, ctx);
                                assert reserved;
                                relValidatorWithIndex.validate(cursor, propertyCursor, token, doContinue::get);
                                return null;
                            } finally {
                                ctx.complete();
                            }
                        } catch (Exception e) {
                            doContinue.set(false);
                            throw e;
                        }
                    };
                    parts.add(jobScheduler.schedule(
                            Group.INDEX_POPULATION_WORK,
                            new JobMonitoringParams(
                                    ktx.securityContext().subject().userSubject(),
                                    "db",
                                    "Enforce relationship property constraint"),
                            task));
                }
                JobHandles.getAllResults(parts, KernelException.class, RuntimeException::new);
            }
        } else {
            // fallback to all relationship scan
            try (DefaultRelationshipScanCursor fullAccessCursor =
                    cursors.allocateFullAccessRelationshipScanCursor(ktx.cursorContext(), memoryTracker)) {
                kernelRead.allRelationshipsScan(fullAccessCursor);
                relValidatorWithoutIndex.validate(
                        new FilteringRelationshipScanCursorWrapper(
                                fullAccessCursor, CursorPredicates.hasType(schema.getRelTypeId())),
                        ambientCursors.localPropertyCursor(),
                        token);
            }
        }
    }

    private void enforceRelationshipPropertyExistenceConstraint(
            RelationTypeSchemaDescriptor schema, boolean isDependent) throws KernelException {
        enforceRelationshipPropertyConstraint(
                schema,
                (relationships, propertyCursor, tokenNameLookup, doContinue) ->
                        constraintSemantics.validateRelationshipPropertyExistenceConstraint(
                                relationships,
                                propertyCursor,
                                schema,
                                tokenNameLookup,
                                isDependent,
                                memoryTracker,
                                doContinue),
                (relationships, propertyCursor, tokenNameLookup) ->
                        constraintSemantics.validateRelationshipPropertyExistenceConstraint(
                                relationships, propertyCursor, schema, tokenNameLookup, isDependent, memoryTracker));
    }

    private void enforceRelationshipPropertyTypeConstraint(TypeConstraintDescriptor descriptor) throws KernelException {
        enforceRelationshipPropertyConstraint(
                descriptor.schema().asRelationshipTypeSchemaDescriptor(),
                (relationships, propertyCursor, tokenNameLookup, doContinue) ->
                        constraintSemantics.validateRelationshipPropertyTypeConstraint(
                                relationships, propertyCursor, descriptor, tokenNameLookup, memoryTracker),
                (relationships, propertyCursor, tokenNameLookup) ->
                        constraintSemantics.validateRelationshipPropertyTypeConstraint(
                                relationships, propertyCursor, descriptor, tokenNameLookup, memoryTracker));
    }

    @Override
    public ConstraintDescriptor propertyTypeConstraintCreate(
            SchemaDescriptor schema,
            String name,
            PropertyTypeSet propertyType,
            DefaultValue defaultValue,
            boolean isDependent)
            throws KernelException {
        if (schema.getPropertyIds().length != 1) {
            throw InvalidArgumentException.unsupportedOperation("A composite property type constraint", "Neo4j");
        }
        assertSupportedInVersion(
                KernelVersion.VERSION_TYPE_CONSTRAINTS_INTRODUCED, "Creating a property type constraint");
        if (defaultValue != null) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_TYPE_CONSTRAINT_DEFAULT_VALUE_INTRODUCED,
                    "Having default value on a property type constraint");
            Value exampleValue = defaultValue.value();
            if (TypeRepresentation.disallows(propertyType, exampleValue)) {
                TypeConstraintDescriptor wouldBeConstraint = ConstraintDescriptorFactory.typeForSchema(
                                schema, propertyType, isDependent)
                        .withDefaultValue(defaultValue);
                throw CreateConstraintFailureException.constraintCreationFailed(
                        wouldBeConstraint, token, "Default value doesn't match " + propertyType);
            }
        }

        ConstraintDescriptor constraint =
                lockAndValidatePropertyTypeConstraint(schema, name, propertyType, defaultValue, isDependent);

        TypeConstraintDescriptor descriptor = constraint.asPropertyTypeConstraint();

        if (descriptor.schema().isRelationshipTypeSchemaDescriptor()) {
            enforceRelationshipPropertyTypeConstraint(descriptor);
        } else {
            enforceNodePropertyTypeConstraint(descriptor);
        }

        constraint = constraint.withId(commandCreationContext.reserveSchema());
        ktx.txState().constraintDoAdd(constraint);
        return constraint;
    }

    @Override
    public ConstraintDescriptor relationshipEndpointLabelConstraintCreate(
            RelationshipEndpointLabelSchemaDescriptor schema,
            String name,
            int endpointLabelId,
            EndpointType endpointType)
            throws KernelException {
        assertSupportedInVersion(
                KernelVersion.VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED,
                "Creating a relationship endpoint constraint");

        RelationshipEndpointLabelConstraintDescriptor constraint =
                lockAndValidateRelationshipEndpointLabelConstraint(schema, name, endpointLabelId, endpointType);

        enforceRelationshipEndpointLabelConstraint(constraint);

        constraint = constraint.withId(commandCreationContext.reserveSchema());
        ktx.txState().constraintDoAdd(constraint);
        return constraint;
    }

    private void enforceRelationshipEndpointLabelConstraint(RelationshipEndpointLabelConstraintDescriptor descriptor)
            throws KernelException {
        exclusiveLock(ResourceType.LABEL, new long[] {descriptor.endpointLabelId()});
        IndexDescriptor index = findUsableTokenIndex(RELATIONSHIP);

        if (index != IndexDescriptor.NO_INDEX) {
            try (RelationshipTypeIndexCursor fullAccessRelationshipIndexCursor =
                            cursors.allocateFullAccessRelationshipTypeIndexCursor(ktx.cursorContext(), memoryTracker);
                    DefaultNodeCursor nodeCursor =
                            cursors.allocateFullAccessNodeCursor(ktx.cursorContext(), memoryTracker)) {
                TokenReadSession session = kernelRead.tokenReadSession(index);
                kernelRead.relationshipTypeScan(
                        session,
                        fullAccessRelationshipIndexCursor,
                        unconstrained(),
                        new TokenPredicate(descriptor.schema().getRelTypeId()),
                        ktx.cursorContext());
                constraintSemantics.validateRelationshipEndpointLabelConstraint(
                        fullAccessRelationshipIndexCursor, nodeCursor, descriptor, token);
            }
        } else {
            try (DefaultRelationshipScanCursor allRelationshipsCursor =
                            cursors.allocateFullAccessRelationshipScanCursor(ktx.cursorContext(), memoryTracker);
                    DefaultNodeCursor nodeCursor =
                            cursors.allocateFullAccessNodeCursor(ktx.cursorContext(), memoryTracker)) {
                kernelRead.allRelationshipsScan(allRelationshipsCursor);
                constraintSemantics.validateRelationshipEndpointLabelConstraint(
                        new FilteringRelationshipScanCursorWrapper(
                                allRelationshipsCursor,
                                CursorPredicates.hasType(descriptor.schema().getRelTypeId())),
                        nodeCursor,
                        descriptor,
                        token);
            }
        }
    }

    private RelationshipEndpointLabelConstraintDescriptor lockAndValidateRelationshipEndpointLabelConstraint(
            RelationshipEndpointLabelSchemaDescriptor schemaDescriptor,
            String name,
            int endpointLabelId,
            EndpointType endpointType)
            throws KernelException {
        exclusiveSchemaLock(schemaDescriptor);
        ktx.assertOpen();

        try {
            assertValidDescriptor(schemaDescriptor, CONSTRAINT_CREATION);
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(schemaDescriptor);
            throw e;
        }

        RelationshipEndpointLabelConstraintDescriptor constraint =
                ConstraintDescriptorFactory.relationshipEndpointLabelForSchema(
                                schemaDescriptor, endpointLabelId, endpointType)
                        .withName(name);

        constraint = ensureConstraintHasName(constraint);
        exclusiveSchemaNameLock(constraint.getName());

        try {
            assertNoBlockingSchemaRulesExists(constraint);
            return constraint;
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(schemaDescriptor);
            throw e;
        }
    }

    @Override
    public ConstraintDescriptor nodeLabelExistenceConstraintCreate(
            NodeLabelExistenceSchemaDescriptor schema, String name, int requiredLabelId) throws KernelException {
        assertSupportedInVersion(
                KernelVersion.VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED,
                "Creating a label existence constraint");

        NodeLabelExistenceConstraintDescriptor constraint =
                lockAndValidateNodeLabelExistenceConstraint(schema, name, requiredLabelId);

        enforceNodeLabelExistenceConstraint(constraint);

        constraint = constraint.withId(commandCreationContext.reserveSchema());
        ktx.txState().constraintDoAdd(constraint);
        return constraint;
    }

    private NodeLabelExistenceConstraintDescriptor lockAndValidateNodeLabelExistenceConstraint(
            NodeLabelExistenceSchemaDescriptor schemaDescriptor, String name, int requiredLabelId)
            throws KernelException {
        exclusiveSchemaLock(schemaDescriptor);
        exclusiveLock(ResourceType.LABEL, new long[] {requiredLabelId});
        ktx.assertOpen();

        try {
            assertValidDescriptor(schemaDescriptor, CONSTRAINT_CREATION);
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(schemaDescriptor);
            throw e;
        }
        NodeLabelExistenceConstraintDescriptor constraint = ConstraintDescriptorFactory.nodeLabelExistenceForSchema(
                        schemaDescriptor, requiredLabelId)
                .withName(name)
                .asNodeLabelExistenceConstraint();

        constraint = ensureConstraintHasName(constraint);
        exclusiveSchemaNameLock(constraint.getName());

        try {
            assertNoBlockingSchemaRulesExists(constraint);
            return constraint;
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(schemaDescriptor);
            throw e;
        }
    }

    private void enforceNodeLabelExistenceConstraint(NodeLabelExistenceConstraintDescriptor descriptor)
            throws KernelException {
        SchemaDescriptor schema = descriptor.schema();

        IndexDescriptor index = findUsableTokenIndex(NODE);
        if (index != IndexDescriptor.NO_INDEX) {
            try (DefaultNodeLabelIndexCursor cursor =
                    cursors.allocateFullAccessNodeLabelIndexCursor(ktx.cursorContext())) {
                TokenReadSession session = kernelRead.tokenReadSession(index);
                kernelRead.nodeLabelScan(
                        session, cursor, unconstrained(), new TokenPredicate(schema.getLabelId()), ktx.cursorContext());
                constraintSemantics.validateNodeLabelExistenceConstraint(
                        cursor, ambientCursors.localNodeCursor(), descriptor, token);
            }
        } else {
            try (DefaultNodeCursor cursor =
                    cursors.allocateFullAccessNodeCursor(ktx.cursorContext(), ktx.memoryTracker())) {
                kernelRead.allNodesScan(cursor);
                constraintSemantics.validateNodeLabelExistenceConstraint(
                        new FilteringNodeCursorWrapper(cursor, CursorPredicates.hasLabel(schema.getLabelId())),
                        descriptor,
                        token);
            }
        }
    }

    private ConstraintDescriptor lockAndValidatePropertyExistenceConstraint(
            SchemaDescriptor descriptor, String name, boolean isDependent) throws KernelException {
        return lockAndValidateNonIndexPropertyConstraint(
                descriptor, schema -> ConstraintDescriptorFactory.existsForSchema(schema, isDependent), name);
    }

    private ConstraintDescriptor lockAndValidatePropertyTypeConstraint(
            SchemaDescriptor descriptor,
            String name,
            PropertyTypeSet propertyType,
            DefaultValue defaultValue,
            boolean isDependent)
            throws KernelException {
        TypeRepresentation.validate(propertyType, defaultValue);

        boolean isUnion = TypeRepresentation.isUnion(propertyType);
        boolean hasListType = TypeRepresentation.hasListTypes(propertyType);

        // Only the basic type constraint was introduced in KernelVersion.VERSION_TYPE_CONSTRAINTS_INTRODUCED.
        // For expanded support, we require the kernel version below:
        if (isUnion || hasListType) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_UNIONS_AND_LIST_TYPE_CONSTRAINTS_INTRODUCED,
                    "Creating a property type constraint with %s",
                    propertyType.userDescription());
        }

        if (TypeRepresentation.hasVectorTypes(propertyType)) {
            assertSupportedInVersion(
                    KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED,
                    "Creating a property type constraint with %s",
                    propertyType.userDescription());
        }

        return lockAndValidateNonIndexPropertyConstraint(
                descriptor,
                desc -> ConstraintDescriptorFactory.typeForSchema(desc, propertyType, isDependent)
                        .withDefaultValue(defaultValue),
                name);
    }

    private ConstraintDescriptor lockAndValidateNonIndexPropertyConstraint(
            SchemaDescriptor descriptor,
            Function<SchemaDescriptor, ConstraintDescriptor> constraintFunction,
            String name)
            throws KernelException {
        // Lock constraint schema.
        exclusiveSchemaLock(descriptor);
        ktx.assertOpen();

        try {
            // Verify data integrity.
            assertValidDescriptor(descriptor, CONSTRAINT_CREATION);
            ConstraintDescriptor constraint =
                    constraintFunction.apply(descriptor).withName(name);
            constraint = ensureConstraintHasName(constraint);
            exclusiveSchemaNameLock(constraint.getName());
            assertNoBlockingSchemaRulesExists(constraint);
            return constraint;
        } catch (SchemaKernelException e) {
            exclusiveSchemaUnlock(descriptor);
            throw e;
        }
    }

    @Override
    public void constraintDrop(String name, boolean canDropDependent) throws SchemaKernelException {
        String lockName = SchemaNameUtil.sanitiseName(name);
        exclusiveSchemaNameLock(lockName);
        ConstraintDescriptor constraint = schemaRead.constraintGetForName(name);
        if (constraint == null) {
            throw DropConstraintFailureException.constraintDropFailed(
                    name, NoSuchConstraintException.noSuchConstraint(name));
        }
        constraintDrop(constraint, canDropDependent);
    }

    @Override
    public void constraintDrop(ConstraintDescriptor constraint, boolean canDropDependent) throws SchemaKernelException {
        // Lock
        SchemaDescriptor schema = constraint.schema();
        exclusiveLock(schema.keyType(), schema.lockingKeys());
        exclusiveSchemaNameLock(constraint.getName());
        ktx.assertOpen();

        if (constraint.graphTypeDependence() == GraphTypeDependence.DEPENDENT && !canDropDependent) {
            throw DropConstraintFailureException.constraintDropFailedForDependentConstraint(constraint);
        }

        // verify data integrity
        try {
            assertConstraintExists(constraint);
        } catch (NoSuchConstraintException e) {
            throw DropConstraintFailureException.constraintDropFailed(constraint, e);
        }

        // Drop it like it's hot
        TransactionState txState = ktx.txState();
        txState.constraintDoDrop(constraint);
        if (constraint.enforcesUniqueness()) {
            IndexDescriptor index = schemaRead.indexGetForName(constraint.getName());
            if (index != IndexDescriptor.NO_INDEX) {
                txState.indexDoDrop(index);
            }
        }
    }

    @Override
    public void createVectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        ktx.assertOpen();
        assertSupportedInVersion(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED, "Creating a vector property store");
        ktx.txState().createVectorStore(coordinateType, dimensions);
    }

    @Override
    public void setOntology(String value) {
        ktx.assertOpen();
        ktx.securityAuthorizationHandler().assertSchemaWrites(ktx.securityContext(), PrivilegeAction.SET_ONTOLOGY);
        assertSupportedInVersion(KernelVersion.VERSION_ONTOLOGY_STORE, "Setting the ontology");
        if (!transactionStateBehaviour.supportsOntology()) {
            throw new OntologyNotSupportedException();
        }
        if (ktx.txState().isMultiChunk()) {
            throw new UnsupportedOperationException(
                    "The ontology can not be set in a transaction that has already committed a chunk");
        }
        exclusiveLock(ResourceType.ONTOLOGY, new long[] {0});
        ktx.txState().setOntology(value);
    }

    private void exclusiveLock(ResourceType resource, long[] resourceIds) {
        ktx.lockClient().acquireExclusive(ktx.lockTracer(), resource, resourceIds);
    }

    private void acquireExclusiveNodeLock(long node) {
        if (!ktx.hasTxStateWithChanges() || !ktx.txState().nodeIsAddedInThisBatch(node)) {
            ktx.lockClient().acquireExclusive(ktx.lockTracer(), ResourceType.NODE, node);
        }
    }

    private void acquireExclusiveRelationshipLock(long relationshipId) {
        if (!ktx.hasTxStateWithChanges() || !ktx.txState().relationshipIsAddedInThisBatch(relationshipId)) {
            ktx.lockClient().acquireExclusive(ktx.lockTracer(), ResourceType.RELATIONSHIP, relationshipId);
        }
    }

    private void sharedSchemaLock(ResourceType type, long tokenId) {
        ktx.lockClient().acquireShared(ktx.lockTracer(), type, tokenId);
    }

    private void sharedTokenSchemaLock(ResourceType rt) {
        // this guards label or relationship type token indexes from being dropped during write operations
        sharedSchemaLock(rt, SchemaDescriptorImplementation.TOKEN_INDEX_LOCKING_ID);
    }

    private void exclusiveSchemaLock(SchemaDescriptor schema) {
        ktx.lockClient().acquireExclusive(ktx.lockTracer(), schema.keyType(), schema.lockingKeys());
    }

    private void exclusiveSchemaUnlock(SchemaDescriptor schema) {
        ktx.lockClient().releaseExclusive(schema.keyType(), schema.lockingKeys());
    }

    private void exclusiveSchemaNameLock(String schemaName) {
        long lockingId = ResourceIds.schemaNameResourceId(schemaName);
        ktx.lockClient().acquireExclusive(ktx.lockTracer(), SCHEMA_NAME, lockingId);
    }

    private static boolean propertyHasChanged(Value lhs, Value rhs) {
        // It is not enough to check equality here since by our equality semantics `int == toFloat(int)` is `true`
        return !lhs.isSameValueTypeAs(rhs) || !lhs.equals(rhs);
    }

    private void assertNodeExists(long nodeId) throws EntityNotFoundException {
        if (!kernelRead.nodeExists(nodeId)) {
            throw EntityNotFoundException.internalError(
                    this.getClass().getSimpleName(),
                    NODE,
                    ktx.internalTransaction().elementIdMapper().nodeElementId(nodeId));
        }
    }

    private void assertConstraintExists(ConstraintDescriptor constraint) throws NoSuchConstraintException {
        if (!schemaRead.constraintExists(constraint)) {
            throw NoSuchConstraintException.noSuchConstraint(constraint, token);
        }
    }

    private static OptionalInt firstDuplicateEntry(int[] array) {
        MutableIntSet seen = IntSets.mutable.withInitialCapacity(array.length);
        for (int i : array) {
            if (!seen.add(i)) {
                return OptionalInt.of(i);
            }
        }
        return OptionalInt.empty();
    }

    private void assertValidDescriptor(SchemaDescriptor descriptor, SchemaKernelException.OperationContext context)
            throws RepeatedSchemaComponentException {
        OptionalInt maybeDuplicateProperty = firstDuplicateEntry(descriptor.getPropertyIds());
        if (maybeDuplicateProperty.isPresent()) {
            String duplicateProperty = token.propertyKeyGetName(maybeDuplicateProperty.getAsInt());
            throw switch (context) {
                case CONSTRAINT_CREATION ->
                    RepeatedPropertyInSchemaException.repeatedPropertyInConstraint(
                            descriptor, token, duplicateProperty);
                case INDEX_CREATION ->
                    RepeatedPropertyInSchemaException.repeatedPropertyInIndex(descriptor, token, duplicateProperty);
            };
        }

        OptionalInt maybeDuplicateLabelOrRelType = firstDuplicateEntry(descriptor.getEntityTokenIds());
        if (maybeDuplicateLabelOrRelType.isPresent()) {
            String duplicateLabelOrRelType =
                    switch (descriptor.entityType()) {
                        case NODE -> token.labelGetName(maybeDuplicateLabelOrRelType.getAsInt());
                        case RELATIONSHIP -> token.relationshipTypeGetName(maybeDuplicateLabelOrRelType.getAsInt());
                    };
            if (descriptor.entityType() == NODE) {
                throw switch (context) {
                    case CONSTRAINT_CREATION ->
                        RepeatedLabelInSchemaException.repeatedLabelInConstraint(
                                descriptor, token, duplicateLabelOrRelType);
                    case INDEX_CREATION ->
                        RepeatedLabelInSchemaException.repeatedLabelInIndex(descriptor, token, duplicateLabelOrRelType);
                };
            } else {
                throw switch (context) {
                    case CONSTRAINT_CREATION ->
                        RepeatedRelationshipTypeInSchemaException.repeatedRelationshipTypeInConstraint(
                                descriptor, token, duplicateLabelOrRelType);
                    case INDEX_CREATION ->
                        RepeatedRelationshipTypeInSchemaException.repeatedRelationshipTypeInIndex(
                                descriptor, token, duplicateLabelOrRelType);
                };
            }
        }
    }

    @SuppressWarnings("unchecked")
    private <T extends IndexBackedConstraintDescriptor> T indexBackedConstraintCreate(
            T constraint,
            IndexPrototype prototype,
            ConstraintIndexCreator.PropertyExistenceEnforcer propertyExistenceEnforcer)
            throws KernelException {
        try {
            if (schemaRead.constraintExists(constraint)) {
                throw AlreadyConstrainedException.cannotCreateConstraint(constraint, token);
            }
            IndexType indexType = prototype.getIndexType();
            if (indexType != IndexType.RANGE) {
                throw CreateConstraintFailureException.constraintCreationFailed(
                        constraint, token, "Cannot create backing constraint index with index type " + indexType + ".");
            }
            if (prototype.schema().isSemanticSearchSchemaDescriptor()) {
                throw CreateConstraintFailureException.constraintCreationFailed(
                        constraint,
                        token,
                        "Cannot create backing constraint index using a semantic search schema: "
                                + prototype.schema().userDescription(token));
            }
            if (prototype.schema().isAnyTokenSchemaDescriptor()) {
                throw CreateConstraintFailureException.constraintCreationFailed(
                        constraint,
                        token,
                        "Cannot create backing constraint index using an any token schema: "
                                + prototype.schema().userDescription(token));
            }
            if (!prototype.isUnique()) {
                throw CreateConstraintFailureException.constraintCreationFailed(
                        constraint,
                        token,
                        "Cannot create index backed constraint using an index prototype that is not unique: "
                                + prototype.userDescription(token));
            }

            IndexDescriptor index = constraintIndexCreator.createUniquenessConstraintIndex(
                    ktx, constraint, prototype, propertyExistenceEnforcer);
            if (!schemaRead.constraintExists(constraint)) {
                // This looks weird, but since we release the label lock while awaiting population of the index
                // backing this constraint there can be someone else getting ahead of us, creating this exact
                // constraint
                // before we do, so now getting out here under the lock we must check again and if it exists
                // we must at this point consider this an idempotent operation because we verified earlier
                // that it didn't exist and went on to create it.
                constraint =
                        (T) constraint.withOwnedIndexId(index.getId()).withId(commandCreationContext.reserveSchema());
                ktx.txState().constraintDoAdd(constraint, index);
            } else {
                Iterator<ConstraintDescriptor> constraintsWithSchema =
                        schemaRead.constraintsGetForSchema(constraint.schema());
                while (constraintsWithSchema.hasNext()) {
                    ConstraintDescriptor next = constraintsWithSchema.next();
                    if (next.isIndexBackedConstraint()
                            && next.asIndexBackedConstraint().indexType() == constraint.indexType()) {
                        constraint = (T) constraintsWithSchema;
                        break;
                    }
                }
            }
            return constraint;
        } catch (TransactionFailureException e) {
            // Transient errors (e.g. LeaseExpired) are retryable by drivers — let them propagate
            // so they aren't demoted to the database-level CreateConstraintFailureException.
            // Non-transient transaction failures stay wrapped as before.
            if (e.status().code().classification() == Status.Classification.TransientError) {
                throw e;
            }
            throw CreateConstraintFailureException.constraintCreationFailed(constraint, token, e);
        } catch (UniquePropertyValueValidationException | AlreadyConstrainedException e) {
            throw CreateConstraintFailureException.constraintCreationFailed(constraint, token, e);
        }
    }

    @SuppressWarnings("unchecked")
    private <T extends ConstraintDescriptor> T ensureConstraintHasName(T constraint) {
        String maybeName = constraint.getName();
        String name = maybeName != null ? SchemaNameUtil.sanitiseName(maybeName) : generateNameFrom(constraint);
        return (T) constraint.withName(name);
    }

    private String generateNameFrom(SchemaDescriptorSupplier schemaDescriptorSupplier) {
        return SchemaNameUtil.generateName(schemaDescriptorSupplier, token);
    }

    IndexDescriptor findUsableTokenIndex(EntityType entityType) throws IndexNotFoundKernelException {
        AnyTokenSchemaDescriptor descriptor = SchemaDescriptors.forAnyEntityTokens(entityType);
        IndexDescriptor index = schemaRead.index(descriptor, IndexType.LOOKUP);
        if (index != IndexDescriptor.NO_INDEX && schemaRead.indexGetState(index) == InternalIndexState.ONLINE) {
            return index;
        }
        return IndexDescriptor.NO_INDEX;
    }

    @Override
    public void upgradeKernel(KernelUpgrade kernelUpgrade) {
        ktx.txState().kernelDoUpgrade(kernelUpgrade);
    }

    /**
     * Generates default properties for a node based on existing data and added labels.
     * Also performs relevant constraint/security checks for any generated properties and adds them to
     * {@link TransactionState}.
     * @param nodeState the tx state for the node
     * @param txState {@link TransactionState} to mutate with the generated default properties
     * @throws KernelException on constraint violation or conflicting default values
     */
    @SuppressWarnings("resource")
    private void generateDefaultValuesAndCheckConstraints(NodeState nodeState, TransactionState txState)
            throws KernelException {
        IntSet addedLabels = nodeState.labelDiffSets().getAdded();
        Supplier<int[]> keysSupplier = Suppliers.lazyInstance(() -> {
            kernelRead.singleNode(nodeState.getId(), ambientCursors.localNodeCursor());
            if (!ambientCursors.localNodeCursor().next()) {
                throw new IllegalStateException("Node " + nodeState.getId() + " should exist");
            }
            return loadSortedNodePropertyKeyList(
                    ambientCursors.localNodeCursor(), ambientCursors.localPropertyCursor());
        });
        IntObjectMap<Value> defaultProperties = generateDefaultProperties(addedLabels, NODE, nodeState, keysSupplier);
        if (defaultProperties != null) {
            int[] afterLabels = ambientCursors.localNodeCursor().labels().all();
            int[] existingPropertyKeys = keysSupplier.get();
            int[] afterPropertyKeys =
                    combineTokenIds(existingPropertyKeys, defaultProperties.keySet(), IntSets.immutable.empty());
            Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                    storageReader.uniquenessConstraintsGetRelated(
                            addedLabels.toSortedArray(), afterLabels, afterPropertyKeys, false, NODE);
            long entityId = ambientCursors.localNodeCursor().reference();
            SchemaMatcher.onMatchingSchema(
                    uniquenessConstraints.iterator(),
                    TokenConstants.ANY_PROPERTY_KEY,
                    afterPropertyKeys,
                    transactionStateBehaviour,
                    constraint -> validateNoExistingNodeWithExactValues(
                            constraint,
                            storageReader.indexGetForName(constraint.getName()),
                            getAllPropertyValues(
                                    ambientCursors.localNodeCursor(), constraint.schema(), defaultProperties),
                            entityId));
            TokenSet labelsSet = Labels.from(afterLabels);
            MutableIntSet existingPropertyKeysSet = IntSets.mutable.of(existingPropertyKeys);
            for (IntObjectPair<Value> property : defaultProperties.keyValuesView()) {
                ktx.securityAuthorizationHandler()
                        .assertAllowsSetProperty(
                                ktx.securityContext(), this::resolvePropertyKey, labelsSet, property.getOne());
                updater.onPropertyAdd(
                        ambientCursors.localNodeCursor(),
                        ambientCursors.localPropertyCursor(),
                        afterLabels,
                        property.getOne(),
                        existingPropertyKeysSet.toSortedArray(),
                        property.getTwo());
                txState.nodeDoAddProperty(entityId, property.getOne(), property.getTwo());
                existingPropertyKeysSet.add(property.getOne());
            }
        }
    }

    /**
     * Generates default properties for a relationship based on the relationship type.
     * Also performs relevant constraint/security checks for any generated properties and adds them to
     * {@link TransactionState}.
     * @param txState {@link TransactionState} to mutate with the generated default properties
     * @throws KernelException on constraint violation or conflicting default values
     */
    @SuppressWarnings("resource")
    private void generateDefaultValuesAndCheckConstraints(RelationshipState relationshipState, TransactionState txState)
            throws KernelException {
        long relationshipId = relationshipState.getId();
        int relationshipType = relationshipState.getType();
        IntObjectMap<Value> defaultProperties = generateDefaultProperties(
                IntSets.immutable.of(relationshipType),
                RELATIONSHIP,
                relationshipState,
                relationshipState::changedOrRemovedPropertyKeysSorted);
        if (defaultProperties != null) {
            kernelRead.singleRelationship(relationshipId, ambientCursors.localRelationshipCursor());
            if (!ambientCursors.localRelationshipCursor().next()) {
                throw new IllegalStateException("Relationship " + relationshipId + " should exist");
            }
            int[] existingPropertyKeys = loadSortedRelationshipPropertyKeyList(
                    ambientCursors.localRelationshipCursor(), ambientCursors.localPropertyCursor());
            int[] afterPropertyKeys =
                    combineTokenIds(existingPropertyKeys, defaultProperties.keySet(), IntSets.immutable.empty());
            Collection<IndexBackedConstraintDescriptor> uniquenessConstraints =
                    storageReader.uniquenessConstraintsGetRelated(
                            new int[] {relationshipType}, afterPropertyKeys, RELATIONSHIP);
            SchemaMatcher.onMatchingSchema(
                    uniquenessConstraints.iterator(),
                    TokenConstants.ANY_PROPERTY_KEY,
                    afterPropertyKeys,
                    transactionStateBehaviour,
                    constraint -> validateNoExistingRelWithExactValues(
                            constraint,
                            storageReader.indexGetForName(constraint.getName()),
                            getAllPropertyValues(
                                    ambientCursors.localRelationshipCursor(), constraint.schema(), defaultProperties),
                            relationshipId));
            MutableIntSet existingPropertyKeysSet = IntSets.mutable.of(existingPropertyKeys);
            for (IntObjectPair<Value> property : defaultProperties.keyValuesView()) {
                ktx.securityAuthorizationHandler()
                        .assertAllowsSetProperty(
                                ktx.securityContext(), this::resolvePropertyKey, relationshipType, property.getOne());
                updater.onPropertyAdd(
                        ambientCursors.localRelationshipCursor(),
                        ambientCursors.localPropertyCursor(),
                        relationshipType,
                        property.getOne(),
                        existingPropertyKeysSet.toSortedArray(),
                        property.getTwo());
                txState.relationshipDoAddProperty(
                        relationshipId,
                        relationshipType,
                        relationshipState.getStartNodeId(),
                        relationshipState.getEndNodeId(),
                        property.getOne(),
                        property.getTwo());
                existingPropertyKeysSet.add(property.getOne());
            }
        }
    }

    /**
     * Looks at added entity tokens for the entity and generates default values for matching type constraints
     * for properties that the entity doesn't already have.
     * @param entityTokens entity tokens added for this entity in this write operation call
     * @param entityType type of entity
     * @param entityTxState tx state for this entity to use for doing a fast in-memory check before requiring
     * to load keys from the entity using the cursor.
     * @param existingPropertyKeysSupplier supplier of existing property keys, which is only called if it turns
     * out that there are default values to generate for this entity
     * @return a map of generated default properties that should be added to the entity, or {@code null} if
     * no default properties were generated for this entity
     * @throws ConflictingDefaultValuesException if more than one type constraint generates a default value for
     * the same property
     */
    private IntObjectMap<Value> generateDefaultProperties(
            IntSet entityTokens,
            EntityType entityType,
            EntityState entityTxState,
            Supplier<int[]> existingPropertyKeysSupplier)
            throws ConflictingDefaultValuesException {
        IntIterator tokenIterator = entityTokens.intIterator();
        MutableIntObjectMap<Value> properties = null;
        int[] existingPropertyKeys = null;
        while (tokenIterator.hasNext()) {
            int token = tokenIterator.next();
            for (TypeConstraintDescriptor typeConstraint :
                    storageReader.typeConstraintsWithDefaultValue(token, entityType)) {
                DefaultValue defaultValue = typeConstraint.defaultValue().orElseThrow();
                int propertyKeyId = typeConstraint.schema().getPropertyId();
                if (existingPropertyKeys == null) {
                    existingPropertyKeys = existingPropertyKeysSupplier.get();
                }
                if (Arrays.binarySearch(existingPropertyKeys, propertyKeyId) < 0) {
                    if (properties == null) {
                        properties = IntObjectMaps.mutable.empty();
                    }
                    if (properties.put(propertyKeyId, defaultValue.value()) != null) {
                        throw conflictingDefaultValues(entityTokens, entityType, typeConstraint, entityTxState.getId());
                    }
                }
            }
        }
        return properties;
    }

    /**
     * Finds the other type constraint that also generates a default value for the same property as the given
     * constraint, i.e. the reason why the default value for that property is ambiguous.
     */
    private ConflictingDefaultValuesException conflictingDefaultValues(
            IntSet entityTokens, EntityType entityType, TypeConstraintDescriptor constraint, long entityId) {
        int propertyKeyId = constraint.schema().getPropertyId();
        IntIterator tokenIterator = entityTokens.intIterator();
        while (tokenIterator.hasNext()) {
            for (TypeConstraintDescriptor candidate :
                    storageReader.typeConstraintsWithDefaultValue(tokenIterator.next(), entityType)) {
                if (candidate.schema().getPropertyId() == propertyKeyId && !candidate.equals(constraint)) {
                    return ConflictingDefaultValuesException.conflictingDefaultValues(
                            constraint, candidate, entityId, token);
                }
            }
        }
        throw new IllegalStateException(format(
                "Expected another type constraint with a default value for propertyKey=%d on %s(%d).",
                propertyKeyId, entityType, entityId));
    }

    @Override
    public void completeTxState(TransactionState txState) throws KernelException {
        IntSet relevantLabels = storageReader.typeConstraintsWithDefaultValueEntityTokens(NODE);
        for (NodeState state : txState.modifiedNodesWithAnyOfAddedLabels(relevantLabels)) {
            generateDefaultValuesAndCheckConstraints(state, txState);
        }

        IntSet relationshipTypesPredicate = storageReader.typeConstraintsWithDefaultValueEntityTokens(RELATIONSHIP);
        for (RelationshipState state :
                txState.createdRelationshipsWithAnyOfRelationshipTypes(relationshipTypesPredicate)) {
            generateDefaultValuesAndCheckConstraints(state, txState);
        }
    }

    @FunctionalInterface
    private interface NodeValidatorWithIndex {
        void validate(
                NodeLabelIndexCursor allNodes,
                NodeCursor nodeCursor,
                PropertyCursor propertyCursor,
                TokenNameLookup tokenNameLookup,
                BooleanSupplier doContinue)
                throws CreateConstraintFailureException;
    }

    @FunctionalInterface
    private interface NodeValidatorWithoutIndex {
        void validate(
                FilteringNodeCursorWrapper nodeCursor, PropertyCursor propertyCursor, TokenNameLookup tokenNameLookup)
                throws CreateConstraintFailureException;
    }

    @FunctionalInterface
    private interface RelValidatorWithIndex {
        void validate(
                RelationshipTypeIndexCursor relationships,
                PropertyCursor propertyCursor,
                TokenNameLookup tokenNameLookup,
                BooleanSupplier doContinue)
                throws CreateConstraintFailureException;
    }

    @FunctionalInterface
    private interface RelValidatorWithoutIndex {
        void validate(
                FilteringRelationshipScanCursorWrapper relationshipCursor,
                PropertyCursor propertyCursor,
                TokenNameLookup tokenNameLookup)
                throws CreateConstraintFailureException;
    }
}
