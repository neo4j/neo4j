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

import static java.lang.Math.toIntExact;
import static org.neo4j.internal.helpers.collection.Iterators.loop;
import static org.neo4j.kernel.KernelVersion.VERSION_TYPE_CONSTRAINT_DEFAULT_VALUE_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_VECTOR_INDEX_SINGLE_STAGE_FILTERING;

import java.util.Iterator;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Consumer;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.kernel.api.Upgrade;
import org.neo4j.internal.kernel.api.exceptions.TransactionFailureException;
import org.neo4j.internal.kernel.api.exceptions.schema.DuplicateSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.SchemaRuleNotFoundException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.ConstraintType;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.constraints.KeyConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.internal.schema.constraints.UniquenessConstraintDescriptor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.api.exceptions.Status;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.ConstraintRuleAccessor;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.EntityChange;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.token.api.NamedToken;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.ValueTuple;

class CommandCreator implements TxStateVisitor, KernelVersionProvider {
    private final BlockCommandSerialization serialization;
    private final Consumer<StorageCommand> commands;
    private final Stores stores;
    private final ConstraintRuleAccessor constraintSemantics;
    private final CursorContext cursorContext;
    private final MemoryTracker memoryTracker;
    private final GraphUpdates graphUpdates;
    private final LongSet createdAndDeletedRelationships;

    CommandCreator(
            BlockCommandCreationContext creationContext,
            BlockCommandSerialization serialization,
            Consumer<StorageCommand> commands,
            Stores stores,
            ConstraintRuleAccessor constraintSemantics,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            boolean multiversion,
            boolean finalChunk,
            LongSet createdAndDeletedRelationships) {
        this.serialization = serialization;
        this.createdAndDeletedRelationships =
                multiversion && !finalChunk ? createdAndDeletedRelationships : LongSets.immutable.empty();
        this.commands = commands;
        this.stores = stores;
        this.constraintSemantics = constraintSemantics;
        this.cursorContext = cursorContext;
        this.memoryTracker = memoryTracker;
        this.graphUpdates = serialization.instantiateGraphUpdates(
                stores,
                creationContext.commitSerializationBuffers,
                creationContext.tombstonesToWrite(finalChunk),
                memoryTracker,
                cursorContext,
                storeCursors,
                creationContext.idSequenceProvider(),
                multiversion);
    }

    @Override
    public void visitCreatedNode(long id) {
        graphUpdates.create(id);
    }

    @Override
    public void visitDeletedNode(long id) {
        graphUpdates.delete(id);
    }

    @Override
    public void visitRelationshipModifications(RelationshipModifications modifications) {
        modifications.creations().forEach(this::visitCreatedRelationship);
        modifications.deletions().forEach(this::visitDeletedRelationship);
        modifications.updates().forEach(this::visitUpdatedRelationship);
    }

    private void visitCreatedRelationship(
            long id,
            int type,
            long startNode,
            long endNode,
            Iterable<StorageProperty> addedProperties,
            IntIterable ignored2) {
        graphUpdates.createRelationship(id, type, startNode, endNode, addedProperties);
    }

    private void visitDeletedRelationship(
            long id, int type, long startNode, long endNode, Iterable<StorageProperty> ignored1, IntIterable ignored3) {
        graphUpdates.deleteRelationship(id, type, startNode, endNode);
    }

    private void visitUpdatedRelationship(
            long id,
            int type,
            long startNode,
            long endNode,
            Iterable<StorageProperty> addedProperties,
            IntIterable removedProperties) {
        graphUpdates.updateRelationship(id, type, startNode, endNode, addedProperties, removedProperties);
    }

    @Override
    public void visitNodePropertyChanges(long id, Iterable<StorageProperty> added, IntIterable removed) {
        graphUpdates.updateNodeProperties(id, added, removed);
    }

    @Override
    public void visitNodeLabelChanges(long id, IntSet added, IntSet removed) {
        graphUpdates.updateLabels(id, added, removed);
    }

    @Override
    public void visitAddedIndex(IndexDescriptor element) throws KernelException {
        KernelVersion kernelVersion = kernelVersion();

        SchemaDescriptor schema = element.schema();
        if (element.getIndexType() == IndexType.VECTOR) {
            switch (schema.entityType()) {
                case NODE -> {
                    if (kernelVersion.isLessThan(KernelVersion.VERSION_NODE_VECTOR_INDEX_INTRODUCED)) {
                        throw upgradeNeededForSchemaRule(
                                "index", element, kernelVersion, KernelVersion.VERSION_NODE_VECTOR_INDEX_INTRODUCED);
                    }
                }
                case RELATIONSHIP -> {
                    if (kernelVersion.isLessThan(KernelVersion.VERSION_VECTOR_2_INTRODUCED)) {
                        throw upgradeNeededForSchemaRule(
                                "index", element, kernelVersion, KernelVersion.VERSION_VECTOR_2_INTRODUCED);
                    }
                }
            }

            if ((schema.getEntityTokenIds().length > 1 || schema.getPropertyIds().length > 1)
                    && kernelVersion.isLessThan(VERSION_VECTOR_INDEX_SINGLE_STAGE_FILTERING)) {
                throw upgradeNeededForSchemaRule(
                        "index", element, kernelVersion, VERSION_VECTOR_INDEX_SINGLE_STAGE_FILTERING);
            }
        }

        commands.accept(BlockCommand.Schema.create(serialization, element, Mode.CREATE, memoryTracker));
    }

    @Override
    public void visitRemovedIndex(IndexDescriptor element) {
        commands.accept(BlockCommand.Schema.create(serialization, element, Mode.DELETE, memoryTracker));
    }

    @Override
    public void visitAddedConstraint(ConstraintDescriptor constraint) throws KernelException {
        KernelVersion kernelVersion = kernelVersion();
        String schemaType = "constraint";
        // When adding new constraints make sure to add kernel version checks

        // switch expression for compile-time exhaustive check
        constraint = switch (constraint.type()) {
            case UNIQUE -> {
                UniquenessConstraintDescriptor uniquenessConstraint = constraint.asUniquenessConstraint();
                commands.accept(
                        BlockCommand.Schema.create(serialization, uniquenessConstraint, Mode.CREATE, memoryTracker));

                // This also means updating the index to have this constraint as owner
                IndexDescriptor index = (IndexDescriptor)
                        stores.schemaStore.loadRule(uniquenessConstraint.ownedIndexId(), cursorContext);
                commands.accept(BlockCommand.Schema.create(
                        serialization,
                        index.withOwningConstraintId(uniquenessConstraint.getId()),
                        Mode.UPDATE,
                        memoryTracker));

                yield uniquenessConstraint;
            }
            case EXISTS -> {
                ConstraintDescriptor existenceConstraint =
                        constraintSemantics.createExistenceConstraint(constraint, stores.tokenNameLookup);
                commands.accept(
                        BlockCommand.Schema.create(serialization, existenceConstraint, Mode.CREATE, memoryTracker));
                yield existenceConstraint;
            }
            case UNIQUE_EXISTS -> {
                KeyConstraintDescriptor keyConstraint = constraint.asKeyConstraint();
                commands.accept(BlockCommand.Schema.create(serialization, keyConstraint, Mode.CREATE, memoryTracker));
                IndexDescriptor index =
                        (IndexDescriptor) stores.schemaStore.loadRule(keyConstraint.ownedIndexId(), cursorContext);
                commands.accept(BlockCommand.Schema.create(
                        serialization,
                        index.withOwningConstraintId(keyConstraint.getId()),
                        Mode.UPDATE,
                        memoryTracker));
                yield keyConstraint;
            }
            case PROPERTY_TYPE -> {
                TypeConstraintDescriptor descriptor = constraint.asPropertyTypeConstraint();
                ConstraintDescriptor propertyTypeConstraint =
                        constraintSemantics.createPropertyTypeConstraint(descriptor, stores.tokenNameLookup);
                if (kernelVersion.isLessThan(KernelVersion.VERSION_UNIONS_AND_LIST_TYPE_CONSTRAINTS_INTRODUCED)
                        && (TypeRepresentation.isUnion(descriptor.propertyType())
                                || TypeRepresentation.hasListTypes(descriptor.propertyType()))) {
                    throw upgradeNeededForSchemaRule(
                            schemaType,
                            constraint,
                            kernelVersion,
                            KernelVersion.VERSION_UNIONS_AND_LIST_TYPE_CONSTRAINTS_INTRODUCED);
                }
                if (kernelVersion.isLessThan(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED)
                        && TypeRepresentation.hasVectorTypes(descriptor.propertyType())) {
                    throw upgradeNeededForSchemaRule(
                            schemaType, constraint, kernelVersion, KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
                }
                if (descriptor.defaultValue().isPresent()) {
                    if (kernelVersion.isLessThan(VERSION_TYPE_CONSTRAINT_DEFAULT_VALUE_INTRODUCED)) {
                        throw upgradeNeededForSchemaRule(
                                schemaType,
                                constraint,
                                kernelVersion,
                                VERSION_TYPE_CONSTRAINT_DEFAULT_VALUE_INTRODUCED);
                    }
                }
                commands.accept(
                        BlockCommand.Schema.create(serialization, propertyTypeConstraint, Mode.CREATE, memoryTracker));
                yield propertyTypeConstraint;
            }
            case RELATIONSHIP_ENDPOINT_LABEL -> {
                if (kernelVersion.isLessThan(
                        KernelVersion.VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED)) {
                    throw upgradeNeededForSchemaRule(
                            schemaType,
                            constraint,
                            kernelVersion,
                            KernelVersion
                                    .VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED);
                }

                ConstraintDescriptor relationshipEndpointLabelConstraint =
                        constraintSemantics.createRelationshipEndpointLabelConstraint(
                                constraint.asRelationshipEndpointLabelConstraint(), stores.tokenNameLookup);
                commands.accept(BlockCommand.Schema.create(
                        serialization, relationshipEndpointLabelConstraint, Mode.CREATE, memoryTracker));
                yield relationshipEndpointLabelConstraint;
            }
            case NODE_LABEL_EXISTENCE -> {
                if (kernelVersion.isLessThan(
                        KernelVersion.VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED)) {
                    throw upgradeNeededForSchemaRule(
                            schemaType,
                            constraint,
                            kernelVersion,
                            KernelVersion
                                    .VERSION_RELATIONSHIP_ENDPOINT_LABEL_AND_LABEL_EXISTENCE_CONSTRAINTS_INTRODUCED);
                }

                ConstraintDescriptor nodeLabelExistenceConstraint =
                        constraintSemantics.createNodeLabelExistenceConstraint(
                                constraint.asNodeLabelExistenceConstraint(), stores.tokenNameLookup);
                commands.accept(BlockCommand.Schema.create(
                        serialization, nodeLabelExistenceConstraint, Mode.CREATE, memoryTracker));
                yield nodeLabelExistenceConstraint;
            }
        };
    }

    @Override
    public void visitRemovedConstraint(ConstraintDescriptor constraint) {
        try {
            constraint = stores.schemaStore.loadRule(constraint, cursorContext);
            commands.accept(BlockCommand.Schema.create(serialization, constraint, Mode.DELETE, memoryTracker));
            if (constraint.type() == ConstraintType.UNIQUE) {
                // Remove the index for the constraint as well
                Iterator<IndexDescriptor> indexes = stores.schemaCache.indexesForSchema(constraint.schema());
                for (IndexDescriptor index : loop(indexes)) {
                    OptionalLong owningConstraintId = index.getOwningConstraintId();
                    if (owningConstraintId.isPresent() && owningConstraintId.getAsLong() == constraint.getId()) {
                        visitRemovedIndex(index);
                    }
                    // Note that we _could_ also go through all the matching indexes that have isUnique == true and no
                    // owning constraint id, and remove those
                    // as well. These might be orphaned indexes from failed constraint creations. However, since we want
                    // to allow multiple indexes and
                    // constraints on the same schema, they could also be constraint indexes that are currently
                    // populating for other constraints, and if that's
                    // the case, then we cannot remove them, since that would ruin the constraint they are being built
                    // for.
                }
            }
        } catch (SchemaRuleNotFoundException e) {
            throw new IllegalStateException(
                    "Constraint to be removed should exist, since its existence should have been validated earlier "
                            + "and the schema should have been locked.",
                    e);
        } catch (DuplicateSchemaRuleException e) {
            throw new IllegalStateException("Multiple constraints found for specified label and property.", e);
        } catch (MalformedSchemaRuleException e) {
            throw new IllegalStateException("Malformed schema rule", e);
        }
    }

    @Override
    public void visitCreatedLabelToken(long id, String name, boolean internal) {
        commands.accept(BlockCommand.LabelToken.create(
                serialization, new NamedToken(name, toIntExact(id), internal), memoryTracker));
    }

    @Override
    public void visitCreatedPropertyKeyToken(long id, String name, boolean internal) {
        commands.accept(BlockCommand.PropertyKeyToken.create(
                serialization, new NamedToken(name, toIntExact(id), internal), memoryTracker));
    }

    @Override
    public void visitCreatedRelationshipTypeToken(long id, String name, boolean internal) {
        commands.accept(BlockCommand.RelationshipTypeToken.create(
                serialization, new NamedToken(name, toIntExact(id), internal), memoryTracker));
    }

    @Override
    public void visitValueIndexUpdate(
            IndexDescriptor descriptor, long entityId, ValueTuple values, EntityChange entityChange) {}

    @Override
    public void visitKernelUpgrade(Upgrade.KernelUpgrade kernelUpgrade) {
        Preconditions.checkState(
                kernelUpgrade.to().isGreaterThan(kernelUpgrade.from()),
                "Can not downgrade from %s to %s",
                kernelUpgrade.from(),
                kernelUpgrade.to());
        commands.accept(BlockCommand.UpgradeCommand.create(
                serialization, kernelUpgrade.from(), kernelUpgrade.to(), kernelUpgrade.logFormatTo(), memoryTracker));
    }

    @Override
    public void visitCreateVectorStore(VectorStoreIdType vectorStoreToCreate) {
        stores.vectorStores.ensureAllowedToCreateStore(
                vectorStoreToCreate.coordinate(), vectorStoreToCreate.dimensions());
        commands.accept(BlockCommand.VectorStoreCreateCommand.create(
                serialization, vectorStoreToCreate.coordinate(), vectorStoreToCreate.dimensions(), memoryTracker));
    }

    @Override
    public void visitOntologyChange(String after) {
        var before = stores.ontology.get();
        if (!Objects.equals(before, after)) {
            commands.accept(BlockCommand.OntologyCommand.create(serialization, before, after, memoryTracker));
        }
    }

    @Override
    public void visitLockNodesIfBothDense(long nodeA, long nodeB) {
        graphUpdates.lockNodesIfBothDense(nodeA, nodeB);
    }

    @Override
    public KernelVersion kernelVersion() {
        return serialization.kernelVersion();
    }

    @Override
    public void finishVisit() throws KernelException {
        createdAndDeletedRelationships.forEach(graphUpdates::relationshipDeletedInThisBatch);
        graphUpdates.extractUpdates(commands);
    }

    @Override
    public void close() throws KernelException {
        graphUpdates.close();
    }

    private static TransactionFailureException upgradeNeededForSchemaRule(
            String schemaType, SchemaRule schemaRule, KernelVersion actualVersion, KernelVersion requiredVersion) {
        return TransactionFailureException.internalError(
                Status.General.UpgradeRequired,
                CommandCreator.class.getSimpleName(),
                "Operations on %s '%s' not allowed. "
                        + "Required kernel version for this transaction is %s, but actual version was %s.",
                schemaType,
                schemaRule,
                requiredVersion.name(),
                actualVersion.name());
    }
}
