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

import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.ParallelUtils.partitionIdSpace;
import static org.neo4j.internal.blockformat.ParallelUtils.runAllTasks;
import static org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException.Phase.VERIFICATION;

import java.io.IOException;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Function;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.set.MutableSet;
import org.neo4j.batchimport.api.ConstraintsValidator;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.BlockStorageReader;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.constraints.NodeLabelExistenceConstraintDescriptor;
import org.neo4j.internal.schema.constraints.RelationshipEndpointLabelConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.api.exceptions.schema.NodeLabelExistenceMissingLabelException;
import org.neo4j.kernel.api.exceptions.schema.NodePropertyExistenceException;
import org.neo4j.kernel.api.exceptions.schema.PropertyTypeException;
import org.neo4j.kernel.api.exceptions.schema.RelationshipEndpointLabelMissingLabelException;
import org.neo4j.kernel.api.exceptions.schema.RelationshipPropertyExistenceException;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;

public class PartitionedConstraintValidator implements ConstraintsValidator {

    private static final int MIN_PARTITION_SIZE = 100;

    private final MutableSet<ConstraintDescriptor> nodeDescriptors = Sets.mutable.empty();

    private final MutableSet<ConstraintDescriptor> relationshipDescriptors = Sets.mutable.empty();

    private final Stores stores;

    private final TokenHolders tokenHolders;

    private final CursorContextFactory contextFactory;

    private final MemoryTracker memoryTracker;

    private final int workerCount;

    private final Collector badCollector;

    public PartitionedConstraintValidator(
            Stores stores,
            TokenHolders tokenHolders,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker,
            int workerCount,
            Collector badCollector) {
        this.stores = stores;
        this.tokenHolders = tokenHolders;
        this.contextFactory = contextFactory;
        this.memoryTracker = memoryTracker;
        this.workerCount = workerCount;
        this.badCollector = badCollector;
    }

    @Override
    public boolean add(ConstraintDescriptor descriptor) {
        // node uniqueness is covered during creation of backing index so no pass needed here
        if (descriptor.isKeyConstraint()
                || descriptor.isPropertyTypeConstraint()
                || descriptor.isPropertyExistenceConstraint()
                || descriptor.isRelationshipEndpointLabelConstraint()
                || descriptor.isNodeLabelExistenceConstraint()) {
            if (descriptor.schema().entityType() == EntityType.NODE) {
                nodeDescriptors.add(descriptor);
            } else {
                relationshipDescriptors.add(descriptor);
            }

            return true;
        }

        return false;
    }

    @Override
    public Set<ConstraintDescriptor> validate(ProgressListener validationProgress) throws IOException {
        if (nodeDescriptors.isEmpty() && relationshipDescriptors.isEmpty()) {
            return Collections.emptySet();
        }

        final var partitions = Lists.mutable.<Callable<Void>>empty();
        final var failedDescriptors = new CopyOnWriteArraySet<ConstraintDescriptor>();
        for (var partitionBoundary : partitionIdSpace(stores.x1Store.getHighId(), workerCount, MIN_PARTITION_SIZE)) {
            partitions.add(() -> {
                try (var readers = Readers.create(stores, tokenHolders, contextFactory, memoryTracker);
                        var partitionProgress = validationProgress.threadLocalReporter()) {
                    readers.nodeCursor.scanRange(partitionBoundary.fromId(), partitionBoundary.toId());
                    while (readers.nodeCursor.next()) {
                        validateNodeConstraints(
                                readers.nodeCursor, readers.propertyCursor, partitionProgress, failedDescriptors);
                        validateRelationship(
                                readers.nodeCursor,
                                readers.relCursor,
                                readers.propertyCursor,
                                partitionProgress,
                                failedDescriptors);
                    }
                    return null;
                }
            });
        }

        runAllTasks("EntitiesConstraintValidation", partitions);
        return Collections.unmodifiableSet(failedDescriptors);
    }

    private void validateNodeConstraints(
            BlockNodeCursor nodeCursor,
            BlockPropertyCursor propertyCursor,
            ProgressListener validationProgress,
            Set<ConstraintDescriptor> failedDescriptors) {
        if (nodeDescriptors.isEmpty()) {
            return;
        }

        try {
            final var nodeLabels = nodeCursor.labels();
            for (var descriptor : nodeDescriptors) {
                final var schema = descriptor.schema();
                if (applies(nodeLabels, schema.getEntityTokenIds())) {
                    if (descriptor.isPropertyTypeConstraint()) {
                        validatePropertyType(
                                        tokenHolders,
                                        nodeCursor,
                                        propertyCursor,
                                        descriptor.asPropertyTypeConstraint(),
                                        schema.getPropertyIds())
                                .ifPresent(ex -> reportFailure(descriptor, EntityType.NODE, ex, failedDescriptors));
                    }
                    if (descriptor.isPropertyExistenceConstraint() || descriptor.isKeyConstraint()) {
                        validateExistence(
                                        nodeCursor,
                                        propertyCursor,
                                        schema.asLabelSchemaDescriptor(),
                                        typeSchema -> NodePropertyExistenceException.propertyPresenceViolation(
                                                typeSchema,
                                                tokenHolders,
                                                descriptor,
                                                VERIFICATION,
                                                nodeCursor.entityReference()))
                                .ifPresent(ex -> reportFailure(descriptor, EntityType.NODE, ex, failedDescriptors));
                    }
                    if (descriptor instanceof NodeLabelExistenceConstraintDescriptor desc) {
                        validateNodeLabelExistence(tokenHolders.lookupWithIds(), nodeCursor, desc)
                                .ifPresent(ex -> reportFailure(descriptor, EntityType.NODE, ex, failedDescriptors));
                    }
                }
            }
        } finally {
            validationProgress.add(1L);
        }
    }

    private void validateRelationship(
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relCursor,
            BlockPropertyCursor propertyCursor,
            ProgressListener validationProgress,
            Set<ConstraintDescriptor> failedDescriptors) {
        if (relationshipDescriptors.isEmpty()) {
            return;
        }

        nodeCursor.relationships(relCursor, RelationshipSelection.ALL_RELATIONSHIPS);
        while (relCursor.next()) {
            try {
                final var relType = relCursor.type();
                final var relDirection = relCursor.currentDirection();
                for (var descriptor : relationshipDescriptors) {
                    final var schema = descriptor.schema();
                    if (relType == schema.getRelTypeId()) {
                        // Relationship endpoint constraints must able to verify both ends of the relationship.
                        if (descriptor instanceof RelationshipEndpointLabelConstraintDescriptor desc) {
                            validateRelationshipEndpointLabel(tokenHolders, relCursor, nodeCursor, desc)
                                    .ifPresent(ex ->
                                            reportFailure(descriptor, EntityType.RELATIONSHIP, ex, failedDescriptors));
                        }
                        if (relDirection.matches(Direction.OUTGOING)) {
                            // For relationship-centric constraints, we only check the conditions on the outgoing side,
                            // to avoid visiting the same relationship twice.
                            if (descriptor.isPropertyTypeConstraint()) {
                                validatePropertyType(
                                                tokenHolders,
                                                relCursor,
                                                propertyCursor,
                                                descriptor.asPropertyTypeConstraint(),
                                                schema.getPropertyIds())
                                        .ifPresent(ex -> reportFailure(
                                                descriptor, EntityType.RELATIONSHIP, ex, failedDescriptors));
                            }
                            if (descriptor.isPropertyExistenceConstraint() || descriptor.isKeyConstraint()) {
                                validateExistence(
                                                relCursor,
                                                propertyCursor,
                                                schema.asRelationshipTypeSchemaDescriptor(),
                                                typeSchema ->
                                                        RelationshipPropertyExistenceException
                                                                .propertyPresenceViolation(
                                                                        typeSchema,
                                                                        tokenHolders,
                                                                        descriptor,
                                                                        VERIFICATION,
                                                                        relCursor.entityReference()))
                                        .ifPresent(ex -> reportFailure(
                                                descriptor, EntityType.RELATIONSHIP, ex, failedDescriptors));
                            }
                        }
                    }
                }
            } finally {
                validationProgress.add(1L);
            }
        }
    }

    private void reportFailure(
            ConstraintDescriptor descriptor,
            EntityType entityType,
            ConstraintValidationException error,
            Set<ConstraintDescriptor> failedDescriptors) {
        badCollector.collectSchemaCommandFailure(entityType, error.getUserMessage(tokenHolders));
        failedDescriptors.add(descriptor);
    }

    private static boolean applies(int[] labelTokens, int[] schemaTokens) {
        var matched = 0;
        for (var schemaToken : schemaTokens) {
            for (var entityToken : labelTokens) {
                if (schemaToken == entityToken) {
                    matched++;
                }
            }
        }
        return matched == schemaTokens.length;
    }

    private static <SCHEMA extends SchemaDescriptor> Optional<ConstraintValidationException> validateExistence(
            StorageEntityCursor entityCursor,
            BlockPropertyCursor propertyCursor,
            SCHEMA descriptor,
            Function<SCHEMA, ConstraintValidationException> errorBuilder) {
        final var propertyKeyIds = descriptor.getPropertyIds();
        entityCursor.properties(propertyCursor, PropertySelection.onlyKeysSelection(propertyKeyIds));
        var numProperties = propertyKeyIds.length;
        while (propertyCursor.next()) {
            numProperties--;
        }
        return numProperties == 0 ? Optional.empty() : Optional.of(errorBuilder.apply(descriptor));
    }

    private static Optional<ConstraintValidationException> validatePropertyType(
            TokenHolders tokenHolders,
            StorageEntityCursor entityCursor,
            BlockPropertyCursor propertyCursor,
            TypeConstraintDescriptor typeConstraint,
            int... propertyKeyIds) {
        entityCursor.properties(propertyCursor, PropertySelection.selection(propertyKeyIds));
        if (propertyCursor.next()
                && TypeRepresentation.disallows(typeConstraint.propertyType(), propertyCursor.propertyValue())) {
            return Optional.of(PropertyTypeException.propertyTypeVerificationFailed(
                    typeConstraint, entityCursor.entityReference(), tokenHolders, propertyCursor.propertyValue()));
        }

        return Optional.empty();
    }

    private static Optional<ConstraintValidationException> validateNodeLabelExistence(
            TokenNameLookup tokenNameLookup,
            BlockNodeCursor nodeCursor,
            NodeLabelExistenceConstraintDescriptor descriptor) {
        assert nodeCursor.hasLabel(descriptor.schemaLabelId());

        if (!nodeCursor.hasLabel(descriptor.requiredLabelId())) {
            return Optional.of(NodeLabelExistenceMissingLabelException.tokenPresenceVerificationFailed(
                    descriptor, VERIFICATION, nodeCursor.entityReference(), tokenNameLookup));
        } else {
            return Optional.empty();
        }
    }

    private static Optional<ConstraintValidationException> validateRelationshipEndpointLabel(
            TokenNameLookup tokenNameLookup,
            BlockRelationshipTraversalCursor relCursor,
            BlockNodeCursor nodeCursor,
            RelationshipEndpointLabelConstraintDescriptor descriptor) {
        var targettedDirection =
                switch (descriptor.endpointType()) {
                    case START -> Direction.OUTGOING;
                    case END -> Direction.INCOMING;
                };
        if (relCursor.currentDirection().matches(targettedDirection)
                && !nodeCursor.hasLabel(descriptor.endpointLabelId())) {
            return Optional.of(RelationshipEndpointLabelMissingLabelException.endpointLabelPresenceVerificationFailed(
                    descriptor,
                    VERIFICATION,
                    relCursor.entityReference(),
                    nodeCursor.entityReference(),
                    tokenNameLookup));
        }
        return Optional.empty();
    }

    private record Readers(
            StoreCursors storeCursors,
            BlockStorageReader storageReader,
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relCursor,
            BlockPropertyCursor propertyCursor,
            CursorContext cursorContext)
            implements AutoCloseable {
        private static Readers create(
                Stores stores,
                TokenHolders tokenHolders,
                CursorContextFactory contextFactory,
                MemoryTracker memoryTracker) {
            final var cursorContext = contextFactory.create("PartitionedConstraintValidatorContext");
            final var storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
            final var storageReader = new BlockStorageReader(
                    stores, InternalErrorTracer.NO_TRACER, NO_TRACING, tokenHolders, contextFactory);
            return new Readers(
                    storeCursors,
                    storageReader,
                    storageReader.allocateNodeCursor(cursorContext, storeCursors, memoryTracker),
                    storageReader.allocateRelationshipTraversalCursor(cursorContext, storeCursors, memoryTracker),
                    storageReader.allocatePropertyCursor(cursorContext, storeCursors, memoryTracker),
                    cursorContext);
        }

        @Override
        public void close() throws Exception {
            IOUtils.closeAll(cursorContext, propertyCursor, relCursor, nodeCursor, storageReader, storeCursors);
        }
    }
}
