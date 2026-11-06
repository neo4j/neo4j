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
import static org.neo4j.internal.blockformat.importer.BatchNodeWorker.propertyKeysToBeDefaulted;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.mappedFraction;
import static org.neo4j.internal.schema.SchemaDescriptors.forAnyEntityTokens;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.IndexImporter.Writer;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.ImportStoresContext;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageProperty;

class SchemaEntryWritingStep implements AutoCloseable {

    private static final IntSet EMPTY_INTS = IntSets.immutable.empty();

    private final FileSystemAbstraction fs;
    private final ImportStoresContext importStoresContext;
    private final BlockCommandSerialization serialization;
    private final BlockFormatVersion version;
    private final CommandApplierFactory commandApplierFactory;
    private final IndexImporterFactory indexImporterFactory;
    private final SchemaMonitors nodeSchemaMonitors;
    private final SchemaMonitors relationshipSchemaMonitors;
    private final SchemaMonitors relationshipEndpointLabelSchemaMonitors;
    private final BatchingTokens relationshipTypeTokens;
    private final ProgressMonitorFactory progressFactory;
    private final Collector badCollector;
    private final DetailedProgressReportBase detailedProgressReport;
    private final MemoryTracker memoryTracker;
    private final CursorContextFactory contextFactory;

    private final IndexImporter nodeLookupIndexer;
    private final IndexImporter relsLookupIndexer;

    // TODO make these roaring Bitsets as these could get very large and take up loads of heap
    //  Roaring is way more efficient space-wise
    // NOTE this list is not synchronized as the relationship IDs are never accessed concurrently
    // (only read in completeSchemaAndDeleteViolatingData). The list _is_ updated in a synchronized fashion as each
    // batch of relationship IDs added via a SchemaHandler is running concurrently with other SchemaHandler(s)
    private final MutableList<LongSet> violatingRelationshipIdsPerRange;

    SchemaEntryWritingStep(
            FileSystemAbstraction fs,
            ImportStoresContext importStoresContext,
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            CommandApplierFactory commandApplierFactory,
            IndexImporterFactory indexImporterFactory,
            SchemaMonitors nodeSchemaMonitors,
            SchemaMonitors relationshipSchemaMonitors,
            SchemaMonitors relationshipEndpointLabelSchemaMonitors,
            BatchingTokens relationshipTypeTokens,
            ProgressMonitorFactory progressFactory,
            Collector badCollector,
            DetailedProgressReportBase detailedProgressReport,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory)
            throws IOException {
        this.fs = fs;
        this.importStoresContext = importStoresContext;
        this.serialization = serialization;
        this.version = version;
        this.commandApplierFactory = commandApplierFactory;
        this.indexImporterFactory = indexImporterFactory;
        this.nodeSchemaMonitors = nodeSchemaMonitors;
        this.relationshipSchemaMonitors = relationshipSchemaMonitors;
        this.relationshipEndpointLabelSchemaMonitors = relationshipEndpointLabelSchemaMonitors;
        this.relationshipTypeTokens = relationshipTypeTokens;
        this.progressFactory = progressFactory;
        this.badCollector = badCollector;
        this.detailedProgressReport = detailedProgressReport;
        this.memoryTracker = memoryTracker;
        this.contextFactory = contextFactory;

        try (var cursorContext = contextFactory.create("SchemaEntryWritingStepLookupFinders")) {
            this.nodeLookupIndexer = indexImporter(EntityType.NODE, cursorContext);
            this.relsLookupIndexer = indexImporter(EntityType.RELATIONSHIP, cursorContext);
        }

        // Relationships that were written but violate a cross-range endpoint-label constraint, detected on the range's
        // final pass once both endpoint nodes exist. These are deleted from the store.
        this.violatingRelationshipIdsPerRange = Lists.mutable.empty();
    }

    SchemaHandler newHandler(int rangeIx) {
        return new SchemaHandlerImpl(rangeIx);
    }

    /**
     * Validates the built indexes for uniqueness, merges the built index data into the target indexes,
     * and finally deletes the violating entities from the store.
     */
    void completeSchemaAndDeleteViolatingData(BatchingCounts countsUpdater) throws IOException {
        // Node and relationship index completion report under a single progress bar. Only entity types with affected
        // indexes advance it, and each participating type advances an equal share.
        int completingEntityTypes = (nodeSchemaMonitors.affectedIndexes().isEmpty() ? 0 : 1)
                + (relationshipSchemaMonitors.affectedIndexes().isEmpty() ? 0 : 1);

        var violatingNodeIds = LongSets.mutable.empty();
        var violatingRelationshipIds = LongSets.mutable.empty();
        try (ProgressListener progress = completingEntityTypes == 0
                ? ProgressListener.NONE
                : progressFactory.singlePart("Complete indexes", 1_000)) {
            float fraction = completingEntityTypes == 0 ? 1f : 1f / completingEntityTypes;
            completeIndexes(nodeSchemaMonitors, violatingNodeIds, violatingNodeIds, progress, fraction);
            // Relationship type/existence and same-range endpoint-label violators are skipped at write time. The
            // remaining relationship violators are the uniqueness losers found by validate() (already removed from the
            // built index, hence nothing extra to exclude) plus cross-range endpoint-label violators, which were
            // written before both endpoints existed and are collected here for deletion.
            completeIndexes(
                    relationshipSchemaMonitors,
                    violatingRelationshipIds,
                    LongSets.immutable.empty(),
                    progress,
                    fraction);
        }

        // collect the relationships for nodes that failed checks in completeIndexes
        gatherRelationshipsAttachedToNodes(violatingNodeIds, violatingRelationshipIds);

        // Delete relationships before nodes.
        deleteRelationships(relsLookupIndexer, countsUpdater, violatingRelationshipIds);
        deleteUniquenessFailingNodes(nodeLookupIndexer, relsLookupIndexer, countsUpdater, violatingNodeIds);
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(nodeLookupIndexer, relsLookupIndexer);
    }

    private IndexImporter indexImporter(EntityType entityType, CursorContext cursorContext) throws IOException {
        var stores = importStoresContext.stores();
        var indexDescriptor =
                stores.schemaCache.indexForSchemaAndType(forAnyEntityTokens(entityType), IndexType.LOOKUP);
        if (indexDescriptor == null) {
            indexDescriptor = BlockImportLogicHelpers.lookupIndexDescriptor(
                    entityType, stores, serialization.kernelVersion(), cursorContext);
        }
        return indexImporterFactory.getImporter(
                indexDescriptor,
                stores.databaseLayout,
                fs,
                importStoresContext.pageCache(),
                contextFactory,
                PageCacheTracer.NULL,
                stores.openOptions,
                stores.indexingBehaviour);
    }

    private void gatherRelationshipsAttachedToNodes(LongSet nodeIds, MutableLongSet relationshipIds) {
        if (nodeIds.isEmpty()) {
            return;
        }

        Stores stores = importStoresContext.stores();
        BatchingTokens.Client relationshipTypeClient = relationshipTypeTokens.newClient();
        try (var cursorContext = contextFactory.create("GatherViolatingNodeRelationships");
                var storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
                var relationshipCursor = new BlockRelationshipTraversalCursor(
                        stores, NO_TRACING, cursorContext, storeCursors, memoryTracker)) {
            var nodeIterator = nodeIds.longIterator();
            while (nodeIterator.hasNext()) {
                long nodeId = nodeIterator.next();
                relationshipCursor.init(nodeId, nodeId, RelationshipSelection.ALL_RELATIONSHIPS);
                while (relationshipCursor.next()) {
                    // Report each new relationship id to the bad collector.
                    if (relationshipIds.add(relationshipCursor.currentRelationshipId())) {
                        boolean outgoing = relationshipCursor.currentDirection().matches(Direction.OUTGOING);
                        long otherNodeId = relationshipCursor.currentOtherNodeId();
                        badCollector.collectBadRelationship(
                                outgoing ? nodeId : otherNodeId,
                                null,
                                relationshipTypeClient.getName(relationshipCursor.currentType()),
                                outgoing ? otherNodeId : nodeId,
                                null,
                                nodeId,
                                null,
                                -1);
                    }
                }
            }
        }
    }

    private void completeIndexes(
            SchemaMonitors schemaMonitors,
            MutableLongSet violatingEntityIds,
            LongSet writeToTargetExclusions,
            ProgressListener progress,
            float fraction)
            throws IOException {
        if (schemaMonitors.affectedIndexes().isEmpty()) {
            return;
        }
        violatingEntityIds.addAll(schemaMonitors.validate(badCollector, mappedFraction(progress, 0.7f * fraction)));
        schemaMonitors.writeToTarget(null, writeToTargetExclusions, mappedFraction(progress, 0.3f * fraction));
    }

    private void deleteUniquenessFailingNodes(
            IndexImporter nodeLookupIndexer,
            IndexImporter relsLookupIndexer,
            BatchingCounts countsUpdater,
            LongSet violatingUniqueNodeIds)
            throws IOException {
        if (violatingUniqueNodeIds.isEmpty()) {
            return;
        }

        boolean multiversion = importStoresContext.stores().openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
        try (var cursorContext = contextFactory.create("DeleteNodes");
                var labelLookupIndexWriter = nodeLookupIndexer.writer(true);
                var relationshipTypeLookupIndexWriter = relsLookupIndexer.writer(true);
                var schemaMonitor = nodeSchemaMonitors.newMonitor(0);
                var indexUpdateListener = new IndexImporterUpdateListener(
                        labelLookupIndexWriter, relationshipTypeLookupIndexWriter, schemaMonitor);
                var writeContext = RangeImportContext.applyingPassContext(
                        importStoresContext.stores(),
                        serialization,
                        version,
                        commandApplierFactory,
                        importStoresContext.idUpdatesWorkSync(),
                        indexUpdateListener,
                        cursorContext,
                        memoryTracker,
                        multiversion);
                var nodeDeleter = new NodeDeleter(writeContext, countsUpdater)) {
            var nodeIterator = violatingUniqueNodeIds.longIterator();
            while (nodeIterator.hasNext()) {
                nodeDeleter.delete(nodeIterator.next());
                detailedProgressReport.nodeStats().unregister();
            }
        }
    }

    private void deleteRelationships(
            IndexImporter relsLookupIndexer, BatchingCounts countsUpdater, LongSet relationshipIds) throws IOException {
        if (relationshipIds.isEmpty() && violatingRelationshipIdsPerRange.isEmpty()) {
            return;
        }

        boolean multiversion = importStoresContext.stores().openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
        try (var cursorContext = contextFactory.create("DeleteRelationships");
                var relationshipTypeLookupIndexWriter = relsLookupIndexer.writer(true);
                var schemaMonitor = relationshipSchemaMonitors.newMonitor(0);
                var indexUpdateListener =
                        new IndexImporterUpdateListener(null, relationshipTypeLookupIndexWriter, schemaMonitor);
                var writeContext = RangeImportContext.applyingPassContext(
                        importStoresContext.stores(),
                        serialization,
                        version,
                        commandApplierFactory,
                        importStoresContext.idUpdatesWorkSync(),
                        indexUpdateListener,
                        cursorContext,
                        memoryTracker,
                        multiversion);
                var relationshipDeletions =
                        new RelationshipDeletions(importStoresContext.stores(), contextFactory, memoryTracker);
                var relationshipDeleter = new RelationshipDeleter(
                        writeContext, importStoresContext.stores(), cursorContext, memoryTracker, countsUpdater)) {
            relationshipDeleter.delete(
                    relationshipDeletions.asPerNodeDeletions(relationshipIds, violatingRelationshipIdsPerRange));

            long numDeleted = relationshipIds.size();
            for (LongSet perRangeViolations : violatingRelationshipIdsPerRange) {
                numDeleted += perRangeViolations.size();
            }
            detailedProgressReport.relationshipStats().unregister(numDeleted);
        }
    }

    interface SchemaHandler extends AutoCloseable {

        IndexImporterUpdateListener updateListener();

        boolean hasNodeConstraintChecks();

        /**
         * @return {@code true} if the node satisfies all property type/existence constraints, {@code false} if it
         * violates one (in which case it has been reported to the bad collector).
         */
        boolean checkNodeConstraints(
                long nodeId,
                IntSet labels,
                List<StorageProperty> properties,
                Object inputId,
                String source,
                long lineNumber,
                IntFunction<String> propertyNameLookup);

        /**
         * @return {@code true} if the relationship satisfies all property type/existence constraints, {@code false} if
         * it violates one (in which case it has been reported to the bad collector).
         */
        boolean checkNonEndpointRelationshipConstraints(
                long start,
                int type,
                long end,
                List<StorageProperty> properties,
                IntFunction<String> typeNameLookup,
                IntFunction<String> propertyNameLookup);
        /**
         * @return {@code true} if the relationship satisfies the endpoint constraints, {@code false} if
         * it violates one (in which case it has been reported to the bad collector).
         * NB this must be done after BOTH nodes (i.e. start AND end nodes) have been written to the stores to be able
         * to access the labels for those nodes.
         */
        boolean checkEndpointRelationshipConstraints(
                long nodeId, Relationship relationship, IntFunction<String> typeNameLookup);

        void deleteRelationshipForLowerRange(Relationship relationship, IntFunction<String> typeNameLookup);

        @Override
        void close() throws IOException;
    }

    class SchemaHandlerImpl implements SchemaHandler {

        private final MutableLongSet violatingRelationshipIds = LongSets.mutable.empty();

        private final Writer labelLookupIndexWriter;
        private final Writer relationshipTypeLookupIndexWriter;
        private final SchemaMonitor nodeSchemaMonitor;
        private final SchemaMonitor relationshipSchemaMonitor;
        private final SchemaMonitor relationshipEndpointLabelSchemaMonitor;

        SchemaHandlerImpl(int rangeIx) {
            this.labelLookupIndexWriter = nodeLookupIndexer.writer(true);
            this.relationshipTypeLookupIndexWriter = relsLookupIndexer.writer(true);
            this.nodeSchemaMonitor = nodeSchemaMonitors.newMonitor(rangeIx);
            this.relationshipSchemaMonitor = relationshipSchemaMonitors.newMonitor(rangeIx);
            this.relationshipEndpointLabelSchemaMonitor = relationshipEndpointLabelSchemaMonitors.newMonitor(rangeIx);
        }

        @Override
        public IndexImporterUpdateListener updateListener() {
            return new IndexImporterUpdateListener(
                    labelLookupIndexWriter,
                    relationshipTypeLookupIndexWriter,
                    nodeSchemaMonitor,
                    relationshipSchemaMonitor);
        }

        @Override
        public boolean hasNodeConstraintChecks() {
            return !canSkipChecks(nodeSchemaMonitor);
        }

        @Override
        public boolean checkNodeConstraints(
                long nodeId,
                IntSet labels,
                List<StorageProperty> properties,
                Object inputId,
                String source,
                long lineNumber,
                IntFunction<String> propertyNameLookup) {
            if (canSkipChecks(nodeSchemaMonitor)) {
                return true;
            }

            var valid = new MutableBoolean(true);
            SchemaMonitor.Entity entity = new SchemaMonitor.Entity(
                    inputId,
                    nodeId,
                    properties,
                    List.of(), // identifyingProperties: only used for UPDATE uniqueness handling
                    null, // encodedProperties: only used by the incremental/SPD paths
                    false, // encodedPropertiesOffloaded: only used by the incremental/SPD paths
                    EMPTY_INTS, // removedProperties: nothing is removed on CREATE
                    EMPTY_INTS, // existingEntityTokens: a new node has no existing labels
                    labels,
                    EMPTY_INTS, // removedEntityTokens: no labels are removed on CREATE
                    propertyKeysToBeDefaulted(
                            importStoresContext.stores(), labels, properties, conflictingTypeConstraint -> {
                                valid.setFalse();
                                badCollector.collectEntityViolatingConstraint(
                                        inputId,
                                        nodeId,
                                        namedProperties(properties, propertyNameLookup),
                                        conflictingTypeConstraint.userDescription(
                                                importStoresContext.stores().tokenNameLookup),
                                        EntityType.NODE,
                                        source,
                                        lineNumber);
                            }),
                    ApplicationMode.CREATE,
                    source,
                    lineNumber);
            nodeSchemaMonitor.handle(
                    entity,
                    SchemaMonitor.NO_EXISTING_PROPERTY_KEYS_LOOKUP,
                    (violatingEntity, constraintDescription) -> {
                        valid.setFalse();
                        badCollector.collectEntityViolatingConstraint(
                                violatingEntity.inputId,
                                violatingEntity.entityId,
                                namedProperties(properties, propertyNameLookup),
                                constraintDescription,
                                EntityType.NODE,
                                violatingEntity.sourceDescription,
                                violatingEntity.lineNumber);
                    },
                    SchemaMonitor.EMPTY_UNIQUENESS_UPDATES_LISTENER);
            return valid.booleanValue();
        }

        @Override
        public boolean checkNonEndpointRelationshipConstraints(
                long start,
                int type,
                long end,
                List<StorageProperty> properties,
                IntFunction<String> typeNameLookup,
                IntFunction<String> propertyNameLookup) {
            if (canSkipChecks(relationshipSchemaMonitor)) {
                return true;
            }

            return relationshipSchemaMonitor.handle(
                    // no id is allocated yet
                    relationship(BlockConstants.NULL, start, type, end, properties),
                    SchemaMonitor.NO_EXISTING_PROPERTY_KEYS_LOOKUP,
                    relationshipViolationVisitor(
                            type, properties,
                            typeNameLookup, propertyNameLookup),
                    SchemaMonitor.EMPTY_UNIQUENESS_UPDATES_LISTENER);
        }

        @Override
        public boolean checkEndpointRelationshipConstraints(
                long nodeId, Relationship relationship, IntFunction<String> typeNameLookup) {
            if (canSkipChecks(relationshipEndpointLabelSchemaMonitor)) {
                return true;
            }

            long ownerId = relationship.nodeId();
            long otherId = relationship.otherNodeId();
            if (nodeId != Math.max(ownerId, otherId)) {
                return true;
            }

            long relationshipId = relationship.id();
            boolean outgoing = relationship.direction() == RelationshipDirection.OUTGOING;
            long start = outgoing ? nodeId : otherId;
            int type = relationship.type();
            long end = outgoing ? otherId : nodeId;
            if (relationshipEndpointLabelSchemaMonitor.handle(
                    relationship(relationshipId, start, type, end, List.of()),
                    SchemaMonitor.NO_EXISTING_PROPERTY_KEYS_LOOKUP,
                    endpointViolationVisitor(type, typeNameLookup),
                    SchemaMonitor.EMPTY_UNIQUENESS_UPDATES_LISTENER)) {
                return true;
            }

            // endpoint constraints for relationships are checked for higher node rather than (lower) owner node
            // so when they fail the relationship added for the owner node needs to be deleted
            if (ownerId != otherId) {
                // for loops, the source/target nodes are in the same range so when that fails validation,
                // there is no previous relationship that needs to be deleted, i.e. the failure gets picked before
                // that relationship is ever added to the store
                violatingRelationshipIds.add(relationshipId);
            }
            return false;
        }

        @Override
        public void deleteRelationshipForLowerRange(Relationship relationship, IntFunction<String> typeNameLookup) {
            boolean outgoing = relationship.direction() != RelationshipDirection.INCOMING;
            long ownerId = relationship.nodeId();
            long otherId = relationship.otherNodeId();
            badCollector.collectBadRelationship(
                    outgoing ? ownerId : otherId,
                    null,
                    typeNameLookup.apply(relationship.type()),
                    outgoing ? otherId : ownerId,
                    null,
                    ownerId,
                    null,
                    -1);
            violatingRelationshipIds.add(relationship.id());
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(
                    () -> {
                        if (!violatingRelationshipIds.isEmpty()) {
                            synchronized (violatingRelationshipIdsPerRange) {
                                violatingRelationshipIdsPerRange.add(violatingRelationshipIds);
                            }
                        }
                    },
                    labelLookupIndexWriter,
                    relationshipTypeLookupIndexWriter,
                    nodeSchemaMonitor,
                    relationshipSchemaMonitor,
                    relationshipEndpointLabelSchemaMonitor);
        }

        private boolean canSkipChecks(SchemaMonitor schemaMonitor) {
            return schemaMonitor == SchemaMonitor.NO_MONITOR;
        }

        private SchemaMonitor.Relationship relationship(
                long id, long start, int type, long end, List<StorageProperty> storageProperties) {
            return new SchemaMonitor.Relationship(
                    id,
                    storageProperties,
                    List.of(), // identifyingProperties: only used for UPDATE uniqueness handling
                    null, // encodedProperties: only used by the incremental/SPD paths
                    false, // encodedPropertiesOffloaded: only used by the incremental/SPD paths
                    EMPTY_INTS, // removedProperties: nothing is removed on CREATE
                    EMPTY_INTS, // existingEntityTokens: a new relationship has no existing type
                    IntSets.immutable.of(type),
                    EMPTY_INTS, // removedEntityTokens: no type is removed on CREATE
                    EMPTY_INTS,
                    ApplicationMode.CREATE,
                    start,
                    end,
                    null, // IR doesn't yet capture any of this
                    null, // IR doesn't yet capture any of this
                    null, // IR doesn't yet capture any of this
                    -1); // IR doesn't yet capture any of this
        }

        private SchemaMonitor.ViolationVisitor relationshipViolationVisitor(
                int type,
                List<StorageProperty> storageProperties,
                IntFunction<String> typeNameLookup,
                IntFunction<String> propertyNameLookup) {
            return relationshipViolationVisitor(
                    typeNameLookup.apply(type), namedProperties(storageProperties, propertyNameLookup));
        }

        private SchemaMonitor.ViolationVisitor endpointViolationVisitor(int type, IntFunction<String> typeNameLookup) {
            return relationshipViolationVisitor(typeNameLookup.apply(type), Map.of());
        }

        private SchemaMonitor.ViolationVisitor relationshipViolationVisitor(
                String type, Map<String, Object> properties) {
            return (violatingEntity, constraintDescription) -> {
                SchemaMonitor.Relationship violatingRelationship = (SchemaMonitor.Relationship) violatingEntity;
                // The relationship IR carries only internal node ids, so we report the internal start/end node
                // ids instead of the external ones.
                badCollector.collectRelationshipViolatingConstraint(
                        properties,
                        constraintDescription,
                        violatingRelationship.startNodeId,
                        null,
                        type,
                        violatingRelationship.endNodeId,
                        null,
                        violatingEntity.sourceDescription,
                        violatingEntity.lineNumber);
            };
        }

        private Map<String, Object> namedProperties(
                List<StorageProperty> properties, IntFunction<String> propertyNameLookup) {
            var result = new HashMap<String, Object>();
            for (var property : properties) {
                result.put(
                        propertyNameLookup.apply(property.propertyKeyId()),
                        property.value().asObjectCopy());
            }
            return result;
        }
    }
}
