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

import static java.lang.Long.max;
import static java.lang.Math.clamp;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.util.Collection;
import java.util.Iterator;
import java.util.OptionalLong;
import java.util.function.Function;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.counts.CountsStore;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.StorageSchemaReaderSnapshot;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.AllNodeScan;
import org.neo4j.storageengine.api.AllRelationshipsScan;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.StorageSchemaReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;

public class BlockStorageReader extends BlockCursorFactory implements StorageReader {
    private final Stores stores;
    private final SchemaCache schemaCache;
    private final CountsStore counts;
    private final TokenHolders tokenHolders;
    private final CursorContextFactory contextFactory;

    public BlockStorageReader(
            Stores stores,
            InternalErrorTracer errorObserver,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            TokenHolders tokenHolders,
            CursorContextFactory contextFactory) {
        super(stores, errorObserver, cursorAccessPatternTracer);
        this.stores = stores;
        this.schemaCache = stores.schemaCache;
        this.counts = stores.countsStore;
        this.tokenHolders = tokenHolders;
        this.contextFactory = contextFactory;
    }

    @Override
    public void close() {}

    @Override
    public Iterator<IndexDescriptor> indexGetForSchema(SchemaDescriptor descriptor) {
        return schemaCache.indexesForSchema(descriptor);
    }

    @Override
    public IndexDescriptor indexGetForSchemaAndType(SchemaDescriptor descriptor, IndexType type) {
        return schemaCache.indexForSchemaAndType(descriptor, type);
    }

    @Override
    public Iterator<IndexDescriptor> indexesGetForLabel(int labelId) {
        return schemaCache.indexesForLabel(labelId);
    }

    @Override
    public Iterator<IndexDescriptor> indexesGetForRelationshipType(int relationshipType) {
        return schemaCache.indexesForRelationshipType(relationshipType);
    }

    @Override
    public IndexDescriptor indexGetForName(String name) {
        return schemaCache.indexForName(name);
    }

    @Override
    public ConstraintDescriptor constraintGetForName(String name) {
        return schemaCache.constraintForName(name);
    }

    @Override
    public boolean indexExists(IndexDescriptor index) {
        return schemaCache.hasIndex(index);
    }

    @Override
    public Iterator<IndexDescriptor> indexesGetAll() {
        return schemaCache.indexes().iterator();
    }

    @Override
    public Collection<IndexDescriptor> valueIndexesGetRelated(int[] labels, int propertyKeyId, EntityType entityType) {
        return schemaCache.getValueIndexesRelatedTo(
                EMPTY_INT_ARRAY, labels, new int[] {propertyKeyId}, false, entityType);
    }

    @Override
    public Collection<IndexDescriptor> valueIndexesGetRelated(
            int[] labels, int[] propertyKeyIds, EntityType entityType) {
        return schemaCache.getValueIndexesRelatedTo(labels, EMPTY_INT_ARRAY, propertyKeyIds, true, entityType);
    }

    @Override
    public Collection<IndexBackedConstraintDescriptor> uniquenessConstraintsGetRelated(
            int[] tokens, int propertyKeyId, EntityType entityType) {
        return schemaCache.getUniquenessConstraintsRelatedTo(
                EMPTY_INT_ARRAY, tokens, new int[] {propertyKeyId}, false, entityType);
    }

    @Override
    public Collection<IndexBackedConstraintDescriptor> uniquenessConstraintsGetRelated(
            int[] tokens, int[] propertyKeyIds, EntityType entityType) {
        return schemaCache.getUniquenessConstraintsRelatedTo(
                EMPTY_INT_ARRAY, tokens, propertyKeyIds, false, entityType);
    }

    @Override
    public Collection<IndexBackedConstraintDescriptor> uniquenessConstraintsGetRelated(
            int[] changedLabels,
            int[] unchangedLabels,
            int[] propertyKeyIds,
            boolean propertyKeyListIsComplete,
            EntityType entityType) {
        return schemaCache.getUniquenessConstraintsRelatedTo(
                changedLabels, unchangedLabels, propertyKeyIds, propertyKeyListIsComplete, entityType);
    }

    @Override
    public IntSet typeConstraintsWithDefaultValueEntityTokens(EntityType entityType) {
        return schemaCache.typeConstraintsWithDefaultValueEntityTokens(entityType);
    }

    @Override
    public Collection<TypeConstraintDescriptor> typeConstraintsWithDefaultValue(
            int entityTokenId, EntityType entityType) {
        return schemaCache.typeConstraintsWithDefaultValue(entityTokenId, entityType);
    }

    @Override
    public boolean hasRelatedSchema(int[] labels, int propertyKey, EntityType entityType) {
        return schemaCache.hasRelatedSchema(labels, propertyKey, entityType);
    }

    @Override
    public boolean hasRelatedSchema(int label, EntityType entityType) {
        return schemaCache.hasRelatedSchema(label, entityType);
    }

    @Override
    public Iterator<ConstraintDescriptor> constraintsGetForSchema(SchemaDescriptor descriptor) {
        return schemaCache.constraintsForSchema(descriptor);
    }

    @Override
    public boolean constraintExists(ConstraintDescriptor descriptor) {
        return schemaCache.hasConstraintRule(descriptor);
    }

    @Override
    public Iterator<ConstraintDescriptor> constraintsGetForLabel(int labelId) {
        return schemaCache.constraintsForLabel(labelId);
    }

    @Override
    public Iterator<ConstraintDescriptor> constraintsGetForRelationshipType(int typeId) {
        return schemaCache.constraintsForRelationshipType(typeId);
    }

    @Override
    public Iterator<ConstraintDescriptor> constraintsGetAll() {
        return schemaCache.constraints().iterator();
    }

    @Override
    public IntSet[] constraintsGetPropertyTokensForLogicalKey(int token, EntityType entityType) {
        return schemaCache.constraintsGetPropertyTokensForLogicalKey(token, entityType);
    }

    @Override
    public Long indexGetOwningUniquenessConstraintId(IndexDescriptor index) {
        if (index == null) {
            return null;
        }
        OptionalLong owningConstraintId = index.getOwningConstraintId();
        if (owningConstraintId.isPresent()) {
            Long constraintId = owningConstraintId.getAsLong();
            if (schemaCache.hasConstraintRule(constraintId)) {
                return constraintId;
            }
        }
        return null;
    }

    @Override
    public long countsForNode(int labelId, CursorContext cursorContext) {
        return counts.nodeCount(labelId, cursorContext);
    }

    @Override
    public void visitAllCounts(CountsVisitor visitor, CursorContext cursorContext) {
        counts.accept(visitor, cursorContext);
    }

    @Override
    public long countsForRelationship(int startLabelId, int typeId, int endLabelId, CursorContext cursorContext) {
        if (!(startLabelId == ANY_LABEL || endLabelId == ANY_LABEL)) {
            throw new UnsupportedOperationException("not implemented");
        }
        return counts.relationshipCount(startLabelId, typeId, endLabelId, cursorContext);
    }

    @Override
    public long nodesGetCount(CursorContext cursorContext) {
        return counts.nodeCount(ANY_LABEL, cursorContext);
    }

    @Override
    public long relationshipsGetCount(CursorContext cursorContext) {
        return counts.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, cursorContext);
    }

    /**
     * Empty means no node id was ever allocated. Relationships live with their nodes.
     */
    @Override
    public boolean isEmpty(CursorContext cursorContext) {
        return stores.x1Store.getHighId() == 0;
    }

    @Override
    public int labelCount() {
        return tokenHolders.labelTokens().size();
    }

    @Override
    public int propertyKeyCount() {
        return tokenHolders.propertyKeyTokens().size();
    }

    @Override
    public int relationshipTypeCount() {
        return tokenHolders.relationshipTypeTokens().size();
    }

    @Override
    public boolean nodeExists(long id, StoreCursors storeCursors) {
        return stores.x1Store.exists(storeCursors, id);
    }

    @Override
    public boolean relationshipExists(long id, StoreCursors storeCursors, CursorContext context) {
        // TODO: there's optimizations to be had here and ideally not only the relationship ID would be supplied here.
        try (StorageRelationshipScanCursor relationshipCursor =
                allocateRelationshipScanCursor(context, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            relationshipCursor.single(id);
            return relationshipCursor.next();
        }
    }

    @Override
    public <T> T getOrCreateSchemaDependantState(Class<T> type, Function<StorageReader, T> factory) {
        return schemaCache.getOrCreateDependantState(type, factory, this);
    }

    @Override
    public AllNodeScan allNodeScan() {
        return new BlockNodeCursor.BatchScanState();
    }

    @Override
    public AllRelationshipsScan allRelationshipScan() {
        // When doing an AllRelationshipsScan batches are allocated from it with a size hint. Since relationships
        // are co-located with nodes it's very inconvenient to start/stop a batch mid-node. Therefore do a very
        // rough estimate of number of relationships each node has and deduce the number of nodes per relationship
        // batch from the (later) given sizeHint
        int averageNumRelationshipsPerNode;
        try (var cursorContext = contextFactory.create("calculate average num relationships per node")) {
            long relationshipCount =
                    stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, cursorContext);
            long nodeCount = max(1, stores.countsStore.nodeCount(ANY_LABEL, cursorContext));
            averageNumRelationshipsPerNode = clamp(relationshipCount / nodeCount, 1, Integer.MAX_VALUE);
        }
        return new BlockRelationshipScanCursor.BatchScanState(averageNumRelationshipsPerNode);
    }

    @Override
    public StorageSchemaReader schemaSnapshot() {
        return new StorageSchemaReaderSnapshot(schemaCache.snapshot());
    }

    @Override
    public TokenNameLookup tokenNameLookup() {
        return tokenHolders;
    }

    @Override
    public String ontology() {
        return stores.ontology.get();
    }
}
