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
package org.neo4j.internal.blockformat.consistency;

import static java.lang.Long.max;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.checkConsistencyCheckable;
import static org.neo4j.internal.helpers.collection.Iterators.asResourceIterator;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.neo4j.common.EntityType;
import org.neo4j.consistency.checking.index.IndexAccessors;
import org.neo4j.consistency.checking.index.IndexDescriptorProvider;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SchemaType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore.MalformedSchemaRule;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore.SchemaRuleLoader;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.GraphTypeDependence;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.impl.api.index.IndexSamplingConfig;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.token.api.TokenNotFoundException;

final class SchemaConsistencyChecker {
    private final Context context;

    SchemaConsistencyChecker(Context context) {
        this.context = context;
    }

    /**
     * Checks schema and also initializes all schema-related things in the context for others to use
     * later in their checks.
     */
    void check() {
        if (context.consistencyFlags.checkStructure()) {
            checkConsistencyCheckable(
                    InconsistencyType.SCHEMA_STORE, context.stores.schemaStore, context, ProgressMonitorFactory.NONE);
        }

        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            final var checker = new SchemaRuleLoaderAndChecker(context, inconsistencies);
            checker.check();
            context.indexAccessors = new IndexAccessors(
                    context.indexProviders,
                    checker,
                    new IndexSamplingConfig(context.config),
                    context.tokenHolders,
                    context.elementIdMapper,
                    context.contextFactory,
                    context.stores.openOptions,
                    context.stores.indexingBehaviour,
                    context.memoryTracker);
            for (var index : context.indexAccessors.onlineRules()) {
                // Load them here because IndexAccessors completes their configuration nicely using the provider
                context.schemaCache.addSchemaRule(index);
            }
            for (var constraint : checker.constraints) {
                context.schemaCache.addSchemaRule(constraint);
            }
            context.indexSizes = new IndexSizes(
                    context.indexAccessors, context.x1HighId, getNumberOfRelationships(), context.contextFactory);
            context.indexSizes.initialize();
        }
    }

    static class SchemaRuleLoaderAndChecker implements SchemaRuleLoader, IndexDescriptorProvider {
        private final Context context;
        private final SimpleStatistics.Map inconsistencies;

        final MutableLongSet indexIds = LongSets.mutable.empty();
        final MutableLongSet constraintIds = LongSets.mutable.empty();
        final Set<ConstraintDescriptor> constraints = Sets.mutable.empty();
        final Set<IndexDescriptor> indexes = Sets.mutable.empty();
        // owned index id -> index backed constraint
        final MutableLongObjectMap<IndexBackedConstraintDescriptor> indexBackedConstraints =
                LongObjectMaps.mutable.empty();
        // index backed constraint id -> owned index
        final MutableLongObjectMap<IndexDescriptor> constraintOwnedIndexes = LongObjectMaps.mutable.empty();

        SchemaRuleLoaderAndChecker(Context context, SimpleStatistics.Map inconsistencies) {
            this.context = context;
            this.inconsistencies = inconsistencies;
        }

        @Override
        public boolean accept(SchemaRule rule) {
            if (rule instanceof final MalformedSchemaRule malformedSchemaRule) {
                check(malformedSchemaRule);
            } else if (rule instanceof final ConstraintDescriptor constraint) {
                check(constraint);
            } else if (rule instanceof final IndexDescriptor index) {
                check(index);
            }

            return context.cancelled();
        }

        @Override
        public ResourceIterator<IndexDescriptor> indexDescriptors(
                CursorContext cursorContext, MemoryTracker memoryTracker) {
            return asResourceIterator(indexes);
        }

        @Override
        public Iterable<SchemaRule> loadedRules() {
            return Iterables.concat(constraints, indexes);
        }

        void check() {
            loadAndCheckRules();
            checkConstraints();
            checkIndexes();
        }

        private void loadAndCheckRules() {
            try (var cursorContext = context.createCursorContextFor(ContextTag.LOADING_SCHEMA)) {
                context.stores.schemaStore.loadRulesWith(
                        this, v -> new GBPTreeSchemaStore.EntryVisitor(v, true), cursorContext);
            } catch (MalformedSchemaRuleException ignored) {
                // should not throw
            }
        }

        private record GraphTypeEntityTokenIds(
                MutableIntSet dependentNodeLabelIds,
                MutableIntSet independentNodeLabelIds,
                MutableIntSet dependentRelTypeIds,
                MutableIntSet independentRelTypeIds) {}

        private void reportIfGraphTypeDependenceConflictsFound(
                ConstraintDescriptor constraint,
                SimpleStatistics constraintRuleInconsistencies,
                GraphTypeEntityTokenIds graphTypeEntityTokenIds) {

            GraphTypeDependence graphTypeDependence = constraint.graphTypeDependence();
            if (graphTypeDependence == GraphTypeDependence.UNDESIGNATED) {
                return;
            }

            SchemaDescriptor schema = constraint.schema();
            EntityType entityType = schema.entityType();
            MutableIntSet dependentIds = null;
            MutableIntSet independentIds = null;
            int entityId = NO_TOKEN;

            switch (entityType) {
                case NODE -> {
                    entityId = schema.getLabelId();
                    dependentIds = graphTypeEntityTokenIds.dependentNodeLabelIds;
                    independentIds = graphTypeEntityTokenIds.independentNodeLabelIds;
                }
                case RELATIONSHIP -> {
                    entityId = schema.getRelTypeId();
                    dependentIds = graphTypeEntityTokenIds.dependentRelTypeIds;
                    independentIds = graphTypeEntityTokenIds.independentRelTypeIds;
                }
            }

            assert entityId != NO_TOKEN;

            var checkAgainst = graphTypeDependence == GraphTypeDependence.DEPENDENT ? independentIds : dependentIds;

            if (checkAgainst.contains(entityId)) {
                String identifierName = entityType == EntityType.NODE ? "label" : "relationship type";
                context.logError(
                        constraintRuleInconsistencies,
                        "%s is the identifying %s of both a graph type dependent and a graph type independent constraint",
                        context.token(TokenType.of(entityType), entityId),
                        identifierName);
            }

            switch (graphTypeDependence) {
                case INDEPENDENT -> independentIds.add(entityId);
                case DEPENDENT -> dependentIds.add(entityId);
            }
        }

        private void checkConstraints() {
            GraphTypeEntityTokenIds graphTypeEntityTokenIds = new GraphTypeEntityTokenIds(
                    IntSets.mutable.empty(), IntSets.mutable.empty(), IntSets.mutable.empty(), IntSets.mutable.empty());

            final var constraintRuleInconsistencies = inconsistencies.get(InconsistencyType.CONSTRAINT_RULE);

            for (final var constraintIterator = constraints.iterator();
                    !context.cancelled() && constraintIterator.hasNext(); ) {
                final var constraint = constraintIterator.next();

                reportIfGraphTypeDependenceConflictsFound(
                        constraint, constraintRuleInconsistencies, graphTypeEntityTokenIds);

                if (!constraint.enforcesUniqueness()) {
                    continue;
                }

                final var indexBackedConstraint = constraint.asIndexBackedConstraint();
                final var indexBackedConstraintId = indexBackedConstraint.getId();
                final var indexBackedConstraintWithId = SchemaType.CONSTRAINT.withId(indexBackedConstraintId);
                final var constraintOwnedIndex = constraintOwnedIndexes.get(indexBackedConstraintId);

                if (indexBackedConstraint.hasOwnedIndexId()) {
                    final var ownedIndexId = indexBackedConstraint.ownedIndexId();
                    final var ownedIndexWithId = SchemaType.INDEX.withId(ownedIndexId);

                    if (constraintOwnedIndex == null) {
                        if (indexIds.contains(ownedIndexId)) {
                            context.logError(
                                    constraintRuleInconsistencies,
                                    "`%s` believes it owns `%s`; however `%s` does not claim to be owned",
                                    indexBackedConstraintWithId,
                                    ownedIndexWithId,
                                    ownedIndexWithId);
                        } else {
                            context.logError(
                                    constraintRuleInconsistencies,
                                    "`%s` believes it owns `%s`; however `%s` does not exist",
                                    indexBackedConstraintWithId,
                                    ownedIndexWithId,
                                    ownedIndexWithId);
                        }
                    } else {
                        final var constraintOwnedIndexId = constraintOwnedIndex.getId();
                        final var constraintOwnedIndexWithId = SchemaType.INDEX.withId(constraintOwnedIndexId);
                        if (ownedIndexId != constraintOwnedIndexId) {
                            context.logError(
                                    constraintRuleInconsistencies,
                                    "`%s` believes it owns `%s`; however `%s` believes it is owned by `%s`",
                                    indexBackedConstraintWithId,
                                    ownedIndexWithId,
                                    constraintOwnedIndexWithId,
                                    indexBackedConstraintWithId);
                        } else {
                            final var indexBackedConstraintIndexType = indexBackedConstraint.indexType();
                            final var constraintOwnedIndexIndexType = constraintOwnedIndex.getIndexType();
                            if (indexBackedConstraintIndexType != constraintOwnedIndexIndexType) {
                                context.logError(
                                        constraintRuleInconsistencies,
                                        "`%s` believes it owns a `%s %s`, whereas the owned `%s` is of type `%s`",
                                        indexBackedConstraintWithId,
                                        indexBackedConstraintIndexType,
                                        SchemaType.INDEX,
                                        ownedIndexWithId,
                                        constraintOwnedIndexIndexType);
                            }

                            final var indexBackedConstraintName = indexBackedConstraint.getName();
                            final var constraintOwnedIndexName = constraintOwnedIndex.getName();
                            if (!Objects.equals(indexBackedConstraintName, constraintOwnedIndexName)) {
                                context.logError(
                                        constraintRuleInconsistencies,
                                        "`%s` has the name `%s` and believes it owns `%s`, which has the name `%s`; these names are expected to be the same",
                                        indexBackedConstraintWithId,
                                        indexBackedConstraintName,
                                        constraintOwnedIndexWithId,
                                        constraintOwnedIndexName);
                            }
                        }
                    }

                } else if (constraintOwnedIndex != null) {
                    context.logError(
                            constraintRuleInconsistencies,
                            "`%s` states it enforces uniqueness; however, it does not know which `%s` it should own, though `%s` claims to be owned by it",
                            indexBackedConstraintWithId,
                            SchemaType.INDEX,
                            SchemaType.INDEX.withId(constraintOwnedIndex.getId()));
                } else {
                    context.logError(
                            constraintRuleInconsistencies,
                            "`%s` states it enforces uniqueness; however, it does not know which `%s` it should own, and no `%s` claims to be owned by it",
                            indexBackedConstraintWithId,
                            SchemaType.INDEX,
                            SchemaType.INDEX);
                }
            }

            checkIndexBackedConstraintSchemaUniqueness();
        }

        private void checkIndexBackedConstraintSchemaUniqueness() {
            Map<SchemaDescriptor, ConstraintDescriptor> constraintsBySchemaDescriptor = new HashMap<>();
            for (var constraint : constraints) {
                if (constraint.isIndexBackedConstraint()) {
                    var schema = constraint.schema();
                    var other = constraintsBySchemaDescriptor.put(schema, constraint);
                    if (other != null) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                                "There is more than one uniqueness constraint on the same schema: %s. Violating constraint: `%s`. Other constraint: `%s`",
                                schema.userDescription(context.tokenHolders),
                                constraint.userDescription(context.tokenHolders),
                                other.userDescription(context.tokenHolders));
                    }
                }
            }
        }

        private void checkIndexes() {
            for (final var indexIterator = indexes.iterator(); !context.cancelled() && indexIterator.hasNext(); ) {
                final var index = indexIterator.next();
                if (!index.isUnique()) {
                    continue;
                }

                final var indexWithId = SchemaType.INDEX.withId(index.getId());
                final var potentialOwningConstraintId = index.getOwningConstraintId();
                final var indexBackedConstraint = indexBackedConstraints.get(index.getId());
                if (potentialOwningConstraintId.isPresent()) {
                    final var owningConstraintId = potentialOwningConstraintId.getAsLong();
                    final var owningConstraintWithId = SchemaType.CONSTRAINT.withId(owningConstraintId);

                    if (indexBackedConstraint == null) {
                        if (constraintIds.contains(owningConstraintId)) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                                    "`%s` believes it is owned by `%s`; however `%s` does not claim ownership",
                                    indexWithId,
                                    owningConstraintWithId,
                                    owningConstraintWithId);
                        } else {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                                    "`%s` believes it is owned by `%s`; however `%s` does not exist",
                                    indexWithId,
                                    owningConstraintWithId,
                                    owningConstraintWithId);
                        }
                    } else if (owningConstraintId != indexBackedConstraint.getId()) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                                "`%s` believes it is owned by `%s`; however `%s` believes it owns `%s`",
                                indexWithId,
                                owningConstraintWithId,
                                SchemaType.CONSTRAINT.withId(indexBackedConstraint.getId()),
                                indexWithId);
                    }
                } else if (indexBackedConstraint != null) {
                    context.logWarning(
                            inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                            "`%s` states it is unique; however, it does not know to which `%s` it should belong, though `%s` claims ownership",
                            indexWithId,
                            SchemaType.CONSTRAINT,
                            SchemaType.CONSTRAINT.withId(indexBackedConstraint.getId()));
                } else {
                    context.logWarning(
                            inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                            "`%s` states it is unique; however, it does not know to which `%s` it should belong, and no `%s` claims ownership",
                            indexWithId,
                            SchemaType.CONSTRAINT,
                            SchemaType.CONSTRAINT);
                }
            }
        }

        private void check(ConstraintDescriptor constraint) {
            try {
                checkIfSeenRule(constraint, constraints, constraintIds, indexIds);
            } catch (MalformedSchemaRuleException ignored) {
                // cannot throw
            }
            checkTokens(constraint);

            final IndexBackedConstraintDescriptor indexBackedConstraint;
            if (constraint.isIndexBackedConstraint()
                    && (indexBackedConstraint = constraint.asIndexBackedConstraint()).hasOwnedIndexId()) {
                indexBackedConstraints.put(indexBackedConstraint.ownedIndexId(), indexBackedConstraint);
            } // inconsistencies here handled later
        }

        private void check(IndexDescriptor index) {
            try {
                checkIfSeenRule(index, indexes, indexIds, constraintIds);
            } catch (MalformedSchemaRuleException ignored) {
                // cannot throw
            }
            checkTokens(index);

            final OptionalLong potentialOwningConstraintId;
            if (index.isUnique() && (potentialOwningConstraintId = index.getOwningConstraintId()).isPresent()) {
                constraintOwnedIndexes.put(potentialOwningConstraintId.getAsLong(), index);
            } // inconsistencies here handled later
        }

        private void check(MalformedSchemaRule malformedSchemaRule) {
            context.logError(
                    inconsistencies.get(InconsistencyType.SCHEMA_RULE),
                    "A malformed %s (not deserializable) was encountered in the store: %s",
                    SchemaRule.class.getSimpleName(),
                    malformedSchemaRule.exception());
        }

        private void checkTokens(IndexDescriptor index) {
            checkTokens(index, InconsistencyType.INDEX);
        }

        private void checkTokens(ConstraintDescriptor constraint) {
            if (constraint.isRelationshipEndpointLabelConstraint()) {
                checkToken(
                        constraint.asRelationshipEndpointLabelConstraint().endpointLabelId(),
                        context.tokenHolders.labelTokens(),
                        constraint,
                        InconsistencyType.CONSTRAINT_RULE);
            }

            if (constraint.isNodeLabelExistenceConstraint()) {
                checkToken(
                        constraint.asNodeLabelExistenceConstraint().requiredLabelId(),
                        context.tokenHolders.labelTokens(),
                        constraint,
                        InconsistencyType.CONSTRAINT_RULE);
            }

            checkTokens(constraint, InconsistencyType.CONSTRAINT_RULE);
        }

        private void checkTokens(SchemaRule rule, InconsistencyType inconsistencyType) {
            SchemaDescriptor schema = rule.schema();
            checkTokens(schema.getPropertyIds(), context.tokenHolders.propertyKeyTokens(), rule, inconsistencyType);
            checkTokens(
                    schema.getEntityTokenIds(),
                    schema.entityType() == EntityType.NODE
                            ? context.tokenHolders.labelTokens()
                            : context.tokenHolders.relationshipTypeTokens(),
                    rule,
                    inconsistencyType);
        }

        private void checkTokens(
                int[] tokenIds, TokenHolder tokenHolder, SchemaRule rule, InconsistencyType inconsistencyType) {
            for (int tokenId : tokenIds) {
                checkToken(tokenId, tokenHolder, rule, inconsistencyType);
            }
        }

        private void checkToken(
                int tokenId, TokenHolder tokenHolder, SchemaRule rule, InconsistencyType inconsistencyType) {
            if (tokenId < 0) {
                context.logError(
                        inconsistencies.get(inconsistencyType),
                        "`%s` has a negative %s token ID %d",
                        rule.userDescription(context.tokenHolders),
                        tokenHolder.getTokenType(),
                        tokenId);
            } else {
                try {
                    tokenHolder.getTokenById(tokenId);
                } catch (TokenNotFoundException tnfe) {
                    context.logError(
                            inconsistencies.get(inconsistencyType),
                            "`%s` refers to a %s token ID %d which doesn't exist",
                            rule.userDescription(context.tokenHolders),
                            tokenHolder.getTokenType(),
                            tokenId);
                }
            }
        }

        private <RULE extends SchemaRule> void checkIfSeenRule(
                RULE rule, Set<RULE> seenRules, MutableLongSet seenIds, LongSet otherSeenIds)
                throws MalformedSchemaRuleException {
            final var schemaType = SchemaType.of(rule);
            final var ruleId = rule.getId();
            final var ruleWithId = schemaType.withId(ruleId);
            final var seenId = !seenIds.add(ruleId) || otherSeenIds.contains(ruleId);
            final var seenRule = !seenRules.add(rule);

            if (seenRule) {
                context.logError(
                        inconsistencies.get(InconsistencyType.SCHEMA_RULE),
                        "`%s` is a duplicate %s; it has been read from the store before",
                        ruleWithId,
                        schemaType);
            } else if (seenId) {
                context.logError(
                        inconsistencies.get(InconsistencyType.SCHEMA_RULE),
                        "`%s` has the same ID as another %s",
                        ruleWithId,
                        SchemaRule.class.getSimpleName());
            }
        }
    }

    private long getNumberOfRelationships() {
        var fromCountsStore = context.stores.countsStore.relationshipCount(
                ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, CursorContext.NULL_CONTEXT);
        return max(fromCountsStore, context.x1HighId);
    }
}
