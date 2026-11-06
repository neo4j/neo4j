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

import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType.NODE;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;

import java.util.Arrays;
import java.util.List;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics.Map;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.values.storable.Value;

public class LabelExistenceConstraintChecker implements StoreReader.Visitor {
    private final Context context;

    // { constrainedLabel: {requiredLabel1, requiredLabel2 ... requiredLabelN} }
    private final MutableIntObjectMap<MutableIntSet> requiredLabelsByLabel = new IntObjectHashMap<>();

    LabelExistenceConstraintChecker(Context context) {
        this.context = context;
        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            extractConstrainedLabelsByLabel(inconsistencies);
        }
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {

        // check only if labels have required labels, all other checks are done at extraction time
        for (int label : labels) {
            MutableIntSet requiredLabelIds = requiredLabelsByLabel.get(label);
            if (requiredLabelIds != null) {
                requiredLabelIds.forEach(requiredLabelId -> {
                    if (Arrays.binarySearch(labels, requiredLabelId) < 0) {
                        // not found, INCONSISTENT!
                        reportMissingRequiredLabel(visitorContext.inconsistencies(), nodeId, label, requiredLabelId);
                    }
                });
            }
        }
    }

    private void extractConstrainedLabelsByLabel(SimpleStatistics.Map inconsistencies) {

        // allRequiredLabels must be disjointed from constrainedLabels lest we are inconsistent.
        // (Since we are not allowed to require a constrainedLabel)

        final MutableIntSet allRequiredLabels = IntSets.mutable.empty();

        for (ConstraintDescriptor constraint : context.schemaCache.constraints()) {
            if (constraint.isNodeLabelExistenceConstraint()) {
                var constrainedLabelId = constraint.schema().getLabelId();
                var requiredLabelId =
                        constraint.asNodeLabelExistenceConstraint().requiredLabelId();

                // Untested, it is very hard to produce this state in tests without butchering the code
                if (constrainedLabelId == requiredLabelId) {
                    // not allowed, INCONSISTENT!
                    context.logError(
                            inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                            "Label existence constraint has the same constrained label as enforced label on: %s",
                            context.token(TokenType.LABEL, constrainedLabelId));
                }

                if (requiredLabelsByLabel.containsKey(requiredLabelId)
                        || allRequiredLabels.contains(constrainedLabelId)) {
                    // not allowed, INCONSISTENT!
                    context.logError(
                            inconsistencies.get(InconsistencyType.CONSTRAINT_RULE),
                            "%s is constrained by one label existence constraint and enforced by another",
                            context.token(
                                    TokenType.LABEL,
                                    requiredLabelsByLabel.containsKey(requiredLabelId)
                                            ? requiredLabelId
                                            : constrainedLabelId));
                }

                allRequiredLabels.add(requiredLabelId);
                requiredLabelsByLabel
                        .getIfAbsentPut(constrainedLabelId, IntSets.mutable.empty())
                        .add(requiredLabelId);
            }
        }
    }

    private void reportMissingRequiredLabel(
            Map inconsistencies, long nodeId, int constrainedLabelId, int requiredLabelId) {
        context.logError(
                inconsistencies.get(InconsistencyType.CONSTRAINT_VIOLATION),
                "%s violates label existence constraint, %s requires %s which was not present",
                NODE.withId(nodeId),
                context.token(TokenType.LABEL, constrainedLabelId),
                context.token(TokenType.LABEL, requiredLabelId));
    }
}
