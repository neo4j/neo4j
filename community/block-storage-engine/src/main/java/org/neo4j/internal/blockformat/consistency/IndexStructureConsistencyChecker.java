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

import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.checkConsistencyCheckable;

import java.util.ArrayList;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SchemaType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.kernel.api.InternalIndexState;
import org.neo4j.internal.schema.IndexDescriptor;

final class IndexStructureConsistencyChecker {
    private static final ContextTag TAG = ContextTag.INDEX_STRUCTURE_CHECKER;

    private final Context context;

    IndexStructureConsistencyChecker(Context context) {
        this.context = context;
    }

    void check() {
        final var nodeLabelIndex = context.indexAccessors.nodeLabelIndex();
        final var relationshipTypeIndex = context.indexAccessors.relationshipTypeIndex();
        final var onlineIndexes = context.indexAccessors.onlineRules();
        final var notOnlineIndexes = context.indexAccessors.notOnlineRules();
        final var inconsistentIndexes = context.indexAccessors.inconsistentRules();

        final var numberOfIndexes = (nodeLabelIndex != null ? 1 : 0)
                + (relationshipTypeIndex != null ? 1 : 0)
                + onlineIndexes.size()
                + notOnlineIndexes.size()
                + inconsistentIndexes.size();

        // Let's have the progress a bit smoother, especially if there are few indexes, instead of jumping large steps
        try (var progressMonitor = context.createProgressMonitorFor(TAG, numberOfIndexes * 100L)) {
            final var progressMonitorFactory = ProgressMonitorFactory.mapped(progressMonitor, 100);
            if (!context.cancelled() && nodeLabelIndex != null) {
                checkConsistencyCheckable(InconsistencyType.INDEX, nodeLabelIndex, context, progressMonitorFactory);
                progressMonitor.add(1);
            }

            if (!context.cancelled() && relationshipTypeIndex != null) {
                checkConsistencyCheckable(
                        InconsistencyType.INDEX, relationshipTypeIndex, context, progressMonitorFactory);
                progressMonitor.add(1);
            }

            final var indexRulesToRemove = new ArrayList<IndexDescriptor>();
            for (int i = 0; !context.cancelled() && i < onlineIndexes.size(); progressMonitor.add(1), i++) {
                final var index = onlineIndexes.get(i);
                if (!checkConsistencyCheckable(
                        InconsistencyType.INDEX,
                        context.indexAccessors.accessorFor(index),
                        context,
                        progressMonitorFactory)) {
                    indexRulesToRemove.add(index);
                }
            }
            indexRulesToRemove.forEach(context.indexAccessors::remove);

            try (var inconsistencies = new SimpleStatistics(context.summary, InconsistencyType.INDEX)) {
                final var notOnlineIndexIterator = notOnlineIndexes.iterator();
                while (!context.cancelled() && notOnlineIndexIterator.hasNext()) {
                    final var index = notOnlineIndexIterator.next();
                    context.logWarning(
                            inconsistencies,
                            "`%s (%s)` is currently not %s",
                            SchemaType.toString(index),
                            index.userDescription(context.tokenHolders),
                            InternalIndexState.ONLINE);
                    progressMonitor.add(1);
                }

                final var inconsistentIndexesIterator = inconsistentIndexes.iterator();
                while (!context.cancelled() && inconsistentIndexesIterator.hasNext()) {
                    final var index = inconsistentIndexesIterator.next();
                    context.logError(
                            inconsistencies, "`%s` is malformed (non deserializable)", SchemaType.toString(index));
                    progressMonitor.add(1);
                }
            }
        }
    }
}
