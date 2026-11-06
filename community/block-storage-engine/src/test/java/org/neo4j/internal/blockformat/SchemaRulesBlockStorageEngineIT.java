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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.test.Race.throwing;

import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class SchemaRulesBlockStorageEngineIT extends AbstractBlockStorageEngineTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldHandleConcurrentlyDroppingAndCreatingRules() throws MalformedSchemaRuleException {
        // given
        var race = new Race();
        int numContestants = 8;
        var nextTokenId = new AtomicInteger();
        Set<String> existingConstraints = ConcurrentHashMap.newKeySet();
        race.addContestants(
                numContestants,
                c -> throwing(() -> {
                    int contestant = c;
                    var rng = new Random(random.seed() + contestant);
                    for (int i = 0; i < 100; i++) {
                        if (rng.nextInt(4) != 0) {
                            // add
                            int token = nextTokenId.getAndIncrement();
                            String name = "I" + contestant + "_" + token;
                            try (var ctx = storageEngine.newCommandCreationContext(false, INSTANCE)) {
                                var constraint = ConstraintDescriptorFactory.existsForLabel(false, token, token)
                                        .withName(name)
                                        .withId(ctx.reserveSchema());
                                createAndApplyTransaction(
                                        (target, context, storeCursors) -> target.visitAddedConstraint(constraint));
                            }
                            existingConstraints.add(name);
                        } else {
                            // remove
                            String[] array = existingConstraints.toArray(String[]::new);
                            if (array.length > 0) {
                                var name = array[rng.nextInt(array.length)];
                                if (existingConstraints.remove(name)) {
                                    var constraint =
                                            storageEngine.stores().schemaCache.constraintForName(name);
                                    createAndApplyTransaction((target, context, storeCursors) ->
                                            target.visitRemovedConstraint(constraint));
                                }
                            }
                        }
                    }
                }),
                1);

        // when
        race.goUnchecked();

        // then there should have been no problems removing those constraints while adding others
        Set<String> persistedConstraintNames = new HashSet<>();
        for (var rule : storageEngine.stores().schemaStore.loadRules(false, CursorContext.NULL_CONTEXT)) {
            if (rule instanceof ConstraintDescriptor) {
                persistedConstraintNames.add(rule.getName());
            }
        }
        assertThat(persistedConstraintNames).isEqualTo(existingConstraints);
    }
}
