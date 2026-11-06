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
package org.neo4j.internal.blockformat.estimation;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeRange;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipRange;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class HardwareKNNTest {

    private static final int FUDGE = 666;

    @Inject
    private RandomSupport random;

    @ParameterizedTest
    @MethodSource
    void predictBlockDb(List<SchemaCommand> schemaCommands, Estimates estimates, long dbSize) throws IOException {
        try (var classifier = HardwareKNN.create()) {
            assertThat(classifier.predict(schemaCommands, nudge(estimates, random)))
                    .isEqualTo(HardwareTier.fit(dbSize));
        }
    }

    private static Stream<Arguments> predictBlockDb() {
        return Stream.of(
                Arguments.of(schema(0), stats(42390604, 19033386582L, 35019594, 1786008282), 23082425885L),
                Arguments.of(schema(11), stats(25156332, 13861142087L, 36502640, 10366759856L), 30439126872L),
                Arguments.of(schema(0), stats(16601, 423393, 19496, 5371018), 910837L),
                Arguments.of(schema(9), stats(3327489, 1776877851, 4654437, 779613876), 3288861623L),
                Arguments.of(schema(12), stats(42727590, 15659682055L, 35282766, 2699141617L), 25899170623L),
                Arguments.of(schema(5), stats(2702496411L, 272352818766L, 9785276496L, 56816159156L), 1067234361343L),
                Arguments.of(schema(8), stats(1367995904, 137233835340L, 1953149569, 30471215797L), 489025085439L));
    }

    private static List<SchemaCommand> schema(int count) {
        var commands = new ArrayList<SchemaCommand>();
        for (int i = 0; i < count; i++) {
            if (count % 2 == 0) {
                commands.add(new NodeRange("index_n" + i, "foo", List.of("bar"), true));
            } else {
                commands.add(new RelationshipRange("index_r" + i, "foo", List.of("bar"), true));
            }
        }
        return commands;
    }

    private static Estimates stats(
            long numberOfNodes,
            long sizeOfNodeProperties,
            long numberOfRelationships,
            long sizeOfRelationshipProperties) {
        return new Estimates(
                numberOfNodes,
                numberOfRelationships,
                0, // not used
                0, // not used
                sizeOfNodeProperties,
                sizeOfRelationshipProperties,
                0, // not used
                false,
                false);
    }

    private static Estimates nudge(Estimates estimates, RandomSupport random) {
        return new Estimates(
                estimates.numberOfNodes() + fudged(random),
                estimates.numberOfRelationships() + fudged(random),
                estimates.numberOfNodeProperties(),
                estimates.numberOfRelationshipProperties(),
                estimates.sizeOfNodeProperties() + fudged(random),
                estimates.sizeOfRelationshipProperties() + fudged(random),
                estimates.numberOfNodeLabels(),
                estimates.containsNodeUpdates(),
                estimates.containsRelationshipUpdates());
    }

    private static long fudged(RandomSupport random) {
        return random.nextLong(-FUDGE, FUDGE);
    }
}
