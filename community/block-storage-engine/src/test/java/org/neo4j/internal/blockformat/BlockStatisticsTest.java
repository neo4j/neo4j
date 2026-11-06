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
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createAndApplyTransaction;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Values;

@EphemeralPageCacheExtension
class BlockStatisticsTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private LifeSupport life;
    private BlockStorageEngine storageEngine;

    @BeforeEach
    void start() throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        life = new LifeSupport();
        storageEngine =
                life.add(new BlockStorageEngineForTest.Builder(directory.getFileSystem(), layout, pageCache).build());
        life.start();
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(),
                                storageEngine.stores().getLogMetadataProvider().kernelVersion())
                        .build())
                .reset();
    }

    @AfterEach
    void stop() {
        life.shutdown();
    }

    @Test
    void shouldRunStatisticsOnEmptyDb() {
        // when
        var stream = new ByteArrayOutputStream();
        try (var out = new PrintStream(stream)) {
            storageEngine.statistics().print(out);
        }

        // then
        var output = stream.toString();
        assertThat(output).contains("Node stats");
        assertThat(output).doesNotContain("Node labels data size:");
        assertThat(output).contains("Relationship stats");
        assertThat(output).doesNotContain("Relationship types:");
    }

    @Test
    void shouldRunStatisticsOnDbWithSomeDataInIt() throws Exception {
        // given some data
        createAndApplyTransaction(
                storageEngine,
                (target, context, storeCursors) -> addData(
                        target, context, BlockStatisticsTest::singleLabel, BlockStatisticsTest::singleIntProperty));

        // when
        var stream = new ByteArrayOutputStream();
        try (var out = new PrintStream(stream)) {
            storageEngine.statistics().print(out);
        }

        // then
        var output = stream.toString();
        assertThat(output).contains("Node stats");
        assertThat(output).contains("Percentage of entities that are X1-only: 100.00");
        assertThat(output).contains("Node labels data size: count:30, registers:10, avg:3.00");
        assertThat(output).contains("Relationship stats");
        assertThat(output).contains("Relationship types: count:20, registers:10, avg:2.00");
    }

    @Test
    void shouldRunStatisticsOnDbWithHugeEntityDataInIt() throws Exception {
        // given some data
        createAndApplyTransaction(
                storageEngine,
                (target, context, storeCursors) -> addData(
                        target, context, BlockStatisticsTest::hugeAmountOfLabels, this::hugeAmountOfProperties));

        // when
        var stream = new ByteArrayOutputStream();
        try (var out = new PrintStream(stream)) {
            storageEngine.statistics().print(out);
        }

        // then
        var output = stream.toString();
        assertThat(output).contains("Node stats");
        // for the nodes
        assertThat(output).contains("Huge entity properties: count:10.000, registers:10, avg:1000.00");
        assertThat(output).contains("Huge node labels: count:100.000, registers:10, avg:10000.00");
        // for the relationships
        assertThat(output).contains("Huge entity properties: count:20.000, registers:20, avg:1000.00");
    }

    @Test
    void shouldRunStatisticsOnDbWithVectors() throws Exception {
        // given some data
        createAndApplyTransaction(
                storageEngine,
                (target, context, storeCursors) ->
                        addData(target, context, BlockStatisticsTest::singleLabel, this::vectorProp));

        // when
        var stream = new ByteArrayOutputStream();
        try (var out = new PrintStream(stream)) {
            storageEngine.statistics().print(out);
        }

        // then
        var output = stream.toString();
        assertThat(output).contains("Number of vector stores");
        assertThat(output).doesNotContain("Number of big values");
        assertThat(output).contains("Byte size of vector properties");
        assertThat(output).contains("Dimensions of vector properties");
    }

    private static void addData(
            TxStateVisitor target,
            CommandCreationContext context,
            IntFunction<IntSet> getLabels,
            IntFunction<List<StorageProperty>> getProperties)
            throws ConstraintValidationException {
        int numNodes = 10;
        long[] nodeIds = new long[numNodes];
        for (int i = 0; i < numNodes; i++) {
            long nodeId = context.reserveNode();
            nodeIds[i] = nodeId;
            target.visitCreatedNode(nodeId);
            target.visitNodeLabelChanges(nodeId, getLabels.apply(i), IntSets.immutable.empty());
            target.visitNodePropertyChanges(nodeId, getProperties.apply(i), IntLists.immutable.empty());
        }

        int numRelationships = 10;
        var relationships = new ArrayList<RelationshipData>();
        for (int i = 0; i < numRelationships; i++) {
            long startNode = nodeIds[i];
            long endNode = nodeIds[numNodes - i - 1];
            int type = i;
            long relationshipId = context.reserveRelationship(startNode, endNode, type, true, true);
            relationships.add(new RelationshipData(relationshipId, type, startNode, endNode, getProperties.apply(i)));
        }
        target.visitRelationshipModifications(
                FlatRelationshipModifications.creations(relationships.toArray(RelationshipData[]::new)));
    }

    private static IntSet singleLabel(int i) {
        return IntSets.immutable.of(i);
    }

    private static IntSet hugeAmountOfLabels(int i) {
        return IntSets.immutable.of(IntStream.range(0, 10_000).toArray());
    }

    private static List<StorageProperty> singleIntProperty(int i) {
        return List.of(new PropertyKeyValue(i, Values.intValue(i)));
    }

    private List<StorageProperty> vectorProp(int i) {
        return List.of(new PropertyKeyValue(i, random.randomValues().nextVectorValue()));
    }

    private List<StorageProperty> hugeAmountOfProperties(int i) {
        List<StorageProperty> properties = new ArrayList<>();
        for (int j = 0; j < 1_000; j++) {
            properties.add(new PropertyKeyValue(j, random.nextValue()));
        }
        return properties;
    }
}
