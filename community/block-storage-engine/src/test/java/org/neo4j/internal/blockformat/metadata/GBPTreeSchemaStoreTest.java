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
package org.neo4j.internal.blockformat.metadata;

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.commons.lang3.mutable.MutableInt;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexProviderDescriptor;
import org.neo4j.internal.schema.LabelSchemaDescriptor;
import org.neo4j.internal.schema.RelationTypeSchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.SchemaUserDescription;
import org.neo4j.internal.schema.SemanticSearchSchemaDescriptor;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.internal.schema.constraints.DefaultValue;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.ValueGenerators;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.values.storable.ValueRepresentation;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.VectorValue;

@ExtendWith(RandomExtension.class)
@PageCacheExtension
class GBPTreeSchemaStoreTest {
    private static final int LARGE_ARRAY_LENGTH = 20_000;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    @Inject
    private RandomSupport random;

    private final LabelSchemaDescriptor labelSchemaDescriptorSingleKey = SchemaDescriptors.forLabel(1, 2);
    private final LabelSchemaDescriptor labelSchemaDescriptorMultiKey = SchemaDescriptors.forLabel(1, 2, 3);
    private final LabelSchemaDescriptor labelSchemaDescriptorManyKeys =
            SchemaDescriptors.forLabel(1, IntStream.range(1, LARGE_ARRAY_LENGTH).toArray());
    private final SemanticSearchSchemaDescriptor fulltextSchemaDescriptor =
            SchemaDescriptors.forSemanticSearch(EntityType.NODE, new int[] {1, 2}, new int[] {3, 4});
    private final SemanticSearchSchemaDescriptor fulltextSchemaDescriptorManyTokens =
            SchemaDescriptors.forSemanticSearch(
                    EntityType.NODE,
                    IntStream.range(1, LARGE_ARRAY_LENGTH).toArray(),
                    IntStream.range(1, LARGE_ARRAY_LENGTH).toArray());
    private final RelationTypeSchemaDescriptor relationTypeSchemaDescriptorSingleKey =
            SchemaDescriptors.forRelType(1, 2);
    private final RelationTypeSchemaDescriptor relationTypeSchemaDescriptorMultiKey =
            SchemaDescriptors.forRelType(1, 2, 3);
    private final RelationTypeSchemaDescriptor relationTypeSchemaDescriptorManyKeys = SchemaDescriptors.forRelType(
            1, IntStream.range(1, LARGE_ARRAY_LENGTH).toArray());
    private final List<SchemaDescriptor> schemaDescriptors = asList(
            labelSchemaDescriptorSingleKey,
            labelSchemaDescriptorMultiKey,
            labelSchemaDescriptorManyKeys,
            fulltextSchemaDescriptor,
            fulltextSchemaDescriptorManyTokens,
            relationTypeSchemaDescriptorSingleKey,
            relationTypeSchemaDescriptorMultiKey,
            relationTypeSchemaDescriptorManyKeys);
    private final IndexProviderDescriptor indexProviderDescriptor =
            new IndexProviderDescriptor("Test-Provider-Key", "Test-Provider-Version");

    private final TypeConstraintDescriptor nodeTypeConstraintSingleScalarType =
            ConstraintDescriptorFactory.typeForSchema(
                            labelSchemaDescriptorSingleKey, PropertyTypeSet.of(SchemaValueType.BOOLEAN), false)
                    .withName("nodeTypeConstrainSingleScalarType")
                    .withId(1);
    private final TypeConstraintDescriptor relTypeConstraintSeveralTypes = ConstraintDescriptorFactory.typeForSchema(
                    relationTypeSchemaDescriptorSingleKey,
                    PropertyTypeSet.of(SchemaValueType.BOOLEAN, SchemaValueType.LOCAL_DATETIME, SchemaValueType.FLOAT),
                    false)
            .withName("relTypeConstrainSeveralTypes")
            .withId(2);
    private final TypeConstraintDescriptor nodeTypeConstraintAnyType = ConstraintDescriptorFactory.typeForSchema(
                    labelSchemaDescriptorSingleKey, PropertyTypeSet.any(), false)
            .withName("nodeTypeConstrainAnyType")
            .withId(3);

    @Test
    void shouldCreateAndLoadRules() throws Exception {
        // given
        try (GBPTreeSchemaStore store = openStore()) {
            List<SchemaRule> schemaRules = createListOfSchemaRules(store);

            // when
            for (SchemaRule schemaRule : schemaRules) {
                store.writeRule(schemaRule, KernelVersion.GLORIOUS_FUTURE, NULL_CONTEXT);
            }

            // then
            assertThat(store.loadRules(false, NULL_CONTEXT)).containsExactlyInAnyOrderElementsOf(schemaRules);
            for (SchemaRule schemaRule : schemaRules) {
                assertThat(store.loadRule(schemaRule.getId(), NULL_CONTEXT)).isEqualTo(schemaRule);
            }
        }
    }

    @Test
    void shouldDeleteRules() throws Exception {
        // given
        try (GBPTreeSchemaStore store = openStore()) {
            List<SchemaRule> schemaRules = createListOfSchemaRules(store);
            for (SchemaRule schemaRule : schemaRules) {
                store.writeRule(schemaRule, KernelVersion.GLORIOUS_FUTURE, NULL_CONTEXT);
            }

            // when/then
            while (!schemaRules.isEmpty()) {
                SchemaRule schemaRule = schemaRules.remove(0);
                store.deleteRule(schemaRule.getId(), NULL_CONTEXT);
                assertThat(store.loadRules(false, NULL_CONTEXT)).containsExactlyInAnyOrderElementsOf(schemaRules);
            }
            assertThat(store.loadRules(false, NULL_CONTEXT)).isEmpty();
        }
    }

    @Test
    void shouldReadWriteBothPartitionedAndNotPartitioned() throws Exception {
        // given
        try (GBPTreeSchemaStore store = openStore()) {
            LabelSchemaDescriptor labelSchemaDescriptor = SchemaDescriptors.forLabel(
                    1,
                    IntStream.range(0, 1 + GBPTreeSchemaStore.MAX_ENTRY_ARRAY_LENGTH)
                            .toArray());
            long id = store.idGenerator().nextId(NULL_CONTEXT);
            IndexDescriptor partitioned = IndexPrototype.forSchema(labelSchemaDescriptor)
                    .withName("Partitioned")
                    .materialise(id);
            store.writeRule(partitioned, KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_INT_ARRAY, NULL_CONTEXT);
            long idNot = store.idGenerator().nextId(NULL_CONTEXT);
            IndexDescriptor notPartitioned = IndexPrototype.forSchema(labelSchemaDescriptor)
                    .withName("notPartitioned")
                    .materialise(idNot);
            store.writeRule(
                    notPartitioned,
                    KernelVersion.precedingVersion(KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_VALUES),
                    NULL_CONTEXT);

            // when/then
            final var loader = new GBPTreeSchemaStore.SimpleSchemaRuleLoader();
            Function<GBPTreeSchemaStore.SchemaRuleLoader, GBPTreeSchemaStore.EntryVisitor> entryVisitor =
                    l -> new GBPTreeSchemaStore.EntryVisitor(l, false) {
                        @Override
                        protected SchemaRule unmapifySchemaRule(long ruleId, Map<String, SchemaValue> map)
                                throws MalformedSchemaRuleException {
                            // This step is just before the partitions are put together, so should find them here
                            assertThat(map.keySet().stream().anyMatch(key -> key.startsWith("partition")))
                                    .isEqualTo(ruleId == id);
                            return super.unmapifySchemaRule(ruleId, map);
                        }
                    };

            Iterable<SchemaRule> schemaRules = store.loadRulesWith(loader, entryVisitor, NULL_CONTEXT);
            assertThat(Iterables.asList(schemaRules)).containsExactlyInAnyOrder(partitioned, notPartitioned);
        }
    }

    @Test
    void shouldPartitionReallyLongName() throws Exception {
        try (var store = openStore()) {
            // given
            long id = store.idGenerator().nextId(NULL_CONTEXT);
            var constraintDescriptor = ConstraintDescriptorFactory.uniqueForSchema(SchemaDescriptors.forLabel(1, 1))
                    .withName("absurdly long name".repeat(10_000))
                    .withId(id);

            // when
            store.writeRule(
                    constraintDescriptor, KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_TEXT, NULL_CONTEXT);

            // then
            assertThat(store.loadRule(id, NULL_CONTEXT)).isEqualTo(constraintDescriptor);
        }
    }

    /**
     * Tests storing of all possible types of values, by using the TypeConstraint's DefaultValue feature.
     * All values are small enough to not need partitioning.
     */
    @ParameterizedTest
    @MethodSource("org.neo4j.values.storable.ValueType#values()")
    void shouldHandleSmallValuesOfAllTypes(ValueType valueType) throws Exception {
        // given
        random.withConfiguration(RandomValues.newConfigurationBuilder()
                .vectorDimensions(VectorValue.MIN_VECTOR_DIMENSIONS, VectorValue.MIN_VECTOR_DIMENSIONS)
                .arrayLength(3)
                .stringLength(5)
                .build());
        random.reset();
        try (var store = openStore()) {
            long id = store.idGenerator().nextId(NULL_CONTEXT);
            var largeValue = random.nextValue(valueType);
            var constraintDescriptor = ConstraintDescriptorFactory.typeForSchema(
                            SchemaDescriptors.forLabel(1, 1), PropertyTypeSet.any(), true)
                    .withDefaultValue(new DefaultValue.Constant(largeValue))
                    .withId(id)
                    .withName("test");

            // when
            store.writeRule(constraintDescriptor, KernelVersion.GLORIOUS_FUTURE, NULL_CONTEXT);
            SchemaRule loadedConstraintDescriptor = store.loadRule(id, NULL_CONTEXT);

            // then
            assertThat(loadedConstraintDescriptor).isEqualTo(constraintDescriptor);
        }
    }

    /**
     * Tests storing of all possible types of values, by using the TypeConstraint's DefaultValue feature.
     * All values that are able to be large will be large enough to need partitioning.
     */
    @ParameterizedTest
    @MethodSource("org.neo4j.values.storable.ValueType#values()")
    void shouldHandleLargeValuesOfAllTypes(ValueType valueType) throws Exception {
        // given
        int arrayLength =
                valueType == ValueType.VECTOR_ARRAY || valueType.valueRepresentation == ValueRepresentation.TEXT_ARRAY
                        ? 10
                        : 10_000;
        var localRandom = random.fork(RandomValues.newConfigurationBuilder()
                .vectorDimensions(VectorValue.MAX_VECTOR_DIMENSIONS, VectorValue.MAX_VECTOR_DIMENSIONS)
                .arrayLength(arrayLength)
                .stringLength(10_000)
                .build());
        try (var store = openStore()) {
            long id = store.idGenerator().nextId(NULL_CONTEXT);
            var largeValue = localRandom.nextValueOfType(valueType);
            var constraintDescriptor = ConstraintDescriptorFactory.typeForSchema(
                            SchemaDescriptors.forLabel(1, 1), PropertyTypeSet.any(), true)
                    .withDefaultValue(new DefaultValue.Constant(largeValue))
                    .withId(id)
                    .withName("test");

            // when
            store.writeRule(constraintDescriptor, KernelVersion.GLORIOUS_FUTURE, NULL_CONTEXT);
            SchemaRule loadedConstraintDescriptor = store.loadRule(id, NULL_CONTEXT);

            // then
            assertThat(loadedConstraintDescriptor).isEqualTo(constraintDescriptor);
        }
    }

    private List<SchemaRule> createListOfSchemaRules(GBPTreeSchemaStore store) {
        MutableInt nameTag = new MutableInt();
        List<SchemaRule> schemaRules = new ArrayList<>();
        IdGenerator idGenerator = store.idGenerator();
        for (SchemaDescriptor schemaDescriptor : schemaDescriptors) {
            schemaRules.add(IndexPrototype.forSchema(schemaDescriptor, indexProviderDescriptor)
                    .withName("Some name " + nameTag.getAndIncrement())
                    .materialise(idGenerator.nextId(NULL_CONTEXT)));
            if (!schemaDescriptor.isSemanticSearchSchemaDescriptor()) {
                schemaRules.add(withEssentials(
                        ConstraintDescriptorFactory.existsForSchema(schemaDescriptor, false), nameTag, idGenerator));
                schemaRules.add(withEssentials(
                        ConstraintDescriptorFactory.keyForSchema(schemaDescriptor), nameTag, idGenerator));
                schemaRules.add(IndexPrototype.uniqueForSchema(schemaDescriptor, indexProviderDescriptor)
                        .withName("Some name " + nameTag.getAndIncrement())
                        .materialise(idGenerator.nextId(NULL_CONTEXT)));
                schemaRules.add(withEssentials(
                        ConstraintDescriptorFactory.uniqueForSchema(schemaDescriptor), nameTag, idGenerator));
                schemaRules.add(withEssentials(
                                ConstraintDescriptorFactory.uniqueForSchema(schemaDescriptor), nameTag, idGenerator)
                        .withOwnedIndexId(idGenerator.nextId(NULL_CONTEXT)));
                schemaRules.add(withEssentials(nodeTypeConstraintSingleScalarType, nameTag, idGenerator));
                schemaRules.add(withEssentials(relTypeConstraintSeveralTypes, nameTag, idGenerator));
                schemaRules.add(withEssentials(withDependent(nodeTypeConstraintSingleScalarType), nameTag, idGenerator)
                        .withDefaultValue(new DefaultValue.Constant(random.nextValue())));
                schemaRules.add(withEssentials(withDependent(relTypeConstraintSeveralTypes), nameTag, idGenerator)
                        .withDefaultValue(new DefaultValue.Generator(ValueGenerators.uuid)));
                schemaRules.add(withEssentials(withDependent(nodeTypeConstraintAnyType), nameTag, idGenerator)
                        .withDefaultValue(new DefaultValue.Constant(random.nextValue())));
            }
        }
        return schemaRules;
    }

    private TypeConstraintDescriptor withDependent(TypeConstraintDescriptor constraint) {
        return ConstraintDescriptorFactory.typeForSchema(constraint.schema(), constraint.propertyType(), true)
                .withName(constraint.getName())
                .withId(constraint.getId());
    }

    private <T extends ConstraintDescriptor> T withEssentials(
            T constraint, MutableInt nameTag, IdGenerator idGenerator) {
        return (T)
                constraint.withName("Some name " + nameTag.getAndIncrement()).withId(idGenerator.nextId(NULL_CONTEXT));
    }

    private GBPTreeSchemaStore openStore() throws Exception {
        GBPTreeSchemaStore store = new GBPTreeSchemaStore(
                "my db",
                pageCache,
                fileSystem,
                new StoreFile(directory.file("store")),
                Config.defaults(),
                new DefaultIdGeneratorFactory(fileSystem, immediate(), PageCacheTracer.NULL, "my db"),
                immediate(),
                SchemaUserDescription.TOKEN_ID_NAME_LOOKUP,
                false,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                Sets.immutable.empty(),
                EmptyDependencyResolver.EMPTY_RESOLVER);
        store.start();
        return store;
    }
}
