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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.function.ThrowingAction;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SchemaType;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.kernel.api.InternalIndexState;
import org.neo4j.internal.kernel.api.exceptions.schema.DuplicateSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.SchemaRuleNotFoundException;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.impl.index.lucene.LuceneContext;
import org.neo4j.kernel.api.impl.index.storage.DirectoryFactory;
import org.neo4j.kernel.api.impl.index.storage.IndexStorageFactory;
import org.neo4j.kernel.api.index.IndexDirectoryStructure;
import org.neo4j.kernel.impl.index.schema.IndexFiles;
import org.neo4j.logging.Level;

public class BlockSchemaConsistencyCheckerIT extends BlockConsistencyCheckerBaseIT {
    /*
       Tests that cannot be written:
           duplicateIndexIsInconsistent
           duplicateRuleIdIdInconsistent
    */

    @ConsistentDatabaseTest
    final void index() {
        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(labelSupplier.get()).on(propKeySupplier.get()));
        }
    }

    @ConsistentDatabaseTest
    final void constraint() {
        try (var context = new Context()) {
            createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
        }
    }

    @InconsistentDatabaseTest
    final void duplicateConstraint() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraint;
        final IndexDescriptor constraintOwnedIndex;
        final ConstraintDescriptor duplicateConstraint;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            constraintOwnedIndex = loadUniqueIndex(schemaStore, indexBackedConstraint.ownedIndexId());

            // write a copy of the constraint with a different ID
            // they will be considered equal
            duplicateConstraint =
                    indexBackedConstraint.withId(schemaStore.idGenerator().nextId(NULL_CONTEXT));
            writeRule(schemaStore, duplicateConstraint, context.kernelVersion());
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.SCHEMA_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(duplicateConstraint),
                                    "is a duplicate",
                                    SchemaType.CONSTRAINT.name(),
                                    "it has been read from the store before"))
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(constraintOwnedIndex),
                                    "believes it is owned by",
                                    SchemaType.toString(indexBackedConstraint),
                                    "however",
                                    SchemaType.toString(duplicateConstraint),
                                    "believes it owns",
                                    SchemaType.toString(constraintOwnedIndex)));
        }
    }

    @InconsistentDatabaseTest
    final void indexForUniquenessConstraintMissingOwningId() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraint;
        final IndexDescriptor constraintOwnedIndexWithMissingOwningId;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);

            // copy actual index; however, without the owning constraint
            final var constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);
            final var createdIndex = IndexPrototype.uniqueForSchema(constraintOwnedIndex.schema())
                    .withIndexProvider(constraintOwnedIndex.getIndexProvider())
                    .withName(constraintOwnedIndex.getName())
                    .withIndexType(constraintOwnedIndex.getIndexType())
                    .withIndexConfig(constraintOwnedIndex.getIndexConfig())
                    .materialise(constraintOwnedIndex.getId())
                    .withIndexCapability(constraintOwnedIndex.getCapability());
            assertThat(createdIndex.getOwningConstraintId().isEmpty())
                    .as("does not have owning constraint")
                    .isTrue();
            // replace the actual with the fake
            constraintOwnedIndexWithMissingOwningId =
                    overwriteAndLoadUniqueIndex(schemaStore, createdIndex, context.kernelVersion());
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraint),
                                    "believes it owns",
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "however",
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "does not claim to be owned"))
                    .assertWarnings(2)
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "is currently not",
                                    InternalIndexState.ONLINE.name()))
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "states it is unique",
                                    "however",
                                    "it does not know to which",
                                    SchemaType.CONSTRAINT.name(),
                                    "it should belong",
                                    "though",
                                    SchemaType.toString(indexBackedConstraint),
                                    "claims ownership"));
        }
    }

    @InconsistentDatabaseTest
    final void indexForUniquenessConstraintMissingOwningIdAndMissingUniquenessConstraint() throws Exception {
        final IndexDescriptor constraintOwnedIndexWithMissingOwningId;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            final var indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            final var constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);

            final var createdIndex = IndexPrototype.uniqueForSchema(constraintOwnedIndex.schema())
                    .withIndexProvider(constraintOwnedIndex.getIndexProvider())
                    .withName(constraintOwnedIndex.getName())
                    .withIndexType(constraintOwnedIndex.getIndexType())
                    .withIndexConfig(constraintOwnedIndex.getIndexConfig())
                    .materialise(constraintOwnedIndex.getId())
                    .withIndexCapability(constraintOwnedIndex.getCapability());

            deleteRule(schemaStore, indexBackedConstraint);
            constraintOwnedIndexWithMissingOwningId =
                    overwriteAndLoadUniqueIndex(schemaStore, createdIndex, context.kernelVersion());
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "states it is unique",
                                    "however",
                                    "it does not know to which",
                                    SchemaType.CONSTRAINT.name(),
                                    "it should belong",
                                    "and no",
                                    SchemaType.CONSTRAINT.name(),
                                    "claims ownership"))
                    .assertWarnings(2)
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    SchemaType.toString(constraintOwnedIndexWithMissingOwningId),
                                    "is currently not",
                                    InternalIndexState.ONLINE.name()));
        }
    }

    @InconsistentDatabaseTest
    final void missingIndexForUniquenessConstraint() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraint;
        final IndexDescriptor missingConstraintOwnedIndex;
        final ThrowingAction<IOException> deleteIndexFiles;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            missingConstraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);

            deleteRule(schemaStore, missingConstraintOwnedIndex);

            // when dbms is offline, move the actual files to the location they would be expected for the fake index
            final var indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                            layout.databaseDirectory())
                    .forProvider(missingConstraintOwnedIndex.getIndexProvider());
            final var indexFiles =
                    new IndexFiles(fileSystem, indexDirectoryStructure, missingConstraintOwnedIndex.getId());
            deleteIndexFiles = indexFiles::clear;
        }

        deleteIndexFiles.apply();

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraint),
                                    "believes it owns",
                                    SchemaType.toString(missingConstraintOwnedIndex),
                                    "however",
                                    SchemaType.toString(missingConstraintOwnedIndex),
                                    "does not exist"));
        }
    }

    @InconsistentDatabaseTest
    final void incorrectIndexIdForUniquenessConstraint() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraint;
        final IndexDescriptor constraintOwnedIndex;
        final IndexDescriptor fakeConstraintOwnedIndex;
        final ThrowingAction<IOException> moveIndexFiles;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);

            // copy actual index; however, with a different ID
            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);
            final var createdIndex = IndexPrototype.uniqueForSchema(constraintOwnedIndex.schema())
                    .withIndexProvider(constraintOwnedIndex.getIndexProvider())
                    .withName(constraintOwnedIndex.getName())
                    .withIndexType(constraintOwnedIndex.getIndexType())
                    .withIndexConfig(constraintOwnedIndex.getIndexConfig())
                    .materialise(schemaStore.idGenerator().nextId(NULL_CONTEXT))
                    .withOwningConstraintId(indexBackedConstraint.getId())
                    .withIndexCapability(constraintOwnedIndex.getCapability());
            // replace the actual with the fake
            deleteRule(schemaStore, constraintOwnedIndex);
            fakeConstraintOwnedIndex = overwriteAndLoadUniqueIndex(schemaStore, createdIndex, context.kernelVersion());

            // when dbms is offline, move the actual files to the location they would be expected for the fake index
            final var indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                            layout.databaseDirectory())
                    .forProvider(constraintOwnedIndex.getIndexProvider());
            final var indexFiles = new IndexFiles(fileSystem, indexDirectoryStructure, constraintOwnedIndex.getId());
            final var fakeIndexFiles =
                    new IndexFiles(fileSystem, indexDirectoryStructure, fakeConstraintOwnedIndex.getId());
            moveIndexFiles = () -> {
                fakeIndexFiles.ensureDirectoryExist();
                indexFiles.getStoreFile().rename(fakeIndexFiles.getStoreFile(), fileSystem);
                indexFiles.clear();
            };
        }

        moveIndexFiles.apply();

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraint),
                                    "believes it owns",
                                    SchemaType.toString(constraintOwnedIndex),
                                    "however",
                                    SchemaType.toString(fakeConstraintOwnedIndex),
                                    "believes it is owned by",
                                    SchemaType.toString(indexBackedConstraint)))
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(fakeConstraintOwnedIndex),
                                    "believes it is owned by",
                                    SchemaType.toString(indexBackedConstraint),
                                    "however",
                                    SchemaType.toString(indexBackedConstraint),
                                    "does not claim ownership"));
        }
    }

    @ParameterizedTest
    @InconsistentDatabase
    @EnumSource
    final void incorrectIndexTypeForUniquenessConstraint(LuceneContext luceneContext) throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraint;
        final IndexDescriptor fakeConstraintOwnedIndex;
        final ThrowingAction<IOException> moveIndexFiles;
        final IndexDescriptor constraintOwnedIndex;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get())
                            .assertPropertyIsUnique(propKeySupplier.get())
                            .withIndexType(IndexType.RANGE));
            final var textIndex = createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(labelSupplier.get())
                            .on(propKeySupplier.get())
                            .withIndexType(IndexType.TEXT));
            final var schemaStore = context.stores().schemaStore;
            indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);

            // copy text index; however, with the same ID as the actual constraint owned index
            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);
            final var createdIndex = IndexPrototype.uniqueForSchema(textIndex.schema())
                    .withIndexProvider(textIndex.getIndexProvider())
                    .withName(constraintOwnedIndex.getName())
                    .withIndexType(textIndex.getIndexType())
                    .withIndexConfig(textIndex.getIndexConfig())
                    .materialise(constraintOwnedIndex.getId())
                    .withOwningConstraintId(indexBackedConstraint.getId())
                    .withIndexCapability(textIndex.getCapability());
            // replace the actual with the fake, and delete the text index used for its data
            deleteRule(schemaStore, textIndex);
            fakeConstraintOwnedIndex = overwriteAndLoadUniqueIndex(schemaStore, createdIndex, context.kernelVersion());

            // when dbms is offline, move the text index files to the location they would be expected for the fake index
            moveIndexFiles = () -> {
                final var indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                                layout.databaseDirectory())
                        .forProvider(constraintOwnedIndex.getIndexProvider());
                final var indexFiles =
                        new IndexFiles(fileSystem, indexDirectoryStructure, constraintOwnedIndex.getId());
                final var textIndexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                                layout.databaseDirectory())
                        .forProvider(textIndex.getIndexProvider());
                final var textIndexStorageFactory = new IndexStorageFactory(
                        DirectoryFactory.inMemory(luceneContext, fileSystem), fileSystem, textIndexDirectoryStructure);
                final var textIndexFiles = textIndexStorageFactory.indexStorageOf(textIndex.getId());
                final var fakeIndexFiles = textIndexStorageFactory.indexStorageOf(fakeConstraintOwnedIndex.getId());
                fileSystem.mkdirs(fakeIndexFiles.getIndexFolder().getParent());
                fileSystem.renameFile(textIndexFiles.getIndexFolder(), fakeIndexFiles.getIndexFolder());
                textIndexFiles.cleanupFolder(textIndexFiles.getIndexFolder());
                indexFiles.clear();
            };
        }

        moveIndexFiles.apply();

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraint),
                                    "believes it owns a",
                                    indexBackedConstraint.indexType().name(),
                                    SchemaType.INDEX.name(),
                                    "whereas the owned",
                                    SchemaType.toString(fakeConstraintOwnedIndex),
                                    "is of type",
                                    fakeConstraintOwnedIndex.getIndexType().name()));
        }
    }

    @InconsistentDatabaseTest
    final void mismatchingNamesForUniquenessConstraintAndOwnedIndex() throws Exception {
        final IndexBackedConstraintDescriptor misnamedIndexBackedConstraint;
        final IndexDescriptor constraintOwnedIndex;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            final var indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);

            misnamedIndexBackedConstraint = overwriteAndLoadIndexBackedConstraint(
                    schemaStore,
                    indexBackedConstraint.withName("misnamed_" + indexBackedConstraint.getName()),
                    context.kernelVersion());
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(misnamedIndexBackedConstraint),
                                    "has the name",
                                    misnamedIndexBackedConstraint.getName(),
                                    "and believes it owns",
                                    SchemaType.toString(constraintOwnedIndex),
                                    "which has the name",
                                    constraintOwnedIndex.getName(),
                                    "these names are expected to be the same"));
        }
    }

    @InconsistentDatabaseTest
    final void missingOwnedIndexIdOnUniquenessConstraint() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraintWithNoOwnedIndex;
        final IndexDescriptor constraintOwnedIndex;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get())
                            .assertPropertyIsUnique(propKeySupplier.get())
                            .withIndexType(IndexType.RANGE));
            final var schemaStore = context.stores().schemaStore;
            final var indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);

            // copy constraint; however, without the owned index
            final var createdConstraintWithNoOwnedIndexId = ConstraintDescriptorFactory.uniqueForSchema(
                            indexBackedConstraint.schema())
                    .withId(indexBackedConstraint.getId())
                    .withName(indexBackedConstraint.getName());
            assertThat(createdConstraintWithNoOwnedIndexId.hasOwnedIndexId())
                    .as("has owned index")
                    .isFalse();
            // replace the actual with the constraint missing the id
            deleteRule(schemaStore, indexBackedConstraint);
            indexBackedConstraintWithNoOwnedIndex = overwriteAndLoadIndexBackedConstraint(
                    schemaStore, createdConstraintWithNoOwnedIndexId, context.kernelVersion());
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraintWithNoOwnedIndex),
                                    "states it enforces uniqueness",
                                    "however",
                                    "it does not know which",
                                    SchemaType.INDEX.name(),
                                    "it should own",
                                    "though",
                                    SchemaType.toString(constraintOwnedIndex),
                                    "claims to be owned by it"))
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(constraintOwnedIndex),
                                    "believes it is owned by",
                                    SchemaType.toString(indexBackedConstraintWithNoOwnedIndex),
                                    "however",
                                    SchemaType.toString(indexBackedConstraintWithNoOwnedIndex),
                                    "does not claim ownership"));
        }
    }

    @InconsistentDatabaseTest
    final void missingOwnedIndexIdAndIndexOnUniquenessConstraint() throws Exception {
        final IndexBackedConstraintDescriptor indexBackedConstraintWithNoOwnedIndex;
        final IndexDescriptor constraintOwnedIndex;
        final ThrowingAction<IOException> deleteIndexFiles;

        try (var context = new Context()) {
            final var label = labelSupplier.get();
            final var propKey = propKeySupplier.get();
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(label)
                            .assertPropertyIsUnique(propKey)
                            .withIndexType(IndexType.RANGE));
            final var schemaStore = context.stores().schemaStore;
            final var indexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);
            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, indexBackedConstraint);

            // copy constraint; however, without the owned index
            final var createdConstraintWithNoOwnedIndexId = ConstraintDescriptorFactory.uniqueForSchema(
                            indexBackedConstraint.schema())
                    .withId(indexBackedConstraint.getId())
                    .withName(indexBackedConstraint.getName());
            assertThat(createdConstraintWithNoOwnedIndexId.hasOwnedIndexId())
                    .as("has owned index")
                    .isFalse();
            // replace the actual with the constraint missing the id, and remove the index
            deleteRule(schemaStore, constraintOwnedIndex);
            indexBackedConstraintWithNoOwnedIndex = overwriteAndLoadIndexBackedConstraint(
                    schemaStore, createdConstraintWithNoOwnedIndexId, context.kernelVersion());

            // when dbms is offline, delete the index files
            final var indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                            layout.databaseDirectory())
                    .forProvider(constraintOwnedIndex.getIndexProvider());
            final var indexFiles = new IndexFiles(fileSystem, indexDirectoryStructure, constraintOwnedIndex.getId());
            deleteIndexFiles = indexFiles::clear;
        }

        deleteIndexFiles.apply();

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(indexBackedConstraintWithNoOwnedIndex),
                                    "states it enforces uniqueness",
                                    "however",
                                    "it does not know which",
                                    SchemaType.INDEX.name(),
                                    "it should own",
                                    "and no",
                                    SchemaType.INDEX.name(),
                                    "claims to be owned by it"));
        }
    }

    @InconsistentDatabaseTest
    final void missingUniquenessConstraintForUniqueIndex() throws Exception {
        final IndexBackedConstraintDescriptor missingIndexBackedConstraint;
        final IndexDescriptor constraintOwnedIndex;

        try (var context = new Context()) {
            final var createdConstraint = createAndAwaitOnConstraint(
                    context,
                    schema -> schema.constraintFor(labelSupplier.get()).assertPropertyIsUnique(propKeySupplier.get()));
            final var schemaStore = context.stores().schemaStore;
            missingIndexBackedConstraint = loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraint);

            constraintOwnedIndex = loadConstraintOwnedIndex(schemaStore, missingIndexBackedConstraint);
            deleteRule(schemaStore, missingIndexBackedConstraint);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    SchemaType.toString(constraintOwnedIndex),
                                    "believes it is owned by",
                                    SchemaType.toString(missingIndexBackedConstraint),
                                    "however",
                                    SchemaType.toString(missingIndexBackedConstraint),
                                    "does not exist"));
        }
    }

    @InconsistentDatabaseTest
    final void incorrectOwningConstraintId() throws Exception {
        final var numberOfConstraints = 2;
        assertThat(numberOfConstraints)
                .as("requires enough constraints to rotate ids")
                .isGreaterThan(1);
        final var indexBackedConstraints = new IndexBackedConstraintDescriptor[numberOfConstraints];
        final var constraintOwnedIndexes = new IndexDescriptor[numberOfConstraints];

        try (var context = new Context()) {
            final var label = labelSupplier.get();
            final var propKeys = propKeySupplier.get(numberOfConstraints);
            final var constraintsFrom = propKeys.stream()
                    .map(propKey -> (ConstraintFrom)
                            schema -> schema.constraintFor(label).assertPropertyIsUnique(propKey))
                    .toList();
            final var createdConstraints = createAndAwaitOnConstraints(context, constraintsFrom);
            final var schemaStore = context.stores().schemaStore;
            for (int i = 0; i < numberOfConstraints; i++) {
                indexBackedConstraints[i] =
                        loadIndexBackedConstraintWithOwningId(schemaStore, createdConstraints.get(i));
                constraintOwnedIndexes[i] = loadConstraintOwnedIndex(schemaStore, indexBackedConstraints[i]);
                deleteRule(
                        schemaStore,
                        indexBackedConstraints[
                                i]); // delete now to prevent DuplicateSchemaRuleException when writing, after rotating
                // IDs
            }

            // rotate owned IDs on constraints, whilst keeping schema and naming consistent
            for (int i = 0, j = 1; i < numberOfConstraints; i++, j = (j + 1) % numberOfConstraints) {
                final var constraintOwnedIndex = constraintOwnedIndexes[j];
                final var indexBackedConstraint = ConstraintDescriptorFactory.uniqueForSchema(
                                constraintOwnedIndex.schema())
                        .withName(constraintOwnedIndex.getName())
                        .withOwnedIndexId(constraintOwnedIndex.getId())
                        .withId(indexBackedConstraints[i].getId());
                indexBackedConstraints[i] = overwriteAndLoadIndexBackedConstraint(
                        schemaStore, indexBackedConstraint, context.kernelVersion());
            }
        }

        try (var assertions = expectedInconsistencies()) {
            for (int i = 0, j = 1; i < numberOfConstraints; i++, j = (j + 1) % numberOfConstraints) {
                final var current = i;
                final var next = j;
                assertions
                        .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                        .assertLog(log -> log.as("log contains error")
                                .containsSubsequence(
                                        Level.ERROR.name(),
                                        SchemaType.toString(indexBackedConstraints[current]),
                                        "believes it owns",
                                        SchemaType.toString(constraintOwnedIndexes[next]),
                                        "however",
                                        SchemaType.toString(constraintOwnedIndexes[current]),
                                        "believes it is owned by",
                                        SchemaType.toString(indexBackedConstraints[current])))
                        .assertInconsistency(InconsistencyType.CONSTRAINT_RULE)
                        .assertLog(log -> log.as("log contains error")
                                .containsSubsequence(
                                        Level.ERROR.name(),
                                        SchemaType.toString(constraintOwnedIndexes[next]),
                                        "believes it is owned by",
                                        SchemaType.toString(indexBackedConstraints[next]),
                                        "however",
                                        SchemaType.toString(indexBackedConstraints[current]),
                                        "believes it owns",
                                        SchemaType.toString(constraintOwnedIndexes[next])));
            }
        }
    }

    private static IndexBackedConstraintDescriptor loadIndexBackedConstraintWithOwningId(
            GBPTreeSchemaStore schemaStore, ConstraintDescriptor constraint)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException, DuplicateSchemaRuleException {
        final var indexBackedConstraint = loadIndexBackedConstraint(schemaStore, constraint);
        assertThat(indexBackedConstraint.hasOwnedIndexId())
                .as("index backed constraint has owned index ID")
                .isTrue();
        return indexBackedConstraint;
    }

    private static IndexBackedConstraintDescriptor loadIndexBackedConstraint(
            GBPTreeSchemaStore schemaStore, ConstraintDescriptor constraint)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException, DuplicateSchemaRuleException {
        constraint = schemaStore.loadRule(constraint, NULL_CONTEXT);
        assertThat(constraint).isInstanceOf(IndexBackedConstraintDescriptor.class);
        return constraint.asIndexBackedConstraint();
    }

    private static IndexDescriptor loadConstraintOwnedIndex(
            GBPTreeSchemaStore schemaStore, IndexBackedConstraintDescriptor indexBackedConstraint)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException {
        assertThat(indexBackedConstraint.hasOwnedIndexId())
                .as("index backed constraint has owned index ID")
                .isTrue();
        return loadUniqueIndex(schemaStore, indexBackedConstraint.ownedIndexId());
    }

    private static IndexDescriptor loadUniqueIndex(GBPTreeSchemaStore schemaStore, long id)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException {
        final var rule = schemaStore.loadRule(id, NULL_CONTEXT);
        assertThat(rule).isInstanceOf(IndexDescriptor.class);
        final var index = (IndexDescriptor) rule;
        assertThat(index.isUnique())
                .as("uniqueness constraint owned index is unique")
                .isTrue();
        return index;
    }

    private static void deleteRule(GBPTreeSchemaStore schemaStore, SchemaRule rule) throws IOException {
        schemaStore.deleteRule(rule.getId(), NULL_CONTEXT);
    }

    private static void writeRule(GBPTreeSchemaStore schemaStore, SchemaRule rule, KernelVersion kernelVersion)
            throws IOException {
        schemaStore.writeRule(rule, kernelVersion, NULL_CONTEXT);
    }

    private static void overwriteRule(GBPTreeSchemaStore schemaStore, SchemaRule rule, KernelVersion kernelVersion)
            throws IOException {
        deleteRule(schemaStore, rule);
        writeRule(schemaStore, rule, kernelVersion);
    }

    private static IndexBackedConstraintDescriptor overwriteAndLoadIndexBackedConstraint(
            GBPTreeSchemaStore schemaStore, ConstraintDescriptor constraint, KernelVersion kernelVersion)
            throws IOException, MalformedSchemaRuleException, SchemaRuleNotFoundException,
                    DuplicateSchemaRuleException {
        overwriteRule(schemaStore, constraint, kernelVersion);
        return loadIndexBackedConstraint(schemaStore, constraint);
    }

    private static IndexDescriptor overwriteAndLoadUniqueIndex(
            GBPTreeSchemaStore schemaStore, IndexDescriptor index, KernelVersion kernelVersion)
            throws IOException, MalformedSchemaRuleException, SchemaRuleNotFoundException {
        overwriteRule(schemaStore, index, kernelVersion);
        return loadUniqueIndex(schemaStore, index.getId());
    }
}
