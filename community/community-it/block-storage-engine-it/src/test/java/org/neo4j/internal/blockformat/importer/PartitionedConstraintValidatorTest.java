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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.configuration.GraphDatabaseSettings.neo4j_home;
import static org.neo4j.internal.blockformat.Stores.blockStores;
import static org.neo4j.internal.schema.SchemaDescriptors.forLabel;
import static org.neo4j.internal.schema.SchemaDescriptors.forRelType;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.existsForSchema;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.keyForSchema;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.nodeLabelExistenceForLabel;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.relationshipEndpointLabelForRelType;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.typeForSchema;
import static org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory.uniqueForSchema;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.impl.scheduler.JobSchedulerFactory.createInitialisedScheduler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersion;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.TokenHolders;
import org.neo4j.wal.EmptyLogTailMetadata;

@TestDirectoryExtension
class PartitionedConstraintValidatorTest {

    private static final PropertyTypeSet STRINGS = PropertyTypeSet.of(SchemaValueType.STRING);
    private static final Label PERSON = Label.label("Person");
    private static final Label BLOG = Label.label("Blog");
    private static final Label DOG = Label.label("Dog");
    private static final RelationshipType KNOWS = RelationshipType.withName("KNOWS");
    private static final RelationshipType POSTS = RelationshipType.withName("POSTS");
    private static final String NAME = "name";

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    private Config config;

    private BlockDatabaseLayout layout;

    private ProgressListener validationProgress;

    @BeforeEach
    void setup() {
        config = Config.newBuilder()
                .set(neo4j_home, directory.homePath())
                .set(db_format, BlockStoreVersion.DEFAULT_NAME)
                .build();
        layout = BlockDatabaseLayout.of(config);
        validationProgress = mock(ProgressListener.class);
        when(validationProgress.threadLocalReporter()).thenReturn(validationProgress);
    }

    @Test
    void shouldNotReportErrorsOnEmptyDB() throws IOException {
        buildDatabase(db -> {});

        final var schema1 = forLabel(1, 2);
        final var schema2 = forLabel(2, 3);
        final var schema3 = SchemaDescriptors.forRelType(3, 4);
        final var errors = validate(
                typeForSchema(schema1, STRINGS, false),
                uniqueForSchema(schema2),
                typeForSchema(schema3, STRINGS, false));
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // no entities, no progress
        verify(validationProgress, never()).add(anyLong());
    }

    @Test
    void shouldNotReportErrorsIfNoConstraintsChecked() throws IOException {
        final var thing = Label.label("Thing");
        final var name = "name";
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(thing).setProperty(name, foo);
                tx.createNode(thing).setProperty(name, foo);
                tx.createNode(thing);
                tx.commit();
            }
        });

        final var errors = validate();
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // no constraints, no progress
        verify(validationProgress, never()).add(anyLong());
    }

    @Test
    void nodePropertyTypeConstraintOK() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var p1 = tx.createNode(PERSON);
                final var p2 = tx.createNode(PERSON);
                final var p3 = tx.createNode(PERSON);
                final var b1 = tx.createNode(BLOG);
                p1.setProperty(NAME, foo);
                p2.setProperty(NAME, foo);
                p1.createRelationshipTo(p2, KNOWS);
                p1.createRelationshipTo(p3, KNOWS);
                p1.createRelationshipTo(b1, POSTS);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(typeForSchema(forLabel(labelId, nameId), STRINGS, false));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should only have node progress as there are no relationship constraints
        verifyProgress(4);
    }

    @Test
    void nodePropertyKeyConstraintOK() throws IOException {
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, 1);
                tx.createNode(PERSON).setProperty(NAME, 2);
                tx.createNode(PERSON).setProperty(NAME, 3);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(keyForSchema(forLabel(labelId, nameId)));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        verifyProgress(3);
    }

    @Test
    void nodePropertyExistenceConstraintOK() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(existsForSchema(forLabel(labelId, nameId), false));
        });
        assertThat(errors.failureMessages)
                .as("there should be no errors reported")
                .isEmpty();

        verifyProgress(3);
    }

    @Test
    void relationshipPropertyTypeConstraintOK() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, foo);
                node2.createRelationshipTo(node3, KNOWS);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(typeForSchema(forRelType(typeId, nameId), STRINGS, false));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void relationshipPropertyExistenceConstraintOK() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, foo);
                node2.createRelationshipTo(node3, KNOWS).setProperty(NAME, foo);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(existsForSchema(forRelType(typeId, nameId), false));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void relationshipPropertyKeyConstraintOK() throws IOException {
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, 1);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, 2);
                node2.createRelationshipTo(node3, KNOWS).setProperty(NAME, 3);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(keyForSchema(forRelType(typeId, nameId)));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void shouldSkipNodeUniquenessConstraints() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(uniqueForSchema(forLabel(labelId, nameId)));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should skip over uniqueness constraints as they are covered during index creation
        verifyProgress(0);
    }

    @Test
    void shouldSkipRelationshipUniquenessConstraints() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, foo);
                node2.createRelationshipTo(node3, KNOWS);
                tx.commit();
            }
        });

        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            validator.add(uniqueForSchema(forRelType(typeId, nameId)));
        });
        assertThat(errors.noFailures()).as("there should be no errors reported").isTrue();

        // should skip over uniqueness constraints as they are covered during index creation
        verifyProgress(0);
    }

    @Test
    void shouldValidateNodeKeyConstraints() throws IOException {
        final var foo = "foo";
        final var bar = "bar";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON);
                tx.createNode(PERSON).setProperty(NAME, bar);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = keyForSchema(forLabel(labelId, nameId));
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.NODE,
                "Node(",
                ") with label `Person` must have the property `name`");

        // 3 in total as based on node scan
        verifyProgress(3);
    }

    @Test
    void shouldValidateRelationshipKeyConstraints() throws IOException {
        final var foo = "foo";
        final var bar = "bar";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node2.createRelationshipTo(node3, KNOWS);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, bar);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = keyForSchema(forRelType(typeId, nameId));
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.RELATIONSHIP,
                "Relationship(",
                ") with type `KNOWS` must have the property `name`");

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void shouldValidateNodeExistenceConstraints() throws IOException {
        final var foo = "foo";
        final var bar = "bar";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON);
                tx.createNode(PERSON).setProperty(NAME, bar);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = existsForSchema(forLabel(labelId, nameId), false);
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.NODE,
                "Node(",
                ") with label `Person` must have the property `name`");

        // 3 in total as based on node scan
        verifyProgress(3);
    }

    @Test
    void shouldValidateRelationshipExistenceConstraints() throws IOException {
        final var foo = "foo";
        final var bar = "bar";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node2.createRelationshipTo(node3, KNOWS);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, bar);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = existsForSchema(forRelType(typeId, nameId), false);
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.RELATIONSHIP,
                "Relationship(",
                ") with type `KNOWS` must have the property `name`");

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void shouldValidateNodePropertyTypeConstraints() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(PERSON).setProperty(NAME, foo);
                tx.createNode(PERSON).setProperty(NAME, 13);
                tx.createNode(PERSON);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = typeForSchema(forLabel(labelId, nameId), STRINGS, false);
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(errors.failureMessages, EntityType.NODE, "Node(", ") property `name` is of type `INTEGER`.");

        // should scan all the nodes - even after a violation
        verifyProgress(3);
    }

    @Test
    void shouldValidateRelationshipPropertyTypeConstraints() throws IOException {
        final var foo = "foo";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var node1 = tx.createNode(PERSON);
                final var node2 = tx.createNode(PERSON);
                final var node3 = tx.createNode(PERSON);
                node1.createRelationshipTo(node2, KNOWS).setProperty(NAME, foo);
                node1.createRelationshipTo(node3, KNOWS).setProperty(NAME, 13);
                node2.createRelationshipTo(node3, KNOWS);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var typeId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = typeForSchema(forRelType(typeId, nameId), STRINGS, false);
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.RELATIONSHIP,
                "Relationship(",
                ") property `name` is of type `INTEGER`.");

        // should continue a scan even after a violation
        verifyProgress(6);
    }

    @Test
    void shouldValidateNodeLabelExistenceConstraint() throws IOException {
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                tx.createNode(BLOG); // Only to create the token
                tx.createNode(PERSON);
                tx.createNode(PERSON, BLOG);
                tx.createNode(PERSON, BLOG);
                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            var desc = nodeLabelExistenceForLabel(tokens.labelForName(PERSON.name()), tokens.labelForName(BLOG.name()));
            validator.add(desc);
            failures.add(desc);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertErrorMessage(
                errors.failureMessages,
                EntityType.NODE,
                "Node(",
                ") with label " + PERSON + " is required to have label " + BLOG);

        // should continue a scan even after a violation
        verifyProgress(4);
    }

    @Test
    void shouldValidateAllRelationshipsOnNodes() throws IOException {
        final var foo = "foo";
        final var bar = "bar";
        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                final var p1 = tx.createNode(PERSON);
                final var p2 = tx.createNode(PERSON);
                final var p3 = tx.createNode(PERSON);

                final var b1 = tx.createNode(BLOG);
                final var b2 = tx.createNode(BLOG);
                final var b3 = tx.createNode(BLOG);
                final var b4 = tx.createNode(BLOG);
                final var b5 = tx.createNode(BLOG);

                p1.createRelationshipTo(p2, KNOWS).setProperty(NAME, foo);
                p1.createRelationshipTo(p3, KNOWS).setProperty(NAME, 13); // must be a string
                p1.createRelationshipTo(b1, POSTS).setProperty(NAME, bar);
                p1.createRelationshipTo(b2, POSTS); // must exist

                p2.createRelationshipTo(p3, KNOWS).setProperty(NAME, bar);
                p2.createRelationshipTo(b3, POSTS).setProperty(NAME, foo);

                p3.createRelationshipTo(b4, POSTS).setProperty(NAME, foo);
                p3.createRelationshipTo(b5, POSTS).setProperty(NAME, bar);

                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var knowsId = tokens.relationshipTypeTokens().getIdByName(KNOWS.name());
            final var postsId = tokens.relationshipTypeTokens().getIdByName(POSTS.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);

            final var knowsConstraint = typeForSchema(forRelType(knowsId, nameId), STRINGS, false);
            final var postsConstraint = existsForSchema(forRelType(postsId, nameId), false);

            failures.add(knowsConstraint);
            failures.add(postsConstraint);

            validator.add(knowsConstraint);
            validator.add(postsConstraint);
        });
        assertThat(errors.failureMessages)
                .hasSize(2)
                .values()
                .allSatisfy(type -> assertThat(type).isEqualTo(EntityType.RELATIONSHIP));
        assertThat(errors.descriptorsFailed).isEqualTo(failures);

        // should continue a scan even after a violation
        verifyProgress(16);
    }

    @Test
    void shouldValidateRelationshipEndpointConstraint() throws IOException {
        List<String> violations = new ArrayList<>();

        buildDatabase(db -> {
            try (var tx = db.beginTx()) {
                // We know each other.
                tx.createNode(DOG).createRelationshipTo(tx.createNode(DOG), KNOWS);
                tx.createNode(PERSON).createRelationshipTo(tx.createNode(PERSON), KNOWS);
                // Now for some work.
                tx.createNode(PERSON).createRelationshipTo(tx.createNode(BLOG), POSTS);

                // Wait what?
                {
                    var dog = tx.createNode(DOG);
                    dog.createRelationshipTo(tx.createNode(BLOG), POSTS);
                    violations.add(makeViolationPattern(POSTS, EndpointType.START, dog.getId(), PERSON));
                }

                // The void calling
                {
                    var unlabelled = tx.createNode();
                    unlabelled.createRelationshipTo(tx.createNode(BLOG), POSTS);
                    violations.add(makeViolationPattern(POSTS, EndpointType.START, unlabelled.getId(), PERSON));
                }

                // Now you are just silly...
                {
                    var dog = tx.createNode(DOG);
                    var person = tx.createNode(PERSON);
                    dog.createRelationshipTo(person, POSTS);
                    violations.add(makeViolationPattern(POSTS, EndpointType.START, dog.getId(), PERSON));
                    violations.add(makeViolationPattern(POSTS, EndpointType.END, person.getId(), BLOG));
                }

                // More friendship
                tx.createNode(PERSON).createRelationshipTo(tx.createNode(DOG), KNOWS);
                tx.createNode(DOG).createRelationshipTo(tx.createNode(PERSON), KNOWS);

                // Loopdiloops
                {
                    var person = tx.createNode(PERSON);
                    person.createRelationshipTo(person, POSTS);
                    violations.add(makeViolationPattern(POSTS, EndpointType.END, person.getId(), BLOG));
                }
                {
                    var blog = tx.createNode(BLOG);
                    blog.createRelationshipTo(blog, POSTS);
                    violations.add(makeViolationPattern(POSTS, EndpointType.START, blog.getId(), PERSON));
                }

                tx.commit();
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            var startDesc = relationshipEndpointLabelForRelType(
                    tokens.relationshipForName(POSTS.name()), tokens.labelForName(PERSON.name()), EndpointType.START);
            var endDesc = relationshipEndpointLabelForRelType(
                    tokens.relationshipForName(POSTS.name()), tokens.labelForName(BLOG.name()), EndpointType.END);
            validator.add(startDesc);
            validator.add(endDesc);
            failures.add(startDesc);
            failures.add(endDesc);
        });
        assertThat(errors.descriptorsFailed).isEqualTo(failures);

        // We don't know the order of the messages
        Consumer<String>[] requirements = (Consumer<String>[]) new Consumer[violations.size()];
        for (int i = 0; i < requirements.length; i++) {
            final String pattern = violations.get(i);
            requirements[i] = (message) -> assertThat(message).matches(pattern);
        }
        assertThat(errors.failureMessages.keySet()).satisfiesExactlyInAnyOrder(requirements);
        assertThat(errors.failureMessages.values()).containsOnly(EntityType.RELATIONSHIP);

        // should continue a scan even after a violation
        verifyProgress(18);
    }

    @Test
    void shouldOnlyReportMaxConstraintsExceptions() throws IOException {
        final var maxErrors = 13;
        final var totalErrors = 69;
        final var nodesPerLoop = 100;
        final var something = "something";
        buildDatabase(db -> {
            for (int i = 0; i < totalErrors; i++) {
                try (var tx = db.beginTx()) {
                    for (int j = 0; j < nodesPerLoop; j++) {
                        tx.createNode(PERSON).setProperty(NAME, (j == 42) ? maxErrors : something);
                    }
                    tx.commit();
                }
            }
        });

        final var failures = Sets.mutable.<ConstraintDescriptor>empty();
        final var errors = validate((tokens, validator) -> {
            final var labelId = tokens.labelTokens().getIdByName(PERSON.name());
            final var nameId = tokens.propertyKeyTokens().getIdByName(NAME);
            final var descriptor = typeForSchema(forLabel(labelId, nameId), STRINGS, false);
            failures.add(descriptor);
            validator.add(descriptor);
        });
        assertThat(failures).isEqualTo(errors.descriptorsFailed);
        assertThat(errors.failureMessages)
                .hasSize(totalErrors)
                .values()
                .allSatisfy(type -> assertThat(type).isEqualTo(EntityType.NODE));

        // should scan all the nodes - even after violations
        verifyProgress(nodesPerLoop * totalErrors);
    }

    private void buildDatabase(Consumer<GraphDatabaseService> consumer) {
        try (final var dbms = new TestDatabaseManagementServiceBuilder(layout)
                .setFileSystem(fs)
                .setConfig(config)
                .build()) {
            consumer.accept(dbms.database(DEFAULT_DATABASE_NAME));
        }
    }

    private Errors validate(ConstraintDescriptor... constraints) throws IOException {
        return validate((tokens, validator) -> {
            for (var constraint : constraints) {
                validator.add(constraint);
            }
        });
    }

    private Errors validate(BiConsumer<TokenHolders, PartitionedConstraintValidator> validationBuilder)
            throws IOException {
        Map<String, EntityType> errors = new HashMap<>();
        var badCollector = mock(Collector.class);
        doAnswer(invocationOnMock -> {
                    errors.put(
                            invocationOnMock.getArgument(1, String.class),
                            invocationOnMock.getArgument(0, EntityType.class));
                    return null;
                })
                .when(badCollector)
                .collectSchemaCommandFailure(any(), any());
        try (var jobScheduler = createInitialisedScheduler();
                var pageCache = pageCache(jobScheduler);
                var stores = stores(pageCache);
                var storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT)) {
            final var tokenHolders =
                    TokenHolders.readOnlyTokenHolders(stores, storeCursors, EmptyMemoryTracker.INSTANCE);
            final var validator = new PartitionedConstraintValidator(
                    stores, tokenHolders, NULL_CONTEXT_FACTORY, EmptyMemoryTracker.INSTANCE, 1, badCollector);
            validationBuilder.accept(tokenHolders, validator);
            return new Errors(validator.validate(validationProgress), errors);
        }
    }

    private void verifyProgress(int expected) {
        verify(validationProgress, times(expected)).add(eq(1L));
    }

    private PageCache pageCache(JobScheduler jobScheduler) {
        return new MuninnPageCache(fs, jobScheduler, MuninnPageCache.forPages(1_000));
    }

    private Stores stores(PageCache pageCache) throws IOException {
        var stores = blockStores(
                        fs,
                        BlockDatabaseLayout.of(config),
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        new LogMetadataProviderImpl(new EmptyLogTailMetadata(config)))
                .with(config)
                .build();
        stores.start();
        return stores;
    }

    private static void assertErrorMessage(
            Map<String, EntityType> allErrors, EntityType expectedType, String... expectedText) {
        assertThat(allErrors).as("should be 1 error reported").hasSize(1).satisfies(errors -> {
            final var entry = errors.entrySet().iterator().next();
            assertThat(entry.getKey()).contains(expectedText);
            assertThat(entry.getValue()).isEqualTo(expectedType);
        });
    }

    private record Errors(Set<ConstraintDescriptor> descriptorsFailed, Map<String, EntityType> failureMessages) {
        private boolean noFailures() {
            return descriptorsFailed.isEmpty() && failureMessages.isEmpty();
        }
    }

    private String makeViolationPattern(RelationshipType type, EndpointType critera, long nodeId, Label label) {
        return "Relationship\\(\\d+\\) with type %s requires its %s Node\\(%d\\) to have label %s"
                .formatted(type.name(), critera == EndpointType.END ? "end" : "start", nodeId, label.name());
    }
}
