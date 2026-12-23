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
package org.neo4j.kernel.api.impl.schema.fulltext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;

/**
 * Node ids and relationship ids are allocated independently, so a deleted node can have the same id as an indexed
 * relationship (and the other way around). Only deletions of the entity type that an index covers may hide entities
 * that were found in the base index.
 */
class FulltextIndexTransactionStateVisitorTest {
    private static final long ID = 7;

    private final MutableLongSet modifiedEntityIds = new LongHashSet();

    @Test
    void nodeIndexMustRecordDeletedNodes() {
        FulltextIndexTransactionStateVisitor visitor = nodeIndexVisitor();

        visitor.visitDeletedNode(ID);

        assertThat(modifiedEntityIds.toArray()).containsExactly(ID);
    }

    @Test
    void nodeIndexMustNotRecordDeletedRelationships() {
        FulltextIndexTransactionStateVisitor visitor = nodeIndexVisitor();

        visitor.visitRelationshipModifications(deletionOfRelationship(ID));

        assertThat(modifiedEntityIds.isEmpty()).isTrue();
    }

    @Test
    void relationshipIndexMustRecordDeletedRelationships() {
        FulltextIndexTransactionStateVisitor visitor = relationshipIndexVisitor();

        visitor.visitRelationshipModifications(deletionOfRelationship(ID));

        assertThat(modifiedEntityIds.toArray()).containsExactly(ID);
    }

    @Test
    void relationshipIndexMustNotRecordDeletedNodes() {
        FulltextIndexTransactionStateVisitor visitor = relationshipIndexVisitor();

        visitor.visitDeletedNode(ID);

        assertThat(modifiedEntityIds.isEmpty()).isTrue();
    }

    private FulltextIndexTransactionStateVisitor nodeIndexVisitor() {
        return visitorFor(IndexPrototype.forSchema(SchemaDescriptors.forLabel(1, 1))
                .withName("nodes")
                .materialise(1));
    }

    private FulltextIndexTransactionStateVisitor relationshipIndexVisitor() {
        return visitorFor(IndexPrototype.forSchema(SchemaDescriptors.forRelType(1, 1))
                .withName("relationships")
                .materialise(1));
    }

    private FulltextIndexTransactionStateVisitor visitorFor(IndexDescriptor descriptor) {
        return new FulltextIndexTransactionStateVisitor(
                descriptor, new String[] {"prop"}, modifiedEntityIds, mock(TransactionStateLuceneIndexWriter.class));
    }

    private static RelationshipModifications deletionOfRelationship(long relationshipId) {
        RelationshipModifications modifications = mock(RelationshipModifications.class);
        when(modifications.creations()).thenReturn(RelationshipModifications.EMPTY_BATCH);
        when(modifications.updates()).thenReturn(RelationshipModifications.EMPTY_BATCH);
        when(modifications.deletions())
                .thenReturn(RelationshipModifications.idsAsBatch(LongHashSet.newSetWith(relationshipId)));
        return modifications;
    }
}
