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

import static org.neo4j.internal.blockformat.MutableRelationships.MAX_SPARSE_RELS_PER_TYPE;

import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Relationship;
import org.neo4j.logging.Level;

class BlockDegreeStoreConsistencyCheckerIT extends BlockConsistencyCheckerBaseIT {

    /*
       Tests that cannot be written:
           missing entries from the degree store
    */

    @ConsistentDatabaseTest
    final void denseNodeWithAllRelationshipsDeleted() {
        try (var context = new Context()) {
            final var rel = relTypeSupplier.get();
            final long sourceId;
            try (var tx = context.beginTx()) {
                final var source = tx.createNode();
                for (var i = 0; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
                    source.createRelationshipTo(tx.createNode(), rel);
                    source.createRelationshipTo(source, rel);
                }
                sourceId = source.getId();
                tx.commit();
            }

            try (var tx = context.beginTx()) {
                tx.getNodeById(sourceId).getRelationships().forEach(Relationship::delete);
                tx.commit();
            }
        }
    }

    @InconsistentDatabaseTest
    final void extraDegreeStoreEntryForNodeWithoutDenseRelationships() throws Exception {
        final long nodeId;
        final int relType;
        try (var context = new Context()) {
            final var rel = relTypeSupplier.get();
            try (var tx = context.beginTx()) {
                final var node = tx.createNode();
                node.createRelationshipTo(tx.createNode(), rel);
                nodeId = node.getId();
                tx.commit();
            }

            try (var tx = context.beginKtx()) {
                relType = tx.tokenRead().relationshipType(rel.name());
                changeDegreeStoreCount(context, nodeId, relType, 1);
                tx.commit();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.RELATIONSHIP_DEGREES_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The",
                                    BlockConsistencyChecker.StoreType.RELATIONSHIP_DEGREES.store(),
                                    "has a count of 1 for the OUTGOING relationships with token",
                                    token(BlockConsistencyChecker.TokenType.RELATIONSHIP_TYPE, relType),
                                    "of",
                                    BlockConsistencyChecker.EntityType.NODE.withId(nodeId),
                                    "however, the",
                                    BlockConsistencyChecker.StoreType.DENSE_RELATIONSHIP.store(),
                                    "has no relationships for that node"));
        }
    }

    @InconsistentDatabaseTest
    final void missingRelationshipTypeCountInDegreeStore() throws Exception {
        final var numberOfRels = MAX_SPARSE_RELS_PER_TYPE + 1;
        final int relType;
        try (var context = new Context()) {
            final var rel = relTypeSupplier.get();
            final Node source;
            try (var tx = context.beginTx()) {
                source = tx.createNode();
                for (var i = 0; i < numberOfRels; i++) {
                    source.createRelationshipTo(tx.createNode(), rel);
                }
                tx.commit();
            }

            try (var tx = context.beginKtx()) {
                relType = tx.tokenRead().relationshipType(rel.name());
                changeDegreeStoreCount(context, source.getId(), relType, 1);
                tx.commit();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.RELATIONSHIP_DEGREES_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The token",
                                    token(BlockConsistencyChecker.TokenType.RELATIONSHIP_TYPE, relType),
                                    "is used",
                                    String.valueOf(numberOfRels),
                                    "times; however, the",
                                    BlockConsistencyChecker.StoreType.RELATIONSHIP_DEGREES.store(),
                                    "believes the count to be",
                                    String.valueOf(numberOfRels + 1)));
        }
    }

    @InconsistentDatabaseTest
    final void extraRelationshipTypeCountInDegreeStore() throws Exception {
        final var numberOfRels = MAX_SPARSE_RELS_PER_TYPE + 1;
        final int relType;
        try (var context = new Context()) {
            final var rel = relTypeSupplier.get();
            final Node source;
            try (var tx = context.beginTx()) {
                source = tx.createNode();
                for (var i = 0; i < numberOfRels; i++) {
                    source.createRelationshipTo(tx.createNode(), rel);
                }
                tx.commit();
            }

            try (var tx = context.beginKtx()) {
                relType = tx.tokenRead().relationshipType(rel.name());
                changeDegreeStoreCount(context, source.getId(), relType, -1);
                tx.commit();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.RELATIONSHIP_DEGREES_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The token",
                                    token(BlockConsistencyChecker.TokenType.RELATIONSHIP_TYPE, relType),
                                    "is used",
                                    String.valueOf(numberOfRels),
                                    "times; however, the",
                                    BlockConsistencyChecker.StoreType.RELATIONSHIP_DEGREES.store(),
                                    "believes the count to be",
                                    String.valueOf(numberOfRels - 1)));
        }
    }
}
