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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.neo4j.internal.helpers.collection.Iterables.single;

import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Relationship;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.Transaction;

public class BlockRestartIT extends BlockBaseIT {
    private static final String DB_NAME = "block.db";
    private static final Label LABEL = Label.label("dude");
    private static final RelationshipType TYPE = RelationshipType.withName("TYPE");

    @Test
    void shouldBeAbleToRestartEmptyDbms() {
        assertDoesNotThrow(this::restartDbms);
    }

    @Test
    void shouldBeAbleToReadSmallGraphAfterRestart() {
        String nodeId;
        String otherNodeId;
        try (Transaction tx = blockDb.beginTx()) {
            Node node = tx.createNode(LABEL);
            node.setProperty("name", "Exists!");
            Node otherNode = tx.createNode();
            node.createRelationshipTo(otherNode, TYPE);
            nodeId = node.getElementId();
            otherNodeId = otherNode.getElementId();
            tx.commit();
        }
        assertDoesNotThrow(this::restartDbms);
        var storageEngine = blockDb.getDependencyResolver().resolveDependency(BlockStorageEngine.class);
        assertThat(storageEngine.stores().x1Store.getHighId()).isEqualTo(2);
        try (Transaction tx = blockDb.beginTx()) {
            Node node = tx.getNodeByElementId(nodeId);
            Node otherNode = tx.getNodeByElementId(otherNodeId);
            assertThat(node.hasLabel(LABEL)).isTrue();
            assertThat(otherNode.hasLabel(LABEL)).isFalse();
            assertThat(node.getProperty("name")).isEqualTo("Exists!");
            Relationship relationship = single(node.getRelationships());
            assertThat(relationship.getEndNode()).isEqualTo(otherNode);
            tx.commit();
        }
    }
}
