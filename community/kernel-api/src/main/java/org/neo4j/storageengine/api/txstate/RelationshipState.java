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
package org.neo4j.storageengine.api.txstate;

import org.neo4j.storageengine.api.RelationshipVisitor;
import org.neo4j.storageengine.api.RelationshipVisitorWithProperties;

/**
 * Represents the transactional changes to a relationship.
 *
 * @see EntityState
 */
public interface RelationshipState extends EntityState {
    int getType();

    long getStartNodeId();

    long getEndNodeId();

    <EX extends Exception> boolean accept(RelationshipVisitor<EX> visitor) throws EX;

    <EX extends Exception> boolean accept(RelationshipVisitorWithProperties<EX> visitor) throws EX;

    RelationshipState EMPTY = new EmptyRelationshipState();

    class EmptyRelationshipState extends EntityState.EmptyEntityState implements RelationshipState {
        @Override
        public int getType() {
            throw new UnsupportedOperationException("type not defined");
        }

        @Override
        public long getStartNodeId() {
            throw new UnsupportedOperationException("startNodeId not defined");
        }

        @Override
        public long getEndNodeId() {
            throw new UnsupportedOperationException("endNodeId not defined");
        }

        @Override
        public <EX extends Exception> boolean accept(RelationshipVisitor<EX> visitor) {
            return false;
        }

        @Override
        public <EX extends Exception> boolean accept(RelationshipVisitorWithProperties<EX> visitor) throws EX {
            return false;
        }
    }
}
