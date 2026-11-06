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
package org.neo4j.internal.blockformat.counts.nontx;

import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

/**
 * Identifies one counter. Token ids are kept as-is, with {@code -1} meaning ANY. A node key keeps its label in
 * {@code startLabel}.
 */
record NonTxCountKey(boolean isNode, int startLabel, int type, int endLabel) {
    static NonTxCountKey node(int labelId) {
        return new NonTxCountKey(true, labelId, ANY_RELATIONSHIP_TYPE, ANY_LABEL);
    }

    static NonTxCountKey relationship(int startLabelId, int typeId, int endLabelId) {
        return new NonTxCountKey(false, startLabelId, typeId, endLabelId);
    }
}
