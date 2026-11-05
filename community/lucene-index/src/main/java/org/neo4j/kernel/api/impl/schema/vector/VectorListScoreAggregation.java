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
package org.neo4j.kernel.api.impl.schema.vector;

/// How the score of an entity is calculated based on the scores of any matching vector in a list of vectors.
public enum VectorListScoreAggregation {
    /// Only the single vector that is the best match will be used for the entity scoring
    SINGLE_BEST_MATCH,
    /// The arithmetic mean of all matching vectors is used for the entity scoring, giving more weight to the overall
    /// quality of any matches.
    /// An entity with consistent mid-quality matches can outscore another entity with an high-quality match, but also
    /// a lot of low-quality matches as well.
    ARITHMETIC_MEAN,
    /// The combined scores of all matching vectors are used for the entity scoring, giving more weight to the number
    /// of matches.
    /// An entity with a lot of low-quality matches can outscore another entity with fewer high-quality matches.
    COMBINED_MATCHES,
}
