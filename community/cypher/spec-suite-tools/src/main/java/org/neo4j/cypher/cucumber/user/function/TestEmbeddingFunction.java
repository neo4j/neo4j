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
package org.neo4j.cypher.cucumber.user.function;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.UserFunction;

public class TestEmbeddingFunction {
    @Context
    public State state;

    @UserFunction("test.nextEmbedding")
    @Description("Returns a different embedding on each call and counts its evaluations")
    public List<Double> nextEmbedding() {
        return List.of(
                (double) state.evaluations.incrementAndGet(),
                ThreadLocalRandom.current().nextDouble(),
                1.0);
    }

    @UserFunction("test.embeddingEvaluationCount")
    @Description("Returns the number of calls to test.nextEmbedding in this scenario")
    public Long embeddingEvaluationCount() {
        return state.evaluations.get();
    }

    public static class State {
        private final AtomicLong evaluations = new AtomicLong();
    }
}
