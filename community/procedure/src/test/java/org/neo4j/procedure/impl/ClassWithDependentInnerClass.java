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
package org.neo4j.procedure.impl;

import java.util.stream.Stream;
import org.neo4j.procedure.Procedure;

/**
 * Mimics a procedure class whose output type is a non-static nested class: the nested class refers back to the
 * enclosing class in its constructor signature, so the two can only be linked if they are defined by the same
 * classloader.
 */
public class ClassWithDependentInnerClass {
    public class Result {
        public final String value;

        public Result(String value) {
            this.value = value;
        }
    }

    @Procedure(name = "my.awesome.cyclic")
    public Stream<Result> output() {
        return Stream.of(new Result("hello"));
    }
}
