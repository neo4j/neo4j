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
package org.neo4j.cypher.internal.compiler.helpers

import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class QueryExpressionConstructionTestSupportTest extends CypherFunSuite with AstConstructionTestSupport
    with QueryExpressionConstructionTestSupport {

  test("parses strings into expressions") {
    single("$value") shouldBe single(parameter("value", CTAny))
    many("[1, 2]") shouldBe many(listOfInt(1, 2))
    between(gte("x.prop"), lt("10")) shouldBe between(gte(prop("x", "prop")), lt(literalInt(10)))
    matchEntities("$ids") shouldBe matchEntities(parameter("ids", CTAny))
    preparedEntityFilter("x") shouldBe preparedEntityFilter(varFor("x"))
    intersection("a", "b") shouldBe intersection(varFor("a"), varFor("b"))
  }
}
