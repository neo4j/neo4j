/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.cypher.internal.frontend

import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

/**
 * Each case is a shape the fuzzed expression generator can emit: a value mover nested inside a parent
 * that declares strict argument types. The movers widen the static type -- coalesce is CTAny, reverse is
 * STRING | LIST<ANY> -- so if argument type checking ever tightens, the generator would start producing
 * queries that parse but fail semantic analysis, and only under the seeds that happen to compose them.
 * Failing here instead names the composition that broke.
 */
class FuzzTypeLatticeTest extends CypherFunSuite with NameBasedSemanticAnalysisTestSuite {

  test("RETURN left(head(['abc']), 2)") {
    run().hasNoErrors
  }

  test("RETURN abs(coalesce(null, -1))") {
    run().hasNoErrors
  }

  test("RETURN left(reverse(reverse('abc')), 1)") {
    run().hasNoErrors
  }

  test("RETURN left(coalesce(null, 'abc'), 2)") {
    run().hasNoErrors
  }

  test("RETURN substring(reverse(reverse('abc')), 0, 2)") {
    run().hasNoErrors
  }

  test("RETURN reverse(reverse(reverse(reverse('abc'))))") {
    run().hasNoErrors
  }

  test("RETURN reverse(reverse(['a']))") {
    run().hasNoErrors
  }

  test("RETURN toUpper({k: 'abc'}.k)") {
    run().hasNoErrors
  }

  test("RETURN trim(coalesce(null, 'abc'))") {
    run().hasNoErrors
  }

  test("RETURN toString(head(['abc']))") {
    run().hasNoErrors
  }

  test("RETURN split([x IN ['a,b'] | x][0], ',')[0]") {
    run().hasNoErrors
  }

  test("RETURN replace(last(['abc']), 'z', 'y')") {
    run().hasNoErrors
  }

  test("RETURN (head([1])) % 3") {
    run().hasNoErrors
  }

  test("RETURN abs(CASE WHEN true THEN -1 ELSE 0 END)") {
    run().hasNoErrors
  }

  test("RETURN (coalesce(null, 1)) + 0") {
    run().hasNoErrors
  }

  test("RETURN head([1]) + head([1])") {
    run().hasNoErrors
  }

  test("RETURN toInteger(head([1]))") {
    run().hasNoErrors
  }

  test("RETURN (head([1.0])) * 1.0") {
    run().hasNoErrors
  }

  test("RETURN NOT (head([true]))") {
    run().hasNoErrors
  }

  test("RETURN (head([true])) AND true") {
    run().hasNoErrors
  }

  test("RETURN [x IN coalesce(null, [1, 2]) | x]") {
    run().hasNoErrors
  }

  test("RETURN coalesce(null, [1, 2])[0..1]") {
    run().hasNoErrors
  }

  test("RETURN tail([9] + coalesce(null, [1, 2]))") {
    run().hasNoErrors
  }

  test("RETURN 'a' + head(['b'])") {
    run().hasNoErrors
  }

  test("RETURN toBoolean(head([true]))") {
    run().hasNoErrors
  }

  test("RETURN toFloat(coalesce(null, 1.0))") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 = 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN size([1]) = 0 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN isEmpty([]) THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN EXISTS { RETURN 1 } THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN COUNT { RETURN 1 } = 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 IN COLLECT { RETURN 1 } THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN EXISTS { UNWIND [] AS __fzsub RETURN __fzsub } THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN COUNT { RETURN 1 } = 0 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 IN COLLECT { UNWIND [] AS __fzsub RETURN __fzsub } THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN head(COLLECT { RETURN 'abc' })") {
    run().hasNoErrors
  }

  test("MATCH (n) RETURN CASE WHEN COUNT { RETURN n } = 1 THEN 'abc' ELSE n END") {
    run().hasNoErrors
  }

  test("MATCH (n) RETURN CASE WHEN EXISTS { RETURN n } THEN 'abc' ELSE n END") {
    run().hasNoErrors
  }

  test("RETURN reduce(__fzacc0 = 'abc', __fz0 IN [] | __fzacc0)") {
    run().hasNoErrors
  }

  test("RETURN reduce(__fzacc0 = [], __fz0 IN ['a', 'b'] | __fzacc0 + [__fz0])") {
    run().hasNoErrors
  }

  test("RETURN head(reduce(__fzacc0 = [1], __fz0 IN [] | __fzacc0))") {
    run().hasNoErrors
  }

  test("RETURN all(__fz0 IN [true] WHERE __fz0)") {
    run().hasNoErrors
  }

  test("RETURN any(__fz0 IN [head([true])] WHERE __fz0)") {
    run().hasNoErrors
  }

  test("RETURN single(__fz0 IN [true] WHERE __fz0)") {
    run().hasNoErrors
  }

  test("RETURN none(__fz0 IN [true] WHERE NOT __fz0)") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN all(__fzsub IN [] WHERE true) THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN none(__fzsub IN [] WHERE true) THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN any(__fzsub IN [] WHERE true) THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN single(__fzsub IN [] WHERE true) THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 = 1 THEN 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE 0 WHEN 0 THEN 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE 0 WHEN 1 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 = 2 THEN 'x' WHEN 1 = 1 THEN 'abc' ELSE 'y' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 = 1 THEN 'abc' WHEN 1 = 2 THEN 'x' ELSE 'y' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 0 < 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 >= 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 0 <> 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 IS NOT NULL THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 < 0 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 0 >= 1 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN 1 IS NULL THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN round(1.0) = 1.0 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN floor(1.5) = 1.0 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN ceil(1.5) = 2.0 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN sign(1) = 1 THEN 'abc' ELSE 'x' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN round(1.0) = 2.0 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }

  test("RETURN CASE WHEN sign(1) = -1 THEN 'x' ELSE 'abc' END") {
    run().hasNoErrors
  }
}
