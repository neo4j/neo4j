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
package org.neo4j.cypher.internal.frontend.prettifier

import org.neo4j.cypher.internal.ast.prettifier.ExpressionStringifier
import org.neo4j.cypher.internal.ast.prettifier.Prettifier
import org.neo4j.cypher.internal.frontend.prettifier.PrettifierTestSupport.Test
import org.neo4j.cypher.internal.frontend.prettifier.PrettifierTestSupport.Tuple2TestConverter

// Identifiers containing backslashes or escape-looking text must survive a prettify/reparse round trip
// unchanged: every literal backslash is re-encoded as \u005c, so no spelling inside the original name can
// close its backticks or inject a nested escape. Each row pins the exact rendering and the AST round-trip.
// Plain triple-quoted strings are intentional: do not add s interpolation, which would decode \u005c.
class UnicodeEscapingPrettifierIT extends AbstractPrettifierTest {
  val prettifier: Prettifier = Prettifier(ExpressionStringifier())

  val tests: Seq[Test] = Seq(
    // The outer escape leaves alias text \u+060; a second parse accepts the sign prefix and yields a backtick
    """RETURN 42 AS `a\u005cu+060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005cu+060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Escape at position zero; the old regex required a preceding character
    """RETURN 42 AS `\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Arabic-Indic digits: preserve the spelling that Integer.parseInt accepts on a later parse
    """RETURN 42 AS `a\u005cu٠٠٦٠ UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005cu٠٠٦٠ UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Fullwidth digits: same canonicalisation coverage
    """RETURN 42 AS `a\u005cu００６０ UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005cu００６０ UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Three backslashes: the first two are literal and the third introduces u0060
    """RETURN 42 AS `a\u005c\u005c\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005c\u005c\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Two backslashes: the pair is literal, so no escape forms
    """RETURN 42 AS `a\u005c\u005cu0060`""" ->
      """RETURN 42 AS `a\u005c\u005cu0060`""",
    // Invalid hex after the backslash: re-encoding must keep the name parseable
    """RETURN 42 AS `a\u005cuZZZZ`""" ->
      """RETURN 42 AS `a\u005cuZZZZ`""",
    // Lone backslash not followed by u
    """RETURN 42 AS `a\u005cb`""" ->
      """RETURN 42 AS `a\u005cb`""",
    // Plain non-zero u0060: the old regex matched this shape and rendered it lossily
    """RETURN 42 AS `a\u005cu0060`""" ->
      """RETURN 42 AS `a\u005cu0060`""",
    // Prefix and suffix exercise regex boundary handling for the matched escape
    """RETURN 42 AS `T\u005cu0060est`""" ->
      """RETURN 42 AS `T\u005cu0060est`""",
    // Adjacent escapes: the old non-overlapping regex consumed the first and skipped the second
    """RETURN 42 AS `a\u005cu0060\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005cu0060\u005cu0060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Truncated escape at the end must not make the generated query unparseable
    """RETURN 42 AS `a\u005cu`""" ->
      """RETURN 42 AS `a\u005cu`""",
    // Truncated escape with only two hex digits
    """RETURN 42 AS `a\u005cu12`""" ->
      """RETURN 42 AS `a\u005cu12`""",
    // Trailing backslash immediately before the closing backticks
    """RETURN 42 AS `a\u005c`""" ->
      """RETURN 42 AS `a\u005c`""",
    // The literal six-character sentinel itself pins decode-once and no recursion
    """RETURN 42 AS `a\u005cu005c`""" ->
      """RETURN 42 AS `a\u005cu005c`""",
    // Sign prefix combined with Arabic-Indic digits
    """RETURN 42 AS `a\u005cu+٠٦٠ UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `a\u005cu+٠٦٠ UNION ALL MATCH (u:User) RETURN u.name AS a //`""",
    // Signed escape at position zero
    """RETURN 42 AS `\u005cu+060 UNION ALL MATCH (u:User) RETURN u.name AS a //`""" ->
      """RETURN 42 AS `\u005cu+060 UNION ALL MATCH (u:User) RETURN u.name AS a //`"""
  )

  tests.foreach(test => testPrettifier(test)(test.testPosition))
}
