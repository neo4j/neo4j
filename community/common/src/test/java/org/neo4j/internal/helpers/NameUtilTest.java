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
package org.neo4j.internal.helpers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.helpers.NameUtil.escapeBackticks;
import static org.neo4j.internal.helpers.NameUtil.escapeDoubleQuotes;
import static org.neo4j.internal.helpers.NameUtil.escapeGlob;
import static org.neo4j.internal.helpers.NameUtil.escapeName;
import static org.neo4j.internal.helpers.NameUtil.escapeSingleQuotes;
import static org.neo4j.internal.helpers.NameUtil.forceEscapeName;
import static org.neo4j.internal.helpers.NameUtil.unescapeName;

import org.junit.jupiter.api.Test;

public class NameUtilTest {
    @Test
    void escapeNonAlphanumericStrings() {
        assertThat(escapeName("abc12_A")).isEqualTo("abc12_A");
        assertThat(escapeName("Åbc12_A")).isEqualTo("Åbc12_A");
        assertThat(escapeName("\0")).isEqualTo("`\0`");
        assertThat(escapeName("\n")).isEqualTo("`\n`");
        assertThat(escapeName("comma, separated")).isEqualTo("`comma, separated`");
        assertThat(escapeName("escaped content `back ticks #")).isEqualTo("`escaped content ``back ticks #`");
        assertThat(escapeName("escaped content two `back `ticks")).isEqualTo("`escaped content two ``back ``ticks`");
        assertThat(escapeName("back\\")).isEqualTo("`back\\u005c`");
    }

    @Test
    void forceEscapeNonAlphanumericStrings() {
        assertThat(forceEscapeName("abc12_A")).isEqualTo("`abc12_A`");
        assertThat(escapeName("\0")).isEqualTo("`\0`");
    }

    @Test
    void escapeUnicodeEscapeTextInName() {
        assertThat(forceEscapeName("\\u0060")).isEqualTo("`\\u005cu0060`");
        assertThat(forceEscapeName("\\uuuuu0060")).isEqualTo("`\\u005cuuuuu0060`");
        assertThat(forceEscapeName("T\\u0060est")).isEqualTo("`T\\u005cu0060est`");
    }

    @Test
    void escapeSignedAndNonAsciiDigitSpellingsInName() {
        assertThat(forceEscapeName("\\u+060")).isEqualTo("`\\u005cu+060`");
        assertThat(forceEscapeName("\\u+٠٦٠")).isEqualTo("`\\u005cu+٠٦٠`");
        assertThat(forceEscapeName("\\u+０６０")).isEqualTo("`\\u005cu+０６０`");
        assertThat(forceEscapeName("\\u٠٠٦٠")).isEqualTo("`\\u005cu٠٠٦٠`");
        assertThat(forceEscapeName("\\u００６０")).isEqualTo("`\\u005cu００６０`");
    }

    @Test
    void escapeBackslashesAndBackticks() {
        assertThat(escapeBackticks("a`b")).isEqualTo("a``b");
        assertThat(escapeBackticks("\\`")).isEqualTo("\\u005c``");
        assertThat(escapeBackticks("\\")).isEqualTo("\\u005c");
        assertThat(escapeBackticks("\\\\")).isEqualTo("\\u005c\\u005c");
        assertThat(escapeBackticks("\\\\\\")).isEqualTo("\\u005c\\u005c\\u005c");
        // escape text combined with a real backtick exercises both replacements in one input
        assertThat(escapeBackticks("\\u0060`")).isEqualTo("\\u005cu0060``");
    }

    @Test
    void escapeUnicodeEscapeText() {
        assertThat(escapeBackticks("\\u0060")).isEqualTo("\\u005cu0060");
        // the literal text of the U+005C escape itself must still be encoded, once and without recursion
        assertThat(escapeBackticks("\\u005c")).isEqualTo("\\u005cu005c");
    }

    @Test
    void escapeInvalidAndTruncatedEscapeText() {
        // invalid and truncated escapes are just backslashes and must be encoded too
        assertThat(escapeBackticks("\\uzzzz")).isEqualTo("\\u005cuzzzz");
        assertThat(escapeBackticks("\\u00")).isEqualTo("\\u005cu00");
        assertThat(escapeBackticks("\\u")).isEqualTo("\\u005cu");
    }

    @Test
    void escapeSingleQuotesAlphanumericStrings() {
        assertThat(escapeSingleQuotes("\\'test'")).isEqualTo("\\\\\\'test\\'");
    }

    @Test
    void escapeDoubleQuotesAlphanumericStrings() {
        assertThat(escapeDoubleQuotes("\\\"test\"")).isEqualTo("\\\\\\\"test\\\"");
    }

    @Test
    void reEscapeNonAlphanumericStrings() {
        assertThat(unescapeName("abc12_A")).isEqualTo("abc12_A");
        assertThat(unescapeName("Åbc12_A")).isEqualTo("Åbc12_A");
        assertThat(unescapeName("`\0`")).isEqualTo("\0");
        assertThat(unescapeName("`\n`")).isEqualTo("\n");
        assertThat(unescapeName("`comma, separated`")).isEqualTo("comma, separated");
        assertThat(unescapeName("`escaped content ``back ticks #`")).isEqualTo("escaped content `back ticks #");
        assertThat(unescapeName("`escaped content two ``back ``ticks`")).isEqualTo("escaped content two `back `ticks");
    }

    @Test
    void escapeNonGlobStrings() {
        assertThat(escapeGlob("abc.1?2_A")).isEqualTo("abc.1?2_A");
        assertThat(escapeGlob("Åbc*12_A")).isEqualTo("Åbc*12_A");
        assertThat(escapeGlob("*")).isEqualTo("*");
        assertThat(escapeGlob("?")).isEqualTo("?");
        assertThat(escapeGlob("abc.glob")).isEqualTo("abc.glob");
        assertThat(escapeGlob(".glob")).isEqualTo("`.glob`");
        assertThat(escapeGlob("\0")).isEqualTo("`\0`");
        assertThat(escapeGlob("\n")).isEqualTo("`\n`");
        assertThat(escapeGlob("comma, separated")).isEqualTo("`comma, separated`");
        assertThat(escapeGlob("escaped content `back ticks #")).isEqualTo("`escaped content ``back ticks #`");
        assertThat(escapeGlob("escaped content two `back `ticks")).isEqualTo("`escaped content two ``back ``ticks`");
        assertThat(escapeGlob("\\u+060")).isEqualTo("`\\u005cu+060`");
    }
}
