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
package org.neo4j.util;

public final class Stringifier {

    /*
     * Some strings (identifiers) were escaped with back-ticks to allow non-identifier characters
     * When printing these again, the knowledge of the back-ticks is lost, but the same test for
     * non-identifier characters can be used to recover that knowledge.
     */
    public static String backtick(String txt) {
        return backtick(txt, false, false, false);
    }

    public static String backtick(String txt, boolean alwaysBacktick) {
        return backtick(txt, alwaysBacktick, false, false);
    }

    public static String backtick(String txt, boolean alwaysBacktick, boolean globbing) {
        return backtick(txt, alwaysBacktick, globbing, false);
    }

    // Needs new name as I can't have two methods with same signature except
    // for the name of the boolean parameter `backtick(String txt, boolean name)`
    public static String backtickEmpty(String txt) {
        return backtick(txt, false, false, true);
    }

    public static String backtickEmpty(String txt, boolean globbing) {
        return backtick(txt, false, globbing, true);
    }

    public static String backtick(String txt, boolean alwaysBacktick, boolean globbing, boolean backtickEmpty) {
        final var withoutGlobbing = globbing ? txt.replace('*', 'x').replace('?', 'x') : txt;
        final var needsBackticks = alwaysBacktick
                || (!txt.isEmpty() && !UnicodeHelper.isIdentifierInAllVersions(withoutGlobbing))
                || (backtickEmpty && txt.isEmpty());
        return needsBackticks ? addBackticks(txt) : txt;
    }

    private static String addBackticks(String txt) {
        // Encode each literal backslash as the U+005C unicode escape (a backslash
        // followed by u005c), not as a doubled backslash. The reader decodes one
        // escape and does not recurse, so doubling would stay doubled.
        final var bt = txt.replace("\\", "\\u005c").replace("`", "``");
        return "`" + bt + "`";
    }
}
