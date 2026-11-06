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
package org.neo4j.internal.blockformat;

import java.io.IOException;
import org.neo4j.io.pagecache.PageCursor;

class PageCursorUtil {
    static void checkPageCursorAfterInteraction(PageCursor cursor, long reference) throws IOException {
        cursor.checkAndClearCursorException();
        if (cursor.checkAndClearBoundsFlag()) {
            throw new IOException("Page cursor went out-of-bounds for reference:" + reference + " on page "
                    + cursor.getCurrentPageId());
        }
    }
}
