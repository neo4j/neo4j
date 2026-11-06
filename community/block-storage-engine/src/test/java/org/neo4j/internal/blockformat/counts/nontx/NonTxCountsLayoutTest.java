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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.neo4j.io.pagecache.ByteArrayPageCursor;

class NonTxCountsLayoutTest {
    private final NonTxCountsLayout layout = new NonTxCountsLayout();

    @Test
    void shouldRoundTripKeysBetweenLowestAndHighest() {
        var keys = List.of(
                NonTxCountKey.node(ANY_LABEL),
                NonTxCountKey.node(Integer.MAX_VALUE),
                NonTxCountKey.relationship(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL),
                NonTxCountKey.relationship(7, ANY_RELATIONSHIP_TYPE, ANY_LABEL),
                NonTxCountKey.relationship(ANY_LABEL, (1 << 30) - 1, Integer.MAX_VALUE));
        var lowest = new NonTxCountTreeKey(NonTxCountsLayout.LOWEST);
        var highest = new NonTxCountTreeKey(NonTxCountsLayout.HIGHEST);
        for (var key : keys) {
            var cursor = ByteArrayPageCursor.wrap(NonTxCountsLayout.KEY_SIZE + Long.BYTES);
            var value = layout.newValue();
            value.count = 42;
            layout.writeKey(cursor, new NonTxCountTreeKey(key));
            layout.writeValue(cursor, value);
            cursor.setOffset(0);
            var readKey = layout.newKey();
            var readValue = layout.newValue();
            layout.readKey(cursor, readKey, NonTxCountsLayout.KEY_SIZE);
            layout.readValue(cursor, readValue, Long.BYTES);

            assertThat(readKey.key).isEqualTo(key);
            assertThat(readValue.count).isEqualTo(42);
            assertThat(layout.compare(lowest, readKey)).isNegative();
            assertThat(layout.compare(readKey, highest)).isNegative();
        }
    }
}
