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
package org.neo4j.importing.sleipnir.csv;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class DialectTest {
    @Test
    void rejectsASeparatorOrQuoteOutsideAscii() {
        // Two bytes in UTF-8, so the scan could never match them as one.
        assertThatThrownBy(() -> new Dialect('þ', '"', false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'þ' is not supported as separator");
        assertThatThrownBy(() -> new Dialect(',', '§', false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'§' is not supported as quote");
    }

    @Test
    void rejectsCharactersThatConflict() {
        assertThatThrownBy(() -> new Dialect(',', ',', false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Dialect('\n', '"', false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Dialect(',', '\n', false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Dialect('\\', '"', true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Dialect(',', '\\', true)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptsABackslashWithoutLegacyEscape() {
        new Dialect('\\', '"', false);
        new Dialect(',', '\\', false);
    }
}
