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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.PropertyValueFormat.FORMAT_FLAG_SKIP_SHORT_STRING_ENCODING;
import static org.neo4j.internal.blockformat.PropertyValueFormat.FORMAT_FLAG_STANDALONE;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.values.storable.Values;

public class PropertyValueFormatStandaloneModeSkipShortStringTest extends PropertyValueFormatStandaloneModeTest {
    @Override
    protected PropertyValueFormat instantiatePropertyValueFormat() {
        return new PropertyValueFormat(
                BlockConstants.NULL,
                null,
                SUPPORT_EVERYTHING,
                FORMAT_FLAG_STANDALONE | FORMAT_FLAG_SKIP_SHORT_STRING_ENCODING);
    }

    @Disabled("Assumes that short-string codec is being used, which it isn't in this setup")
    @Override
    void shouldUseMostEfficientCodecForHexStringValue(String possibleChars) {}

    @Disabled("Assumes that short-string codec is being used, which it isn't in this setup")
    @Override
    void shouldWriteAndReadUsingEuropeanEncoding() {}

    @ValueSource(strings = {"abc123", "DEADBEEF"})
    @ParameterizedTest
    void shouldAlwaysUseUtf8Encoding(String value) {
        // given
        setupForValue(Values.of(value));

        // when
        propertyValueFormat.writeString(value);

        // then
        assertThat(PropertyCodec.readShortStringCodec(readBuffer.duplicate())).isNull();
    }
}
