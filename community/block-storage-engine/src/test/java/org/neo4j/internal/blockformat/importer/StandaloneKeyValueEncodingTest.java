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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.importer.RelationshipsToImportLaterTest.asInputProperties;
import static org.neo4j.io.ByteUnit.kibiBytes;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.StandaloneKeyValueEncoding.ValueEncoder;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.values.storable.TextArray;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

@ExtendWith(RandomExtension.class)
class StandaloneKeyValueEncodingTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldHandleResizeOfBufferInHigherOrderDataStructure() {
        // This was observed to be a problem, so lets test that it won't happen again!

        // Given small initial buffer size
        int startSize = (int) kibiBytes(10);
        var encoder = new ValueEncoder(startSize, SUPPORT_EVERYTHING);

        // When adding big higher order data
        String bigString = "BIGBOY".repeat(1000);
        String[] array = IntStream.range(0, 10).mapToObj((i) -> bigString).toArray(String[]::new);

        TextArray input = Values.stringArray(array);
        ByteBuffer byteBuffer = encoder.write(input);
        // Then the buffer should grow
        assertThat(byteBuffer.limit()).isGreaterThan(startSize);
        Value value = PropertyValueFormat.readStandalone(BlockByteBuffer.wrap(byteBuffer));
        // Then it should still read back the same data
        assertThat(value).isEqualTo(input);
    }

    @Test
    void shouldEncodeAndDecodeRandomProperties() {
        // given
        var encoder = new StandaloneKeyValueEncoding(SUPPORT_EVERYTHING);
        List<InputProperty> properties = new ArrayList<>();
        int count = random.nextInt(1, 50);
        for (int i = 0, keyId = random.nextInt(10); i < count; i++, keyId += random.nextInt(1, 10)) {
            properties.add(new InputProperty(keyId, random.nextValue(), random.nextBoolean()));
        }

        // when
        ByteBuffer encoded = encoder.encodeProperties(properties);

        // then
        var catcher = new InputEntity();
        StandaloneKeyValueEncoding.decodeRawProperties(encoded, catcher);
        assertThat(asInputProperties(catcher.properties)).isEqualTo(properties);
    }
}
