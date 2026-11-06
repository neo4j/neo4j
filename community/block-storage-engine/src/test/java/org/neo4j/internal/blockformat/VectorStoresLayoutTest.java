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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.fail;
import static org.neo4j.graphdb.Vector.CoordinateType.BFLOAT16;
import static org.neo4j.graphdb.Vector.CoordinateType.INTEGER8;
import static org.neo4j.io.pagecache.PagedFile.PF_SHARED_READ_LOCK;
import static org.neo4j.io.pagecache.PagedFile.PF_SHARED_WRITE_LOCK;
import static org.neo4j.values.storable.VectorValue.MAX_VECTOR_DIMENSIONS;
import static org.neo4j.values.storable.VectorValue.MIN_VECTOR_DIMENSIONS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.VectorStoresLayout.Key;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.VectorValue;

@EphemeralPageCacheExtension
class VectorStoresLayoutTest {

    @Inject
    private RandomSupport random;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory testDirectory;

    private final VectorStoresLayout layout = VectorStoresLayout.VECTOR_STORES_LAYOUT;

    @Test
    void testLowest() {
        var key = layout.newKey();
        layout.initializeAsLowest(key);
        assertThat(key).isEqualTo(new Key(INTEGER8, MIN_VECTOR_DIMENSIONS - 1));
    }

    @Test
    void testHighest() {
        var key = layout.newKey();
        layout.initializeAsHighest(key);
        assertThat(key).isEqualTo(new Key(BFLOAT16, MAX_VECTOR_DIMENSIONS + 1));
    }

    @Test
    void testSizeWriteRead() {
        nRandomVectors(100).forEach(this::testSingleKey);
    }

    private Stream<VectorValue> nRandomVectors(int n) {
        return Arrays.stream(random.randomValues()
                        .nextValuesOfTypes(
                                n,
                                ValueType.INT8_VECTOR,
                                ValueType.INT16_VECTOR,
                                ValueType.INT32_VECTOR,
                                ValueType.INT64_VECTOR,
                                ValueType.FLOAT32_VECTOR,
                                ValueType.FLOAT64_VECTOR))
                .map(VectorValue.class::cast);
    }

    private Key vectorValueToKey(VectorValue vector) {
        var writeKey = layout.newKey();
        writeKey.coordinateType = vector.coordinateType();
        writeKey.dimensions = (short) vector.dimensions();
        return writeKey;
    }

    private void testSingleKey(VectorValue vector) {
        try {
            var writeKey = vectorValueToKey(vector);
            try (var mappedFile = pageCache.map(new StoreFile(testDirectory.createFile("init")), "neo4j")) {
                try (var cursor = mappedFile.io(0, PF_SHARED_WRITE_LOCK, CursorContext.NULL_CONTEXT)) {
                    if (!cursor.next()) {
                        fail("cursor.next() returned false");
                    }
                    layout.writeKey(cursor, writeKey);
                    assertThat(layout.keySize(writeKey)).isEqualTo(cursor.getOffset());
                }

                var readKey = layout.newKey();
                try (var cursor = mappedFile.io(0, PF_SHARED_READ_LOCK, CursorContext.NULL_CONTEXT)) {
                    if (!cursor.next()) {
                        fail("cursor.next() returned false");
                    }
                    do {
                        layout.readKey(cursor, readKey, layout.keySize(readKey));
                        // Compare is called in a shouldRetry loop in production.
                        // We do that here, too, to check that we can handle invalidly read keys.
                        assertThatNoException().isThrownBy(() -> {
                            layout.compare(readKey, writeKey);
                            layout.compare(writeKey, readKey);
                        });
                    } while (cursor.shouldRetry());
                }
                assertThat(readKey).isEqualTo(writeKey);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void shouldAcceptInvalidDataInCompare() {
        // Compare is called in a shouldRetry loop, so we cannot trust any data.
        final var keyNull = new Key(null, 1);
        final var keyNegDim = new Key(INTEGER8, -1);
        final var keyNullNegDim = new Key(null, -1);
        assertThatNoException().isThrownBy(() -> {
            layout.compare(keyNull, keyNegDim);
            layout.compare(keyNegDim, keyNull);
            layout.compare(keyNull, keyNullNegDim);
            layout.compare(keyNullNegDim, keyNull);
            layout.compare(keyNegDim, keyNullNegDim);
            layout.compare(keyNullNegDim, keyNegDim);
        });
    }

    @SuppressWarnings("EqualsWithItself")
    @Test
    void testCompare() {
        nRandomVectors(10).map(this::vectorValueToKey).forEach((a) -> {
            assertThat(layout.compare(a, a)).isEqualTo(0);
            nRandomVectors(10).map(this::vectorValueToKey).forEach((b) -> {
                final var comparison = layout.compare(a, b);
                if (comparison < 0) {
                    assertThat(a)
                            .satisfiesAnyOf(
                                    aa -> assertThat(aa.coordinateType.ordinal())
                                            .isLessThan(b.coordinateType.ordinal()),
                                    aa -> {
                                        assertThat(aa.coordinateType).isEqualTo(b.coordinateType);
                                        assertThat(aa.dimensions).isLessThan(b.dimensions);
                                    });
                } else if (comparison == 0) {
                    assertThat(a).isEqualTo(b);
                } else {
                    assertThat(a)
                            .satisfiesAnyOf(
                                    aa -> assertThat(aa.coordinateType.ordinal())
                                            .isGreaterThan(b.coordinateType.ordinal()),
                                    aa -> {
                                        assertThat(aa.coordinateType).isEqualTo(b.coordinateType);
                                        assertThat(aa.dimensions).isGreaterThan(b.dimensions);
                                    });
                }
            });
        });
    }
}
