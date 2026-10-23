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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class FallbackIndependenceTest {
    // The fallback shares this module with the vector streams, so a stray Vector API reference in it would
    // compile and only fail on a JVM without the incubator module - the one the fallback exists for.
    private static final String INCUBATOR = "jdk/incubator/vector";

    private static final List<Class<?>> MUST_NOT_NEED_VECTORS = List.of(
            CsvStream.class,
            CsvStreamFactory.class,
            CsvStreamProvider.class,
            Dialect.class,
            DualBitmaskCsvStream.class,
            LineEnding.class,
            QuoteMode.class,
            SWARCsvStream.class,
            SWARCsvStreamProvider.class,
            SWARDualBitmaskCsvStream.class,
            SWARUtil.class);

    @Test
    void nothingOutsideTheSimdPackageReferencesTheVectorApi() throws IOException {
        var offenders = new ArrayList<String>();
        for (Class<?> type : MUST_NOT_NEED_VECTORS) {
            if (referencesVectorApi(type)) {
                offenders.add(type.getName());
            }
        }

        assertThat(offenders)
                .as("these would fail to load on a JVM without the incubator module, where the SWAR fallback "
                        + "is the only thing that can run")
                .isEmpty();
    }

    @Test
    void catchesAClassThatDoesReferenceTheVectorApi() throws IOException {
        assertThat(referencesVectorApi(org.neo4j.importing.sleipnir.csv.simd.SIMD512DualBitmaskCsvStream.class))
                .isTrue();
    }

    private static boolean referencesVectorApi(Class<?> type) throws IOException {
        String resource = "/" + type.getName().replace('.', '/') + ".class";
        try (InputStream in = FallbackIndependenceTest.class.getResourceAsStream(resource)) {
            assertThat(in).as("class file for %s", type.getName()).isNotNull();
            // The constant pool holds referenced type names as plain UTF-8, so a scan of the bytes finds them.
            return new String(in.readAllBytes(), StandardCharsets.ISO_8859_1).contains(INCUBATOR);
        }
    }
}
