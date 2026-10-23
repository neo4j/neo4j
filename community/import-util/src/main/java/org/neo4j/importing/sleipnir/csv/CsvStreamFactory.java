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

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Optional;

public final class CsvStreamFactory {
    private static final CsvStreamProvider SWAR_PROVIDER = new SWARCsvStreamProvider();
    public static final String SWAR = "SWAR";

    /** Why {@link #loadBestProvider} did not load the vector provider, or null when it did. */
    private static String providerUnavailable;

    private static final CsvStreamProvider PROVIDER = loadBestProvider();

    private CsvStreamFactory() {}

    /**
     * Which scan the streams this factory hands out will actually run. A SWAR fallback is silent and only
     * slower, so it carries its reason for benchmarks to print.
     *
     * @return {@code SIMD512}, {@code SIMD256}, or {@code SWAR - <reason>}.
     */
    public static String scanName() {
        return providerUnavailable == null ? PROVIDER.scanName() : SWAR + " - " + providerUnavailable;
    }

    /**
     * @return a stream whose {@link OffsetCsvStream#indexSeparators} writes one offset per field separator or
     * line ending outside a quoted field, in input order and shifted by {@code baseOffset}.
     */
    public static OffsetCsvStream create(Dialect dialect) {
        return PROVIDER.create(dialect);
    }

    /**
     * @return a stream whose {@link DualBitmaskCsvStream#indexBitmasks} writes two bitmasks per 64-byte block,
     * interleaved as {@code [separators, lineEndings]}: bit {@code i} of a pair stands for byte {@code i} of
     * its block, counted from buffer index 0. A trailing partial block
     * gets a final pair whose bits past the end of the input are clear. Rows are counted and can be determined
     * without knowing the number of columns, even if the rows have different number of columns(malformed).
     */
    public static DualBitmaskCsvStream createDualBitmask(Dialect dialect) {
        return PROVIDER.createDualBitmask(dialect);
    }

    private static CsvStreamProvider loadBestProvider() {
        ModuleLayer layer = CsvStreamFactory.class.getModule().getLayer();
        if (layer == null) {
            layer = ModuleLayer.boot();
        }
        Optional<Module> vectorModule = layer.findModule("jdk.incubator.vector");
        if (vectorModule.isEmpty()) {
            // Vector incubator not enabled
            providerUnavailable =
                    "jdk.incubator.vector is not in the module layer" + " (--add-modules=jdk.incubator.vector)";
            return SWAR_PROVIDER;
        }
        vectorModule.ifPresent(CsvStreamFactory.class.getModule()::addReads);
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            Class<?> clazz = lookup.findClass("org.neo4j.importing.sleipnir.csv.simd.SIMDCsvStreamProvider");
            MethodHandle constructor = lookup.findConstructor(clazz, MethodType.methodType(void.class));
            CsvStreamProvider provider = newProvider(constructor);
            probe(provider);
            return provider;
        } catch (ClassNotFoundException e) {
            // Vector jar is not present
            providerUnavailable = "the SIMD provider class is not on the classpath";
            return SWAR_PROVIDER;
        } catch (UnsupportedOperationException e) {
            // The host has no vectors worth using
            providerUnavailable = e.getMessage();
            return SWAR_PROVIDER;
        } catch (IllegalAccessException | NoSuchMethodException e) {
            throw new LinkageError("SIMD provider is missing a public default constructor", e);
        } catch (LinkageError | RuntimeException e) {
            // A LinkageError when compiled for a later Java than this runtime, which needs the final FFM API.
            providerUnavailable = "the SIMD provider cannot be used on this runtime: " + e;
            return SWAR_PROVIDER;
        }
    }

    private static CsvStreamProvider newProvider(MethodHandle constructor) {
        try {
            return (CsvStreamProvider) constructor.invoke();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Runs both kinds of stream the provider hands out over one block, so the vector classes are loaded and
     * linked here, where a failure can still fall back to SWAR, rather than lazily in the middle of an import.
     */
    private static void probe(CsvStreamProvider provider) {
        Dialect dialect = Dialect.defaults();
        ByteBuffer block = ByteBuffer.allocate(Long.SIZE).order(ByteOrder.LITTLE_ENDIAN);
        OffsetCsvStream offsets = provider.create(dialect);
        offsets.indexSeparators(block.clear(), 0, new int[offsets.destinationCapacityFor(block.capacity())]);
        DualBitmaskCsvStream bitmasks = provider.createDualBitmask(dialect);
        bitmasks.indexBitmasks(block.clear(), new long[bitmasks.destinationCapacityFor(block.capacity())]);
        provider.scanName();
    }
}
