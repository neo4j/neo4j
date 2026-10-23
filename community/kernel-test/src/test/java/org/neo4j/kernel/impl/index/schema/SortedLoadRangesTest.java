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
package org.neo4j.kernel.impl.index.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.memory.ByteBufferFactory.heapBufferFactory;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.Cancellation.NOT_CANCELLABLE;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.Monitor.NO_MONITOR;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongUnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@TestDirectoryExtension
@RandomSupportExtension
class SortedLoadRangesTest {
    @Inject
    TestDirectory directory;

    @Inject
    RandomSupport random;

    private FileSystemAbstraction fileSystem;
    private final RangeLayout layout = new RangeLayout(1);
    private final List<BlockStorage<RangeKey, NullValue>> parts = new ArrayList<>();

    @BeforeEach
    void setup() {
        fileSystem = directory.getFileSystem();
    }

    @AfterEach
    void closeParts() {
        IOUtils.closeAllUnchecked(parts);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void shouldNotSplitForRangesLessThanTwo(int ranges) {
        assertThat(splitters(ranges)).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({
        "UNIFORM,1,2,false",
        "UNIFORM,1,16,true",
        "UNIFORM,4,7,false",
        "UNIFORM,4,16,true",
        "SKEWED,4,7,true",
        "SKEWED,4,16,false",
        "GIANT_VALUE,1,16,true",
        "GIANT_VALUE,4,7,false",
        "FEW_VALUES,4,16,true",
        "FEW_VALUES,1,7,false",
        "SINGLE_VALUE,4,16,true",
    })
    void shouldReadEveryEntryExactlyOnceWithoutSplittingAValue(
            Distribution distribution, int numberOfParts, int ranges, boolean mergedBlocks) throws IOException {
        int entities = random.nextInt(2_000, 20_000);
        List<RangeKey> all = createParts(numberOfParts, entities, distribution, mergedBlocks);

        List<RangeKey> splitters = splitters(ranges);
        assertThat(splitters).hasSizeLessThan(ranges);
        for (int i = 0; i < splitters.size(); i++) {
            assertThat(splitters.get(i).getEntityId()).isEqualTo(Long.MIN_VALUE);
            if (i > 0) {
                assertThat(layout.compareValue(splitters.get(i - 1), splitters.get(i)))
                        .isLessThan(0);
            }
        }

        List<List<RangeKey>> read = readRanges(splitters);
        List<String> concatenated = new ArrayList<>();
        Map<Long, Integer> rangeOfValue = new HashMap<>();
        for (int range = 0; range < read.size(); range++) {
            for (RangeKey key : read.get(range)) {
                concatenated.add(describe(key));
                Integer previousRange = rangeOfValue.put(value(key), range);
                if (previousRange != null) {
                    assertThat(previousRange)
                            .as("value %d in range %d and %s", value(key), range, previousRange)
                            .isEqualTo(range);
                }
            }
        }
        assertThat(concatenated).isEqualTo(all.stream().map(this::describe).toList());

        long distinctValues = all.stream().mapToLong(this::value).distinct().count();
        assertThat(splitters).hasSizeLessThanOrEqualTo((int) distinctValues - 1);
        if (distribution == Distribution.UNIFORM) {
            long ideal = entities / (splitters.size() + 1);
            assertThat(splitters).hasSize(ranges - 1);
            for (List<RangeKey> range : read) {
                assertThat((long) range.size()).isBetween(ideal / 2, ideal * 2);
            }
        }
    }

    @Test
    void shouldSampleTheFinalBlockEvenly() throws IOException {
        List<RangeKey> all = createParts(1, 100_000, Distribution.UNIFORM, true);
        try (BlockEntrySamples<RangeKey> samples = parts.getFirst().finalBlockSamples()) {
            assertThat(samples.size()).isLessThanOrEqualTo(BlockEntrySamples.DEFAULT_MAX_SAMPLES);
            assertThat(samples.size()).isGreaterThan(BlockEntrySamples.DEFAULT_MAX_SAMPLES / 4);
            assertThat(samples.entryCount()).isEqualTo(all.size());
            for (int i = 0; i < samples.size(); i++) {
                RangeKey key = samples.key(i, layout.newKey());
                assertThat(describe(key)).isEqualTo(describe(all.get((int) samples.ordinal(i))));
            }
        }
    }

    @Test
    void shouldThinSamplesToStayWithinBounds() {
        LocalMemoryTracker memoryTracker = new LocalMemoryTracker();
        int maxSamples = 16;
        try (BlockEntrySamples<RangeKey> samples =
                new BlockEntrySamples<>(layout, memoryTracker, maxSamples, (int) kibiBytes(1))) {
            int entries = random.nextInt(1_000, 10_000);
            for (int i = 0; i < entries; i++) {
                samples.offer(key(i, i), i, i * 10L);
            }
            samples.completed(entries);
            assertThat(samples.size()).isBetween(maxSamples / 2, maxSamples);
            long interval = samples.ordinal(1);
            long weights = 0;
            for (int i = 0; i < samples.size(); i++) {
                assertThat(samples.ordinal(i)).isEqualTo(i * interval);
                assertThat(samples.position(i)).isEqualTo(samples.ordinal(i) * 10);
                assertThat(value(samples.key(i, layout.newKey()))).isEqualTo(samples.ordinal(i));
                weights += samples.weight(i);
            }
            assertThat(weights).isEqualTo(entries);
            assertThat(memoryTracker.estimatedHeapMemory()).isGreaterThan(0);
        }
        assertThat(memoryTracker.estimatedHeapMemory()).isZero();
    }

    private List<RangeKey> createParts(int numberOfParts, int entities, Distribution distribution, boolean mergedBlocks)
            throws IOException {
        LongUnaryOperator values = distribution.values(random, entities);
        List<RangeKey> all = new ArrayList<>();
        for (int p = 0; p < numberOfParts; p++) {
            parts.add(new BlockStorage<>(
                    layout,
                    heapBufferFactory((int) (mergedBlocks ? kibiBytes(2) : mebiBytes(4))),
                    fileSystem,
                    directory.file("part-" + p),
                    NO_MONITOR,
                    INSTANCE,
                    false,
                    BlockStorage.MIN_MERGE_READ_BUFFER_SIZE,
                    true));
        }
        for (long entity = 0; entity < entities; entity++) {
            RangeKey key = key(entity, values.applyAsLong(entity));
            all.add(key);
            parts.get(random.nextInt(numberOfParts)).add(key, NullValue.INSTANCE);
        }
        for (BlockStorage<RangeKey, NullValue> part : parts) {
            part.doneAdding();
            part.merge(2, NOT_CANCELLABLE);
        }
        all.sort(layout);
        return all;
    }

    private List<RangeKey> splitters(int ranges) {
        List<BlockEntrySamples<RangeKey>> samples = new ArrayList<>();
        for (BlockStorage<RangeKey, NullValue> part : parts) {
            BlockEntrySamples<RangeKey> partSamples = part.finalBlockSamples();
            assertThat(partSamples).isNotNull();
            samples.add(partSamples);
        }
        return SortedLoadRanges.splitters(layout, samples, ranges);
    }

    private List<List<RangeKey>> readRanges(List<RangeKey> splitters) throws IOException {
        List<List<RangeKey>> ranges = new ArrayList<>();
        for (int range = 0; range <= splitters.size(); range++) {
            RangeKey from = range == 0 ? null : splitters.get(range - 1);
            RangeKey to = range == splitters.size() ? null : splitters.get(range);
            try (MergingBlockEntryReader<RangeKey, NullValue> merged = new MergingBlockEntryReader<>(layout)) {
                for (BlockStorage<RangeKey, NullValue> part : parts) {
                    ByteBuffer buffer =
                            ByteBuffer.allocate(random.nextInt(64, 4096)).order(ByteOrder.LITTLE_ENDIAN);
                    merged.addSource(part.rangeReader(buffer, from, to));
                }
                List<RangeKey> keys = new ArrayList<>();
                while (merged.next()) {
                    keys.add(layout.copyKey(merged.key()));
                }
                ranges.add(keys);
            }
        }
        return ranges;
    }

    private RangeKey key(long entity, long value) {
        RangeKey key = layout.newKey();
        key.initialize(entity);
        key.initFromValue(0, Values.longValue(value), NativeIndexKey.Inclusion.NEUTRAL);
        return key;
    }

    private long value(RangeKey key) {
        return ((Number) key.asValues()[0].asObject()).longValue();
    }

    private String describe(RangeKey key) {
        return value(key) + ":" + key.getEntityId();
    }

    enum Distribution {
        UNIFORM {
            @Override
            LongUnaryOperator values(RandomSupport random, int entities) {
                return entity -> random.nextLong(Long.MAX_VALUE / 2);
            }
        },
        SKEWED {
            @Override
            LongUnaryOperator values(RandomSupport random, int entities) {
                return entity -> (long) (Math.pow(random.nextDouble(), 4) * entities);
            }
        },
        GIANT_VALUE {
            @Override
            LongUnaryOperator values(RandomSupport random, int entities) {
                long giant = random.nextLong(100);
                return entity -> random.nextInt(10) < 8 ? giant : random.nextLong(100);
            }
        },
        FEW_VALUES {
            @Override
            LongUnaryOperator values(RandomSupport random, int entities) {
                return entity -> random.nextLong(3);
            }
        },
        SINGLE_VALUE {
            @Override
            LongUnaryOperator values(RandomSupport random, int entities) {
                return entity -> 42;
            }
        };

        abstract LongUnaryOperator values(RandomSupport random, int entities);
    }
}
