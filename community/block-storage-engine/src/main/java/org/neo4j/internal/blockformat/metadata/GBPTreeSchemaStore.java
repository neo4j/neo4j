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
package org.neo4j.internal.blockformat.metadata;

import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.PropertyValueFormat.FORMAT_FLAG_STANDALONE;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Function;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.index.internal.gbptree.DynamicSizeUtil;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.DuplicateSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.kernel.api.exceptions.schema.SchemaRuleNotFoundException;
import org.neo4j.internal.kernel.api.exceptions.schema.SchemaRuleSizeLimitExceededException;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.SchemaRuleMapifier;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.io.pagecache.tracing.cursor.PageCursorTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.string.Mask;
import org.neo4j.string.UTF8;
import org.neo4j.values.storable.ByteArray;
import org.neo4j.values.storable.IntArray;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.UTF8StringValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public class GBPTreeSchemaStore extends BaseGBPTreeStore<SchemaKey, SchemaValue> {
    public static final long MAX_ID = 1L << (6 * Byte.SIZE);
    static final int MAX_ENTRY_ARRAY_LENGTH = 1000;
    private static final String PARTITION_PREFIX = "partition";
    private static final String FIRST_PARTITION_PREFIX = partitionPrefix(0);
    private static final int PARTITION_PREFIX_LENGTH = FIRST_PARTITION_PREFIX.length();

    private final TokenNameLookup tokenNameLookup;

    public GBPTreeSchemaStore(
            String databaseName,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            TokenNameLookup tokenNameLookup,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            DependencyResolver databaseDependencies)
            throws IOException {
        super(
                databaseName,
                "GB+Tree SchemaStore",
                new SchemaLayout(),
                pageCache,
                fileSystem,
                storeFile,
                config,
                idGeneratorFactory,
                BlockStoreIdType.SCHEMA,
                MAX_ID,
                cleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                databaseDependencies);
        this.tokenNameLookup = tokenNameLookup;
    }

    @Override
    protected long idOf(SchemaKey key) {
        return key.id;
    }

    public Iterable<SchemaRule> loadRules(boolean ignoreMalformed, CursorContext cursorContext)
            throws MalformedSchemaRuleException {
        Function<SchemaRuleLoader, EntryVisitor> visitorFactory = loader -> new EntryVisitor(loader, ignoreMalformed);
        return loadRulesWith(new SimpleSchemaRuleLoader(), visitorFactory, cursorContext);
    }

    public synchronized Iterable<SchemaRule> loadRulesWith(
            SchemaRuleLoader loader,
            Function<SchemaRuleLoader, EntryVisitor> visitorFromLoader,
            CursorContext cursorContext)
            throws MalformedSchemaRuleException {
        try (var visitor = visitorFromLoader.apply(loader)) {
            visitEntries(cursorContext, true, visitor);
        }
        return loader.loadedRules();
    }

    public SchemaRule loadRule(long id, CursorContext cursorContext)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException {
        final var loader = new SimpleSchemaRuleLoader();
        try (var visitor = new EntryVisitor(loader, false)) {
            visitEntries(cursorContext, true, new SchemaKey(id), new SchemaKey(id + 1), visitor);
        }
        final var rules = loader.loadedRules();
        if (rules.isEmpty()) {
            throw SchemaRuleNotFoundException.schemaRuleNotFound(SchemaDescriptors.noSchema(), tokenNameLookup);
        }
        return rules.getFirst();
    }

    public <T extends SchemaRule> T loadRule(T ruleDefinition, CursorContext cursorContext)
            throws MalformedSchemaRuleException, SchemaRuleNotFoundException, DuplicateSchemaRuleException {
        final var rules = Iterators.filter(
                ruleDefinition::equals, loadRules(false, cursorContext).iterator());
        if (!rules.hasNext()) {
            throw SchemaRuleNotFoundException.schemaRuleNotFound(ruleDefinition, tokenNameLookup);
        }

        final var rule = rules.next();
        if (rules.hasNext()) {
            throw DuplicateSchemaRuleException.internalError(
                    this.getClass().getSimpleName(), ruleDefinition, tokenNameLookup);
        }

        return (T) rule;
    }

    public synchronized void writeRule(SchemaRule rule, KernelVersion kernelVersion, CursorContext cursorContext)
            throws IOException {
        write(rule.getId(), writer -> consumeRule(rule, kernelVersion, writer::put), cursorContext);
    }

    private static void consumeRule(
            SchemaRule rule, KernelVersion kernelVersion, BiConsumer<SchemaKey, SchemaValue> entryConsumer) {
        final SchemaKey reusableKey = new SchemaKey(rule.getId());
        for (final var entry : mapifySchemaRule(rule, kernelVersion).entrySet()) {
            reusableKey.nameBytes = UTF8.encode(entry.getKey());
            entryConsumer.accept(reusableKey, entry.getValue());
        }
    }

    /**
     * Uses {@link SchemaRuleMapifier#mapifySchemaRule(SchemaRule)} to convert the {@code rule} into
     * a {@link Map} of key/{@link Values} pairs. This store has a size limitation of per such key/value pair
     * tho so large values will be broken down into:
     * <pre>
     *     partition0000.<key> = first part of the value
     *     partition0001.<key> = second part of the value
     *     ... a.s.o. ...
     * </pre>
     * @param rule {@link SchemaRule} to convert into a {@link Map}, with additional partitioning for large values.
     * @return a {@link Map} with the data comprising this {@code rule}.
     */
    private static Map<String, SchemaValue> mapifySchemaRule(SchemaRule rule, KernelVersion kernelVersion) {
        Map<String, Value> raw = SchemaRuleMapifier.mapifySchemaRule(rule);
        if (kernelVersion.isLessThan(KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_VALUES)) {
            Map<String, SchemaValue> result = new HashMap<>();
            raw.forEach((key, value) -> result.put(key, new SchemaValue(value)));
            return result;
        }

        Map<String, SchemaValue> data = new HashMap<>();
        raw.forEach((key, value) -> {
            switch (value) {
                case IntArray intArray
                when intArray.actualSize() > MAX_ENTRY_ARRAY_LENGTH
                        && kernelVersion.isAtLeast(KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_INT_ARRAY) -> {
                    assertNumberOfPartitions(Math.ceilDiv(intArray.intSize(), MAX_ENTRY_ARRAY_LENGTH));
                    int[] array = intArray.asObjectCopy();
                    for (int i = 0, from = 0; from < array.length; i++) {
                        int to = Math.min(from + MAX_ENTRY_ARRAY_LENGTH, array.length);
                        int[] subarray = Arrays.copyOfRange(array, from, to);
                        data.put(partitionPrefix(i) + key, new SchemaValue(Values.intArray(subarray)));
                        from = to;
                    }
                }

                case TextValue textValue
                when textValue.length() > MAX_ENTRY_ARRAY_LENGTH
                        && kernelVersion.isAtLeast(KernelVersion.VERSION_PARTITIONED_BLOCK_SCHEMA_RULE_TEXT) -> {
                    byte[] array = textValue instanceof UTF8StringValue utf8
                            ? utf8.bytes()
                            : UTF8.encode(textValue.stringValue());
                    assertNumberOfPartitions(Math.ceilDiv(array.length, MAX_ENTRY_ARRAY_LENGTH));
                    for (int i = 0, from = 0; from < array.length; i++) {
                        int to = Math.min(from + MAX_ENTRY_ARRAY_LENGTH, array.length);
                        byte[] subarray = Arrays.copyOfRange(array, from, to);
                        data.put(partitionPrefix(i) + key, new SchemaValue(Values.byteArray(subarray)));
                        from = to;
                    }
                }

                case Value v
                when SchemaValue.isOtherValueType(v) -> {
                    if (!kernelVersion.isAtLeast(KernelVersion.VERSION_TYPE_CONSTRAINT_DEFAULT_VALUE_INTRODUCED)) {
                        throw new UnsupportedOperationException(
                                "This kernel version of the schema store does not support storing values of type "
                                        + v.getTypeName());
                    }

                    byte[] array = encodeValue(v);
                    if (array.length > MAX_ENTRY_ARRAY_LENGTH) {
                        assertNumberOfPartitions(Math.ceilDiv(array.length, MAX_ENTRY_ARRAY_LENGTH));
                        for (int i = 0, from = 0; from < array.length; i++) {
                            int to = Math.min(from + MAX_ENTRY_ARRAY_LENGTH, array.length);
                            data.put(
                                    partitionPrefix(i) + key,
                                    new SchemaValue(Arrays.copyOfRange(array, from, to), kernelVersion.version()));
                            from = to;
                        }
                    } else {
                        data.put(key, new SchemaValue(array, kernelVersion.version()));
                    }
                }

                default -> data.put(key, new SchemaValue(value));
            }
        });
        return data;
    }

    private static byte[] encodeValue(Value value) {
        PropertyValueFormat encoder = new PropertyValueFormat(-1, null, SUPPORT_EVERYTHING, FORMAT_FLAG_STANDALONE);
        int worstCaseSize = Math.toIntExact(encoder.worstCaseSize(value));
        byte[] bytes = new byte[worstCaseSize];
        BlockByteBuffer buffer = BlockByteBuffer.wrap(bytes);
        encoder.prepare(buffer);
        value.writeTo(encoder);
        buffer.flip();
        return Arrays.copyOf(bytes, buffer.remaining());
    }

    private static Value decodeValue(byte[] bytes) {
        return PropertyValueFormat.readStandalone(BlockByteBuffer.wrap(bytes));
    }

    public static void validateSchemaRule(SchemaRule rule, KernelVersion kernelVersion) {
        SchemaLayout layout = new SchemaLayout();
        // It would be nice to use the actual page size for this store; however, BlockCommands (where this is used)
        // do not have access to Stores semantically. Assume nothing funky and use the regular page size.
        int keyValueSizeLimit = DynamicSizeUtil.keyValueSizeCapFromPageSize(PageCache.PAGE_SIZE);
        consumeRule(rule, kernelVersion, (key, value) -> {
            int keySize = layout.keySize(key);
            int valueSize = layout.valueSize(value);
            if (keySize + valueSize <= keyValueSizeLimit) {
                return;
            }

            String entryKey = UTF8.decode(key.nameBytes);
            boolean isPartition = entryKey.startsWith(PARTITION_PREFIX);
            String property = SchemaRuleMapifier.removePrefix(
                    isPartition ? entryKey.substring(PARTITION_PREFIX_LENGTH) + " partition" : entryKey);
            throw SchemaRuleSizeLimitExceededException.schemaRuleEntryTooLarge(
                    property, value.value, valueSize, keyValueSizeLimit - keySize);
        });
    }

    /**
     * Uses {@link SchemaRuleMapifier#unmapifySchemaRule(long, Map)}, after first combining partitioned values
     * into their original values, to create a {@link SchemaRule} from that data.
     * @param ruleId the ID of the rule to instantiate.
     * @param loadedData the data loaded from this store, potentially containing partitioned values that need
     * to be combined first.
     * @return the {@link SchemaRule} with the given data.
     * @throws MalformedSchemaRuleException if the loaded data is somehow malformed or invalid.
     * @see #mapifySchemaRule(SchemaRule,KernelVersion)
     */
    private static SchemaRule unmapifySchemaRule(long ruleId, Map<String, SchemaValue> loadedData)
            throws MalformedSchemaRuleException {
        Map<String, Value> data = new HashMap<>();

        loadedData.forEach((key, value) -> {
            // no rejoining needed
            if (!key.startsWith(PARTITION_PREFIX)) {
                if (value.otherValueTypeBytes != null) {
                    data.put(key, decodeValue(value.otherValueTypeBytes));
                } else if (value.value != null) {
                    data.put(key, value.value);
                } else {
                    throw new IllegalStateException("No value defined");
                }
                return;
            }

            // skip non-first since seeing the first partition we eagerly collect all partitions
            if (!key.startsWith(FIRST_PARTITION_PREFIX)) {
                return;
            }

            key = key.substring(PARTITION_PREFIX_LENGTH);
            if (value.otherValueTypeBytes != null) {
                List<SchemaValue> partitions = collectAllPartitionValues(loadedData, key, value);
                int length = partitions.stream()
                        .mapToInt(schemaValue -> schemaValue.otherValueTypeBytes.length)
                        .sum();
                byte[] collectedBytes = new byte[length];
                int index = 0;
                for (SchemaValue partition : partitions) {
                    System.arraycopy(
                            partition.otherValueTypeBytes,
                            0,
                            collectedBytes,
                            index,
                            partition.otherValueTypeBytes.length);
                    index += partition.otherValueTypeBytes.length;
                }
                data.put(key, decodeValue(collectedBytes));
            } else if (value.value != null) {
                switch (value.value) {
                    case IntArray intArray -> {
                        List<int[]> partitionValues =
                                collectAllPartitionValues(loadedData, key, intArray, IntArray::asObject);
                        int length = 0;
                        for (int[] subarray : partitionValues) {
                            length += subarray.length;
                        }
                        int[] array = new int[length];
                        int index = 0;
                        for (int[] subarray : partitionValues) {
                            System.arraycopy(subarray, 0, array, index, subarray.length);
                            index += subarray.length;
                        }
                        data.put(key, Values.intArray(array));
                    }

                    case ByteArray byteArray -> {
                        List<byte[]> partitionValues =
                                collectAllPartitionValues(loadedData, key, byteArray, ByteArray::asObject);
                        int length = 0;
                        for (byte[] subarray : partitionValues) {
                            length += subarray.length;
                        }
                        byte[] array = new byte[length];
                        int index = 0;
                        for (byte[] subarray : partitionValues) {
                            System.arraycopy(subarray, 0, array, index, subarray.length);
                            index += subarray.length;
                        }
                        data.put(key, Values.stringValue(UTF8.decode(array)));
                    }

                    default ->
                        throw new UnsupportedOperationException(
                                "Implement support for partitioned " + value.value.getTypeName() + " values");
                }
            }
        });

        return SchemaRuleMapifier.unmapifySchemaRule(ruleId, data);
    }

    private static <V extends Value, T> List<T> collectAllPartitionValues(
            Map<String, SchemaValue> loadedData, String key, V firstValue, Function<V, T> mapper) {
        return collectAllPartitionValues(loadedData, key, new SchemaValue(firstValue)).stream()
                .map(schemaValue -> mapper.apply((V) schemaValue.value))
                .toList();
    }

    private static List<SchemaValue> collectAllPartitionValues(
            Map<String, SchemaValue> loadedData, String key, SchemaValue firstValue) {
        List<SchemaValue> partitionValues = new ArrayList<>();
        SchemaValue partitionValue = firstValue;
        for (int p = 1; partitionValue != null; p++) {
            partitionValues.add(partitionValue);
            partitionValue = loadedData.get(partitionPrefix(p) + key);
        }
        return partitionValues;
    }

    private static String partitionPrefix(int partitionNumber) {
        assertNumberOfPartitions(partitionNumber);
        return PARTITION_PREFIX + String.format("%04d.", partitionNumber);
    }

    private static void assertNumberOfPartitions(int n) {
        if (n < 0 || n >= 10_000) {
            throw InvalidArgumentException.outOfRange(
                    "SchemaRule value number of partitions", String.valueOf(n), "Integer", "0", "10000");
        }
    }

    /**
     * Deletes a {@link SchemaRule} from this store. This operations is idempotent.
     * @param id the id of the {@link SchemaRule} to delete.
     * @param cursorContext {@link PageCursorTracer} for tracing page cursor access.
     * @return {@code true} if this rule existed and was removed, otherwise {@code false}.
     * @throws IOException on page cursor I/O error.
     */
    public synchronized boolean deleteRule(long id, CursorContext cursorContext) throws IOException {
        final var from = new SchemaKey(id);
        from.nameBytes = EMPTY_BYTE_ARRAY;
        final var to = new SchemaKey(id + 1);
        to.nameBytes = EMPTY_BYTE_ARRAY;
        return delete(id, from, to, cursorContext);
    }

    public interface SchemaRuleVisitor {
        boolean accept(SchemaRule schemaRule);
    }

    public interface SchemaRuleLoader extends SchemaRuleVisitor {
        Iterable<SchemaRule> loadedRules();
    }

    public static class SimpleSchemaRuleLoader implements SchemaRuleLoader {
        final List<SchemaRule> rules = new ArrayList<>();

        @Override
        public boolean accept(SchemaRule rule) {
            rules.add(rule);
            return false;
        }

        @Override
        public List<SchemaRule> loadedRules() {
            return rules;
        }
    }

    public static class EntryVisitor
            implements BaseGBPTreeStore.EntryVisitor<SchemaKey, SchemaValue, MalformedSchemaRuleException>,
                    AutoCloseable {
        private final SchemaRuleVisitor schemaRuleVisitor;
        private final boolean ignoreMalformed;
        private SchemaKeyGroup keyGroup;

        public EntryVisitor(SchemaRuleVisitor schemaRuleVisitor, boolean ignoreMalformed) {
            this.schemaRuleVisitor = schemaRuleVisitor;
            this.ignoreMalformed = ignoreMalformed;
        }

        @Override
        public boolean accept(SchemaKey key, SchemaValue value) throws MalformedSchemaRuleException {
            var cancelled = false;
            if (keyGroup == null || key.id != keyGroup.id) {
                cancelled = visitRuleFromCurrentGroup();
                keyGroup = new SchemaKeyGroup(key.id);
            }
            keyGroup.addValue(key.name(), value.copy());
            return cancelled;
        }

        @Override
        public void close() throws MalformedSchemaRuleException {
            try {
                visitRuleFromCurrentGroup();
            } catch (MalformedSchemaRuleException e) {
                if (!ignoreMalformed) {
                    throw e;
                }
            }
        }

        protected SchemaRule unmapifySchemaRule(long ruleId, Map<String, SchemaValue> map)
                throws MalformedSchemaRuleException {
            try {
                return GBPTreeSchemaStore.unmapifySchemaRule(ruleId, map);
            } catch (MalformedSchemaRuleException e) {
                if (!ignoreMalformed) {
                    throw e;
                }
                return new MalformedSchemaRule(e);
            }
        }

        private boolean visitRuleFromCurrentGroup() throws MalformedSchemaRuleException {
            var cancelled = false;
            if (keyGroup != null) {
                cancelled = schemaRuleVisitor.accept(unmapifySchemaRule(keyGroup.id, keyGroup.values));
                keyGroup = null;
            }
            return cancelled;
        }
    }

    public record MalformedSchemaRule(MalformedSchemaRuleException exception) implements SchemaRule {
        @Override
        public SchemaDescriptor schema() {
            return null;
        }

        @Override
        public long getId() {
            return BlockConstants.NULL;
        }

        @Override
        public String getName() {
            return null;
        }

        @Override
        public SchemaRule withName(String name) {
            return null;
        }

        @Override
        public String toString(Mask mask) {
            return toString();
        }
    }
}
