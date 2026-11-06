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

import static java.lang.Math.ceilDiv;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.PropertyCodec.stringHeaderAndLengthSize;
import static org.neo4j.internal.helpers.TimeUtil.zoneOffsetOfTotalSeconds;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;
import static org.neo4j.memory.HeapEstimator.sizeOfObjectArray;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.VectorValue.MAX_VECTOR_DIMENSIONS;
import static org.neo4j.values.storable.VectorValue.MIN_VECTOR_DIMENSIONS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import org.apache.commons.lang3.ArrayUtils;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Vector;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueStore;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.VectorValueReaders.VectorValueReader;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.internal.schema.constraints.VectorArrayType;
import org.neo4j.internal.schema.constraints.VectorType;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.string.UTF8;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.ValueMapper;
import org.neo4j.values.storable.CoordinateReferenceSystem;
import org.neo4j.values.storable.DateValue;
import org.neo4j.values.storable.Float16Format;
import org.neo4j.values.storable.Float16Vector;
import org.neo4j.values.storable.LocalTimeValue;
import org.neo4j.values.storable.TimeValue;
import org.neo4j.values.storable.UUIDValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueCategory;
import org.neo4j.values.storable.ValueRepresentation;
import org.neo4j.values.storable.ValueWriter;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;
import org.neo4j.values.utils.TemporalValueWriterAdapter;
import org.neo4j.values.virtual.ListValueBuilder;

public class PropertyValueFormat extends TemporalValueWriterAdapter<RuntimeException>
        implements InternalTypesValueWriter {
    // Header 1B [x___,tttt] or 2B [x___,1111][tttt,tttt]
    //  x -> 0 = simple inlined value
    //      [0iii,tttt][data]
    //      i - internal data tied to type
    //      t - external type to read
    //
    //  x -> 1 = special type
    //       [1_pa,tttt]
    //
    //      a -> array
    //           [1_01,tttt][length][data]
    //
    //      p -> inlined pointer
    //           [1_10,tttt][meta][0lll,0100][ref]
    //           where:
    //             meta: metadata bytes dependent on type to know which store to point into
    //                   EXTERNAL_TYPE_*_VECTOR -> [____,dddd | dddd,dddd] :: vector store
    //                       d -> vector (dimensions - 1) as 12 bits of raw short
    //                   default -> [] :: big property store
    //                l: length encoding for the subsequent pointer reference
    //              ref: 0-8 bytes for the pointer long reference
    //
    //      t - type

    private static final byte EXTERNAL_TYPE_BOOL = 0;
    private static final byte EXTERNAL_TYPE_BYTE = 1;
    private static final byte EXTERNAL_TYPE_SHORT = 2;
    private static final byte EXTERNAL_TYPE_INT = 3;
    private static final byte EXTERNAL_TYPE_LONG = 4;
    private static final byte EXTERNAL_TYPE_FLOAT = 5;
    private static final byte EXTERNAL_TYPE_DOUBLE = 6;
    private static final byte EXTERNAL_TYPE_STRING = 7;
    private static final byte EXTERNAL_TYPE_CHAR = 8;
    private static final byte EXTERNAL_TYPE_ZONED_DATE_TIME = 9;
    private static final byte EXTERNAL_TYPE_LOCAL_DATE_TIME = 10;
    private static final byte EXTERNAL_TYPE_DATE = 11;
    private static final byte EXTERNAL_TYPE_ZONED_TIME = 12;
    private static final byte EXTERNAL_TYPE_LOCAL_TIME = 13;
    private static final byte EXTERNAL_TYPE_DURATION = 14;

    // An external type with this ID means that the type is in the next byte
    @VisibleForTesting
    static final byte EXTERNAL_TYPE_RESERVED = 15;

    private static final byte EXTERNAL_TYPE_POINT = 16;
    private static final byte EXTERNAL_TYPE_NULL = 17;
    private static final byte EXTERNAL_TYPE_INT8_VECTOR = 18;
    private static final byte EXTERNAL_TYPE_INT16_VECTOR = 19;
    private static final byte EXTERNAL_TYPE_INT32_VECTOR = 20;
    private static final byte EXTERNAL_TYPE_INT64_VECTOR = 21;
    private static final byte EXTERNAL_TYPE_FLOAT32_VECTOR = 22;
    private static final byte EXTERNAL_TYPE_FLOAT64_VECTOR = 23;
    private static final byte EXTERNAL_TYPE_UUID = 24;
    static final byte EXTERNAL_TYPE_VECTOR_ARRAY = 25;
    private static final byte EXTERNAL_TYPE_FLOAT16_VECTOR = 26;
    private static final byte EXTERNAL_TYPE_BFLOAT16_VECTOR = 27;
    // ... there's extensibility up to type ID 255

    private static final short SPECIAL_TYPE = 0x80;
    private static final short SPECIAL_TYPE_POINTER = 0x20;
    private static final short SPECIAL_TYPE_ARRAY = 0x10;

    public static final String POINTER_VALUE_TYPE = "Pointer";

    /**
     * If not provided then assuming a setup of all various stores e.g. big/vector
     * and limits around inlining of values. If provided this format is essentially flat, i.e. not assuming
     * external stores, and there's not really a concept of inlining and all values have type headers.
     */
    public static final int FORMAT_FLAG_STANDALONE = 0x1;
    /**
     * Flag for skipping trying to encode strings into the short-string encoding. The encoded strings will always
     * use the utf-8 encoding, but will otherwise be compatible and able to read short-string encoded strings.
     */
    public static final int FORMAT_FLAG_SKIP_SHORT_STRING_ENCODING = 0x2;

    private final Bits bits;
    private final long ownerId;
    private final EntityType ownerType;
    private final VersionCustomizations versionCustomizations;
    private final boolean standaloneMode;
    private final boolean skipShortStringEncoding;
    private BlockWriter writer;
    private int currentArrayElementsLeft = -1;
    private int nestedPropertyCount;
    private final byte[] shortStringScratch = new byte[PropertyCodec.MAX_SHORTSTRING_LENGTH];
    private final WorstCaseSizeEstimator worstCaseSizeEstimator;
    private final BestCaseSizeEstimator bestCaseSizeEstimator;

    boolean isArray;
    /**
     * The currently (or last used) external type. Used to throw exceptions
     * for heterogeneous arrays.
     */
    byte externalType = -1;

    byte arrayExternalType = -1;

    public PropertyValueFormat(long ownerId, EntityType ownerType, VersionCustomizations versionCustomizations) {
        this(ownerId, ownerType, versionCustomizations, 0);
    }

    /**
     * @param ownerId ID of owner to put into external values (big/vector)
     * @param ownerType type of owner to put into external values (big/vector)
     * @param flags various flags for changing behaviour of this format.
     */
    public PropertyValueFormat(
            long ownerId, EntityType ownerType, VersionCustomizations versionCustomizations, int flags) {
        this.ownerId = ownerId;
        this.ownerType = ownerType;
        this.versionCustomizations = versionCustomizations;
        this.standaloneMode = (flags & FORMAT_FLAG_STANDALONE) != 0;
        this.skipShortStringEncoding = (flags & FORMAT_FLAG_SKIP_SHORT_STRING_ENCODING) != 0;
        this.bits = new Bits();
        this.worstCaseSizeEstimator = new WorstCaseSizeEstimator(standaloneMode);
        this.bestCaseSizeEstimator = new BestCaseSizeEstimator(standaloneMode, skipShortStringEncoding);
    }

    public static PropertyValueFormat standaloneFormat(VersionCustomizations versionCustomizations) {
        return new PropertyValueFormat(-1, null, versionCustomizations, FORMAT_FLAG_STANDALONE);
    }

    /** The external type of the value last written. Only meaningful straight after a value has been written. */
    public byte lastExternalType() {
        return externalType;
    }

    /** @see #lastExternalType() */
    public boolean lastWasArray() {
        return isArray;
    }

    /** @see #lastExternalType() */
    public boolean lastWasVector() {
        return isAnyVectorType(externalType);
    }

    public long worstCaseSize(Value v) {
        // This could be improved if we do something smart with Values API
        worstCaseSizeEstimator.reset();
        v.writeTo(worstCaseSizeEstimator);
        return worstCaseSizeEstimator.size;
    }

    long bestCaseSize(Value v) {
        bestCaseSizeEstimator.reset();
        // This could be improved if we do something smart with Values API
        v.writeTo(bestCaseSizeEstimator);
        return bestCaseSizeEstimator.size;
    }

    boolean neverInline(Value v) {
        return v.valueGroup().category() == ValueCategory.VECTOR;
    }

    // Sets writer and resets the last written type information
    public void prepare(BlockWriter writer) {
        this.writer = writer;
        this.isArray = false;
        this.externalType = -1;
        this.arrayExternalType = -1;
        this.nestedPropertyCount = 0;
    }

    static byte externalType(int expandedTypeBits) {
        return (byte) (expandedTypeBits & 0xFF);
    }

    @Override
    public void writeNull() throws IllegalArgumentException {
        beginWriteProperty(EXTERNAL_TYPE_NULL);
        writeOneOrTwoByteHeader(writer, EXTERNAL_TYPE_NULL, 0);
        endWriteProperty();
    }

    protected void beginWriteProperty(byte externalType) {
        if (nestedPropertyCount++ == 0 && isArray) {
            if (!arrayTypeMatches(externalType)) {
                throw new UnsupportedOperationException(
                        "Array type mismatch. Got " + externalType + " want " + this.externalType);
            }
            if (--currentArrayElementsLeft < 0) {
                throw new IndexOutOfBoundsException("Too many elements in array");
            }
        }
        this.externalType = externalType;
    }

    /**
     * Slightly more complicated than just equaling external type, since vector array type can mix vector types.
     */
    private boolean arrayTypeMatches(byte externalType) {
        if (arrayExternalType == externalType) {
            return true;
        }
        return arrayExternalType == EXTERNAL_TYPE_VECTOR_ARRAY && isAnyVectorType(externalType);
    }

    public static boolean isAnyVectorType(byte externalType) {
        return externalType == EXTERNAL_TYPE_INT8_VECTOR
                || externalType == EXTERNAL_TYPE_INT16_VECTOR
                || externalType == EXTERNAL_TYPE_INT32_VECTOR
                || externalType == EXTERNAL_TYPE_INT64_VECTOR
                || externalType == EXTERNAL_TYPE_FLOAT16_VECTOR
                || externalType == EXTERNAL_TYPE_BFLOAT16_VECTOR
                || externalType == EXTERNAL_TYPE_FLOAT32_VECTOR
                || externalType == EXTERNAL_TYPE_FLOAT64_VECTOR;
    }

    private void endWriteProperty() {
        nestedPropertyCount--;
        assert nestedPropertyCount >= 0;
    }

    @Override
    public void beginArray(int size, ArrayType arrayType) {
        assert !isArray;
        arrayExternalType = getExternalType(arrayType);
        externalType = arrayExternalType;
        isArray = true;
        currentArrayElementsLeft = size;
        bits.reset();

        writeOneOrTwoByteHeader(writer, externalType, SPECIAL_TYPE | SPECIAL_TYPE_ARRAY);
        PropertyCodec.writeTypedInteger(EXTERNAL_TYPE_INT, size, writer);
    }

    /**
     * Looks at {@code externalType} and writes a simpler 1B header if < {@link #EXTERNAL_TYPE_RESERVED},
     * otherwise a more complex 2B header if > {@link #EXTERNAL_TYPE_RESERVED}.
     * <pre>
     * 1B header: [ffff,tttt]
     * 2B header: [ffff,1111][tttt,tttt]
     * f: flags, like "special type", "array" or "pointer"
     * t: external type
     * </pre>
     */
    static void writeOneOrTwoByteHeader(BlockWriter writer, byte externalType, int additionalFirstHeaderByteFlags) {
        assert externalType != EXTERNAL_TYPE_RESERVED;
        if ((externalType & 0xFF) < EXTERNAL_TYPE_RESERVED) {
            // Simple case, only 1 byte header
            writer.put((byte) (externalType | additionalFirstHeaderByteFlags));
        } else {
            // Large-type case, 2 bytes header
            writer.put((byte) (EXTERNAL_TYPE_RESERVED | additionalFirstHeaderByteFlags));
            writer.put(externalType);
        }
    }

    @Override
    public void endArray() {
        assert isArray;
        if (currentArrayElementsLeft != 0) {
            throw new IllegalStateException("Did not fill array with data");
        }

        bits.flush(writer);
        currentArrayElementsLeft = -1;
    }

    @Override
    public void writeByteArray(byte[] value) {
        beginArray(value.length, ArrayType.BYTE);
        writer.put(value);
        currentArrayElementsLeft = 0;
        endArray();
    }

    @Override
    public void writeFloatingPoint(float value) {
        beginWriteProperty(EXTERNAL_TYPE_FLOAT);
        PropertyCodec.writeTypedFloat(EXTERNAL_TYPE_FLOAT, value, writer);
        endWriteProperty();
    }

    @Override
    public void writeFloatingPoint(double value) {
        beginWriteProperty(EXTERNAL_TYPE_DOUBLE);
        PropertyCodec.writeTypedDouble(EXTERNAL_TYPE_DOUBLE, value, writer);
        endWriteProperty();
    }

    @Override
    public void writePoint(CoordinateReferenceSystem crs, double[] coordinate) {
        beginWriteProperty(EXTERNAL_TYPE_POINT);
        bits.reset();
        PropertyCodec.writePoint(EXTERNAL_TYPE_POINT, crs, coordinate, bits, writer);
        endWriteProperty();
    }

    @Override
    public void writeDuration(long months, long days, long seconds, int nanos) {
        beginWriteProperty(EXTERNAL_TYPE_DURATION);
        bits.reset();
        PropertyCodec.writeDuration(EXTERNAL_TYPE_DURATION, months, days, seconds, nanos, bits, writer);
        endWriteProperty();
    }

    @Override
    protected void writeDate(long epochDay) {
        beginWriteProperty(EXTERNAL_TYPE_DATE);
        assert BitStream.numberOfBytesForLong(epochDay) <= 5 : "Largest epocDay is 365241780471 (or -365243219162)";
        PropertyCodec.writeTypedLong(EXTERNAL_TYPE_DATE, epochDay, writer);
        endWriteProperty();
    }

    @Override
    protected void writeLocalTime(long nanoOfDay) {
        beginWriteProperty(EXTERNAL_TYPE_LOCAL_TIME);
        assert BitStream.numberOfBytesForLong(nanoOfDay) <= 6 : "Largest nanoOfDay is 86399999999999";

        PropertyCodec.writeTypedLong(EXTERNAL_TYPE_LOCAL_TIME, nanoOfDay, writer);
        endWriteProperty();
    }

    @Override
    protected void writeTime(long nanosOfDayUTC, int offsetSeconds) {
        beginWriteProperty(EXTERNAL_TYPE_ZONED_TIME);
        assert BitStream.numberOfBytesForLong(offsetSeconds) <= 3 : "Largest possible offset is ±18h (±64800s)";
        PropertyCodec.writeTypedLong(EXTERNAL_TYPE_ZONED_TIME, nanosOfDayUTC, writer);
        PropertyCodec.writeTypedInteger(EXTERNAL_TYPE_INT, offsetSeconds, writer);
        endWriteProperty();
    }

    /**
     * In the normal case vector types cannot be inlined and will therefore not need type inlined type information
     * as this information will exist in the point to the vector value in the appropriate vector store.
     * However, if using this format for a more flat codec (no external stores) then this type information
     * will need to be there and this method writes that vector value type information that's otherwise left out.
     * @param dimensions the number of dimensions this vector value will have.
     */
    private void maybeWriteVectorTypeHeader(int dimensions) {
        if (standaloneMode) {
            writeOneOrTwoByteHeader(writer, externalType, 0);
            writer.putShort((short) (dimensions - 1));
        }
    }

    @Override
    public void writeInt8Vector(byte[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_INT8_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        writer.put(values);
        endWriteProperty();
    }

    private static Value readInt8Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final byte[] coordinates = new byte[dimensions];
        reader.get(coordinates);
        return Values.int8Vector(coordinates);
    }

    @Override
    public void writeInt16Vector(short[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_INT16_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        for (short s : values) {
            writer.putShort(s);
        }
        endWriteProperty();
    }

    private static Value readInt16Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final short[] coordinates = new short[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = reader.getShort();
        }
        return Values.int16Vector(coordinates);
    }

    @Override
    public void writeInt32Vector(int[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_INT32_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        for (int i : values) {
            writer.putInt(i);
        }
        endWriteProperty();
    }

    private static Value readInt32Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final int[] coordinates = new int[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = reader.getInt();
        }
        return Values.int32Vector(coordinates);
    }

    @Override
    public void writeInt64Vector(long[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_INT64_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        for (long l : values) {
            writer.putLong(l);
        }
        endWriteProperty();
    }

    private static Value readInt64Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final long[] coordinates = new long[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = reader.getLong();
        }
        return Values.int64Vector(coordinates);
    }

    @Override
    public void writeFloat16Vector(Float16Format format, short[] values) throws RuntimeException {
        if (!versionCustomizations.supportsFloat16VectorValueType()) {
            throw new UnsupportedOperationException(
                    "Cannot write %s value type in current version. Required version for operation is %s."
                            .formatted(Float16Vector.TYPE_NAME, KernelVersion.VERSION_FLOAT16_VECTOR_VALUE_INTRODUCED));
        }

        validateVectorDimensions(values.length);
        byte externalType =
                switch (format) {
                    case FLOAT16 -> EXTERNAL_TYPE_FLOAT16_VECTOR;
                    case BFLOAT16 -> EXTERNAL_TYPE_BFLOAT16_VECTOR;
                };
        beginWriteProperty(externalType);
        maybeWriteVectorTypeHeader(values.length);
        for (short v : values) {
            writer.putShort(v);
        }
        endWriteProperty();
    }

    @Override
    public void writeFloat32Vector(float[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_FLOAT32_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        for (float f : values) {
            // Why are we not using `PropertyCodec.writeTypedFloat(EXTERNAL_TYPE_FLOAT, f, buffer)`?
            // writeTypedFloat writes an extra byte for the type. We already have the type in the vector's header.
            // writeTypedFloat tries to compress the float by viewing it as a long. But both for random and small
            // numbers, the amount of floats that can get compressed is negligible.

            // We use floatToIntBits, because PageCursor does not have the ability to read floats.
            // If we'd write floats here, we would need to implement that.
            writer.putInt(Float.floatToIntBits(f));
        }
        endWriteProperty();
    }

    private static Value readFloat16Vector(BlockReader reader, int dimensions, Float16Format format) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final short[] coordinates = new short[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = reader.getShort();
        }

        // Trust that the vector that we receive is finite (since we serialized it).
        return Values.uncheckedFloat16Vector(format, coordinates);
    }

    private static Value readFloat32Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final float[] coordinates = new float[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = Float.intBitsToFloat(reader.getInt());
        }

        // Trust that the vector that we receive is finite (since we serialized it).
        return Values.uncheckedFloat32Vector(coordinates);
    }

    @Override
    public void writeFloat64Vector(double[] values) throws RuntimeException {
        validateVectorDimensions(values.length);
        beginWriteProperty(EXTERNAL_TYPE_FLOAT64_VECTOR);
        maybeWriteVectorTypeHeader(values.length);
        for (double d : values) {
            // Why are we not using `PropertyCodec.writeTypedDouble(EXTERNAL_TYPE_DOUBLE, d, buffer)`?
            // writeTypedDouble writes an extra byte for the type. We already have the type in the vector's header.
            // writeTypedDouble tries to compress the double by viewing it as a long. But both for random and small
            // numbers, the amount of doubles that can get compressed is negligible.

            // We use doubleToLongBits, because PageCursor does not have the ability to read doubles.
            // If we'd write doubles here, we would need to implement that.
            writer.putLong(Double.doubleToLongBits(d));
        }
        endWriteProperty();
    }

    private static Value readFloat64Vector(BlockReader reader, int dimensions) {
        if (!validateVectorDimensions(dimensions, reader)) {
            return NO_VALUE;
        }

        final double[] coordinates = new double[dimensions];
        for (int i = 0; i < dimensions; i++) {
            coordinates[i] = Double.longBitsToDouble(reader.getLong());
        }
        // Trust that the vector that we receive is finite (since we serialized it).
        return Values.uncheckedFloat64Vector(coordinates);
    }

    static boolean validateVectorDimensions(int dimensions, BlockReader reader) {
        if (dimensions < MIN_VECTOR_DIMENSIONS || dimensions > MAX_VECTOR_DIMENSIONS) {
            reader.handleException("Invalid vector dimensions: " + dimensions);
            return false;
        }
        return true;
    }

    private static void validateVectorDimensions(int dimensions) {
        if (dimensions < MIN_VECTOR_DIMENSIONS || dimensions > MAX_VECTOR_DIMENSIONS) {
            throw new IllegalArgumentException("Invalid vector dimensions: " + dimensions);
        }
    }

    private static TimeValue readZonedTime(BlockReader reader, byte typeBits) {
        long nanosOfDayUTC = PropertyCodec.readTypedLong(typeBits, reader);
        int offsetSeconds = PropertyCodec.readTypedInteger(internalTypeBits(readTypeBits(reader)), reader);
        return TimeValue.time(nanosOfDayUTC, zoneOffsetOfTotalSeconds(offsetSeconds));
    }

    /**
     * Reads the value header which consists of the type and whether the value is pointer/array.
     * In some cases two bytes are read. Regardless the returned int consists of:
     * <pre>
     * [0iii,____][tttt,tttt]
     * </pre>
     *
     * @param reader to read from.
     * @return type bits (the header of the value)
     */
    static int readTypeBits(BlockReader reader) {
        var firstByte = reader.get();
        var firstByteExternalType = firstByte & 0x0F;
        var internalTypeBits = (firstByte & 0xF0) << Byte.SIZE;
        var externalTypeBits = firstByteExternalType == EXTERNAL_TYPE_RESERVED ? reader.get() & 0xFF : firstByte & 0x0F;
        return internalTypeBits | externalTypeBits;
    }

    @Override
    protected void writeLocalDateTime(long epochSeconds, int nanos) {
        beginWriteProperty(EXTERNAL_TYPE_LOCAL_DATE_TIME);
        PropertyCodec.writeLocalDateTime(EXTERNAL_TYPE_LOCAL_DATE_TIME, epochSeconds, nanos, writer);
        endWriteProperty();
    }

    @Override
    protected void writeDateTime(long epochSecondUTC, int nano, int offsetSeconds) {
        beginWriteProperty(EXTERNAL_TYPE_ZONED_DATE_TIME);
        PropertyCodec.writeDateTime(EXTERNAL_TYPE_ZONED_DATE_TIME, epochSecondUTC, nano, offsetSeconds, writer);
        endWriteProperty();
    }

    @Override
    protected void writeDateTime(long epochSecondUTC, int nano, String zoneName) {
        beginWriteProperty(EXTERNAL_TYPE_ZONED_DATE_TIME);
        PropertyCodec.writeDateTime(EXTERNAL_TYPE_ZONED_DATE_TIME, epochSecondUTC, nano, zoneName, writer);
        endWriteProperty();
    }

    @Override
    public void writeBoolean(boolean value) throws RuntimeException {
        beginWriteProperty(EXTERNAL_TYPE_BOOL);
        PropertyCodec.writeTypedBoolean(EXTERNAL_TYPE_BOOL, value, writer);
        endWriteProperty();
    }

    @Override
    public void writeInteger(byte value) throws RuntimeException {
        beginWriteProperty(EXTERNAL_TYPE_BYTE);
        if (!isArray) {
            writer.put(EXTERNAL_TYPE_BYTE);
        }
        writer.put(value);
        endWriteProperty();
    }

    @Override
    public void writeInteger(short value) throws RuntimeException {
        beginWriteProperty(EXTERNAL_TYPE_SHORT);
        if (isArray) {
            BitStream.writeShort(value, bits, writer);
        } else {
            PropertyCodec.writeTypedShort(EXTERNAL_TYPE_SHORT, value, writer);
        }
        endWriteProperty();
    }

    @Override
    public void writeInteger(int value) {
        beginWriteProperty(EXTERNAL_TYPE_INT);
        if (isArray) {
            BitStream.writeInteger(value, bits, writer);
        } else {
            PropertyCodec.writeTypedInteger(EXTERNAL_TYPE_INT, value, writer);
        }
        endWriteProperty();
    }

    @Override
    public void writeInteger(long value) {
        beginWriteProperty(EXTERNAL_TYPE_LONG);
        if (isArray) {
            BitStream.writeLong(value, bits, writer);
        } else {
            PropertyCodec.writeTypedLong(EXTERNAL_TYPE_LONG, value, writer);
        }
        endWriteProperty();
    }

    @Override
    public void writeString(String value) {
        encodeString(value);
    }

    @Override
    public void writeUTF8(byte[] utf8, int offset, int length) throws RuntimeException {
        encodeString(utf8, offset, length);
    }

    protected void encodeString(String value) {
        beginWriteProperty(EXTERNAL_TYPE_STRING);
        if (skipShortStringEncoding) {
            byte[] bytes = UTF8.encode(value);
            PropertyCodec.writeUtf8String(EXTERNAL_TYPE_STRING, bytes, 0, bytes.length, writer);
        } else {
            PropertyCodec.writeString(EXTERNAL_TYPE_STRING, value, shortStringScratch, writer);
        }
        endWriteProperty();
    }

    protected void encodeString(byte[] utf8, int offset, int length) {
        beginWriteProperty(EXTERNAL_TYPE_STRING);
        if (skipShortStringEncoding) {
            PropertyCodec.writeUtf8String(EXTERNAL_TYPE_STRING, utf8, offset, length, writer);
        } else {
            PropertyCodec.writeString(EXTERNAL_TYPE_STRING, utf8, offset, length, shortStringScratch, writer);
        }
        endWriteProperty();
    }

    @Override
    public void writePointer(byte externalType, boolean isArray, long pointer, byte... metadata) {
        writePointer(externalType, isArray, pointer, writer, metadata);
    }

    private static void writePointer(
            byte externalType, boolean isArray, long pointer, BlockWriter writer, byte... metadata) {
        int additionalFirstHeaderByteFlags = SPECIAL_TYPE | SPECIAL_TYPE_POINTER;
        if (isArray) {
            additionalFirstHeaderByteFlags |= SPECIAL_TYPE_ARRAY;
        }
        writeOneOrTwoByteHeader(writer, externalType, additionalFirstHeaderByteFlags);
        if (metadata != null && metadata.length > 0) {
            writer.put(metadata);
        }
        PropertyCodec.writeTypedLong(EXTERNAL_TYPE_LONG, pointer, writer);
    }

    /** Writes the pointer to a vector held in the vector store at record {@code id}. */
    public void writeVectorPointer(byte externalType, int dimensions, long id) {
        if (!isAnyVectorType(externalType)) {
            throw new IllegalArgumentException("Not a vector type: " + externalType);
        }
        writePointer(externalType, false, id, writer, VectorWritePointerValue.getMetadataArray(dimensions));
    }

    @Override
    public void writeUUID(long msb, long lsb) throws RuntimeException {
        if (!versionCustomizations.supportsUUIDValueType()) {
            throw new UnsupportedOperationException(
                    "Cannot write %s value type in current version. Required version for operation is %s."
                            .formatted(UUIDValue.TYPE_NAME, KernelVersion.VERSION_UUID_VALUE_INTRODUCED));
        }
        beginWriteProperty(EXTERNAL_TYPE_UUID);
        PropertyCodec.writeUUID(EXTERNAL_TYPE_UUID, msb, lsb, writer);
        endWriteProperty();
    }

    @Override
    public void writeVectorPointerArray(VectorRecordId[] ids) {
        if (!versionCustomizations.supportsVectorArrayValueType()) {
            throw new UnsupportedOperationException(
                    "Cannot write %s value type in current version. Required version for operation is %s."
                            .formatted(VectorArray.TYPE_NAME, KernelVersion.VERSION_VECTOR_ARRAY_VALUE_INTRODUCED));
        }
        beginWriteProperty(EXTERNAL_TYPE_VECTOR_ARRAY);
        PropertyCodec.writeVectorPointerArray(EXTERNAL_TYPE_VECTOR_ARRAY, ids, writer);
        endWriteProperty();
    }

    // Initializes a pointer from the last serialized

    @VisibleForTesting
    BigPropertyWritePointerValue createBigPropertyPointer(long pointer) {
        return BigPropertyWritePointerValue.from(ownerId, ownerType, externalType, isArray, pointer);
    }

    @VisibleForTesting
    VectorWritePointerValue createVectorPropertyPointer(long pointer, int dimensions) {
        return VectorWritePointerValue.from(ownerId, ownerType, externalType, dimensions, pointer);
    }

    WritePointerValue createPointerForStore(NonInlineValueStore store, long pointer) {
        return switch (store) {
            case final VectorStore vectorStore ->
                createVectorPropertyPointer(pointer, vectorStore.idType().dimensions());
            case final BigPropertyValueStore ignored -> createBigPropertyPointer(pointer);
        };
    }

    @Override
    public void writeString(char value) {
        beginWriteProperty(EXTERNAL_TYPE_CHAR);
        if (!isArray) {
            writer.put(EXTERNAL_TYPE_CHAR);
        }
        writer.putChar(value);
        endWriteProperty();
    }

    private static boolean isSpecialType(int expandedTypeBits) {
        return (internalTypeBits(expandedTypeBits) & SPECIAL_TYPE) != 0;
    }

    static boolean isArrayType(int expandedTypeBits) {
        return isSpecialType(expandedTypeBits) && (internalTypeBits(expandedTypeBits) & SPECIAL_TYPE_ARRAY) != 0;
    }

    static boolean isPointerType(int expandedTypeBits) {
        return isSpecialType(expandedTypeBits) && (internalTypeBits(expandedTypeBits) & SPECIAL_TYPE_POINTER) != 0;
    }

    public static Value read(
            BlockReader reader,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        return read(NULL, null, reader, bigValueReader, vectorValueReaders, storeCursors, reusedBuffer, false);
    }

    public static Value read(
            long ownerId,
            EntityType ownerType,
            BlockReader reader,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        return read(ownerId, ownerType, reader, bigValueReader, vectorValueReaders, storeCursors, reusedBuffer, false);
    }

    /**
     * Reading a value that was written in "standalone" mode requires no external stores of any kind -
     * all that is required is the reader to read from.
     * @return the next {@link Value} found in the {@code reader}. The value should have been written in standalone
     * mode.
     */
    public static Value readStandalone(BlockReader reader) {
        return read(NULL, null, reader, null, null, null, null, true);
    }

    private static Value read(
            long ownerId,
            EntityType ownerType,
            BlockReader reader,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer,
            boolean standaloneMode) {
        var expandedTypeBits = readTypeBits(reader);

        if (!isSpecialType(expandedTypeBits)) {
            return readSingleValue(
                    ownerId, ownerType, expandedTypeBits, reader, !standaloneMode, vectorValueReaders, storeCursors);
        }

        if (isPointerType(expandedTypeBits)) {
            return readPointer(
                    ownerId,
                    ownerType,
                    expandedTypeBits,
                    reader,
                    bigValueReader,
                    vectorValueReaders,
                    storeCursors,
                    reusedBuffer);
        }

        if (isArrayType(expandedTypeBits)) {
            return readArray(
                    ownerId,
                    ownerType,
                    externalType(expandedTypeBits),
                    reader,
                    !standaloneMode,
                    vectorValueReaders,
                    storeCursors);
        }

        throw new IllegalArgumentException("Unknown special type");
    }

    /**
     * This method makes sure to leave the position of {@code reader} unchanged.
     *
     * @return the {@link ValidityCheckPointer}, if this is a pointer and reading is possible (non-dirty). {@code null}, otherwise.
     */
    public static ValidityCheckPointer getPointer(
            long ownerId,
            EntityType ownerType,
            ReadBuffer reader,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        var pos = reader.position();
        try {
            if (!isReadPointerValue(reader)) {
                return null;
            }

            final var maybePointer =
                    read(ownerId, ownerType, reader, bigValueReader, vectorValueReaders, storeCursors, reusedBuffer);
            if (maybePointer instanceof final ReadPointerValue pointer) {
                return pointer;
            }
        } finally {
            reader.position(pos);
        }

        return null;
    }

    public static Value ensureEagerlyRead(Value value, MemoryTracker memoryTracker) {
        if (value instanceof final ReadPointerValue pointer) {
            Value resolved = pointer.value(memoryTracker);
            if (resolved instanceof ReadPointerValue secondIndirection) {
                // This is the case of VectorArray that wasn't inlined, but had to go to the big values store
                return secondIndirection.value(memoryTracker);
            }
            return resolved;
        }
        return value;
    }

    private static Value readPointer(
            long ownerId,
            EntityType ownerType,
            int pointedExpandedTypeBits,
            BlockReader reader,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        final byte externalType = externalType(pointedExpandedTypeBits);
        return switch (externalType) {
            case EXTERNAL_TYPE_INT8_VECTOR,
                    EXTERNAL_TYPE_INT16_VECTOR,
                    EXTERNAL_TYPE_INT32_VECTOR,
                    EXTERNAL_TYPE_INT64_VECTOR,
                    EXTERNAL_TYPE_FLOAT16_VECTOR,
                    EXTERNAL_TYPE_BFLOAT16_VECTOR,
                    EXTERNAL_TYPE_FLOAT32_VECTOR,
                    EXTERNAL_TYPE_FLOAT64_VECTOR ->
                VectorReadPointerValue.from(ownerId, ownerType, externalType, reader, vectorValueReaders, storeCursors);
            default ->
                BigPropertyReadPointerValue.from(
                        ownerId,
                        ownerType,
                        externalType,
                        isArrayType(pointedExpandedTypeBits),
                        reader,
                        bigValueReader,
                        vectorValueReaders,
                        storeCursors,
                        reusedBuffer);
        };
    }

    private static boolean validateRawReadPointer(int expandedTypeBits, BlockReader reader) {
        if (isSpecialType(expandedTypeBits) || externalType(expandedTypeBits) != EXTERNAL_TYPE_LONG) {
            reader.handleException("Should be a pointer(long)");
            return false;
        }
        return true;
    }

    private static long rawReadPointer(int expandedTypeBits, BlockReader reader) {
        return PropertyCodec.readTypedLong(internalTypeBits(expandedTypeBits), reader);
    }

    static boolean valuesAreEqual(BlockReader reader, int size, BlockReader otherReader, int otherSize) {
        // All values are considered not equal if they differ with a simple binary check. In the future
        // this might change for some types (like pointer).
        if (size != otherSize) {
            return false;
        }

        for (int i = 0; i < size; i++) {
            if (reader.get() != otherReader.get()) {
                return false;
            }
        }

        return true;
    }

    /**
     * This method makes sure to leave the position of {@code buffer} unchanged.
     */
    public static boolean isPointerValue(ReadBuffer buffer) {
        var pos = buffer.position();
        try {
            return isPointerType(readTypeBits(buffer));
        } finally {
            buffer.position(pos);
        }
    }

    /**
     * Will return {@code true} if {@link #isPointerValue(ReadBuffer)} returns {@code true} OR if
     * the external type at this position is {@link #EXTERNAL_TYPE_VECTOR_ARRAY}.
     * A vector array (i.e. vector pointer array, in non-standalone mode) has its own indirection of
     * vector ID --> vector and will therefor also be read as a {@link ReadPointerValue},
     * but this value isn't a {@link #SPECIAL_TYPE_POINTER}.
     * <p>
     * This method makes sure to leave the position of {@code buffer} unchanged.
     */
    public static boolean isReadPointerValue(ReadBuffer buffer) {
        var pos = buffer.position();
        try {
            int expandedTypeBits = readTypeBits(buffer);
            return isPointerType(expandedTypeBits) || externalType(expandedTypeBits) == EXTERNAL_TYPE_VECTOR_ARRAY;
        } finally {
            buffer.position(pos);
        }
    }

    private static Value readArray(
            long ownerId,
            EntityType ownerType,
            byte externalType,
            BlockReader reader,
            boolean inlined,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors) {
        // Read length of the array
        var lengthExpandedTypeBits = readTypeBits(reader);
        if (externalType(lengthExpandedTypeBits) != EXTERNAL_TYPE_INT) {
            reader.handleException("Array length should be an int");
            return NO_VALUE;
        }
        int length = PropertyCodec.readTypedInteger(internalTypeBits(lengthExpandedTypeBits), reader);
        // Validate the length
        if (length < 0) {
            reader.handleException("Negative array length:" + length);
            return NO_VALUE;
        }
        if (length > 1000) {
            // Use a sane size of biggest possible value for the array to make sure that
            // do not happen to allocate insane arrays when reading stale page cache data.
            //
            // Big arrays will be read through the PointerValue read so they will not be
            // affected by this value.
            if (reader.isUnsafe()) {
                reader.handleException("Invalid size for array: " + length);
                return NO_VALUE;
            }
            if (inlined) {
                throw new IllegalStateException("Unreasonable inlined array length " + length);
            }

            if (!reader.canRead(length / Byte.SIZE)) {
                // At most 1 property per bit, which is more than most types. But this check does not need to be exact,
                // just guard for unreasonable large allocations due to corruption
                throw new IllegalStateException("Too long array of length:" + length);
            }
        }
        // Read the array
        if (externalType == EXTERNAL_TYPE_BYTE) {
            byte[] data = new byte[length];
            reader.get(data);
            return Values.byteArray(data);
        } else if (externalType == EXTERNAL_TYPE_CHAR) {
            char[] data = new char[length];
            for (int i = 0; i < length; i++) {
                data[i] = reader.getChar();
            }
            return Values.charArray(data);
        } else if (externalType == EXTERNAL_TYPE_SHORT) {
            short[] data = new short[length];
            Bits bits = new Bits();
            for (int i = 0; i < length; i++) {
                data[i] = BitStream.readShort(bits, reader);
            }
            return Values.shortArray(data);
        } else if (externalType == EXTERNAL_TYPE_INT) {
            int[] data = new int[length];
            Bits bits = new Bits();
            for (int i = 0; i < length; i++) {
                data[i] = BitStream.readInteger(bits, reader);
            }
            return Values.intArray(data);
        } else if (externalType == EXTERNAL_TYPE_LONG) {
            long[] data = new long[length];
            Bits bits = new Bits();
            for (int i = 0; i < length; i++) {
                data[i] = BitStream.readLong(bits, reader);
            }
            return Values.longArray(data);
        }

        // This code is far from optimal, with a list value
        // that we immediately throw away. It should not be slower than the
        // code before this commit, though. Previously, we created
        // boxed arrays (in many cases), that we would unbox again
        // to create the ArrayValue.
        ListValueBuilder b = ListValueBuilder.newListBuilder(length);
        for (int i = 0; i < length; i++) {
            var expandedTypeBits = readTypeBits(reader);
            b.add(readSingleValue(
                    ownerId, ownerType, expandedTypeBits, reader, inlined, vectorValueReaders, storeCursors));
        }
        return b.build().toStorableArray();
    }

    private static Value readSingleValue(
            long ownerId,
            EntityType ownerType,
            int expandedTypeBits,
            BlockReader reader,
            boolean inlined,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors) {
        byte externalType = externalType(expandedTypeBits);
        byte internalTypeBits = internalTypeBits(expandedTypeBits);
        return switch (externalType) {
            case EXTERNAL_TYPE_BOOL -> Values.booleanValue(PropertyCodec.readTypedBoolean(internalTypeBits));
            case EXTERNAL_TYPE_BYTE -> Values.byteValue(reader.get());
            case EXTERNAL_TYPE_SHORT -> Values.shortValue(PropertyCodec.readTypedShort(internalTypeBits, reader));
            case EXTERNAL_TYPE_INT -> Values.intValue(PropertyCodec.readTypedInteger(internalTypeBits, reader));
            case EXTERNAL_TYPE_LONG -> Values.longValue(PropertyCodec.readTypedLong(internalTypeBits, reader));
            case EXTERNAL_TYPE_FLOAT -> Values.floatValue(PropertyCodec.readTypedFloat(internalTypeBits, reader));
            case EXTERNAL_TYPE_DOUBLE -> Values.doubleValue(PropertyCodec.readTypedDouble(internalTypeBits, reader));
            case EXTERNAL_TYPE_STRING -> PropertyCodec.readString(internalTypeBits, reader, inlined);
            case EXTERNAL_TYPE_CHAR -> Values.charValue(reader.getChar());
            case EXTERNAL_TYPE_ZONED_DATE_TIME -> PropertyCodec.readDateTime(internalTypeBits, reader);
            case EXTERNAL_TYPE_LOCAL_DATE_TIME -> PropertyCodec.readLocalDateTime(internalTypeBits, reader);
            case EXTERNAL_TYPE_DATE -> DateValue.epochDate(PropertyCodec.readTypedLong(internalTypeBits, reader));
            case EXTERNAL_TYPE_ZONED_TIME -> readZonedTime(reader, internalTypeBits);
            case EXTERNAL_TYPE_LOCAL_TIME ->
                LocalTimeValue.localTime(PropertyCodec.readTypedLong(internalTypeBits, reader));
            case EXTERNAL_TYPE_DURATION -> PropertyCodec.readDuration(internalTypeBits, new Bits(), reader);
            case EXTERNAL_TYPE_POINT -> PropertyCodec.readPoint(internalTypeBits, new Bits(), reader);
            case EXTERNAL_TYPE_INT8_VECTOR,
                    EXTERNAL_TYPE_INT16_VECTOR,
                    EXTERNAL_TYPE_INT32_VECTOR,
                    EXTERNAL_TYPE_INT64_VECTOR,
                    EXTERNAL_TYPE_FLOAT16_VECTOR,
                    EXTERNAL_TYPE_BFLOAT16_VECTOR,
                    EXTERNAL_TYPE_FLOAT32_VECTOR,
                    EXTERNAL_TYPE_FLOAT64_VECTOR -> {
                if (inlined) {
                    throw new IllegalStateException("Vector values (" + externalType + ") cannot be inlined.");
                } else {
                    yield readRawVector(coordinateType(externalType), 1 + (reader.getShort() & 0xFFFF), reader);
                }
            }
            case EXTERNAL_TYPE_UUID -> PropertyCodec.readUUID(reader);
            case EXTERNAL_TYPE_VECTOR_ARRAY -> {
                VectorRecordId[] ids = PropertyCodec.readVectorPointerArray(reader);
                yield new VectorPointerArrayReadValue(ids, ownerId, ownerType, vectorValueReaders, storeCursors);
            }
            case EXTERNAL_TYPE_NULL -> NO_VALUE;
            default ->
                throw new IllegalArgumentException(
                        "Unknown external type " + externalType + " from bits " + expandedTypeBits);
        };
    }

    static Value readRawVector(VectorStoreIdType idType, BlockReader reader) {
        return readRawVector(idType.coordinate(), idType.dimensions(), reader);
    }

    private static Value readRawVector(Vector.CoordinateType coordinateType, int dimensions, BlockReader reader) {
        return switch (coordinateType) {
            case INTEGER8 -> readInt8Vector(reader, dimensions);
            case INTEGER16 -> readInt16Vector(reader, dimensions);
            case INTEGER32 -> readInt32Vector(reader, dimensions);
            case INTEGER64 -> readInt64Vector(reader, dimensions);
            case FLOAT16 -> readFloat16Vector(reader, dimensions, Float16Format.FLOAT16);
            case BFLOAT16 -> readFloat16Vector(reader, dimensions, Float16Format.BFLOAT16);
            case FLOAT32 -> readFloat32Vector(reader, dimensions);
            case FLOAT64 -> readFloat64Vector(reader, dimensions);
        };
    }

    public static Vector.CoordinateType coordinateType(byte externalType) {
        return switch (externalType) {
            case EXTERNAL_TYPE_INT8_VECTOR -> Vector.CoordinateType.INTEGER8;
            case EXTERNAL_TYPE_INT16_VECTOR -> Vector.CoordinateType.INTEGER16;
            case EXTERNAL_TYPE_INT32_VECTOR -> Vector.CoordinateType.INTEGER32;
            case EXTERNAL_TYPE_INT64_VECTOR -> Vector.CoordinateType.INTEGER64;
            case EXTERNAL_TYPE_FLOAT16_VECTOR -> Vector.CoordinateType.FLOAT16;
            case EXTERNAL_TYPE_BFLOAT16_VECTOR -> Vector.CoordinateType.BFLOAT16;
            case EXTERNAL_TYPE_FLOAT32_VECTOR -> Vector.CoordinateType.FLOAT32;
            case EXTERNAL_TYPE_FLOAT64_VECTOR -> Vector.CoordinateType.FLOAT64;
            default -> throw new IllegalArgumentException("Unexpected external type: " + externalType);
        };
    }

    public static boolean isNoValue(ReadBuffer buffer) {
        final int initial = buffer.position();
        final int expandedTypeBits = readTypeBits(buffer);
        buffer.position(initial);
        final byte externalType = externalType(expandedTypeBits);
        return externalType == EXTERNAL_TYPE_NULL;
    }

    /**
     * This takes expandedTypeBits, which is an in-memory representation of the 1-or-2B-on-disk header
     * and returns the internal bits that is custom for each type, i.e:
     * <pre>
     * [0iii,____]
     * </pre>
     */
    private static byte internalTypeBits(int expandedTypeBits) {
        return (byte) ((expandedTypeBits >> Byte.SIZE) & 0xF0);
    }

    private static byte getExternalType(ArrayType arrayType) {
        return switch (arrayType) {
            case BOOLEAN -> EXTERNAL_TYPE_BOOL;
            case BYTE -> EXTERNAL_TYPE_BYTE;
            case SHORT -> EXTERNAL_TYPE_SHORT;
            case INT -> EXTERNAL_TYPE_INT;
            case LONG -> EXTERNAL_TYPE_LONG;
            case FLOAT -> EXTERNAL_TYPE_FLOAT;
            case DOUBLE -> EXTERNAL_TYPE_DOUBLE;
            case STRING -> EXTERNAL_TYPE_STRING;
            case CHAR -> EXTERNAL_TYPE_CHAR;
            case ZONED_DATE_TIME -> EXTERNAL_TYPE_ZONED_DATE_TIME;
            case LOCAL_DATE_TIME -> EXTERNAL_TYPE_LOCAL_DATE_TIME;
            case DATE -> EXTERNAL_TYPE_DATE;
            case ZONED_TIME -> EXTERNAL_TYPE_ZONED_TIME;
            case LOCAL_TIME -> EXTERNAL_TYPE_LOCAL_TIME;
            case DURATION -> EXTERNAL_TYPE_DURATION;
            case POINT -> EXTERNAL_TYPE_POINT;
            case UUID -> EXTERNAL_TYPE_UUID;
            case VECTOR -> EXTERNAL_TYPE_VECTOR_ARRAY;
        };
    }

    private static int vectorHeaderSize(boolean standaloneMode) {
        // 2 Bytes from `writeOneOrTwoByteHeader`
        // 1 Short for the dimensions.
        return standaloneMode ? (2 + Short.BYTES) : 0;
    }

    public static class WorstCaseSizeEstimator implements ValueWriter<RuntimeException>, InternalTypesValueWriter {
        // Primitives
        private static final long SIZE_OF_BOOL = 1;
        private static final long SIZE_OF_BYTE = 2;
        private static final long SIZE_OF_CHAR = 2;
        private static final long SIZE_OF_DOUBLE = 9;
        private static final long SIZE_OF_FLOAT = 5;
        private static final long SIZE_OF_INT = 5;
        private static final long SIZE_OF_LONG = 9;
        private static final long SIZE_OF_SHORT = 3;
        private static final long SIZE_OF_NULL = 2;

        // Composed
        private static final long SIZE_OF_DATE = 1 + 5; // Header + 5B long
        // 8 type bits, 2 control bits per component + worst case for 1 int and 3 longs.
        private static final long SIZE_OF_DURATION = 1 + 1 + 4 + (3 * 8);
        private static final long SIZE_OF_LOCAL_DATE_TIME = SIZE_OF_LONG + 4;
        private static final long SIZE_OF_LOCAL_TIME = 1 + 6; // Header + 6B long
        private static final long SIZE_OF_POINT = 2 + numBytes(2 + 16 + 3 * (2 + 64));
        private static final long SIZE_OF_ZONED_DATE_TIME = SIZE_OF_LOCAL_DATE_TIME + 5;
        private static final long SIZE_OF_ZONED_TIME = SIZE_OF_LONG + 4;
        private static final long SIZE_OF_UUID = 2 + Long.BYTES * 2;

        static final long SIZE_OF_RAW_POINTER = 2 + SIZE_OF_LONG;

        private final boolean standaloneMode;
        private long size;
        boolean isArray;

        public WorstCaseSizeEstimator(boolean standaloneMode) {
            this.standaloneMode = standaloneMode;
        }

        private static long numBytes(long numBits) {
            return ceilDiv(numBits, Byte.SIZE);
        }

        private static long getWorstCaseArraySize(int length, ArrayType arrayType) {
            // type header + typed integer of length (1 byte for length of length, then length itself)
            long size = 1L + 1L + BitStream.numberOfBytesForLong(length);
            return switch (arrayType) {
                case BOOLEAN -> size + (length * SIZE_OF_BOOL);
                case BYTE -> size + length;
                case SHORT ->
                    // 1 control bit + 16 bits data (worst case) per entry.
                    size + numBytes(length * (1L + Short.SIZE));
                case INT ->
                    // 2 control bits + 32 bits data (worst case) per entry.
                    size + numBytes(length * (2L + Integer.SIZE));
                case LONG ->
                    // 2 control bits + 64 bits data (worst case) per entry.
                    size + numBytes(length * (2L + Long.SIZE));
                case FLOAT -> size + (length * SIZE_OF_FLOAT);
                case DOUBLE -> size + (length * SIZE_OF_DOUBLE);
                case STRING ->
                    // Only include size of header, each string in array is estimated
                    size;
                case CHAR -> size + (length * SIZE_OF_CHAR);
                case ZONED_DATE_TIME -> size + (length * SIZE_OF_ZONED_DATE_TIME);
                case LOCAL_DATE_TIME -> size + (length * SIZE_OF_LOCAL_DATE_TIME);
                case DATE -> size + (length * SIZE_OF_DATE);
                case ZONED_TIME -> size + (length * SIZE_OF_ZONED_TIME);
                case LOCAL_TIME -> size + (length * SIZE_OF_LOCAL_TIME);
                case DURATION -> size + (length * SIZE_OF_DURATION);
                // All types below this point will have +1 for their extended header
                case POINT -> 1 + size + (length * SIZE_OF_POINT);
                case UUID -> 1 + size + (length * SIZE_OF_UUID);
                case VECTOR -> 1 + size + ((long) length * MAX_VECTOR_DIMENSIONS * Long.BYTES);
            };
        }

        @Override
        public void writeNull() {
            size += SIZE_OF_NULL;
        }

        @Override
        public void writeBoolean(boolean value) {
            if (!isArray) {
                size += SIZE_OF_BOOL;
            }
        }

        @Override
        public void writeInteger(byte value) {
            if (!isArray) {
                size += SIZE_OF_BYTE;
            }
        }

        @Override
        public void writeInteger(short value) {
            if (!isArray) {
                size += SIZE_OF_SHORT;
            }
        }

        @Override
        public void writeInteger(int value) {
            if (!isArray) {
                size += SIZE_OF_INT;
            }
        }

        @Override
        public void writeInteger(long value) {
            if (!isArray) {
                size += SIZE_OF_LONG;
            }
        }

        @Override
        public void writeFloatingPoint(float value) {
            if (!isArray) {
                size += SIZE_OF_FLOAT;
            }
        }

        @Override
        public void writeFloatingPoint(double value) {
            if (!isArray) {
                size += SIZE_OF_DOUBLE;
            }
        }

        @Override
        public void writeString(String value) {
            // The entire Unicode code point range is from U+0000 to U+10FFFF (21bit). The java char supports U+0000 to
            // U+FFFF. Anything above (supplementary characters) is split into surrogate pairs (2 chars). Each char
            // requiring at most 3B encoded in UTF8
            // https://www.unicode.org/reports/tr17/#CodeSpaces
            long worstCaseLength = value.length() * 3L;
            size += stringHeaderAndLengthSize(worstCaseLength) + worstCaseLength;
        }

        @Override
        public void writeUTF8(byte[] bytes, int offset, int length) {
            size += stringHeaderAndLengthSize(length) + length;
        }

        @Override
        public void writeString(char value) {
            if (!isArray) {
                size += 1L + SIZE_OF_CHAR;
            }
        }

        @Override
        public void beginArray(int size, ArrayType arrayType) {
            this.isArray = true;
            this.size += getWorstCaseArraySize(size, arrayType);
        }

        @Override
        public void endArray() {
            isArray = false;
        }

        @Override
        public void writeByteArray(byte[] value) {
            size += getWorstCaseArraySize(value.length, ArrayType.BYTE);
        }

        @Override
        public void writePoint(CoordinateReferenceSystem crs, double[] coordinate) {
            if (!isArray) {
                size += SIZE_OF_POINT;
            }
        }

        @Override
        public void writeDuration(long months, long days, long seconds, int nanos) {
            if (!isArray) {
                size += SIZE_OF_DURATION;
            }
        }

        @Override
        public void writeDate(LocalDate localDate) {
            if (!isArray) {
                size += SIZE_OF_DATE;
            }
        }

        @Override
        public void writeLocalTime(LocalTime localTime) {
            if (!isArray) {
                size += SIZE_OF_LOCAL_TIME;
            }
        }

        @Override
        public void writeTime(OffsetTime offsetTime) {
            if (!isArray) {
                size += SIZE_OF_ZONED_TIME;
            }
        }

        @Override
        public void writeLocalDateTime(LocalDateTime localDateTime) {
            if (!isArray) {
                size += SIZE_OF_LOCAL_DATE_TIME;
            }
        }

        @Override
        public void writeDateTime(ZonedDateTime zonedDateTime) {
            if (!isArray) {
                size += SIZE_OF_ZONED_DATE_TIME;
            }
        }

        @Override
        public void writePointer(byte externalType, boolean isArray, long pointer, byte... metadata) {
            if (!this.isArray) {
                size += metadata.length + SIZE_OF_RAW_POINTER;
            }
        }

        @Override
        public void writeInt8Vector(byte[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt8Vector(values.length);
            }
        }

        @Override
        public void writeInt16Vector(short[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt16Vector(values.length);
            }
        }

        @Override
        public void writeInt32Vector(int[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt32Vector(values.length);
            }
        }

        @Override
        public void writeInt64Vector(long[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt64Vector(values.length);
            }
        }

        @Override
        public void writeFloat16Vector(Float16Format format, short[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat16Vector(values.length);
            }
        }

        @Override
        public void writeFloat32Vector(float[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat32Vector(values.length);
            }
        }

        @Override
        public void writeFloat64Vector(double[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat64Vector(values.length);
            }
        }

        @Override
        public void writeUUID(long msb, long lsb) throws RuntimeException {
            if (!isArray) {
                size += SIZE_OF_UUID;
            }
        }

        @Override
        public void writeVectorPointerArray(VectorRecordId[] ids) {
            // For format, see PropertyCodec#writeVectorPointerArray
            size += 2
                    + Byte.BYTES
                    + Integer.BYTES
                    + (long) ids.length * (Byte.BYTES + Byte.BYTES + Short.BYTES + VByte.LONG_CODE_SIZES[3]);
        }

        public long size() {
            return size;
        }

        public void reset() {
            size = 0;
            isArray = false;
        }
    }

    public static class BestCaseSizeEstimator implements ValueWriter<RuntimeException>, InternalTypesValueWriter {
        // Primitives
        private static final long SIZE_OF_BOOL = 1;
        private static final long SIZE_OF_BYTE = 2;
        private static final long SIZE_OF_CHAR = 2;
        private static final long SIZE_OF_DOUBLE = 1;
        private static final long SIZE_OF_FLOAT = 1;
        private static final long SIZE_OF_INT = 1;
        private static final long SIZE_OF_LONG = 1;
        private static final long SIZE_OF_SHORT = 1;
        private static final long SIZE_OF_NULL = 2;
        private static final long SIZE_OF_POINTER = 2;

        // Composed
        private static final long SIZE_OF_DATE = SIZE_OF_LONG;
        private static final long SIZE_OF_DURATION = 2;
        private static final long SIZE_OF_LOCAL_DATE_TIME = 1 + Integer.BYTES;
        private static final long SIZE_OF_LOCAL_TIME = SIZE_OF_LONG;
        private static final long SIZE_OF_POINT = 2 + 3 + 2; // Header + code + coordinates
        private static final long SIZE_OF_ZONED_DATE_TIME = SIZE_OF_LOCAL_DATE_TIME + 1;
        private static final long SIZE_OF_ZONED_TIME = SIZE_OF_LONG + SIZE_OF_INT;
        private static final long SIZE_OF_UUID = 2 + Long.BYTES * 2;

        private final boolean standaloneMode;
        private final boolean skipShortStringEncoding;
        private long size;
        boolean isArray;

        public BestCaseSizeEstimator(boolean standaloneMode, boolean skipShortStringEncoding) {
            this.standaloneMode = standaloneMode;
            this.skipShortStringEncoding = skipShortStringEncoding;
        }

        private static long numBytes(long numBits) {
            return ceilDiv(numBits, Byte.SIZE);
        }

        private static long getBestCaseArraySize(int length, ArrayType arrayType) {
            // type header + typed integer of length (1 byte for length of length, then length itself)
            long size = 1L + 1L + BitStream.numberOfBytesForLong(length);
            return switch (arrayType) {
                case BOOLEAN -> size + (length * SIZE_OF_BOOL);
                case BYTE -> size + length;
                case SHORT ->
                    // 1 control bit + 8 bits data (best case) per entry.
                    size + numBytes(length * (1L + Byte.SIZE));
                case INT ->
                    // 2 control bits + 0 bits data (best case) per entry.
                    size + numBytes(length * 2L);
                case LONG ->
                    // 2 control bits + 8 bits data (best case) per entry.
                    size + numBytes(length * (2L + Byte.SIZE));
                case FLOAT -> size + (length * SIZE_OF_FLOAT);
                case DOUBLE -> size + (length * SIZE_OF_DOUBLE);
                case STRING ->
                    // Only include size of header, each string in array is estimated
                    size;
                case CHAR -> size + (length * SIZE_OF_CHAR);
                case ZONED_DATE_TIME -> size + (length * SIZE_OF_ZONED_DATE_TIME);
                case LOCAL_DATE_TIME -> size + (length * SIZE_OF_LOCAL_DATE_TIME);
                case DATE -> size + (length * SIZE_OF_DATE);
                case ZONED_TIME -> size + (length * SIZE_OF_ZONED_TIME);
                case LOCAL_TIME -> size + (length * SIZE_OF_LOCAL_TIME);
                case DURATION -> size + (length * SIZE_OF_DURATION);
                // All types below this point will have +1 for their extended header
                case POINT -> 1L + size + (length * SIZE_OF_POINT);
                case UUID -> 1 + size + (length * SIZE_OF_UUID);
                case VECTOR -> 1 + size + ((long) length * MIN_VECTOR_DIMENSIONS * Byte.SIZE);
            };
        }

        @Override
        public void writeNull() {
            size += SIZE_OF_NULL;
        }

        @Override
        public void writeBoolean(boolean value) {
            if (!isArray) {
                size += SIZE_OF_BOOL;
            }
        }

        @Override
        public void writeInteger(byte value) {
            if (!isArray) {
                size += SIZE_OF_BYTE;
            }
        }

        @Override
        public void writeInteger(short value) {
            if (!isArray) {
                size += SIZE_OF_SHORT;
            }
        }

        @Override
        public void writeInteger(int value) {
            if (!isArray) {
                size += SIZE_OF_INT;
            }
        }

        @Override
        public void writeInteger(long value) {
            if (!isArray) {
                size += SIZE_OF_LONG;
            }
        }

        @Override
        public void writeFloatingPoint(float value) {
            if (!isArray) {
                size += SIZE_OF_FLOAT;
            }
        }

        @Override
        public void writeFloatingPoint(double value) {
            if (!isArray) {
                size += SIZE_OF_DOUBLE;
            }
        }

        @Override
        public void writeInt8Vector(byte[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt8Vector(values.length);
            }
        }

        @Override
        public void writeInt16Vector(short[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt16Vector(values.length);
            }
        }

        @Override
        public void writeInt32Vector(int[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt32Vector(values.length);
            }
        }

        @Override
        public void writeInt64Vector(long[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfInt64Vector(values.length);
            }
        }

        @Override
        public void writeFloat16Vector(Float16Format format, short[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat16Vector(values.length);
            }
        }

        @Override
        public void writeFloat32Vector(float[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat32Vector(values.length);
            }
        }

        @Override
        public void writeFloat64Vector(double[] values) throws RuntimeException {
            if (!isArray) {
                size += vectorHeaderSize(standaloneMode) + VectorFormatSizes.sizeOfFloat64Vector(values.length);
            }
        }

        @Override
        public void writeString(String value) {
            estimateStringOfLength(value.length());
        }

        @Override
        public void writeUTF8(byte[] bytes, int offset, int length) {
            estimateStringOfLength(length);
        }

        private void estimateStringOfLength(int length) {
            // if numChars > 63 then our short-string header cannot hold this anyway
            // our max inlined value size is 31, 1B type header (added outside this call) + 1B additional short-string
            // header,
            // which means 31-2=29. 29*2 (2 chars/byte best-case) = 58
            if (length > 58 || skipShortStringEncoding || length == 0) {
                size += stringHeaderAndLengthSize(length) + length;
            } else {
                // The best-case short-string encoding is NUMERICAL, which is 2 characters per byte
                size += 2L + ((length - 1) / 2) + 1;
            }
        }

        @Override
        public void writeString(char value) {
            if (!isArray) {
                size += 1L + SIZE_OF_CHAR;
            }
        }

        @Override
        public void beginArray(int size, ArrayType arrayType) {
            this.isArray = true;
            this.size += getBestCaseArraySize(size, arrayType);
        }

        @Override
        public void endArray() {
            isArray = false;
        }

        @Override
        public void writeByteArray(byte[] value) {
            size += getBestCaseArraySize(value.length, ArrayType.BYTE);
        }

        @Override
        public void writePoint(CoordinateReferenceSystem crs, double[] coordinate) {
            if (!isArray) {
                size += SIZE_OF_POINT;
            }
        }

        @Override
        public void writeDuration(long months, long days, long seconds, int nanos) {
            if (!isArray) {
                size += SIZE_OF_DURATION;
            }
        }

        @Override
        public void writeDate(LocalDate localDate) {
            if (!isArray) {
                size += SIZE_OF_DATE;
            }
        }

        @Override
        public void writeLocalTime(LocalTime localTime) {
            if (!isArray) {
                size += SIZE_OF_LOCAL_TIME;
            }
        }

        @Override
        public void writeTime(OffsetTime offsetTime) {
            if (!isArray) {
                size += SIZE_OF_ZONED_TIME;
            }
        }

        @Override
        public void writeLocalDateTime(LocalDateTime localDateTime) {
            if (!isArray) {
                size += SIZE_OF_LOCAL_DATE_TIME;
            }
        }

        @Override
        public void writeDateTime(ZonedDateTime zonedDateTime) {
            if (!isArray) {
                size += SIZE_OF_ZONED_DATE_TIME;
            }
        }

        @Override
        public void writePointer(byte externalType, boolean isArray, long pointer, byte... metadata) {
            if (!this.isArray) {
                size += metadata.length + SIZE_OF_POINTER;
            }
        }

        @Override
        public void writeUUID(long msb, long lsb) throws RuntimeException {
            if (!isArray) {
                size += SIZE_OF_UUID;
            }
        }

        @Override
        public void writeVectorPointerArray(VectorRecordId[] ids) {
            // For format, see PropertyCodec#writeVectorPointerArray
            size += 2
                    + Byte.BYTES
                    + Short.BYTES
                    + Byte.BYTES
                    + (long) ids.length * (Byte.BYTES + VByte.LONG_CODE_SIZES[0]);
        }

        public long size() {
            return size;
        }

        public void reset() {
            size = 0L;
            isArray = false;
        }
    }

    abstract static sealed class PointerValue extends Value {
        protected final long ownerId;
        protected final EntityType ownerType;
        protected final byte externalType;
        protected final boolean isArray;
        protected final long pointer;

        protected PointerValue(long ownerId, EntityType ownerType, byte externalType, boolean isArray, long pointer) {
            this.ownerId = ownerId;
            this.ownerType = ownerType;
            this.externalType = externalType;
            this.isArray = isArray;
            this.pointer = pointer;
        }

        public long pointer() {
            return pointer;
        }

        public byte getExternalType() {
            return externalType;
        }

        public boolean isArray() {
            return isArray;
        }

        @Override
        public String getTypeName() {
            return POINTER_VALUE_TYPE;
        }

        @Override
        public boolean equals(Value other) {
            if (this.getClass() != other.getClass()) {
                return false;
            }
            final var that = (PointerValue) other;
            return that.externalType == externalType && that.pointer == pointer && that.isArray == isArray;
        }

        @Override
        public String prettyPrint() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ValueRepresentation valueRepresentation() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long updateHash(HashFunction hashFunction, long hash) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T map(ValueMapper<T> mapper) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int unsafeCompareTo(Value other) {
            throw new UnsupportedOperationException();
        }
    }

    abstract static sealed class WritePointerValue extends PointerValue {
        private final byte[] metadata;

        protected WritePointerValue(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                boolean isArray,
                long pointer,
                byte... metadata) {
            super(ownerId, ownerType, externalType, isArray, pointer);
            this.metadata = metadata;
        }

        @Override
        public <E extends Exception> void writeTo(ValueWriter<E> writer) {
            ((InternalTypesValueWriter) writer).writePointer(externalType, isArray, pointer, metadata);
        }

        @Override
        public Object asObjectCopy() {
            throw new UnsupportedOperationException();
        }

        @Override
        protected int computeHash() {
            throw new UnsupportedOperationException();
        }
    }

    public enum PointerType {
        BIG_PROPERTY,
        VECTOR;

        public long toOwnerToken(long ownerId, EntityType ownerType) {
            // `Switch` instead of `if` for better maintainability: Compiler error if we add a new PointerType.
            return switch (this) {
                case BIG_PROPERTY -> BigPropertyValueStore.toOwnerToken(ownerId, ownerType);
                case VECTOR -> ownerId;
            };
        }
    }

    public abstract static sealed class ReadPointerValue extends PointerValue implements ValidityCheckPointer {
        protected final StoreCursors storeCursors;
        protected Value cachedValue;

        protected ReadPointerValue(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                boolean isArray,
                long pointer,
                StoreCursors storeCursors) {
            super(ownerId, ownerType, externalType, isArray, pointer);
            this.storeCursors = storeCursors;
        }

        protected abstract ReadBuffer read(MemoryTracker memoryTracker);

        protected abstract void cacheValue(MemoryTracker memoryTracker);

        public abstract byte[] metadata();

        Value value(MemoryTracker memoryTracker) {
            if (cachedValue == null) {
                cacheValue(memoryTracker);
                assert cachedValue != null;
            }
            return cachedValue;
        }

        @Override
        public Object asObjectCopy() {
            return value(EmptyMemoryTracker.INSTANCE).asObjectCopy();
        }

        @Override
        protected int computeHash() {
            return value(EmptyMemoryTracker.INSTANCE).hashCode();
        }

        int valueSizeInBytes() {
            return read(EmptyMemoryTracker.INSTANCE).limit();
        }

        protected long cachedValueEstimatedHeapUsage() {
            return cachedValue != null ? cachedValue.estimatedHeapUsage() : 0;
        }

        @Override
        public <E extends Exception> void writeTo(ValueWriter<E> writer) {
            throw new UnsupportedOperationException();
        }

        /**
         * @return the {@link TypeRepresentation} that this value represents, without actually reading the value.
         */
        public abstract TypeRepresentation typeRepresentation();

        /**
         * Some value types, at the time of writing on VectorArray, has a second indirection if the value
         * (the array of pointers to other vector records) cannot be inlined, at which point it ends up as a big value.
         * So in that case the indirection chain goes: entity->BigPropertyReadPropertyValue->VectorPointerArrayReadValue
         * @return the next pointer indirection, if any, otherwise {@code null}.
         */
        public ReadPointerValue nextIndirection() {
            return null;
        }
    }

    static final class BigPropertyWritePointerValue extends WritePointerValue {
        private static final long SHALLOW_SIZE =
                HeapEstimator.shallowSizeOfInstance(BigPropertyWritePointerValue.class);

        private BigPropertyWritePointerValue(
                long ownerId, EntityType ownerType, byte externalType, boolean isArray, long pointer) {
            super(ownerId, ownerType, externalType, isArray, pointer);
        }

        public static BigPropertyWritePointerValue from(
                long ownerId, EntityType ownerType, byte externalType, boolean isArray, long pointer) {
            return new BigPropertyWritePointerValue(ownerId, ownerType, externalType, isArray, pointer);
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE;
        }
    }

    public interface ValidityCheckPointer {
        boolean isValid() throws IOException;

        PointerType getPointerType();

        /**
         * @param owner the actual owner, a node or relationship iD
         * @param entityType owner entity type
         * @return the "owner token" i.e. the information matching the owner as the records of this type
         * stores it. This is without actually looking at the record (shares internal knowledge with the store).
         */
        default long ownerToken(long owner, EntityType entityType) {
            return owner;
        }
    }

    static final class BigPropertyReadPointerValue extends ReadPointerValue {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(BigPropertyReadPointerValue.class);

        private final BigPropertyValueReader bigPropertyValueReader;
        private final VectorValueReaders vectorValueReaders;
        private final TrackedReusableBlockByteBuffer reusedBuffer;

        private BigPropertyReadPointerValue(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                boolean isArray,
                long pointer,
                BigPropertyValueReader bigPropertyValueReader,
                VectorValueReaders vectorValueReaders,
                StoreCursors storeCursors,
                TrackedReusableBlockByteBuffer reusedBuffer) {
            super(ownerId, ownerType, externalType, isArray, pointer, storeCursors);
            this.bigPropertyValueReader = bigPropertyValueReader;
            this.vectorValueReaders = vectorValueReaders;
            this.reusedBuffer = reusedBuffer;
        }

        static Value from(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                boolean isArray,
                BlockReader reader,
                BigPropertyValueReader bigPropertyValueReader,
                VectorValueReaders vectorValueReaders,
                StoreCursors storeCursors,
                TrackedReusableBlockByteBuffer reusedBuffer) {
            // Validation checks to ensure that we are reading the expected thing.
            // Important when we are reading directly from the page cache, data might be dirty.

            // buffer: [pointer (typed long)]
            final int expandedTypeBits = readTypeBits(reader);
            if (!validateRawReadPointer(expandedTypeBits, reader)) {
                return NO_VALUE;
            }

            final long pointer = PropertyValueFormat.rawReadPointer(expandedTypeBits, reader);
            return new BigPropertyReadPointerValue(
                    ownerId,
                    ownerType,
                    externalType,
                    isArray,
                    pointer,
                    bigPropertyValueReader,
                    vectorValueReaders,
                    storeCursors,
                    reusedBuffer);
        }

        @Override
        public byte[] metadata() {
            return ArrayUtils.EMPTY_BYTE_ARRAY;
        }

        @Override
        public PointerType getPointerType() {
            return PointerType.BIG_PROPERTY;
        }

        @Override
        public boolean isValid() throws IOException {
            Preconditions.checkState(bigPropertyValueReader != null, "No big value store present");
            final byte typeMask = (byte) (isArray ? SPECIAL_TYPE | SPECIAL_TYPE_ARRAY : SPECIAL_TYPE);
            final byte typeExpect = (byte) (isArray ? typeMask : 0);
            return bigPropertyValueReader.validate(ownerId, ownerType, storeCursors, pointer, typeMask, typeExpect);
        }

        @Override
        protected void cacheValue(MemoryTracker memoryTracker) {
            final var buffer = read(memoryTracker);
            if (buffer == null) {
                cachedValue = NO_VALUE;
                return;
            }

            // Header byte(s) in the buffer from big property store should have the same type
            // as we stored in the pointer. Make sure they match!
            final int expandedTypeBits = readTypeBits(buffer);
            if (externalType(expandedTypeBits) != this.externalType) {
                throw new IllegalStateException("Type in pointer does not match type in big store");
            }

            if (isArray) {
                // Check that big property store also thinks this is an array.
                if ((internalTypeBits(expandedTypeBits) & (SPECIAL_TYPE | SPECIAL_TYPE_ARRAY))
                        != (SPECIAL_TYPE | SPECIAL_TYPE_ARRAY)) {
                    throw new IllegalStateException("Flags in pointer does not match type in big store");
                }
                cachedValue =
                        readArray(ownerId, ownerType, externalType, buffer, false, vectorValueReaders, storeCursors);
            } else {
                // Check that big property store also thinks this is a single value
                if (isSpecialType(expandedTypeBits)) {
                    throw new IllegalStateException("Flags in pointer does not match type in big store");
                }
                cachedValue = readSingleValue(
                        ownerId, ownerType, expandedTypeBits, buffer, false, vectorValueReaders, storeCursors);
            }
        }

        @Override
        protected ReadBuffer read(MemoryTracker memoryTracker) {
            Preconditions.checkState(bigPropertyValueReader != null, "No big value store or no chain");
            try {
                return bigPropertyValueReader.read(reusedBuffer, ownerId, ownerType, storeCursors, pointer);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public ReadPointerValue nextIndirection() {
            if (externalType == EXTERNAL_TYPE_VECTOR_ARRAY) {
                return (ReadPointerValue) value(EmptyMemoryTracker.INSTANCE);
            }
            return null;
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE + cachedValueEstimatedHeapUsage();
        }

        @Override
        public TypeRepresentation typeRepresentation() {
            if (isArray) {
                return switch (externalType) {
                    case EXTERNAL_TYPE_BOOL -> SchemaValueType.LIST_BOOLEAN;
                    case EXTERNAL_TYPE_BYTE, EXTERNAL_TYPE_SHORT, EXTERNAL_TYPE_INT, EXTERNAL_TYPE_LONG ->
                        SchemaValueType.LIST_INTEGER;
                    case EXTERNAL_TYPE_FLOAT, EXTERNAL_TYPE_DOUBLE -> SchemaValueType.LIST_FLOAT;
                    case EXTERNAL_TYPE_STRING, EXTERNAL_TYPE_CHAR -> SchemaValueType.LIST_STRING;
                    case EXTERNAL_TYPE_ZONED_DATE_TIME -> SchemaValueType.LIST_ZONED_DATETIME;
                    case EXTERNAL_TYPE_LOCAL_DATE_TIME -> SchemaValueType.LIST_LOCAL_DATETIME;
                    case EXTERNAL_TYPE_DATE -> SchemaValueType.LIST_DATE;
                    case EXTERNAL_TYPE_ZONED_TIME -> SchemaValueType.LIST_ZONED_TIME;
                    case EXTERNAL_TYPE_LOCAL_TIME -> SchemaValueType.LIST_LOCAL_TIME;
                    case EXTERNAL_TYPE_DURATION -> SchemaValueType.LIST_DURATION;
                    case EXTERNAL_TYPE_POINT -> SchemaValueType.LIST_POINT;
                    case EXTERNAL_TYPE_UUID -> SchemaValueType.LIST_UUID;
                    default ->
                        throw new IllegalArgumentException("Unknown or unexpected external type: " + externalType);
                };
            } else {
                return switch (externalType) {
                    case EXTERNAL_TYPE_STRING -> SchemaValueType.STRING;
                    case EXTERNAL_TYPE_DURATION -> SchemaValueType.DURATION;
                    case EXTERNAL_TYPE_POINT -> SchemaValueType.POINT;
                    case EXTERNAL_TYPE_VECTOR_ARRAY -> VectorArrayType.INSTANCE;
                    default ->
                        throw new IllegalArgumentException("Unknown or unexpected external type: " + externalType);
                };
            }
        }

        @Override
        public long ownerToken(long owner, EntityType entityType) {
            return BigPropertyValueStore.toOwnerToken(owner, entityType);
        }
    }

    static final class VectorWritePointerValue extends WritePointerValue {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorWritePointerValue.class);

        private VectorWritePointerValue(
                long ownerId, EntityType ownerType, byte externalType, long pointer, byte... metadata) {
            super(ownerId, ownerType, externalType, false, pointer, metadata);
        }

        static VectorWritePointerValue from(
                long ownerId, EntityType ownerType, byte externalType, int dimensions, long pointer) {
            byte[] metadataArray = getMetadataArray(dimensions);
            return new VectorWritePointerValue(ownerId, ownerType, externalType, pointer, metadataArray);
        }

        static byte[] getMetadataArray(int dimensions) {
            final var metadata = BlockByteBuffer.allocate(Short.BYTES);
            metadata.putShort((short) (dimensions - 1));
            return metadata.array();
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE;
        }
    }

    public static final class VectorReadPointerValue extends ReadPointerValue {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorReadPointerValue.class);

        private final VectorStoreIdType idType;
        private final VectorValueReader vectorValueReader;

        private VectorReadPointerValue(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                long pointer,
                VectorStoreIdType idType,
                VectorValueReader vectorValueReader,
                StoreCursors storeCursors) {
            super(ownerId, ownerType, externalType, false, pointer, storeCursors);
            this.idType = idType;
            this.vectorValueReader = vectorValueReader;
        }

        private static Value from(
                long ownerId,
                EntityType ownerType,
                byte externalType,
                BlockReader reader,
                VectorValueReaders vectorValueReaders,
                StoreCursors storeCursors) {
            // Validation checks to ensure that we are reading the expected thing.
            // Important when we are reading directly from the page cache, data might be dirty.

            // buffer: [dimensions - 1 :: short][pointer :: typed long]
            final int dimensions = 1 + (reader.getShort() & 0xFFFF);
            final int expandedTypeBits = readTypeBits(reader);
            if (!validateVectorDimensions(dimensions, reader) || !validateRawReadPointer(expandedTypeBits, reader)) {
                return NO_VALUE;
            }

            final long pointer = PropertyValueFormat.rawReadPointer(expandedTypeBits, reader);
            final VectorStoreIdType idType = new VectorStoreIdType(coordinateType(externalType), dimensions);

            final VectorValueReader vectorValueReader =
                    vectorValueReaders != null ? vectorValueReaders.readerFor(idType) : null;
            return new VectorReadPointerValue(
                    ownerId, ownerType, externalType, pointer, idType, vectorValueReader, storeCursors);
        }

        @Override
        public byte[] metadata() {
            return VectorWritePointerValue.getMetadataArray(idType.dimensions());
        }

        @Override
        public PointerType getPointerType() {
            return PointerType.VECTOR;
        }

        @Override
        public boolean isValid() throws IOException {
            Preconditions.checkState(vectorValueReader != null, "No vector store present");
            return vectorValueReader.validate(pointer, ownerId, ownerType, storeCursors);
        }

        @Override
        protected void cacheValue(MemoryTracker memoryTracker) {
            final var buffer = read(memoryTracker);
            cachedValue = buffer != null ? readRawVector(idType, buffer) : NO_VALUE;
        }

        @Override
        protected ReadBuffer read(MemoryTracker memoryTracker) {
            Preconditions.checkState(vectorValueReader != null, "No vector store present");
            try {
                final VectorPropertyValueRecord record =
                        vectorValueReader.read(pointer, ownerId, ownerType, memoryTracker, storeCursors);
                return record != null ? record.buffer() : null;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE + cachedValueEstimatedHeapUsage();
        }

        public VectorRecordId id() {
            return new VectorRecordId(idType, pointer);
        }

        public VectorStoreIdType idType() {
            return idType;
        }

        @Override
        public TypeRepresentation typeRepresentation() {
            assert !isArray;
            return switch (externalType) {
                case EXTERNAL_TYPE_INT8_VECTOR -> VectorType.int8Vector(idType.dimensions());
                case EXTERNAL_TYPE_INT16_VECTOR -> VectorType.int16Vector(idType.dimensions());
                case EXTERNAL_TYPE_INT32_VECTOR -> VectorType.int32Vector(idType.dimensions());
                case EXTERNAL_TYPE_INT64_VECTOR -> VectorType.int64Vector(idType.dimensions());
                case EXTERNAL_TYPE_FLOAT16_VECTOR ->
                    VectorType.float16Vector(Float16Format.FLOAT16, idType.dimensions());
                case EXTERNAL_TYPE_BFLOAT16_VECTOR ->
                    VectorType.float16Vector(Float16Format.BFLOAT16, idType.dimensions());
                case EXTERNAL_TYPE_FLOAT32_VECTOR -> VectorType.float32Vector(idType.dimensions());
                case EXTERNAL_TYPE_FLOAT64_VECTOR -> VectorType.float64Vector(idType.dimensions());
                default -> throw new IllegalArgumentException("Unknown or unexpected external type: " + externalType);
            };
        }
    }

    public static final class VectorPointerArrayReadValue extends ReadPointerValue {
        private static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorPointerArrayReadValue.class);

        private final VectorRecordId[] ids;
        private final VectorValueReaders vectorValueReaders;

        VectorPointerArrayReadValue(
                VectorRecordId[] ids,
                long ownerId,
                EntityType ownerType,
                VectorValueReaders vectorValueReaders,
                StoreCursors storeCursors) {
            super(ownerId, ownerType, (byte) 0, false, NULL, storeCursors);
            this.ids = ids;
            this.vectorValueReaders = vectorValueReaders;
        }

        @Override
        protected ReadBuffer read(MemoryTracker memoryTracker) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void cacheValue(MemoryTracker memoryTracker) {
            try {
                VectorStoreIdType currentType = null;
                VectorValueReader currentReader = null;
                VectorValue[] vectors = new VectorValue[ids.length];
                for (int i = 0; i < ids.length; i++) {
                    VectorStoreIdType type = ids[i].idType();
                    if (currentReader == null || !type.equals(currentType)) {
                        currentReader = vectorValueReaders.readerFor(type);
                        currentType = type;
                    }
                    VectorPropertyValueRecord record =
                            currentReader.read(ids[i].id(), ownerId, ownerType, memoryTracker, storeCursors);
                    Value candidateVectorValue = readRawVector(type, record.buffer());
                    if (candidateVectorValue instanceof VectorValue vectorValue) {
                        vectors[i] = vectorValue;
                    } else {
                        throw new IllegalStateException("Expected a vector value, got " + candidateVectorValue);
                    }
                }
                cachedValue = Values.vectorArray(vectors);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public byte[] metadata() {
            return ArrayUtils.EMPTY_BYTE_ARRAY;
        }

        @Override
        public boolean isValid() throws IOException {
            VectorStoreIdType currentType = null;
            VectorValueReader currentReader = null;
            for (VectorRecordId id : ids) {
                VectorStoreIdType type = id.idType();
                if (currentReader == null || !type.equals(currentType)) {
                    currentReader = vectorValueReaders.readerFor(type);
                    currentType = type;
                }
                if (!currentReader.validate(id.id(), ownerId, ownerType, storeCursors)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public PointerType getPointerType() {
            return PointerType.VECTOR;
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE + cachedValueEstimatedHeapUsage();
        }

        public VectorRecordId[] vectorIds() {
            return ids;
        }

        @Override
        public TypeRepresentation typeRepresentation() {
            return VectorArrayType.INSTANCE;
        }
    }

    /**
     * A {@link VectorArray} holds references to other
     * {@link VectorValue vector values}. Block format stores a vector array by individually
     * storing each vector value and having the property value reference the list of those pointers.
     * Because of this, the vector -> pointer encoding needs to happen before hitting {@link PropertyValueFormat}
     * (which then just encodes the vector pointer array into the value buffer). This {@link VectorPointerArrayWriteValue}
     * is the medium through which the pointer array is passed through to {@link PropertyValueFormat}.
     * Instances of this class should never be used for anything else.
     */
    static class VectorPointerArrayWriteValue extends Value {
        private static final long SHALLOW_SIZE = shallowSizeOfInstance(VectorPointerArrayWriteValue.class);

        private final VectorRecordId[] ids;

        VectorPointerArrayWriteValue(VectorRecordId[] ids) {
            this.ids = ids;
        }

        @Override
        public boolean equals(Value other) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected int unsafeCompareTo(Value other) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <E extends Exception> void writeTo(ValueWriter<E> writer) throws E {
            if (writer instanceof InternalTypesValueWriter internalTypesValueWriter) {
                internalTypesValueWriter.writeVectorPointerArray(ids);
            } else {
                throw new UnsupportedOperationException(
                        "Unsupported writer type: " + writer.getClass().getName());
            }
        }

        @Override
        public Object asObjectCopy() {
            throw new UnsupportedOperationException();
        }

        @Override
        public String prettyPrint() {
            throw new UnsupportedOperationException();
        }

        @Override
        protected int computeHash() {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T map(ValueMapper<T> mapper) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String getTypeName() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ValueRepresentation valueRepresentation() {
            return ValueRepresentation.VECTOR_ARRAY;
        }

        @Override
        public long updateHash(HashFunction hashFunction, long hash) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long estimatedHeapUsage() {
            return SHALLOW_SIZE + sizeOfObjectArray(shallowSizeOfInstance(VectorRecordId.class), ids.length);
        }

        VectorRecordId[] vectorIds() {
            return ids;
        }
    }
}
