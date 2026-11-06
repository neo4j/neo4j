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
import static java.lang.String.format;
import static org.neo4j.internal.blockformat.NodeFormat.MAX_INLINED_PROPERTIES_SIZE;
import static org.neo4j.internal.codec.ShortStringCodec.codecById;
import static org.neo4j.internal.codec.ShortStringCodec.lowestCodec;
import static org.neo4j.internal.codec.ShortStringCodec.prepareEncode;
import static org.neo4j.internal.codec.ShortStringCodec.prepareEncodeUtf8;
import static org.neo4j.internal.helpers.TimeUtil.zoneOffsetOfTotalSeconds;
import static org.neo4j.internal.helpers.VarHandleUtils.byteArrayViewVarHandle;
import static org.neo4j.values.utils.TemporalUtil.NANOS_PER_MILLISECOND;
import static org.neo4j.values.utils.TemporalUtil.NANOS_PER_SECOND;

import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.time.ZoneId;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.codec.ShortStringCodec;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.string.UTF8;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.storable.CoordinateReferenceSystem;
import org.neo4j.values.storable.DateTimeValue;
import org.neo4j.values.storable.DurationValue;
import org.neo4j.values.storable.LocalDateTimeValue;
import org.neo4j.values.storable.TimeZones;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorValue;

// Handles low level encoding/decoding of primitive property values.
public final class PropertyCodec {
    // Number of bits to the "right" of custom bits in type bits.
    private static final int NUM_TYPE_SHIFTS = 4;
    // Values for storing number of bytes needed for 32 or 64 bits integer values
    // in type bits custom 3 bits.
    private static final byte NUM_LONG_BYTES_0 = 0b000 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_1 = 0b001 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_2 = 0b010 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_3 = 0b100 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_4 = 0b110 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_5 = 0b011 << NUM_TYPE_SHIFTS;
    private static final byte NUM_LONG_BYTES_6 = 0b101 << NUM_TYPE_SHIFTS;
    static final byte NUM_LONG_BYTES_8 = 0b111 << NUM_TYPE_SHIFTS;

    // Marks that a string has been encoded with string codec
    private static final byte STRING_CODEC_FLAG = 0b100 << NUM_TYPE_SHIFTS;
    // Length indicators when STRING_CODEC_FLAG is not set
    private static final byte STRING_LENGTH_0 = 0b00 << NUM_TYPE_SHIFTS;
    private static final byte STRING_LENGTH_1 = 0b01 << NUM_TYPE_SHIFTS;
    private static final byte STRING_LENGTH_2 = 0b10 << NUM_TYPE_SHIFTS;
    static final byte STRING_LENGTH_4 = 0b11 << NUM_TYPE_SHIFTS;

    private static final byte DURATION_HAS_SECONDS = 0b001 << NUM_TYPE_SHIFTS;
    private static final byte DURATION_HAS_DAYS = 0b010 << NUM_TYPE_SHIFTS;
    private static final byte DURATION_HAS_MONTHS = 0b100 << NUM_TYPE_SHIFTS;

    private static final byte DATETIME_SECONDS_8 = 0b001 << NUM_TYPE_SHIFTS;
    private static final byte DATETIME_BLOCK_EPOCH = 0b010 << NUM_TYPE_SHIFTS;
    private static final byte DATETIME_PRECISION_SEC = 0b100 << NUM_TYPE_SHIFTS;

    // Millisecond/nanosecond precision header, 16 bits (2 control bits, 14 bits of data)
    private static final byte DATETIME_PRECISION_MSEC = 0b11;
    private static final byte DATETIME_PRECISION_NSEC_2 = 0b01;
    private static final byte DATETIME_PRECISION_NSEC_3 = 0b10;

    // Valid data bits in first two bytes of millisecond/nanosecond data
    private static final int DATETIME_PRECISION_HIGH_BITS = 0b11_1111_1111_1111;

    // Date/time with timezone offset
    private static final byte DATETIME_OFFSET_IN_SECONDS = 0b0100_0000;
    private static final byte DATETIME_OFFSET_HOURS_MASK = 0b0011_1111;
    private static final byte DATETIME_OFFSET_HOURS_SIGN = 0b0100_0000;

    // Date/time with timezone
    private static final byte DATETIME_HAS_ZONE = (byte) 0x80;
    private static final byte DATETIME_ZONE_CACHED = 0x40;
    private static final byte DATETIME_ZONE_MORE = 0x20;
    private static final byte DATETIME_ZONE_ZID_MASK = 0b1_1111;
    private static final byte DATETIME_ZONE_ZID_SIZE_EXT = 7;
    private static final byte DATETIME_ZONE_MORE_EXT = (byte) 0x80;
    private static final byte DATETIME_ZONE_ZID_MASK_EXT = 0b111_1111;

    private static final int SECONDS_PER_HOUR = 60 * 60;

    // Value of boolean true, stored in custom 3 bits
    private static final byte BOOL_TRUE = 0b1 << NUM_TYPE_SHIFTS;

    /** Longest value, in characters, that a short-string codec can hold. */
    public static final int MAX_SHORTSTRING_LENGTH = (1 << 6) - 1;
    /**
     * Bytes above which a UTF-8 value cannot possibly be short-string encodable, whatever it decodes to.
     * Best compression is for latin1 characters, which have a compression ratio of 2.
     */
    private static final int MAX_SHORTSTRING_BYTES = 2 * MAX_SHORTSTRING_LENGTH;

    private static final VarHandle BYTES_AS_LONG = byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final long HIGH_BIT_PER_BYTE = 0x8080808080808080L;

    // Each type has 3 bits in the type bits to use freely
    private static byte getCustom3bits(byte typeBits) {
        return (byte) (typeBits & 0b0111_0000);
    }

    static boolean readTypedBoolean(byte typeBits) {
        return (typeBits & BOOL_TRUE) != 0;
    }

    static void writeTypedBoolean(byte typeBits, boolean b, BlockWriter buffer) {
        if (b) {
            buffer.put((byte) (typeBits | BOOL_TRUE));
        } else {
            buffer.put(typeBits);
        }
    }

    static float readTypedFloat(byte typeBits, BlockReader buffer) {
        return Float.intBitsToFloat((int) internalReadTypedLong(typeBits, buffer));
    }

    static void writeTypedFloat(byte typeBits, float v, BlockWriter buffer) {
        writeLong(typeBits, Float.floatToIntBits(v), buffer);
    }

    static double readTypedDouble(byte typeBits, BlockReader buffer) {
        return Double.longBitsToDouble(internalReadTypedLong(typeBits, buffer));
    }

    static void writeTypedDouble(byte typeBits, double v, BlockWriter buffer) {
        writeLong(typeBits, Double.doubleToRawLongBits(v), buffer);
    }

    static short readTypedShort(byte typeBits, BlockReader buffer) {
        return (short) internalReadTypedLong(typeBits, buffer);
    }

    static void writeTypedShort(byte typeBits, short v, BlockWriter buffer) {
        writeLong(typeBits, v, buffer);
    }

    static int readTypedInteger(byte typeBits, BlockReader buffer) {
        return (int) internalReadTypedLong(typeBits, buffer);
    }

    static void writeTypedInteger(byte typeBits, int v, BlockWriter buffer) {
        writeLong(typeBits, v, buffer);
    }

    public static long readTypedLong(byte typeBits, BlockReader buffer) {
        return internalReadTypedLong(typeBits, buffer);
    }

    public static void writeTypedLong(byte typeBits, long v, BlockWriter buffer) {
        writeLong(typeBits, v, buffer);
    }

    private static long internalReadTypedLong(byte typeBits, BlockReader buffer) {
        switch (getCustom3bits(typeBits)) {
            case NUM_LONG_BYTES_0:
                return 0;
            case NUM_LONG_BYTES_1:
                return buffer.get();
            case NUM_LONG_BYTES_2:
                return buffer.getShort();
            case NUM_LONG_BYTES_3: {
                int high = buffer.getShort() & 0xffff;
                int low = buffer.get() & 0xff;
                int value = (high << Byte.SIZE) | low;
                // Get the sign bit and use it
                value = (value << 8) >> 8;
                return value;
            }
            case NUM_LONG_BYTES_4:
                return buffer.getInt();
            case NUM_LONG_BYTES_5: {
                long high = buffer.getInt() & 0xffff_ffffL;
                long low = buffer.get() & 0xff;
                long value = (high << Byte.SIZE) | low;
                // Get the sign bit and use it
                value = (value << 24) >> 24;
                return value;
            }
            case NUM_LONG_BYTES_6: {
                long high = buffer.getInt() & 0xffff_ffffL;
                long low = buffer.getShort() & 0xffff;
                long value = (high << Short.SIZE) | low;
                // Get the sign bit and use it
                value = (value << 16) >> 16;
                return value;
            }
            case NUM_LONG_BYTES_8:
                return buffer.getLong();
            default:
                throw new IllegalArgumentException("" + getCustom3bits(typeBits));
        }
    }

    private static void writeLong(byte typeBits, long v, BlockWriter buffer) {
        switch (BitStream.numberOfBytesForLong(v)) {
            case 0 -> buffer.put((byte) (typeBits | NUM_LONG_BYTES_0));
            case 1 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_1));
                buffer.put((byte) v);
            }
            case 2 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_2));
                buffer.putShort((short) v);
            }
            case 3 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_3));
                buffer.putShort((short) ((v >> Byte.SIZE) & 0xffff));
                buffer.put((byte) (v & 0xff));
            }
            case 4 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_4));
                buffer.putInt((int) v);
            }
            case 5 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_5));
                buffer.putInt((int) ((v >> Byte.SIZE) & 0xffff_ffffL));
                buffer.put((byte) (v & 0xff));
            }
            case 6 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_6));
                buffer.putInt((int) ((v >> Short.SIZE) & 0xffff_ffffL));
                buffer.putShort((short) (v & 0xffffL));
            }
            case 8 -> {
                buffer.put((byte) (typeBits | NUM_LONG_BYTES_8));
                buffer.putLong(v);
            }
            default -> throw new IllegalArgumentException("" + BitStream.numberOfBytesForLong(v));
        }
    }

    @VisibleForTesting
    static ShortStringCodec readShortStringCodec(BlockReader buffer) {
        var typeBits = buffer.get();
        if ((typeBits & STRING_CODEC_FLAG) != 0) {
            var codecId = typeBits >> NUM_TYPE_SHIFTS & 0x3;
            codecId = ((buffer.get() & 0b1100_0000) >>> 4) | codecId;
            return codecById(codecId);
        }
        return null;
    }

    public static Value readString(byte typeBits, BlockReader buffer, boolean inlined) {
        if ((typeBits & STRING_CODEC_FLAG) != 0) {
            // "Short codec" used.
            // Parse codec id low bits
            int codecId = typeBits >> NUM_TYPE_SHIFTS & 0x3;
            // Get next part of codec id and length
            byte parts = buffer.get();
            codecId = ((parts & 0b1100_0000) >>> 4) | codecId;
            int length = parts & 0b0011_1111;
            if (length == 0) {
                return Values.EMPTY_STRING;
            }
            var codec = codecById(codecId);
            if (codec == null) {
                buffer.handleException(format("Invalid short-string coded %d", codecId));
                return Values.NO_VALUE;
            }

            if (buffer.isUnsafe() && length > MAX_INLINED_PROPERTIES_SIZE * 2) {
                // at most 2 chars per byte
                buffer.handleException("Invalid sting length: " + length);
                return Values.NO_VALUE;
            }

            int bitsPerCharacter = codec.bitsPerCharacter();
            long mask = (1L << bitsPerCharacter) - 1;
            int numBytes = ceilDiv(length * bitsPerCharacter, Byte.SIZE);
            int shift = 0;
            if (codec.needsChars()) {
                char[] characters = new char[length];
                long vehicle = readMoreShortStringBytes(buffer, numBytes);
                numBytes -= 8;
                for (int i = 0; i < length; i++) {
                    byte character = (byte) ((vehicle >>> shift) & mask);
                    shift += bitsPerCharacter;
                    if (shift >= Long.SIZE) {
                        vehicle = readMoreShortStringBytes(buffer, numBytes);
                        numBytes -= Long.BYTES;
                        shift -= Long.SIZE;
                        character |= (vehicle & ((1L << shift) - 1)) << (bitsPerCharacter - shift);
                    }
                    characters[i] = (char) (codec.decTranslate(character) & 0xFF);
                }
                return Values.stringValue(new String(characters));
            } else {
                byte[] characters = new byte[length];
                long vehicle = readMoreShortStringBytes(buffer, numBytes);
                numBytes -= 8;
                for (int i = 0; i < length; i++) {
                    byte character = (byte) ((vehicle >>> shift) & mask);
                    shift += bitsPerCharacter;
                    if (shift >= Long.SIZE) {
                        vehicle = readMoreShortStringBytes(buffer, numBytes);
                        numBytes -= Long.BYTES;
                        shift -= Long.SIZE;
                        character |= (vehicle & ((1L << shift) - 1)) << (bitsPerCharacter - shift);
                    }
                    characters[i] = codec.decTranslate(character);
                }
                return Values.utf8Value(characters);
            }
        }

        // Retrieve length of encoded string from the custom type bits
        int lengthFlags = getCustom3bits(typeBits);
        int length = 0;
        switch (lengthFlags) {
            case STRING_LENGTH_0:
                return Values.EMPTY_STRING;
            case STRING_LENGTH_1:
                length = buffer.get();
                break;
            case STRING_LENGTH_2:
                length = buffer.getShort();
                break;
            case STRING_LENGTH_4:
                length = buffer.getInt();
                break;
            default:
        }
        if (length < 0) {
            buffer.handleException("Negative length string:" + length);
            return Values.NO_VALUE;
        }

        if (length > PageCache.PAGE_SIZE) {
            if (buffer.isUnsafe()) {
                buffer.handleException("Too long string for unsafe read (page cache), likely garbage read:" + length);
                return Values.NO_VALUE;
            }
            if (inlined) {
                throw new IllegalStateException("Too long inlined string of length:" + length);
            }
            if (!buffer.canRead(length)) {
                throw new IllegalStateException("Too long string of length:" + length);
            }
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return Values.utf8Value(bytes);
    }

    /**
     * Writes the given {@code string}. First tries to use the "short-string" encoding, if possible and otherwise
     * falls back to simply utf8 encoding.
     *
     * @param typeBits type bits to write in the value header.
     * @param value String instance of the value to encode.
     * @param scratch reusable scratch buffer, must be at least {@link #MAX_SHORTSTRING_LENGTH} in size.
     * @param buffer buffer to write to.
     *
     * @see ShortStringCodec
     * @see #writeUtf8String(byte, byte[], int, int, BlockWriter)
     */
    public static void writeString(byte typeBits, String value, byte[] scratch, BlockWriter buffer) {
        assert scratch.length >= MAX_SHORTSTRING_LENGTH : scratch.length;
        int stringLength = value.length();

        if (stringLength <= MAX_SHORTSTRING_LENGTH) {
            int compatibleCodecs = prepareEncode(value, scratch, stringLength, true);
            if (compatibleCodecs > 0) {
                ShortStringCodec codec = lowestCodec(compatibleCodecs);
                if (codec != null) {
                    writeShortStringHeaderAndBody(typeBits, codec, stringLength, scratch, buffer);
                    return;
                }
            }
        }

        // Failed to encode with "short codec", fall back to bigger format
        byte[] utf8 = UTF8.encode(value);
        writeUtf8String(typeBits, utf8, 0, utf8.length, buffer);
    }

    /**
     * Writes the given {@code utf-8 string}. First tries to use the "short-string" encoding, if possible and otherwise
     * falls back to simply utf8 encoding.
     *
     * @param typeBits type bits to write in the value header.
     * @param utf8 encoded string.
     * @param offset in utf8 to start from.
     * @param length of the utf8 encoded value.
     * @param scratch reusable scratch buffer, must be at least {@link #MAX_SHORTSTRING_LENGTH} in size.
     * @param buffer buffer to write to.
     *
     * @see ShortStringCodec
     * @see #writeUtf8String(byte, byte[], int, int, BlockWriter)
     */
    public static void writeString(
            byte typeBits, byte[] utf8, int offset, int length, byte[] scratch, BlockWriter buffer) {
        assert scratch.length >= MAX_SHORTSTRING_LENGTH : scratch.length;

        if (length <= MAX_SHORTSTRING_BYTES && couldHoldFewEnoughCharacters(utf8, offset, length)) {
            int prepared = prepareEncodeUtf8(utf8, offset, length, scratch, MAX_SHORTSTRING_LENGTH, true);
            if (prepared != ShortStringCodec.CANNOT_ENCODE) {
                ShortStringCodec codec = lowestCodec(ShortStringCodec.codecsOf(prepared));
                if (codec != null) {
                    writeShortStringHeaderAndBody(typeBits, codec, ShortStringCodec.charsOf(prepared), scratch, buffer);
                    return;
                }
            }
        }

        // Nothing can short-string encode it, so the bytes are already the output.
        writeUtf8String(typeBits, utf8, offset, length, buffer);
    }

    static void writeUtf8String(byte typeBits, byte[] bytes, int offset, int length, BlockWriter buffer) {
        // Failed to encode with "short codec", use this format in the type bits
        // [_inn,____]
        // Where nn is the number of bytes for string length and i is the codec flag (0 in this case)
        int numBytes = BitStream.numberOfBytesForLong(length);
        assert numBytes <= 4 : numBytes;
        switch (numBytes) {
            case 0 -> {
                // This happens when there is no codec support for the empty string.
                buffer.put((byte) (typeBits | STRING_LENGTH_0));
                return;
            }
            case 1 -> {
                buffer.put((byte) (typeBits | STRING_LENGTH_1));
                buffer.put((byte) length);
            }
            case 2 -> {
                buffer.put((byte) (typeBits | STRING_LENGTH_2));
                buffer.putShort((short) length);
            }
            case 3, 4 -> {
                buffer.put((byte) (typeBits | STRING_LENGTH_4));
                buffer.putInt(length);
            }
            default -> {}
        }
        // Write the encoded string
        buffer.put(bytes, offset, length);
    }

    static int stringHeaderAndLengthSize(long length) {
        assert length >= 0;
        if (length == 0) {
            return 1;
        }
        if (length <= Byte.MAX_VALUE) {
            return 2;
        }
        if (length <= Short.MAX_VALUE) {
            return 3;
        }
        return 5;
    }

    private static long readMoreShortStringBytes(BlockReader buffer, int numBytesLeft) {
        if (numBytesLeft >= 8) { // Read whole long
            return buffer.getLong();
        } else { // Read only number of bytes left
            long vehicle = 0;
            for (int readShift = 0; numBytesLeft-- > 0; readShift += 8) {
                vehicle |= (buffer.get() & 0xFFL) << readShift;
            }
            return vehicle;
        }
    }

    private static void writeShortStringHeaderAndBody(
            byte typeBits, ShortStringCodec codec, int stringLength, byte[] data, BlockWriter buffer) {
        int codecId = codec.id();
        // [_icc,____][ccss,ssss]
        // s: string length
        // c: codec id
        // i: codec flag
        assert (codecId & 0xF) == codecId;
        buffer.put((byte) (typeBits | STRING_CODEC_FLAG | ((codecId & 0x3) << NUM_TYPE_SHIFTS)));
        // 1B 6b length and 2b msb codec
        assert (stringLength & 0x3F) == stringLength : stringLength;
        buffer.put((byte) (stringLength | ((codecId & 0b1100) << 4)));

        encodeShortString(data, stringLength, codec, buffer);
    }

    /**
     * Fast path to determine if it's worth trying to encode a "short-string". Note that this return
     * false-positives, as in {@code true} does not mean it's guaranteed to be encodable. So one still
     * need to verify with {@link ShortStringCodec#prepareEncodeUtf8(byte[], int, int, byte[], int, boolean)}
     * and have the proper fallback when that fails.
     *
     * @param utf8 encoded data.
     * @param offset in utf8 data.
     * @param length of the utf8 data.
     * @return {@code false} if we know that the utf8 data cannot be "short string" encoded.
     */
    private static boolean couldHoldFewEnoughCharacters(byte[] utf8, int offset, int length) {
        if (length <= MAX_SHORTSTRING_LENGTH) {
            return true; // Cannot decode to more characters than it has bytes.
        }
        int needed = length - MAX_SHORTSTRING_LENGTH + 1;
        int nonAscii = 0;
        int i = 0;
        for (; i + Long.BYTES <= length; i += Long.BYTES) {
            long word = (long) BYTES_AS_LONG.get(utf8, offset + i);
            nonAscii += Long.bitCount(word & HIGH_BIT_PER_BYTE);
            if (nonAscii >= needed) {
                return true;
            }
        }
        for (; i < length; i++) {
            if (utf8[offset + i] < 0) {
                nonAscii++;
            }
        }
        return nonAscii >= needed;
    }

    private static void encodeShortString(byte[] data, int stringLength, ShortStringCodec codec, BlockWriter buffer) {
        assert stringLength <= MAX_SHORTSTRING_LENGTH : stringLength;
        assert stringLength <= data.length : stringLength + " > " + data.length;

        long vehicle = 0;
        int shift = 0;
        int bitsPerCharacter = codec.bitsPerCharacter();
        int[] encode = codec.encTable();
        for (int i = 0; i < stringLength; i++) {
            long encodedCharacter = encode[data[i] & 0xFF];
            assert encodedCharacter != ShortStringCodec.CANNOT_ENCODE : "codec " + codec + " cannot encode " + data[i];
            vehicle |= encodedCharacter << shift;
            shift += bitsPerCharacter;
            if (shift >= 64) { // The vehicle is full, write it to the buffer
                buffer.putLong(vehicle);
                shift -= 64;
                vehicle = encodedCharacter >>> (bitsPerCharacter - shift);
            }
        }
        if (shift > 0) {
            int bytesToWrite = ceilDiv(shift, 8);
            if (bytesToWrite == 8) {
                buffer.putLong(vehicle);
            } else {
                for (int i = 0, writeShift = 0; i < bytesToWrite; i++, writeShift += 8) {
                    buffer.put((byte) (vehicle >>> writeShift));
                }
            }
        }
    }

    static Value readPoint(byte typeBits, Bits bits, BlockReader buffer) {
        // The type bits contains three bits used to specify table id.
        int tableId = getCustom3bits(typeBits) >>> NUM_TYPE_SHIFTS;
        int code = BitStream.readInteger(bits, buffer);
        CoordinateReferenceSystem crs = CoordinateReferenceSystem.get(tableId, code);
        double[] dimensions = new double[crs.getDimension()];
        for (int i = 0; i < dimensions.length; i++) {
            dimensions[i] = Double.longBitsToDouble(BitStream.readLong(bits, buffer));
        }
        if (crs.isGeographic() && Math.abs(dimensions[0]) > 1e5) {
            buffer.handleException(dimensions[0] + " is not a valid geographic coordinate");
            return Values.NO_VALUE;
        }
        bits.reset();
        return Values.pointValue(crs, dimensions);
    }

    static void writePoint(
            byte typeBits, CoordinateReferenceSystem crs, double[] coordinate, Bits bits, BlockWriter buffer) {
        assert bits.isReset();
        int tableId = crs.getTable().getTableId();
        assert tableId >= 0 && tableId <= 0x7; // fits in 3 bits
        PropertyValueFormat.writeOneOrTwoByteHeader(buffer, typeBits, (tableId << NUM_TYPE_SHIFTS));
        BitStream.writeInteger(crs.getCode(), bits, buffer);
        for (double coord : coordinate) {
            BitStream.writeLong(Double.doubleToRawLongBits(coord), bits, buffer);
        }
        bits.flush(buffer);
    }

    static DurationValue readDuration(byte typeBits, Bits bits, BlockReader buffer) {
        assert bits.isReset();
        long months = 0;
        long days = 0;
        long seconds = 0;
        int nanos;

        if ((typeBits & DURATION_HAS_MONTHS) != 0) {
            months = BitStream.readLong(bits, buffer);
        }
        if ((typeBits & DURATION_HAS_DAYS) != 0) {
            days = BitStream.readLong(bits, buffer);
        }
        if ((typeBits & DURATION_HAS_SECONDS) != 0) {
            seconds = BitStream.readLong(bits, buffer);
        }
        nanos = BitStream.readInteger(bits, buffer);
        bits.reset();

        return DurationValue.duration(months, days, seconds, nanos);
    }

    static void writeDuration(
            byte typeBits, long months, long days, long seconds, int nanos, Bits bits, BlockWriter buffer) {
        assert bits.isReset();

        if (months != 0) {
            typeBits = (byte) (typeBits | DURATION_HAS_MONTHS);
        }
        if (days != 0) {
            typeBits = (byte) (typeBits | DURATION_HAS_DAYS);
        }
        if (seconds != 0) {
            typeBits = (byte) (typeBits | DURATION_HAS_SECONDS);
        }
        buffer.put(typeBits);

        if (months != 0) {
            BitStream.writeLong(months, bits, buffer);
        }
        if (days != 0) {
            BitStream.writeLong(days, bits, buffer);
        }
        if (seconds != 0) {
            BitStream.writeLong(seconds, bits, buffer);
        }
        // No zero flag left for nanos but since that is an int there is a 'bit'
        // more room in the packed int format but it still requires one byte for
        // a zero value.
        BitStream.writeInteger(nanos, bits, buffer);
        bits.flush(buffer);
    }

    static LocalDateTimeValue readLocalDateTime(byte typeBits, BlockReader buffer) {
        return readDateTimeInternal(
                typeBits,
                buffer,
                (BlockReader ignored, long seconds, int nanos) -> LocalDateTimeValue.localDateTime(seconds, nanos));
    }

    static void writeLocalDateTime(byte typeBits, long epochSeconds, int nanos, BlockWriter buffer) {
        writeDateTimeInternal(typeBits, epochSeconds, nanos, buffer);
    }

    static Value readDateTime(byte typeBits, BlockReader buf) {
        // Date/time with timezone of offset
        // The date/time part format is same as local date/time. After that there
        // will be at least one more byte:
        //   [z___,____]
        //   z - Flag that indicates if there is a time zone (1) or an offset (0).
        //
        // When there is a time zone:
        //   [1cmd,dddd]
        //   c - Specifies if data contains a cached zoneid (1). The cached zoneids is to
        //       be used to keep commonly used zones within one byte regardless of the
        //       actual id in internal list of zone ids. If this is (0) the internal id
        //       follows.
        //   m - Only applicable if c is 0 otherwise it is used as part of the cached zone id.
        //       If 1 another byte of internal zone id is needed.
        //   d - If c is 0 these bits make up the internal zone id otherwise it makes up the
        //       cached zone id along with m.
        //
        // When there is an offset:
        //   [0shh,hhhh]
        //   s - Sign bit of hour offset.
        //   h - Offset in hours.
        // Since offset in rare cases can be specified in half hours or in theory in seconds the
        // special value [0100,0000] is used to indicate that offset in seconds is required, that
        // offset will be in an additional int32.
        return readDateTimeInternal(typeBits, buf, (BlockReader buffer, long seconds, int nanos) -> {
            byte header = buffer.get();
            if ((header & DATETIME_HAS_ZONE) != 0) {
                // Date/time with time zone
                short zoneId;
                if ((header & DATETIME_ZONE_CACHED) != 0) {
                    buffer.handleException("Cached zones not used yet");
                    return Values.NO_VALUE;
                }
                if ((header & DATETIME_ZONE_MORE) == 0) {
                    // Completely within this byte
                    zoneId = (short) (header & DATETIME_ZONE_ZID_MASK);
                } else {
                    int high = (header & DATETIME_ZONE_ZID_MASK) << DATETIME_ZONE_ZID_SIZE_EXT;
                    byte low = buffer.get();
                    if ((low & DATETIME_ZONE_MORE_EXT) != 0) {
                        buffer.handleException("More data set on second byte");
                        return Values.NO_VALUE;
                    }
                    zoneId = (short) (high | low);
                }
                String zoneName = TimeZones.map(zoneId);
                return DateTimeValue.datetime(seconds, nanos, ZoneId.of(zoneName));
            } else {
                // Date/time with time zone offset
                int offsetSeconds;
                if (header == DATETIME_OFFSET_IN_SECONDS) {
                    // Read 4 more bytes for offset in seconds
                    offsetSeconds = buffer.getInt();
                } else {
                    int offsetHours = header & DATETIME_OFFSET_HOURS_MASK;
                    offsetSeconds = offsetHours * SECONDS_PER_HOUR;
                    var isNegative = (header & DATETIME_OFFSET_HOURS_SIGN) != 0;
                    offsetSeconds *= isNegative ? -1 : 1;
                }
                return DateTimeValue.datetime(seconds, nanos, zoneOffsetOfTotalSeconds(offsetSeconds));
            }
        });
    }

    static void writeDateTime(byte typeBits, long epochSeconds, int nanos, int offsetSeconds, BlockWriter buffer) {
        writeDateTimeInternal(typeBits, epochSeconds, nanos, buffer);
        int offsetHours = offsetSeconds / SECONDS_PER_HOUR;
        if (offsetHours > DATETIME_OFFSET_HOURS_MASK
                || offsetHours < -DATETIME_OFFSET_HOURS_MASK
                || (offsetSeconds % SECONDS_PER_HOUR) != 0) {
            // Probably very unusual case of offset in seconds or minutes or number of hours is
            // out of range. Hmmm, is there really a case for an int here?
            buffer.put(DATETIME_OFFSET_IN_SECONDS);
            buffer.putInt(offsetSeconds);
        } else {
            if (offsetHours < 0) {
                // Offset in negative hours, turn it positive again and set the sign bit
                offsetHours = DATETIME_OFFSET_HOURS_SIGN | -offsetHours;
            }
            buffer.put((byte) offsetHours);
        }
    }

    static void writeDateTime(byte typeBits, long epochSeconds, int nanos, String zoneName, BlockWriter buffer) {
        writeDateTimeInternal(typeBits, epochSeconds, nanos, buffer);
        short zoneId = TimeZones.map(zoneName);
        assert zoneId >= 0;

        if (zoneId <= DATETIME_ZONE_ZID_MASK) {
            // Fits in one byte
            buffer.put((byte) ((DATETIME_HAS_ZONE & 0xff) | zoneId));
        } else if (zoneId <= ((DATETIME_ZONE_ZID_MASK << DATETIME_ZONE_ZID_SIZE_EXT) | DATETIME_ZONE_ZID_MASK_EXT)) {
            // Fits in two bytes (13 usable bits)
            buffer.put(
                    (byte) ((DATETIME_HAS_ZONE | DATETIME_ZONE_MORE | (zoneId >>> DATETIME_ZONE_ZID_SIZE_EXT)) & 0xff));
            // buffer.put( (byte)((0b1010_0000 | (zoneId >>> 7)) & 0xff) );
            buffer.put((byte) (zoneId & DATETIME_ZONE_ZID_MASK_EXT));
        } else {
            // Would need three bytes.. should not really happen at all until we have a lot more
            // zones than when this was written. There is a "more" bit reserved in the second byte
            // for this future scenario.
            assert false;
        }
    }

    static void writeUUID(byte typeBits, long msb, long lsb, BlockWriter buffer) {
        // There may be a way to save on a couple of bits in the msb/lsb if we're restricting version/variant
        // or something like that - and then be able to get in typeBits into those bits and in that way
        // keep the size to 16B. For now though just write the type bits as an initial byte.
        PropertyValueFormat.writeOneOrTwoByteHeader(buffer, typeBits, 0);
        buffer.putLong(msb);
        buffer.putLong(lsb);
    }

    static Value readUUID(BlockReader reader) {
        long msb = reader.getLong();
        long lsb = reader.getLong();
        return Values.uuidValue(msb, lsb);
    }

    /**
     * Vector pointer array format:
     *
     * <ol>
     *     <li>1B header: [llll,liLL] L=length size code if not inlined, i:length inlined, l:length if inlined</li>
     *     <li>if length not inlined: 1-4B length</li>
     *     <li>for each vector in the array:</li>
     *     <li>array item header: [____,_scc] c: pointer size code, s: store same as previous</li>
     *     <li>if s==0: 1B coordinate type, 2B dimensions</li>
     *     <li>vbyte long pointer to vector record</li>
     * </ol>
     */
    static void writeVectorPointerArray(byte typeBits, VectorRecordId[] ids, BlockWriter writer) {
        PropertyValueFormat.writeOneOrTwoByteHeader(writer, typeBits, 0);

        if (ids.length <= 0b11111) {
            writer.put((byte) ((ids.length << 3) | 0b100));
        } else {
            byte lengthSizeCode = VByte.intValueSizeCode(ids.length);
            writer.put(lengthSizeCode);
            VByte.encodeIntValue(ids.length, lengthSizeCode, writer);
        }

        VectorStoreIdType prevType = null;
        for (VectorRecordId id : ids) {
            VectorStoreIdType type = id.idType();
            boolean sameAsPrev = type.equals(prevType);
            byte idSizeCode = VByte.longValueSizeCode(id.id());
            writer.put((byte) (idSizeCode | (sameAsPrev ? 0b100 : 0)));
            if (!sameAsPrev) {
                writer.put(VectorValue.vectorCoordinateTypeCode(type.coordinate()));
                writer.putShort((short) type.dimensions());
                prevType = type;
            }
            VByte.encodeLongValue(id.id(), idSizeCode, writer);
        }
    }

    static VectorRecordId[] readVectorPointerArray(BlockReader reader) {
        byte header = reader.get();
        boolean lengthInlined = (header & 0b100) != 0;
        int length;
        if (lengthInlined) {
            length = (header & 0xFF) >>> 3;
        } else {
            length = VByte.decodeIntValue((byte) (header & 0x3), reader);
        }
        if (reader.isUnsafe() && length > MAX_INLINED_PROPERTIES_SIZE) {
            reader.handleException("Unreasonable vector array length " + length);
            return new VectorRecordId[0];
        }

        VectorRecordId[] ids = new VectorRecordId[length];
        VectorStoreIdType currentType = null;
        for (int i = 0; i < length; i++) {
            byte itemHeader = reader.get();
            boolean sameAsPrev = (itemHeader & 0b100) != 0;
            if (!sameAsPrev) {
                Vector.CoordinateType coordinateType = VectorValue.vectorCoordinateType(
                        badCoordinateType -> reader.handleException("Unknown coordinate type: " + badCoordinateType),
                        reader.get());
                int dimensions = reader.getShort() & 0xFFFF;
                currentType = new VectorStoreIdType(coordinateType, dimensions);
            }
            long pointer = VByte.decodeLongValue((byte) (itemHeader & 0x3), reader);
            ids[i] = new VectorRecordId(currentType, pointer);
        }
        return ids;
    }

    @FunctionalInterface
    private interface DateTimeCreator<T> {
        T create(BlockReader buffer, long seconds, int nanos);
    }

    private static void writeDateTimeInternal(byte typeBits, long epochSeconds, int nanos, BlockWriter buffer) {
        assert nanos >= 0 && nanos < NANOS_PER_SECOND;
        int typeHeader = typeBits;

        // Push the epoch forward to be able to use 4 bytes for seconds
        // a bit longer than the Unix epoch allows.
        if (epochSeconds > Integer.MAX_VALUE) {
            typeHeader += DATETIME_BLOCK_EPOCH;
            epochSeconds -= Integer.MAX_VALUE;
        }
        // Determine if seconds fit in 4 or 8 bytes
        boolean use8Bytes = epochSeconds < Integer.MIN_VALUE || epochSeconds > Integer.MAX_VALUE;
        if (use8Bytes) {
            typeHeader += DATETIME_SECONDS_8;
        }
        // Determine needed precision, seconds, milliseconds or nanos.
        if (nanos == 0) {
            // Set flag in type header to indicate that precision is seconds.
            // Nanos or millis will be not be written.
            typeHeader += DATETIME_PRECISION_SEC;
        }
        buffer.put((byte) typeHeader);
        if (use8Bytes) {
            buffer.putLong(epochSeconds);
        } else {
            buffer.putInt((int) epochSeconds);
        }
        // Millisecond or nanosecond precision needed.
        // Since range of nanos is within 0 > nanos < 1.000.000.000 nanos and
        // millis in range 0 > millis < 1.000 there is room for two control bits to
        // specify precision and how much more data that is available.
        if (nanos != 0) {
            if ((nanos % NANOS_PER_MILLISECOND) == 0) {
                // Fits in two bytes including the two control flags
                var millis = nanos / NANOS_PER_MILLISECOND;
                short value = (short) ((3 << 14) | (short) millis);
                buffer.putShort(value);
            } else {
                // Nanoseconds needed
                if (nanos <= DATETIME_PRECISION_HIGH_BITS) {
                    // Fits in 14 bits
                    short value = (short) ((1 << 14) | (short) nanos);
                    buffer.putShort(value);
                } else if (nanos <= ((DATETIME_PRECISION_HIGH_BITS << 8) + 0xff)) {
                    // Fits in 22 bits
                    short value = (short) ((2 << 14) | (short) (nanos >>> 8));
                    buffer.putShort(value);
                    buffer.put((byte) (nanos & 0xff));
                } else {
                    // Fits in 30 bits
                    buffer.putShort((short) (nanos >>> 16));
                    buffer.putShort((short) (nanos & 0xFFFF));
                }
            }
        }
    }

    private static <T> T readDateTimeInternal(byte typeBits, BlockReader buffer, DateTimeCreator<T> creator) {
        // The type byte contains three bits available to specify date/time encoding:
        //   [____,_sfl]
        //   s - Precision is in seconds, nanos/milliseconds does not exist.
        //   f - Seconds are offset to Block epoch (starts where Unix epoch ends).
        //   l - A long (8 bytes) is needed to represent seconds, otherwise 4 is needed.
        //       This means that the seconds is out of range, larger or smaller than both
        //       Unix epoch and Block epoch.
        // Read seconds, 4 or 8 bytes.
        long seconds = (typeBits & DATETIME_SECONDS_8) != 0 ? buffer.getLong() : buffer.getInt();
        if ((typeBits & DATETIME_BLOCK_EPOCH) != 0) {
            seconds += Integer.MAX_VALUE;
        }
        // If precision is in seconds -> done
        if ((typeBits & DATETIME_PRECISION_SEC) != 0) {
            return creator.create(buffer, seconds, 0);
        }
        // Millisecond or nanosecond precision, more reading is needeed:
        //   [xxdd,dddd,dddd,dddd]
        //   x - Precision and size of rest of the data:
        //     3 - precision in milliseconds, no more data needed (14 bits of data)
        //     2 - precision in nanoseconds, one more byte of data needed (22 bits of data)
        //     1 - precision in nanoseconds, no more data needed (14 bits of data)
        //     0 - precision in nanoseconds, two more bytes of data needed (30 bits of data)
        short controlAndData = buffer.getShort();
        byte control = (byte) ((controlAndData >>> 14) & 3);
        int dataHigh = controlAndData & DATETIME_PRECISION_HIGH_BITS;
        int nanos =
                switch (control) {
                    case DATETIME_PRECISION_MSEC -> dataHigh * 1_000_000;
                    case DATETIME_PRECISION_NSEC_2 -> dataHigh;
                    case DATETIME_PRECISION_NSEC_3 -> dataHigh << 8 | (buffer.get() & 0xff);
                    default -> dataHigh << Short.SIZE | (buffer.getShort() & 0xffff);
                };
        return creator.create(buffer, seconds, nanos);
    }
}
