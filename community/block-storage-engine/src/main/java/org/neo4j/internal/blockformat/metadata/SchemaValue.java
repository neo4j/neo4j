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

import static org.neo4j.internal.blockformat.metadata.SchemaLayout.checkArrayLengthSanity;

import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.string.UTF8;
import org.neo4j.values.storable.BooleanValue;
import org.neo4j.values.storable.ByteArray;
import org.neo4j.values.storable.DoubleArray;
import org.neo4j.values.storable.DoubleValue;
import org.neo4j.values.storable.IntArray;
import org.neo4j.values.storable.IntValue;
import org.neo4j.values.storable.LongValue;
import org.neo4j.values.storable.StringArray;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class SchemaValue {
    private static final byte TYPE_STRING = 0;
    private static final byte TYPE_BOOLEAN = 1;
    private static final byte TYPE_INT = 2;
    private static final byte TYPE_LONG = 3;
    private static final byte TYPE_INT_ARRAY = 4;
    private static final byte TYPE_DOUBLE_ARRAY = 5;
    private static final byte TYPE_STRING_ARRAY = 6;
    private static final byte TYPE_BYTE_ARRAY = 7;
    private static final byte TYPE_DOUBLE = 8;
    private static final byte TYPE_OTHER = 9;
    /**
     * Even before {@link #TYPE_OTHER} was introduced, {@link DoubleArray} was supported as a value type,
     * although it was only small arrays. The "other" format will still need to pick up larger {@link DoubleArray}
     * values due to them spanning potentially multiple partitioned keys. This is that threshold, with good margin.
     */
    private static final int THRESHOLD_LARGE_DOUBLE_ARRAY = 200;

    // For common value types, this field is used
    Value value;
    // For other value types, this field is used - and the reason this is a byte[] is that the actual value
    // may be larger than what one tree entry can hold.
    // Also, in this case the kernel version used for writing the value will be stored in kernelVersionByte
    byte[] otherValueTypeBytes;
    byte kernelVersionByte;

    SchemaValue() {}

    SchemaValue(Value value) {
        this.value = value;
    }

    SchemaValue(byte[] otherValueTypeBytes, byte kernelVersionByte) {
        this.otherValueTypeBytes = otherValueTypeBytes;
        this.kernelVersionByte = kernelVersionByte;
    }

    void clear() {
        value = null;
        otherValueTypeBytes = null;
        kernelVersionByte = 0;
    }

    SchemaValue copy() {
        SchemaValue copy = new SchemaValue();
        copy.value = value;
        copy.otherValueTypeBytes = otherValueTypeBytes;
        return copy;
    }

    static boolean isOtherValueType(Value value) {
        // Below is weird logic to keep backwards compatibility with the "legacy" format in conjunction
        // with the new format which just encodes value types using the PropertyValueFormat.

        // Too large TextValue or IntArray are already handled by the "legacy" format outside
        // so these checks for TextValue and IntArray apply to small such values
        if (value instanceof TextValue
                || value instanceof BooleanValue
                || value instanceof IntValue
                || value instanceof LongValue
                || value instanceof DoubleValue
                || value instanceof IntArray) {
            return false;
        }

        // What isn't handled by the "legacy" format is large DoubleArray/StringArray
        // (it supports these types though, simply assuming those are always small)
        if (value instanceof DoubleArray doubleArray && doubleArray.intSize() < THRESHOLD_LARGE_DOUBLE_ARRAY) {
            return false;
        }
        if (value instanceof StringArray stringArray) {
            int length = stringArray.intSize();
            long combinedLength = 0;
            for (int i = 0; i < length; i++) {
                combinedLength += stringArray.stringValue(i).length();
            }
            if (combinedLength <= GBPTreeSchemaStore.MAX_ENTRY_ARRAY_LENGTH) {
                return false;
            }
        }

        return true;
    }

    int size() {
        int totalSize = Byte.BYTES; // for the type
        if (otherValueTypeBytes != null) {
            totalSize += Byte.BYTES + Short.BYTES + otherValueTypeBytes.length;
        } else if (value != null) {
            totalSize += switch (value) {
                case TextValue text -> sizeOfString(text.stringValue());
                case BooleanValue ignored -> Byte.BYTES;
                case IntValue ignored -> Integer.BYTES;
                case LongValue ignored -> Long.BYTES;
                case DoubleValue ignored -> Long.BYTES;
                case IntArray array -> Integer.BYTES + array.intSize() * Integer.BYTES;
                case DoubleArray array -> Integer.BYTES + array.intSize() * Long.BYTES;
                case StringArray array -> {
                    int length = array.intSize();
                    int size = Integer.BYTES;
                    for (int i = 0; i < length; i++) {
                        size += sizeOfString(array.stringValue(i).stringValue());
                    }
                    yield size;
                }
                case ByteArray array -> Integer.BYTES + array.intSize() * Byte.BYTES;
                default ->
                    throw new UnsupportedOperationException("Unsupported value type " + value + " " + value.getClass());
            };
        } else {
            throw new IllegalStateException("No value defined");
        }
        return totalSize;
    }

    void write(PageCursor cursor) {
        if (otherValueTypeBytes != null) {
            cursor.putByte(TYPE_OTHER);
            cursor.putByte(kernelVersionByte);
            cursor.putShort((short) otherValueTypeBytes.length);
            cursor.putBytes(otherValueTypeBytes);
        } else if (value != null) {
            switch (value) {
                case TextValue textValue -> {
                    cursor.putByte(TYPE_STRING);
                    writeString(cursor, textValue.stringValue());
                }
                case BooleanValue booleanValue -> {
                    cursor.putByte(TYPE_BOOLEAN);
                    cursor.putByte((byte) (booleanValue.booleanValue() ? 1 : 0));
                }
                case IntValue intValue -> {
                    cursor.putByte(TYPE_INT);
                    cursor.putInt(intValue.value());
                }
                case LongValue longValue -> {
                    cursor.putByte(TYPE_LONG);
                    cursor.putLong(longValue.value());
                }
                case DoubleValue doubleValue -> {
                    cursor.putByte(TYPE_DOUBLE);
                    cursor.putLong(Double.doubleToLongBits(doubleValue.value()));
                }
                case IntArray intArray -> {
                    int length = intArray.intSize();
                    cursor.putByte(TYPE_INT_ARRAY);
                    cursor.putInt(length);
                    for (int i = 0; i < length; i++) {
                        cursor.putInt(intArray.intValue(i));
                    }
                }
                case DoubleArray doubleArray -> {
                    int length = doubleArray.intSize();
                    cursor.putByte(TYPE_DOUBLE_ARRAY);
                    cursor.putInt(length);
                    for (int i = 0; i < length; i++) {
                        cursor.putLong(Double.doubleToLongBits(doubleArray.doubleValue(i)));
                    }
                }
                case StringArray stringArray -> {
                    int length = stringArray.intSize();
                    cursor.putByte(TYPE_STRING_ARRAY);
                    cursor.putInt(length);
                    for (int i = 0; i < length; i++) {
                        writeString(cursor, stringArray.stringValue(i).stringValue());
                    }
                }
                case ByteArray byteArray -> {
                    int length = byteArray.intSize();
                    cursor.putByte(TYPE_BYTE_ARRAY);
                    cursor.putInt(length);
                    cursor.putBytes(byteArray.asObject());
                }
                default ->
                    throw new UnsupportedOperationException("Unsupported value type " + value + " " + value.getClass());
            }
        } else {
            throw new IllegalStateException("No value defined");
        }
    }

    void read(PageCursor cursor) {
        clear();
        byte type = cursor.getByte();
        switch (type) {
            case TYPE_STRING -> {
                String string = readString(cursor);
                if (string == null) {
                    return;
                }
                value = Values.stringValue(string);
            }
            case TYPE_BOOLEAN -> {
                byte booleanValue = cursor.getByte();
                if (booleanValue != 0 && booleanValue != 1) {
                    cursor.setCursorException("Unexpected boolean value " + booleanValue);
                    return;
                }
                value = Values.booleanValue(booleanValue == 1);
            }
            case TYPE_INT -> value = Values.intValue(cursor.getInt());
            case TYPE_LONG -> value = Values.longValue(cursor.getLong());
            case TYPE_DOUBLE -> value = Values.doubleValue(Double.longBitsToDouble(cursor.getLong()));
            case TYPE_INT_ARRAY -> {
                int intArrayLength = cursor.getInt();
                if (!checkArrayLengthSanity(cursor, intArrayLength)) {
                    return;
                }
                int[] intArray = new int[intArrayLength];
                for (int i = 0; i < intArrayLength; i++) {
                    intArray[i] = cursor.getInt();
                }
                value = Values.intArray(intArray);
            }
            case TYPE_DOUBLE_ARRAY -> {
                int doubleArrayLength = cursor.getInt();
                if (!checkArrayLengthSanity(cursor, doubleArrayLength)) {
                    return;
                }
                double[] doubleArray = new double[doubleArrayLength];
                for (int i = 0; i < doubleArrayLength; i++) {
                    doubleArray[i] = Double.longBitsToDouble(cursor.getLong());
                }
                value = Values.doubleArray(doubleArray);
            }
            case TYPE_STRING_ARRAY -> {
                int stringArrayLength = cursor.getInt();
                if (!checkArrayLengthSanity(cursor, stringArrayLength)) {
                    return;
                }
                String[] stringArray = new String[stringArrayLength];
                for (int i = 0; i < stringArrayLength; i++) {
                    String item = readString(cursor);
                    if (item == null) {
                        return;
                    }
                    stringArray[i] = item;
                }
                value = Values.stringArray(stringArray);
            }
            case TYPE_BYTE_ARRAY -> {
                int byteArrayLength = cursor.getInt();
                if (!checkArrayLengthSanity(cursor, byteArrayLength)) {
                    return;
                }
                byte[] byteArray = new byte[byteArrayLength];
                cursor.getBytes(byteArray);
                value = Values.byteArray(byteArray);
            }
            case TYPE_OTHER -> {
                kernelVersionByte = cursor.getByte();
                int length = cursor.getShort() & 0xFFFF;
                otherValueTypeBytes = new byte[length];
                cursor.getBytes(otherValueTypeBytes);
            }
            default -> cursor.setCursorException("Unexpected type " + type);
        }
    }

    private static int sizeOfString(String string) {
        return Integer.BYTES + UTF8.encode(string).length;
    }

    private static void writeString(PageCursor cursor, String string) {
        byte[] bytes = UTF8.encode(string);
        cursor.putInt(bytes.length);
        cursor.putBytes(bytes);
    }

    private static String readString(PageCursor cursor) {
        int stringLength = cursor.getInt();
        if (!checkArrayLengthSanity(cursor, stringLength)) {
            return null;
        }
        byte[] stringBytes = new byte[stringLength];
        cursor.getBytes(stringBytes);
        return UTF8.decode(stringBytes);
    }

    @Override
    public String toString() {
        return value.toString();
    }
}
