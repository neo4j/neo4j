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

import java.io.IOException;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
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

public class BlockCommandSerializationV2026_06 extends BlockCommandSerializationV2026_01 {
    static final BlockCommandSerializationV2026_06 V2026_06_INSTANCE =
            new BlockCommandSerializationV2026_06(KernelVersion.V2026_06);
    static final BlockCommandSerializationV2026_06 V2026_07_INSTANCE =
            new BlockCommandSerializationV2026_06(KernelVersion.V2026_07);

    protected BlockCommandSerializationV2026_06(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    // TODO copied from SchemaValue, IND-400 for unifying to one thing
    private static final byte TYPE_STRING = 0;
    private static final byte TYPE_BOOLEAN = 1;
    private static final byte TYPE_INT = 2;
    private static final byte TYPE_LONG = 3;
    private static final byte TYPE_INT_ARRAY = 4;
    private static final byte TYPE_DOUBLE_ARRAY = 5;
    private static final byte TYPE_STRING_ARRAY = 6;
    private static final byte TYPE_BYTE_ARRAY = 7;
    private static final byte TYPE_DOUBLE = 8;

    @Override
    protected void writeSchemaRuleValue(WritableChannel channel, Value value) throws IOException {
        // TODO copied from SchemaValue, IND-400 for unifying to one thing
        switch (value) {
            case TextValue textValue -> {
                channel.put(TYPE_STRING);
                serializeString(channel, textValue.stringValue());
            }
            case BooleanValue booleanValue -> {
                channel.put(TYPE_BOOLEAN);
                channel.put((byte) (booleanValue.booleanValue() ? 1 : 0));
            }
            case IntValue intValue -> {
                channel.put(TYPE_INT);
                channel.putInt(intValue.value());
            }
            case LongValue longValue -> {
                channel.put(TYPE_LONG);
                channel.putLong(longValue.value());
            }
            case DoubleValue doubleValue -> {
                channel.put(TYPE_DOUBLE);
                channel.putLong(Double.doubleToLongBits(doubleValue.value()));
            }
            case IntArray intArray -> {
                int length = intArray.intSize();
                channel.put(TYPE_INT_ARRAY);
                channel.putInt(length);
                for (int i = 0; i < length; i++) {
                    channel.putInt(intArray.intValue(i));
                }
            }
            case DoubleArray doubleArray -> {
                int length = doubleArray.intSize();
                channel.put(TYPE_DOUBLE_ARRAY);
                channel.putInt(length);
                for (int i = 0; i < length; i++) {
                    channel.putLong(Double.doubleToLongBits(doubleArray.doubleValue(i)));
                }
            }
            case StringArray stringArray -> {
                int length = stringArray.intSize();
                channel.put(TYPE_STRING_ARRAY);
                channel.putInt(length);
                for (int i = 0; i < length; i++) {
                    serializeString(channel, stringArray.stringValue(i).stringValue());
                }
            }
            case ByteArray byteArray -> {
                int length = byteArray.intSize();
                channel.put(TYPE_BYTE_ARRAY);
                channel.putInt(length);
                byte[] bytes = byteArray.asObject();
                channel.put(bytes, bytes.length);
            }
            default ->
                throw new UnsupportedOperationException("Unsupported value type " + value + " " + value.getClass());
        }
    }

    @Override
    protected Value readSchemaRuleValue(ReadableChannel channel) throws IOException {
        // TODO copied from SchemaValue, IND-400 for unifying to one thing
        Value value;
        byte type = channel.get();
        switch (type) {
            case TYPE_STRING -> {
                String string = readString(channel);
                value = Values.stringValue(string);
            }
            case TYPE_BOOLEAN -> {
                byte booleanValue = channel.get();
                if (booleanValue != 0 && booleanValue != 1) {
                    throw new UnsupportedOperationException("Unexpected boolean value " + booleanValue);
                }
                value = Values.booleanValue(booleanValue == 1);
            }
            case TYPE_INT -> value = Values.intValue(channel.getInt());
            case TYPE_LONG -> value = Values.longValue(channel.getLong());
            case TYPE_DOUBLE -> value = Values.doubleValue(Double.longBitsToDouble(channel.getLong()));
            case TYPE_INT_ARRAY -> {
                int intArrayLength = channel.getInt();
                assertArrayLengthSanity(intArrayLength);
                int[] intArray = new int[intArrayLength];
                for (int i = 0; i < intArrayLength; i++) {
                    intArray[i] = channel.getInt();
                }
                value = Values.intArray(intArray);
            }
            case TYPE_DOUBLE_ARRAY -> {
                int doubleArrayLength = channel.getInt();
                assertArrayLengthSanity(doubleArrayLength);
                double[] doubleArray = new double[doubleArrayLength];
                for (int i = 0; i < doubleArrayLength; i++) {
                    doubleArray[i] = Double.longBitsToDouble(channel.getLong());
                }
                value = Values.doubleArray(doubleArray);
            }
            case TYPE_STRING_ARRAY -> {
                int stringArrayLength = channel.getInt();
                assertArrayLengthSanity(stringArrayLength);
                String[] stringArray = new String[stringArrayLength];
                for (int i = 0; i < stringArrayLength; i++) {
                    String item = readString(channel);
                    stringArray[i] = item;
                }
                value = Values.stringArray(stringArray);
            }
            case TYPE_BYTE_ARRAY -> {
                int byteArrayLength = channel.getInt();
                assertArrayLengthSanity(byteArrayLength);
                byte[] byteArray = new byte[byteArrayLength];
                channel.get(byteArray, byteArray.length);
                value = Values.byteArray(byteArray);
            }
            default -> throw new UnsupportedOperationException("Unknown type " + type);
        }
        return value;
    }

    private static String readString(ReadableChannel channel) throws IOException {
        int stringLength = channel.getInt();
        assertArrayLengthSanity(stringLength);

        byte[] stringBytes = new byte[stringLength];
        channel.get(stringBytes, stringBytes.length);
        return UTF8.decode(stringBytes);
    }

    // TODO copied from SchemaValue, IND-400 for unifying to one thing
    private static final int ARRAY_LENGTH_MAX_LENGTH = Short.MAX_VALUE;

    private static void assertArrayLengthSanity(int length) {
        if (length < 0 || length > ARRAY_LENGTH_MAX_LENGTH) {
            throw new UnsupportedOperationException("Unreasonable length " + length);
        }
    }
}
