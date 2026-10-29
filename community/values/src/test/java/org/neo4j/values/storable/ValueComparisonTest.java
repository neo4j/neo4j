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
package org.neo4j.values.storable;

import static java.lang.Integer.signum;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.values.storable.CoordinateReferenceSystem.CARTESIAN;
import static org.neo4j.values.storable.CoordinateReferenceSystem.CARTESIAN_3D;
import static org.neo4j.values.storable.CoordinateReferenceSystem.WGS_84;
import static org.neo4j.values.storable.CoordinateReferenceSystem.WGS_84_3D;
import static org.neo4j.values.storable.DateTimeValue.datetime;
import static org.neo4j.values.storable.DateValue.date;
import static org.neo4j.values.storable.DurationValue.duration;
import static org.neo4j.values.storable.LocalDateTimeValue.localDateTime;
import static org.neo4j.values.storable.LocalTimeValue.localTime;
import static org.neo4j.values.storable.TimeValue.time;
import static org.neo4j.values.storable.Values.float32Vector;
import static org.neo4j.values.storable.Values.float64Vector;
import static org.neo4j.values.storable.Values.int16Vector;
import static org.neo4j.values.storable.Values.int32Vector;
import static org.neo4j.values.storable.Values.int64Vector;
import static org.neo4j.values.storable.Values.int8Vector;
import static org.neo4j.values.storable.Values.pointValue;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.junit.jupiter.api.Test;

public class ValueComparisonTest {
    private static final Comparator<Value> comparator = Values.COMPARATOR;

    private byte[] utf8Str1 = {
        -17, -80, -72, -16, -91, -107, -81, -16, -105, -73, -83, -16, -93, -89, -86, -16, -95, -103, -87, -16, -82, -86,
        -101, -16, -91, -128, -109
    };
    byte[] utf8Str2 = {-12, -113, -65, -65};

    private final Object[] objs = new Object[] {
        // ARRAYS
        new PointValue[] {},
        new PointValue[] {pointValue(WGS_84, -1.0, -1.0)},
        new PointValue[] {pointValue(WGS_84, -1.0, -1.0), pointValue(WGS_84, -1.0, -1.0)},
        new PointValue[] {pointValue(WGS_84, -1.0, -1.0), pointValue(CARTESIAN, 1.0, 2.0)},
        new ZonedDateTime[] {
            datetime(2018, 2, 2, 0, 0, 0, 0, "+00:00").asObjectCopy(),
            datetime(1991, 2, 2, 1, 30, 0, 0, "+00:00").asObjectCopy()
        },
        new ZonedDateTime[] {
            datetime(2018, 2, 2, 0, 0, 0, 0, "+00:00").asObjectCopy(),
            datetime(1992, 2, 2, 1, 30, 0, 0, "+00:00").asObjectCopy()
        },
        new ZonedDateTime[] {
            datetime(2019, 2, 2, 0, 0, 0, 0, "+00:00").asObjectCopy(),
            datetime(1991, 2, 2, 1, 30, 0, 0, "+00:00").asObjectCopy()
        },
        new LocalDateTime[] {},
        new LocalDateTime[] {
            localDateTime(2019, 2, 2, 0, 0, 0, 0).asObjectCopy(),
            localDateTime(1991, 2, 2, 1, 30, 0, 0).asObjectCopy()
        },
        new LocalDate[] {date(2018, 2, 1).asObjectCopy()},
        new LocalDate[] {date(2018, 2, 1).asObjectCopy(), date(2019, 2, 1).asObjectCopy()},
        new OffsetTime[] {time(0, 0, 0, 1, "+00:00").asObjectCopy()},
        new OffsetTime[] {time(0, 0, 1, 0, "+00:00").asObjectCopy()},
        new OffsetTime[] {
            time(0, 0, 1, 0, "+00:00").asObjectCopy(),
            time(0, 0, 1, 0, "+00:00").asObjectCopy()
        },
        new LocalTime[] {localTime(0, 0, 0, 1).asObjectCopy()},
        new LocalTime[] {localTime(0, 0, 1, 0).asObjectCopy()},
        new LocalTime[] {
            localTime(0, 0, 1, 0).asObjectCopy(), localTime(0, 0, 1, 0).asObjectCopy()
        },
        new DurationValue[] {duration(0, 0, 0, 0)},
        new DurationValue[] {duration(0, 0, 0, 1)},
        new DurationValue[] {duration(0, 0, 0, 1), duration(0, 0, 1, 0)},
        new String[] {},
        new String[] {"a"},
        new String[] {"a", "aa"},
        new char[] {'a', 'b'},
        new String[] {"aa"},
        new boolean[] {},
        new boolean[] {false},
        new boolean[] {false, true},
        new boolean[] {true},
        new int[] {},
        new double[] {-1.0},
        new long[] {-1, 44},
        new float[] {2},
        new short[] {2, 3},
        new byte[] {3, -99, -99},

        // VECTORS
        int8Vector((byte) 1),
        int8Vector((byte) 0, (byte) 1),
        int8Vector((byte) 1, (byte) 2),
        int8Vector((byte) 2, (byte) 1),
        int8Vector((byte) 1, (byte) 2, (byte) 0),
        int8Vector((byte) 1, (byte) 2, (byte) 1),
        int8Vector((byte) 1, (byte) 3, (byte) 0),
        int8Vector((byte) 2, (byte) 0, (byte) 1),
        int16Vector((short) 1),
        int16Vector((short) 0, (short) 1),
        int16Vector((short) 1, (short) 2),
        int16Vector((short) 2, (short) 1),
        int16Vector((short) 1, (short) 2, (short) 0),
        int16Vector((short) 1, (short) 2, (short) 1),
        int16Vector((short) 1, (short) 3, (short) 0),
        int16Vector((short) 2, (short) 0, (short) 1),
        int32Vector(1),
        int32Vector(0, 1),
        int32Vector(1, 2),
        int32Vector(2, 1),
        int32Vector(1, 2, 0),
        int32Vector(1, 2, 1),
        int32Vector(1, 3, 0),
        int32Vector(2, 0, 1),
        int64Vector(1),
        int64Vector(0, 1),
        int64Vector(1, 2),
        int64Vector(2, 1),
        int64Vector(1, 2, 0),
        int64Vector(1, 2, 1),
        int64Vector(1, 3, 0),
        int64Vector(2, 0, 1),
        float32Vector(-Float.MAX_VALUE),
        float32Vector(-Float.MIN_VALUE),
        float32Vector(-0.0f),
        float32Vector(0.0f),
        float32Vector(Float.MIN_VALUE),
        float32Vector(1),
        float32Vector(Float.MAX_VALUE),
        float32Vector(0, 1),
        float32Vector(1, 2),
        float32Vector(2, 1),
        float32Vector(1, 2, 0),
        float32Vector(1, 2, 1),
        float32Vector(1, 3, 0),
        float32Vector(2, 0, 1),
        float64Vector(-Double.MAX_VALUE),
        float64Vector(-Double.MIN_VALUE),
        float64Vector(-0.0),
        float64Vector(0.0),
        float64Vector(Double.MIN_VALUE),
        float64Vector(1),
        float64Vector(Double.MAX_VALUE),
        float64Vector(0, 1),
        float64Vector(1, 2),
        float64Vector(2, 1),
        float64Vector(1, 2, 0),
        float64Vector(1, 2, 1),
        float64Vector(1, 3, 0),
        float64Vector(2, 0, 1),

        // POINTS
        pointValue(WGS_84, -10.0, -10.0),
        pointValue(WGS_84, -1.0, -1.0),
        pointValue(WGS_84, 0.0, 0.0),
        pointValue(WGS_84, 0.0, 1.0),
        pointValue(WGS_84, 1.0, 0.0),
        pointValue(WGS_84, 1.0, 1.0),
        pointValue(WGS_84, 1.0, 2.0),
        pointValue(WGS_84, 2.0, 1.0),
        pointValue(WGS_84, 10.0, 10.0),
        pointValue(WGS_84_3D, -10.0, -10.0, -1000.0),
        pointValue(WGS_84_3D, 0.0, 0.0, 0.0),
        pointValue(WGS_84_3D, 10.0, 10.0, 1000.0),
        pointValue(CARTESIAN, -1000.0, -1000.0),
        pointValue(CARTESIAN, -1.0, -1.0),
        pointValue(CARTESIAN, 0.0, 0.0),
        pointValue(CARTESIAN, 1.0, 1.0),
        pointValue(CARTESIAN, 1.0, 2.0),
        pointValue(CARTESIAN, 2.0, 1.0),
        pointValue(CARTESIAN, 1000.0, 1000.0),
        pointValue(CARTESIAN_3D, -1000.0, -1000.0, -1000.0),
        pointValue(CARTESIAN_3D, 0.0, 0.0, 0.0),
        pointValue(CARTESIAN_3D, 1000.0, 1000.0, 1000.0),

        // DateTime and the likes
        datetime(2018, 2, 2, 0, 0, 0, 0, "+00:00"),
        datetime(2018, 2, 1, 22, 30, 0, 0, "-02:00"), // first by offsetSecond
        datetime(2018, 2, 2, 0, 30, 0, 0, "Europe/London"),
        datetime(2018, 2, 2, 1, 30, 0, 0, "+01:00"),
        datetime(
                2018,
                2,
                2,
                1,
                30,
                0,
                0,
                "Europe/Berlin"), // same offset as +01:00, but name zones come after offsets ...
        datetime(2018, 2, 2, 1, 30, 0, 0, "Europe/Prague"), // ... alphabetically
        datetime(2018, 2, 2, 1, 30, 0, 0, "Europe/Stockholm"),
        datetime(2018, 2, 2, 1, 0, 0, 0, "+00:00"),
        datetime(2018, 3, 2, 1, 0, 0, 0, "Europe/Berlin"),
        datetime(2018, 3, 2, 1, 0, 0, 0, "Europe/Stockholm"), // same offset as Europe/Berlin, so compared by zone name
        localDateTime(2018, 2, 2, 0, 0, 0, 0),
        localDateTime(2018, 2, 2, 0, 0, 0, 1),
        localDateTime(2018, 2, 2, 0, 0, 1, 0),
        localDateTime(2018, 2, 2, 0, 1, 0, 0),
        localDateTime(2018, 2, 2, 1, 0, 0, 0),
        date(2018, 2, 1),
        date(2018, 2, 2),
        time(12, 0, 0, 0, "+00:00"),
        time(13, 30, 0, 0, "+01:00"),
        time(13, 0, 0, 0, "+00:00"),
        localTime(0, 0, 0, 1),
        localTime(0, 0, 0, 3),

        // Duration
        duration(0, 0, 0, 0),
        duration(0, 0, 0, 1),
        duration(0, 0, 1, 0),
        duration(0, 0, 60, 0),
        duration(0, 0, 60 * 60, 0),
        duration(0, 0, 60 * 60 * 24, 0),
        duration(0, 1, 0, 0),
        duration(0, 0, 60 * 60 * 24, 1),
        duration(0, 1, 60 * 60 * 24, 0),
        duration(0, 2, 0, 0),
        duration(0, 1, 60 * 60 * 24, 1),
        duration(0, 10, 60 * 60 * 24, 2_000_000_500),
        duration(0, 11, 2, 500), // Same duration as above, but higher days value
        duration(0, 10, 60 * 60 * 24, 2_000_000_501),
        duration(0, 27, 0, 0),
        duration(1, 0, 0, 0),
        duration(0, 31, 0, 0),
        duration(0, 59, 0, 0),
        duration(2, 0, 0, 0),
        duration(0, 62, 0, 0),
        duration(0, 89, 0, 0),
        duration(3, 0, 0, 0),
        duration(0, 92, 0, 0),
        duration(0, 120, 0, 0),
        duration(4, 0, 0, 0),
        duration(0, 123, 0, 0),
        duration(0, 150, 0, 0),
        duration(5, 0, 0, 0),
        duration(0, 153, 0, 0),
        duration(0, 181, 0, 0),
        duration(6, 0, 0, 0),
        duration(0, 184, 0, 0),
        duration(0, 212, 0, 0),
        duration(7, 0, 0, 0),
        duration(0, 215, 0, 0),
        duration(0, 242, 0, 0),
        duration(8, 0, 0, 0),
        duration(0, 245, 0, 0),
        duration(0, 273, 0, 0),
        duration(9, 0, 0, 0),
        duration(0, 276, 0, 0),
        duration(0, 303, 0, 0),
        duration(10, 0, 0, 0),
        duration(0, 306, 0, 0),
        duration(0, 334, 0, 0),
        duration(11, 0, 0, 0),
        duration(0, 337, 0, 0),
        duration(0, 365, 0, 0),
        duration(12, 0, 0, 0),
        duration(0, 366, 0, 0),
        duration(0, 1460, 0, 0),
        duration(12 * 4, 0, 0, 0),
        duration(0, 1461, 0, 0),
        duration(0, 36_524, 0, 0),
        duration(12 * 100, 0, 0, 0),
        duration(0, 36_525, 0, 0),
        duration(0, 146_097, 0, 0),
        duration(12 * 400, 0, 0, 0), // same duration as line above, but higher number of months
        duration(0, 146_097, 0, 1),
        duration(9999999999L * 12, 0, 0, 0),
        duration(9999999999L * 12, 0, 0, 1),
        duration(9999999999L * 12, 0, 0, 2),

        // STRING
        "",
        Character.MIN_VALUE,
        " ",
        "20",
        "x",
        "y",
        Character.MIN_HIGH_SURROGATE,
        Character.MAX_HIGH_SURROGATE,
        Character.MIN_LOW_SURROGATE,
        Character.MAX_LOW_SURROGATE,
        "\ue000",
        Character.MAX_VALUE,

        // BOOLEAN
        false,
        true,

        // NUMBER
        Double.NEGATIVE_INFINITY,
        -Double.MAX_VALUE,
        Long.MIN_VALUE,
        Long.MIN_VALUE + 1,
        Integer.MIN_VALUE,
        Short.MIN_VALUE,
        Byte.MIN_VALUE,
        0,
        Double.MIN_VALUE,
        Double.MIN_NORMAL,
        Float.MIN_VALUE,
        Float.MIN_NORMAL,
        1L,
        1.1d,
        1.2f,
        Math.E,
        Math.PI,
        (byte) 10,
        (short) 20,
        Byte.MAX_VALUE,
        Short.MAX_VALUE,
        Integer.MAX_VALUE,
        9007199254740992D,
        9007199254740993L,
        Long.MAX_VALUE,
        Float.MAX_VALUE,
        Double.MAX_VALUE,
        Double.POSITIVE_INFINITY,
        Double.NaN,

        // OTHER
        null
    };

    @Test
    void shouldOrderValuesCorrectly() {
        List<Value> values = Arrays.stream(objs).map(Values::of).toList();

        for (int i = 0; i < values.size(); i++) {
            for (int j = 0; j < values.size(); j++) {
                Value left = values.get(i);
                Value right = values.get(j);

                int cmpPos = signum(i - j);
                int cmpVal = signum(compare(comparator, left, right));

                assertEquals(
                        cmpPos,
                        cmpVal,
                        format(
                                "Comparing %s against %s does not agree with their positions in the sorted list (%d and "
                                        + "%d)",
                                left, right, i, j));
            }
        }
    }

    // UTF-8-only coverage of code-point order. Cross-representation agreement is covered by
    // shouldOrderTextValuesByCodePoint.
    @Test
    void shouldOrderUTF8StringValuesCorrectlyAmongstThemselves() {
        Value val1 = Values.utf8Value(utf8Str1);
        Value val2 = Values.utf8Value(utf8Str2);

        int cmpVal = signum(compare(comparator, val1, val2));
        assertThat(cmpVal).isEqualTo(-1);
    }

    @Test
    void shouldOrderUTF8StringArrayValuesCorrectlyAmongstThemselves() {
        Value val1 = Values.stringArray(Values.utf8Value(utf8Str1));
        Value val2 = Values.stringArray(Values.utf8Value(utf8Str2));

        int cmpVal = signum(compare(comparator, val1, val2));
        assertThat(cmpVal).isEqualTo(-1);
    }

    @Test
    void shouldOrderTextValuesByCodePoint() {
        Value bmpString = Values.stringValue("\ue000");
        Value utf8BmpString = Values.utf8Value("\ue000");
        Value supplementaryString = Values.stringValue("\ud800\udc00");
        Value utf8SupplementaryString = Values.utf8Value("\ud800\udc00");

        assertThat(signum(compare(comparator, bmpString, supplementaryString))).isEqualTo(-1);
        assertThat(signum(compare(comparator, utf8BmpString, utf8SupplementaryString)))
                .isEqualTo(-1);
        assertThat(signum(compare(comparator, bmpString, utf8SupplementaryString)))
                .isEqualTo(-1);
        assertThat(signum(compare(comparator, utf8BmpString, supplementaryString)))
                .isEqualTo(-1);
    }

    @Test
    void shouldOrderTextArraysByCodePointAcrossRepresentations() {
        Value wrappingArray = Values.stringArray(Values.stringValue("\ue000"));
        Value utf8Array = Values.stringArray(Values.utf8Value("\ud800\udc00"));
        Value charArray = Values.charArray(new char[] {'\ue000'});

        assertThat(signum(compare(comparator, wrappingArray, utf8Array))).isEqualTo(-1);
        assertThat(signum(compare(comparator, charArray, utf8Array))).isEqualTo(-1);
        assertThat(signum(compare(comparator, wrappingArray, charArray))).isEqualTo(0);
    }

    private static <T> int compare(Comparator<T> comparator, T left, T right) {
        int cmp1 = comparator.compare(left, right);
        int cmp2 = comparator.compare(right, left);
        assertEquals(signum(cmp1), -signum(cmp2), format("%s is not symmetric on %s and %s", comparator, left, right));
        return cmp1;
    }
}
