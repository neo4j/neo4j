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

import static java.lang.String.format;

import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.helpers.collection.Pair;
import org.neo4j.values.ValueMapper;
import org.neo4j.values.virtual.ListValue;
import org.neo4j.values.virtual.ListValueBuilder;
import org.neo4j.values.virtual.VirtualValues;

public abstract class StringValue extends TextValue {
    public static final String CYPHER_TYPE_NAME = "STRING";

    protected abstract String value();

    @Override
    public boolean equals(Value value) {
        return value.equals(value());
    }

    @Override
    public boolean equals(char x) {
        return value().length() == 1 && value().charAt(0) == x;
    }

    @Override
    public boolean equals(String x) {
        return value().equals(x);
    }

    @Override
    public <E extends Exception> void writeTo(ValueWriter<E> writer) throws E {
        writer.writeString(value());
    }

    @Override
    public TextValue toLower() {
        return new StringWrappingStringValue(value().toLowerCase(Locale.ROOT));
    }

    @Override
    public TextValue toUpper() {
        return new StringWrappingStringValue(value().toUpperCase(Locale.ROOT));
    }

    @Override
    public ListValue split(String separator) {
        assert separator != null;
        String asString = value();
        // Cypher has different semantics for the case where the separator
        // is exactly the value, in cypher we expect two empty arrays
        // where as java returns an empty array
        if (separator.equals(asString)) {
            return emptySplit();
        } else if (separator.isEmpty()) {
            return splitOnEmptySeparator(asString);
        }

        return splitNonRegex(asString, separator);
    }

    private static ListValue splitOnEmptySeparator(String asString) {
        String[] strArray = asString.codePoints().mapToObj(Character::toString).toArray(String[]::new);
        return VirtualValues.fromArray(Values.stringArray(strArray));
    }

    @Override
    public ListValue split(List<String> separators) {
        assert separators != null;
        String asString = value();
        // Cypher has different semantics for the case where the separator
        // is exactly the value, in cypher we expect two empty arrays
        // where as java returns an empty array
        if (separators.stream().anyMatch(sep -> sep.equals(asString))) {
            return emptySplit();
        } else if (separators.stream().anyMatch(String::isEmpty)) {
            String reduced = asString;
            for (var sep : separators) {
                if (sep.isEmpty()) {
                    continue;
                }
                reduced = reduced.replace(sep, "");
            }
            return splitOnEmptySeparator(reduced);
        }

        return splitNonRegex(asString, separators);
    }

    /**
     * Splits a string based on a single delimiter string
     *
     * @param input String to be split
     * @param delim delimiter, must not be not empty
     * @return the split string as a List of TextValues
     */
    private static ListValue splitNonRegex(String input, String delim) {
        ListValueBuilder substrings = ListValueBuilder.newListBuilder();
        int offset = 0;
        int index;

        do {
            index = input.indexOf(delim, offset);
            offset = updateSubstringsAndOffset(substrings, offset, input, index, delim);
        } while (index != -1);
        return substrings.build();
    }

    /**
     * Splits a string with multiple separator strings
     *
     * @param input  String to be split
     * @param delims delimiters, must not be not empty
     * @return the split string as a List of TextValues
     */
    private static ListValue splitNonRegex(String input, List<String> delims) {
        ListValueBuilder substrings = ListValueBuilder.newListBuilder();
        int offset = 0;
        Pair<Integer, String> nextSubstring;

        do {
            nextSubstring = firstIndexOf(input, offset, delims);
            offset = updateSubstringsAndOffset(substrings, offset, input, nextSubstring.first(), nextSubstring.other());
        } while (nextSubstring.first() != -1);
        return substrings.build();
    }

    /**
     * Make decisions based on whether the specified delimiter had been found or not.
     * If found, add a new substring to the collection, and return a new offset after the delimiter.
     */
    private static int updateSubstringsAndOffset(
            ListValueBuilder substrings, int offset, String input, int index, String delim) {
        if (index == -1) {
            String substring = input.substring(offset);
            substrings.add(Values.stringValue(substring));
        } else {
            String substring = input.substring(offset, index);
            substrings.add(Values.stringValue(substring));
            offset = index + delim.length();
        }
        return offset;
    }

    /**
     * Search the input string, starting at the specified offset, for any of the the specified delimiter strings.
     * The first delimiter found will be returned with it's starting index position.
     */
    private static Pair<Integer, String> firstIndexOf(String input, int offset, List<String> delims) {
        int firstIndex = -1;
        String first = null;
        for (var delim : delims) {
            int index = input.indexOf(delim, offset);
            if (index != -1) {
                if (first == null || index < firstIndex) {
                    first = delim;
                    firstIndex = index;
                }
            }
        }
        return Pair.of(firstIndex, first);
    }

    @Override
    public TextValue replace(String find, String replace) {
        assert find != null;
        assert replace != null;

        if (find.isEmpty()) {
            return replaceWithLimit(find, replace, Integer.MAX_VALUE);
        }
        return Values.stringValue(value().replace(find, replace));
    }

    @Override
    public TextValue replaceWithLimit(String find, String replace, int limit) {
        assert find != null;
        assert replace != null;

        if (limit < 1) {
            return this;
        }

        return Values.stringValue(replaceStringWithLimit(find, replace, limit));
    }

    private String replaceStringWithLimit(String target, String replacement, int limit) {
        // UTF-16 length, not length(), which counts code points
        int thisLen = value().length();
        int trgtLen = target.length();
        int replLen = replacement.length();

        if (trgtLen > 0) {
            // Replace all occurrences
            if (trgtLen == 1 && replLen == 1 && limit > thisLen) {
                return value().replace(target, replacement);
            }

            String str = value();
            StringBuilder sb = new StringBuilder();
            int count = 0;
            int i = 0;

            while (i < thisLen) {
                if (count < limit) {
                    if (str.startsWith(target, i)) {
                        sb.append(replacement);
                        i += target.length();
                        count++;
                    } else {
                        sb.append(str.charAt(i));
                        i++;
                    }
                } else {
                    sb.append(str, i, thisLen);
                    i = thisLen;
                }
            }

            return sb.toString();

        } else { // trgtLen == 0
            int resultLen;
            try {
                resultLen =
                        Math.addExact(thisLen, Math.multiplyExact(Math.min(limit, Math.addExact(thisLen, 1)), replLen));
            } catch (ArithmeticException ignored) {
                throw new OutOfMemoryError("Required length exceeds implementation limit");
            }

            String str = value();
            StringBuilder sb = new StringBuilder(resultLen);
            sb.append(replacement);
            int count = 1;
            int i = 0;
            while (i < thisLen && count < limit) {
                int codePoint = str.codePointAt(i);
                sb.appendCodePoint(codePoint).append(replacement);
                i += Character.charCount(codePoint);
                count++;
            }
            sb.append(str, i, thisLen);

            return sb.toString();
        }
    }

    @Override
    public Object asObjectCopy() {
        return value();
    }

    @Override
    public String toString() {
        return format("%s(\"%s\")", getTypeName(), value());
    }

    @Override
    public String getTypeName() {
        return "String";
    }

    @Override
    public String stringValue() {
        return value();
    }

    @Override
    public StringValue asStringValue() {
        return this;
    }

    @Override
    public String prettyPrint() {
        return format("'%s'", value());
    }

    @Override
    public <T> T map(ValueMapper<T> mapper) {
        return mapper.mapString(this);
    }

    @Override
    public int compareTo(TextValue other) {
        if (this == other) {
            return 0;
        }
        String thisString = value();
        String thatString = other.stringValue();
        if (thisString == thatString) {
            return 0;
        }
        int thisLength = thisString.length();
        int thatLength = thatString.length();
        int length = Math.min(thisLength, thatLength);
        // regionMatches is much faster than charAt for long common prefixes; a prefix pair is already
        // ordered by length.
        if (thisString.regionMatches(0, thatString, 0, length)) {
            return thisLength - thatLength;
        }
        for (int i = 0; i < length; i++) {
            if (thisString.charAt(i) != thatString.charAt(i)) {
                // Back up when the differing unit is the low half of a pair: codePointAt(i) would read the
                // surrogate in isolation. Comparing code points keeps supplementary values after U+E000..U+FFFF.
                int codePointIndex = i;
                if (i > 0
                        && Character.isHighSurrogate(thisString.charAt(i - 1))
                        && (Character.isLowSurrogate(thisString.charAt(i))
                                || Character.isLowSurrogate(thatString.charAt(i)))) {
                    codePointIndex = i - 1;
                }
                return Integer.compare(thisString.codePointAt(codePointIndex), thatString.codePointAt(codePointIndex));
            }
        }
        return thisLength - thatLength;
    }

    @Override
    public boolean isSameValueTypeAs(Value value) {
        return value instanceof StringValue;
    }

    static final StringValue EMPTY = new StringValue() {
        @Override
        protected int computeHashToMemoize() {
            return 0;
        }

        @Override
        public long updateHash(HashFunction hashFunction, long hash) {
            return hashFunction.update(hash, 0); // Mix in our length; a single zero.
        }

        @Override
        public int length() {
            return 0;
        }

        @Override
        public boolean isEmpty() {
            return true;
        }

        @Override
        public TextValue substring(int start, int end) {
            return this;
        }

        @Override
        public TextValue trim() {
            return this;
        }

        @Override
        public TextValue ltrim() {
            return this;
        }

        @Override
        public TextValue rtrim() {
            return this;
        }

        @Override
        public TextValue trim(TextValue trimCharacterString) {
            return this;
        }

        @Override
        public TextValue ltrim(TextValue trimCharacterString) {
            return this;
        }

        @Override
        public TextValue rtrim(TextValue trimCharacterString) {
            return this;
        }

        @Override
        public TextValue reverse() {
            return this;
        }

        @Override
        public TextValue plus(TextValue other) {
            return other;
        }

        @Override
        public boolean startsWith(TextValue other) {
            return other.isEmpty();
        }

        @Override
        public boolean endsWith(TextValue other) {
            return other.isEmpty();
        }

        @Override
        public boolean contains(TextValue other) {
            return other.isEmpty();
        }

        @Override
        public TextValue toLower() {
            return this;
        }

        @Override
        public TextValue toUpper() {
            return this;
        }

        @Override
        public TextValue replace(String find, String replace) {
            if (find.isEmpty()) {
                return Values.stringValue(replace);
            } else {
                return this;
            }
        }

        @Override
        public TextValue replaceWithLimit(String find, String replace, int limit) {
            if (find.isEmpty() && limit >= 1) {
                return Values.stringValue(replace);
            } else {
                return this;
            }
        }

        @Override
        public int compareTo(TextValue other) {
            return -other.length();
        }

        @Override
        protected Matcher matcher(Pattern pattern) {
            return pattern.matcher("");
        }

        @Override
        protected String value() {
            return "";
        }

        @Override
        public long estimatedHeapUsage() {
            return 0;
        }

        @Override
        public ValueRepresentation valueRepresentation() {
            return ValueRepresentation.UTF16_TEXT;
        }
    };
}
