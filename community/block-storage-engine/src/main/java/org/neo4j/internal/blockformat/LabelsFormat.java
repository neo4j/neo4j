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

import static java.lang.Integer.max;

import java.util.Arrays;
import org.apache.commons.lang3.ArrayUtils;
import org.neo4j.internal.helpers.Numbers;

/**
 * <pre>
 *
 * Format:
 * [HEADER][LABELS...]
 *
 * HEADER:
 * [10nn,bbbb][2B labels]
 * [0nnn,bbbb][4B labels]
 * [11 b,bbbb][uuuu,uuuu][8B labels][8B labels]...
 * n: number of labels, 1-based (actual value is read value + 1)
 * b: bits per label ID, 1-based (actual value is read value + 1)
 * u: num unused bits in last carrier
 *
 * Each label ID is delta compressed
 *
 * NOTE: for label data where total number of bits > 32 the labels size will always be
 * 2 + 8*n which means that X1 header labelsSize values of e.g. 59, 60, 61 and 62 cannot exist
 * and can therefore be used as other types of markers.
 *
 * </pre>
 */
public class LabelsFormat {
    @SuppressWarnings("unused")
    public static final int NON_EXTENDED_VARIANT_HEADER_SIZE = 1;

    public static final int EXTENDED_VARIANT_HEADER_SIZE = 2;
    public static final int COMPACT_LABELS_FORMAT_MAX_SIZE = 5;

    public static int calculateLabelsSize(int... labels) {
        if (labels == null || labels.length == 0) {
            return 0;
        }

        final var bitsPerLabel = calculateNumBitsPerLabel(labels);
        final var totalNumBits = bitsPerLabel * labels.length;
        var labelsSize = Byte.BYTES; // for the header
        if (totalNumBits <= 16 && bitsPerLabel <= 16 && labels.length <= 4) {
            labelsSize += Short.BYTES;
        } else if (totalNumBits <= Integer.SIZE && bitsPerLabel <= 16 && labels.length <= 8) {
            labelsSize += Integer.BYTES;
        } else {
            labelsSize += Byte.BYTES;
            var shift = 0;
            for (var i = 0; i < labels.length; i++, shift += bitsPerLabel) {
                final var lsbNumBits = Long.SIZE - shift;
                if (shift + bitsPerLabel > Long.SIZE) {
                    // doesn't fit completely in this round so a longs worth of data will be written
                    labelsSize += Long.BYTES;
                    shift = -lsbNumBits;
                }
            }
            if (shift > 0) {
                labelsSize += Long.BYTES;
            }
        }
        return labelsSize;
    }

    public static void write(int[] labels, BlockByteBuffer buffer) {
        // Assume sorted labels
        final var bitsPerLabel = calculateNumBitsPerLabel(labels);
        final var totalNumBits = bitsPerLabel * labels.length;
        if (totalNumBits <= 16 && bitsPerLabel <= 16 && labels.length <= 4) {
            buffer.put(threeByteVariantHeader(labels.length, bitsPerLabel));
            buffer.putShort(Numbers.safeCastIntToUnsignedShort(buildLabelDeltas(labels, bitsPerLabel)));
        } else if (totalNumBits <= Integer.SIZE && bitsPerLabel <= 16 && labels.length <= 8) {
            buffer.put(fiveByteVariantHeader(labels.length, bitsPerLabel));
            buffer.putInt(buildLabelDeltas(labels, bitsPerLabel));
        } else {
            buffer.put(extendedVariantHeader(bitsPerLabel));
            buffer.put((byte) (Long.SIZE - (((totalNumBits - 1) % Long.SIZE) + 1)));
            var carrier = 0L;
            var prev = 0;
            var shift = 0;
            for (var i = 0; i < labels.length; i++, shift += bitsPerLabel) {
                final var label = labels[i];
                final var delta = label - prev;
                // Even if all bits won't fit we've filled it with at least the lsb of this label
                final var lsbNumBits = Long.SIZE - shift;
                final var activeDelta = shift == 0 ? delta : delta & ((1L << lsbNumBits) - 1);
                carrier |= activeDelta << shift;
                if (shift + bitsPerLabel > Long.SIZE) {
                    // Doesn't fit completely in this carrier, write the number of bits that fit, write/reset
                    // carrier
                    // and add the rest of the bits
                    buffer.putLong(carrier);
                    carrier = delta >>> lsbNumBits;
                    shift = -lsbNumBits;
                }
                prev = label;
            }
            if (shift > 0) {
                buffer.putLong(carrier);
            }
        }
    }

    public static HeaderState validate(ReadBuffer buffer, int dataSize) {
        final var initialPos = buffer.position();
        try {
            final var header = buffer.get();

            final int requiredBitsForLabels;
            final int labelDataBits;
            var unusedBits = 0L;
            if ((header & 0b1100_0000) == 0b1000_0000) // 3B variant
            {
                labelDataBits = Short.SIZE;
                final var bitsPerLabel = (header & 0xF) + 1;
                final var length = ((header & 0b11_0000) >>> 4) + 1;
                requiredBitsForLabels = bitsPerLabel * length;
                if (requiredBitsForLabels < labelDataBits) {
                    unusedBits = (buffer.getShort() & 0xFFFF) >>> requiredBitsForLabels;
                }
            } else if ((header & 0b1000_0000) == 0) // 5B variant
            {
                labelDataBits = Integer.SIZE;
                final var bitsPerLabel = (header & 0xF) + 1;
                final var length = (header >>> 4) + 1;
                requiredBitsForLabels = bitsPerLabel * length;
                if (requiredBitsForLabels < labelDataBits) {
                    unusedBits = (buffer.getInt() & 0xFFFFFFFFL) >>> requiredBitsForLabels;
                }
            } else {
                final var bitsPerLabel = (header & 0x1F) + 1;
                if (bitsPerLabel == Integer.SIZE) {
                    return HeaderState.INVALID_BIT_PER_LABEL;
                }

                final var labelDataSize = dataSize - 2;
                final var numUnusedBitsInLastCarrier = buffer.get() & 0xFF;
                requiredBitsForLabels = (labelDataSize * Byte.SIZE) - numUnusedBitsInLastCarrier;
                labelDataBits = requiredBitsForLabels; // no way to calc this

                if (requiredBitsForLabels % bitsPerLabel != 0) {
                    return HeaderState.EXCESS_BITS;
                }

                var dataLongsToRead = labelDataSize / Byte.SIZE;
                while (true) {
                    final var labelData = buffer.getLong();
                    if (--dataLongsToRead == 0) {
                        final var shift = Long.SIZE - numUnusedBitsInLastCarrier;
                        if (shift > 0 && shift < Long.SIZE) {
                            unusedBits = labelData >>> shift;
                        }
                        break;
                    }
                }
            }

            if (requiredBitsForLabels > labelDataBits) {
                return HeaderState.EXCESS_BYTES;
            }

            return unusedBits == 0 ? HeaderState.EXPECTED : HeaderState.EXCESS_BITS;
        } finally {
            // reset back to original location
            buffer.position(initialPos);
        }
    }

    static int calculateNumBitsPerLabel(int[] labels) {
        var prev = 0;
        var highestNumBits = 1;
        for (var label : labels) {
            checkLabelRange(label);
            final var delta = label - prev;
            highestNumBits = max(highestNumBits, numBitsOf(delta));
            prev = label - 1;
        }
        return highestNumBits;
    }

    private static void checkLabelRange(int label) {
        if (label < 0) {
            throw new IllegalArgumentException("Illegal label token ID " + label);
        }
    }

    public static byte threeByteVariantHeader(int labelCount, int bitsPerLabel) {
        return nonExtendedHeaderByte((byte) 0b1000_0000, labelCount, bitsPerLabel);
    }

    public static byte fiveByteVariantHeader(int labelCount, int bitsPerLabel) {
        return nonExtendedHeaderByte((byte) 0, labelCount, bitsPerLabel);
    }

    public static byte extendedVariantHeader(int bitsPerLabel) {
        var header = (byte) 0b1100_0000;
        header |= bitsPerLabel - 1;
        return header;
    }

    private static byte nonExtendedHeaderByte(byte base, int labelCount, int bitsPerLabel) {
        var header = base;
        header |= (labelCount - 1) << 4;
        header |= bitsPerLabel - 1;
        return header;
    }

    private static int buildLabelDeltas(int[] labels, int bitsPerLabel) {
        var carrier = 0;
        var prev = 0;
        for (int i = 0, shift = 0; i < labels.length; i++, shift += bitsPerLabel) {
            final var label = labels[i];
            final var delta = label - prev;
            carrier |= delta << shift;
            prev = label;
        }
        return carrier;
    }

    private static int numBitsOf(int delta) {
        return Integer.SIZE - Integer.numberOfLeadingZeros(delta);
    }

    private static long mask(int bits) {
        return (1L << bits) - 1;
    }

    public static class Reader {
        private ReadBuffer buffer;
        private int bitsPerLabel;
        private int endOffset;
        private long mask;
        private boolean extendedFormat;

        private long carrier;
        private int shift;
        private int label;
        private int length;
        private int count;

        /**
         * @return number of labels to be read, to be nice to the use case of getting all labels
         */
        public int initialize(ReadBuffer buffer, int dataSize) {
            this.buffer = buffer;
            endOffset = buffer.position() + dataSize;
            final var header = buffer.get();
            label = 0;
            shift = 0;
            count = 0;
            if ((header & 0b1100_0000) == 0b1000_0000) // 3B variant
            {
                extendedFormat = false;
                carrier = buffer.getShort() & 0xFFFF;
                bitsPerLabel = (header & 0xF) + 1;
                length = ((header & 0b11_0000) >>> 4) + 1;
            } else if ((header & 0b1000_0000) == 0) // 5B variant
            {
                extendedFormat = false;
                carrier = buffer.getInt() & 0xFFFFFFFFL;
                bitsPerLabel = (header & 0xF) + 1;
                length = (header >>> 4) + 1;
            } else {
                extendedFormat = true;
                final var numUnusedBitsInLastCarrier = buffer.get() & 0xFF;
                final var totalNumBits = ((endOffset - buffer.position()) * Byte.SIZE) - numUnusedBitsInLastCarrier;
                bitsPerLabel = (header & 0x1F) + 1;
                length = totalNumBits / bitsPerLabel;
                carrier = buffer.getLong();
            }
            mask = mask(bitsPerLabel);
            return length;
        }

        public boolean next() {
            int prevLabel = label;
            boolean isFirst = count == 0;
            while (unsanitizedNext()) {
                // Having the label != prevLabel check "heals" an issue where a node could have gotten a duplicate
                // label (block storage engine didn't prevent this before, but just relied on kernel to sanitize).
                // The second condition is there to support label:0 as the first label.
                boolean isSaneLabel = label != prevLabel || (label == 0 && isFirst);
                assert isSaneLabel
                        : "Labels deserialization found duplicate: " + label + ", count: " + count + ", length:"
                                + length;
                if (isSaneLabel) {
                    return true;
                }
                prevLabel = label;
            }
            return false;
        }

        /**
         * Tries to read decode the next label. This read is not sanitized so duplicate labels are possible,
         * even though there's not even a theoretical possibility of that happening if this storage engine
         * is used from kernel transactionally. The concept of sanitizing the read labels exists because one
         * duplicate label was discovered in the wild with unknown origin. This duplicate label was such that
         * it caused lots of problems. Calling {@link #next()} should be preferred to keep the format more resilient.
         * @return {@code true} if a label was read and decoded, otherwise {@code false}.
         */
        public boolean unsanitizedNext() {
            if (count >= length) {
                return false;
            }

            int delta = (int) (carrier & mask);
            int thisShift = bitsPerLabel;
            if (extendedFormat && shift + bitsPerLabel > Long.SIZE) {
                assert buffer.position() < endOffset
                        : "Trying to read more label data than available in buffer, buffer.position()="
                                + buffer.position() + ", endOffset=" + endOffset;
                int lsbNumBits = Long.SIZE - shift;
                carrier = buffer.getLong();
                int msb = (int) (carrier & (mask >>> lsbNumBits));
                delta |= msb << lsbNumBits;
                thisShift = bitsPerLabel - lsbNumBits;
                shift = 0;
            }

            label += delta;
            shift += thisShift;
            carrier >>>= thisShift;
            count++;
            return true;
        }

        public int label() {
            return label;
        }

        public int bitsPerLabel() {
            return bitsPerLabel;
        }

        public int[] labels(ReadBuffer buffer) {
            return labels(buffer, buffer.limit());
        }

        public int[] labels(ReadBuffer buffer, int dataSize) {
            if (buffer == null) {
                return ArrayUtils.EMPTY_INT_ARRAY;
            }
            int numLabels = initialize(buffer, dataSize);
            int[] labels = new int[numLabels];
            int index = 0;
            while (next()) {
                labels[index++] = label();
            }
            assert index == numLabels
                    : "Labels deserialization found fewer labels than header suggested. found:" + index + ", count: "
                            + count + ", length:" + length + ", extendedFormat:" + extendedFormat + ", bitsPerLabel:"
                            + bitsPerLabel;
            return index == numLabels ? labels : Arrays.copyOf(labels, index);
        }

        public int[] labels(byte[] array) {
            if (array == null) {
                return ArrayUtils.EMPTY_INT_ARRAY;
            }
            return labels(BlockByteBuffer.wrap(array));
        }

        static ReadBuffer compactLabelBuffer(long labelDataLittleEndian) {
            return new FastLabelsReadBuffer(labelDataLittleEndian);
        }

        /**
         * This class is ONLY used for reading labels of 3B or 5B variants.
         * Access pattern is ALWAYS get() then getShort or getInt
         */
        private static class FastLabelsReadBuffer implements ReadBuffer {
            private final long data;

            private FastLabelsReadBuffer(long labelDataLittleEndian) {
                this.data = labelDataLittleEndian;
            }

            @Override
            public byte get() {
                return (byte) (data & 0xFF);
            }

            @Override
            public short getShort() {
                return (short) ((data >>> 8) & 0xFFFF);
            }

            @Override
            public int getInt() {
                return (int) (data >>> 8);
            }

            @Override
            public int position() {
                return 0;
            }

            @Override
            public byte get(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public short getShort(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public char getChar() {
                throw new UnsupportedOperationException();
            }

            @Override
            public char getChar(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public int getInt(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long getLong() {
                throw new UnsupportedOperationException();
            }

            @Override
            public long getLong(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ReadBuffer get(byte[] bytes) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ReadBuffer get(byte[] bytes, int arrayOffset, int length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void skip(int bytes) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ReadBuffer position(int position) {
                throw new UnsupportedOperationException();
            }

            @Override
            public int limit() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isUnsafe() {
                return false;
            }

            @Override
            public void handleException(String message) {
                throw new IllegalStateException(message);
            }
        }
    }

    public enum HeaderState {
        INVALID_BIT_PER_LABEL,
        EXCESS_BYTES,
        EXCESS_BITS,
        EXPECTED
    }
}
