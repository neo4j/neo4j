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

/**
 * External relationship ids have the following high level format:
 *
 * [ssss][.. 60 bits ..]
 *
 * There are two major categories of relationship ids, local or mapped.
 *
 * On mapped relationships the [ssss] part is zero and the remaining 60 bits is the id
 * of a RelationshipIdMapRecord that can be read from RelationshipIdMapStore to find
 * more information on the type of the relationship and the involved nodes.
 *
 * For local relationship ids the [ssss] part represents a scheme that defines how the
 * remaining 60 bits are distributed among node id, type and local relationship id
 * within the referred node.
 *
 * There is also a third type that is only used internally within Block, the compact
 * one. Since [ssss] is in the high bits and the local relationships encode information
 * that often is redundant internally the compact version moves the [ssss] part to lower
 * bits and only uses local id or in case of mapped the record id. This makes the
 * compact version much more lightweight to write with vbyte and delta encoding.
 *
 */
public class RelationshipId {
    static final int NUM_SCHEMA_BITS = 4;
    private static final int NUM_BITS_WITHOUT_SCHEMA = Long.SIZE - NUM_SCHEMA_BITS;
    private static final int MAPPED_SCHEME_ID = 0;
    private static final int FIRST_OUTGOING_INDEX;
    private static final int LAST_OUTGOING_INDEX;
    private static final int FIRST_INCOMING_INDEX;
    private static final int LAST_INCOMING_INDEX;
    public static final int MAX_LOCAL_ID = (int) max(9);

    static final LocalScheme[] schemes;

    static {
        schemes = new LocalScheme[(int) max(NUM_SCHEMA_BITS) + 1];
        // DO NOT CHANGE ID OR BIT LAYOUT OF THESE
        // 0 is reserved for mapped ids
        register(1, true, 9, 11, 40); // Outgoing
        register(2, true, 9, 16, 35);
        register(3, true, 5, 20, 35);
        register(4, true, 5, 15, 40);
        register(5, true, 5, 10, 45);
        register(6, false, 9, 11, 40); // Incoming
        register(7, false, 9, 16, 35);
        // For now we do not use the most significant bit since that will cause ids
        // to be negative and there is functionality assuming that that can not happen.
        // Check ValueUtils, RelationshipEntityWrappingValue and TransactionImpl for this.
        //
        // 15 is reserved for representing -1 (invalid)

        int[] outgoingRange = findRange(true);
        int[] incomingRange = findRange(false);
        FIRST_OUTGOING_INDEX = outgoingRange[0];
        LAST_OUTGOING_INDEX = outgoingRange[1];
        FIRST_INCOMING_INDEX = incomingRange[0];
        LAST_INCOMING_INDEX = incomingRange[1];
    }

    private static int[] findRange(boolean outgoing) {
        int firstIndex = -1;
        int lastIndex = -1;
        for (int i = 1; i < schemes.length; i++) {
            var scheme = schemes[i];
            if (scheme != null) {
                if (scheme.outgoing == outgoing) {
                    if (firstIndex == -1) {
                        firstIndex = i;
                    }
                    assert lastIndex == -1 || i == lastIndex + 1
                            : "Schemes of outgoing=" + outgoing + " are not consecutive";
                    assert lastIndex == -1 || scheme.numLocalBits <= schemes[lastIndex].numLocalBits
                            : "Schemes of outgoing=" + outgoing + " does not have (desc) ordered numLocalBits";
                    lastIndex = i;
                }
            }
        }
        assert firstIndex >= 1;
        assert lastIndex >= firstIndex;
        return new int[] {firstIndex, lastIndex};
    }

    private static void register(int schemeId, boolean outgoing, int numLocalBits, int numTypeBits, int numNodeBits) {
        assert schemeId != 0 : "Reserved for mapped";
        assert schemeId != 15 : "Reserved for NULL and negative";
        assert schemes[schemeId] == null;
        schemes[schemeId] = new LocalScheme(schemeId, outgoing, numLocalBits, numTypeBits, numNodeBits);
    }

    public static class LocalScheme {
        private final int schemeId;
        private final boolean outgoing;
        private final int numLocalBits;
        private final int numTypeBits;
        private final int numNodeBits;

        // Format from high bits to low bits:
        //   scheme, local id, type, node
        private LocalScheme(int schemeId, boolean outgoing, int numLocalBits, int numTypeBits, int numNodeBits) {
            assert (NUM_SCHEMA_BITS + numLocalBits + numTypeBits + numNodeBits) == Long.SIZE;
            this.schemeId = schemeId;
            this.outgoing = outgoing;
            this.numLocalBits = numLocalBits;
            this.numTypeBits = numTypeBits;
            this.numNodeBits = numNodeBits;
        }

        int id() {
            return schemeId;
        }

        // Part of scheme
        public boolean isOutgoing() {
            return outgoing;
        }

        public int localId(long relationshipId) {
            assert !isMapped(relationshipId);
            var localId = (relationshipId << NUM_SCHEMA_BITS) >>> (NUM_SCHEMA_BITS + numTypeBits + numNodeBits);
            assert localId >= 0 && localId <= Integer.MAX_VALUE;
            return (int) localId;
        }

        public int maxLocalId() {
            return (int) max(numLocalBits);
        }

        public int type(long relationshipId) {
            assert !isMapped(relationshipId);
            return (int) ((relationshipId << (NUM_SCHEMA_BITS + numLocalBits))
                    >>> (NUM_SCHEMA_BITS + numLocalBits + numNodeBits));
        }

        int maxType() {
            return (int) max(numTypeBits);
        }

        public long nodeId(long relationshipId) {
            assert !isMapped(relationshipId);
            return (relationshipId << (NUM_SCHEMA_BITS + numLocalBits + numTypeBits))
                    >>> (NUM_SCHEMA_BITS + numLocalBits + numTypeBits);
        }

        long maxNodeId() {
            return max(numNodeBits);
        }

        public long encode(long nodeId, int type, int localId) {
            assert (Integer.SIZE - Integer.numberOfLeadingZeros(localId)) <= numLocalBits;
            assert (Integer.SIZE - Integer.numberOfLeadingZeros(type)) <= numTypeBits;
            assert (Long.SIZE - Long.numberOfLeadingZeros(nodeId)) <= numNodeBits;
            return ((long) schemeId << NUM_BITS_WITHOUT_SCHEMA)
                    | ((long) localId << (numTypeBits + numNodeBits))
                    | ((long) type << numNodeBits)
                    | nodeId;
        }

        public static LocalScheme decode(long relationshipId) {
            var schemeId = schemeIdFromRelationshipId(relationshipId);
            if (schemeId == MAPPED_SCHEME_ID) {
                throw new RuntimeException("Decoding local scheme from mapped relationship");
            }
            return schemes[schemeId];
        }

        public static LocalScheme get(long nodeId, int type, boolean outgoing) {
            // Pick the scheme that gives the most local ids given the number of
            // bits needed to represent type and node id.
            var numberOfBitsForType = requiredBitsFor(type);
            var numberOfBitsForNode = requiredBitsFor(nodeId);
            int first;
            int last;
            if (outgoing) {
                first = FIRST_OUTGOING_INDEX;
                last = LAST_OUTGOING_INDEX;
            } else {
                first = FIRST_INCOMING_INDEX;
                last = LAST_INCOMING_INDEX;
            }
            // Zero is reserved for mapped
            // We always want to return a scheme that fits that has the largest possible numLocalBits,
            // however keeping the schemes ordered by numLocalBits (desc) lets us return the first
            // candidate that fits.
            for (var i = first; i <= last; i++) {
                var candidate = schemes[i];
                if (numberOfBitsForNode <= candidate.numNodeBits && numberOfBitsForType <= candidate.numTypeBits) {
                    return candidate;
                }
            }
            return null;
        }
    }

    private static int schemeIdFromRelationshipId(long relationshipId) {
        // Scheme is in high bits
        return (int) (relationshipId >>> NUM_BITS_WITHOUT_SCHEMA);
    }

    public static boolean isMapped(long relationshipId) {
        return schemeIdFromRelationshipId(relationshipId) == MAPPED_SCHEME_ID;
    }

    public static long maxMapped() {
        return max(NUM_BITS_WITHOUT_SCHEMA);
    }

    public static long toCompact(long relationshipId) {
        var schemeId = schemeIdFromRelationshipId(relationshipId);
        if (schemeId == 0) {
            // Mapped
            return relationshipId << NUM_SCHEMA_BITS;
        }
        var scheme = schemes[schemeId];
        assert scheme != null;
        var localId = (long) scheme.localId(relationshipId);
        return (localId << NUM_SCHEMA_BITS) | (long) schemeId;
    }

    public static long fromCompact(
            long compactRelationshipId, long nodeId, long otherNodeId, int type, boolean outgoing) {
        var schemeId = (int) ((compactRelationshipId << NUM_BITS_WITHOUT_SCHEMA) >>> NUM_BITS_WITHOUT_SCHEMA);
        if (schemeId == 0) {
            return compactRelationshipId >>> NUM_SCHEMA_BITS;
        }
        var scheme = schemes[schemeId];
        assert scheme != null : schemeId;
        var localId = (int) (compactRelationshipId >>> NUM_SCHEMA_BITS);
        var owningId = scheme.isOutgoing() ? (outgoing ? nodeId : otherNodeId) : (outgoing ? otherNodeId : nodeId);
        return scheme.encode(owningId, type, localId);
    }

    public static String toString(long relationshipId) {
        if (isMapped(relationshipId)) {
            return String.format("RelationshipId[mapped=%d]", relationshipId);
        }
        var scheme = LocalScheme.decode(relationshipId);
        if (scheme == null) {
            return String.format("RelationshipId[Bad format=%d]", relationshipId);
        }
        return String.format(
                "RelationshipId[node=%d, type=%d, localId=%d, scheme=%d]",
                scheme.nodeId(relationshipId),
                scheme.type(relationshipId),
                scheme.localId(relationshipId),
                scheme.schemeId);
    }

    private static long max(int numBits) {
        return (1L << numBits) - 1;
    }

    private static int requiredBitsFor(long x) {
        assert x >= 0;
        return x != 0 ? Long.SIZE - Long.numberOfLeadingZeros(x) : 1;
    }
}
