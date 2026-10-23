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
package org.neo4j.importing.sleipnir.csv;

import static org.neo4j.importing.sleipnir.csv.SWARUtil.broadcast;
import static org.neo4j.importing.sleipnir.csv.SWARUtil.prefixXor;

import java.nio.ByteBuffer;

/**
 * Finds the field separators and line endings outside quoted fields, using SIMD-within-a-register.
 * <p>
 * Under {@link QuoteMode#STRICT} a quote counts when the byte before it is a separator, a line ending or the
 * start of the input, when it follows a counted quote (a doubled pair), or when it is inside a quoted field.
 * Anywhere else, as in {@code ab"cd}, it is data, so a stray quote cannot merge its row with the next. A
 * closing quote followed by data, as in {@code "b"c}, still closes for the same reason. The rule only looks
 * backwards, so a run of adjacent quotes counts or is data as a whole.
 * <p>
 * Under {@link QuoteMode#ANYWHERE} every unescaped quote toggles, which the block format importer relies on.
 * <p>
 * Holds the dialect and the quote and escape state every stream carries between calls; subclasses decide what
 * a scan writes out.
 */
public abstract class AbstractCsvStream implements CsvStream {
    protected static final byte ESCAPE_CHARACTER = '\\';
    protected static final byte NEW_LINE_CHARACTER = '\n';
    protected static final long ESCAPE_NEEDLE = broadcast(ESCAPE_CHARACTER);
    protected static final long NEW_LINE_NEEDLE = broadcast(NEW_LINE_CHARACTER);
    private static final long ODD_BITS = 0xAAAAAAAAAAAAAAAAL;

    protected final byte separatorCharacter;
    protected final long separatorCharacterNeedle;
    protected final byte quoteCharacter;
    protected final long quoteCharacterNeedle;
    protected final boolean legacyStyleEscape;
    /** False for {@link QuoteMode#ANYWHERE}: every unescaped quote is significant. */
    protected final boolean strictQuotes;

    /**
     * Carry over quote state. Either 0 or -1, so it doubles as an all-lanes mask.
     */
    protected long prevIterInsideQuote;
    /**
     * Carry over escape state.
     */
    protected long nextIsEscaped;

    /**
     * Whether a quote in the next byte counts whatever the quoted state: the byte before it starts a field - a
     * separator or a line ending - or is a quote that counted, making it the second half of a doubled pair.
     * True to begin with: a scan starts at the start of a row.
     */
    protected boolean previousJustifiesQuote = true;

    /** The last byte scanned, or -1 if none has been: what {@link #endState()} hands the next scan as its neighbour. */
    protected int lastByte = -1;

    protected AbstractCsvStream(Dialect dialect) {
        this.separatorCharacter = (byte) dialect.separator();
        this.separatorCharacterNeedle = broadcast(dialect.separator());
        this.quoteCharacter = (byte) dialect.quote();
        this.quoteCharacterNeedle = broadcast(dialect.quote());
        this.legacyStyleEscape = dialect.legacyStyleEscape();
        this.strictQuotes = dialect.quoteMode() == QuoteMode.STRICT;
    }

    @Override
    public void validateEnd() {
        if (nextIsEscaped != 0) {
            throw new IllegalStateException("CSV ended with an escape character.");
        }
        if (prevIterInsideQuote != 0) {
            throw new IllegalStateException("CSV ended without closing an open quote.");
        }
    }

    @Override
    public void reset() {
        resetAt(ScanState.START);
    }

    @Override
    public void resetAt(ScanState state) {
        nextIsEscaped = state.nextByteEscaped() ? 1 : 0;
        prevIterInsideQuote = state.insideQuotedField() ? -1 : 0;
        lastByte = state.lastByte();
        previousJustifiesQuote = startsField(lastByte) || state.lastByteCountedQuote();
    }

    @Override
    public ScanState endState() {
        boolean lastByteCountedQuote = lastByte == (quoteCharacter & 0xff) && previousJustifiesQuote;
        return new ScanState(prevIterInsideQuote != 0, nextIsEscaped != 0, lastByteCountedQuote, lastByte);
    }

    /** Ends a scan of {@code buffer}: everything up to its limit has been read. */
    protected final void scanned(ByteBuffer buffer) {
        int limit = buffer.limit();
        if (limit > 0) {
            lastByte = buffer.get(limit - 1) & 0xff;
        }
        buffer.position(limit);
    }

    /**
     * The vector dual-bitmask loops inline this over locals, since state in fields costs them a third of their
     * throughput; the contract tests hold them to it.
     *
     * @param quotes every quote in this block.
     * @param escapedCharacters a bitmask where a 1 represents an escaped character.
     * @param delimiters separators and line endings in this block.
     * @return a bitmask where a 1 represents that the character is inside a quoted field.
     */
    protected long inStringBitmask(long quotes, long escapedCharacters, long delimiters) {
        long candidates = quotes & ~escapedCharacters;
        if (!strictQuotes) {
            return everyQuoteToggles(candidates, delimiters);
        }
        long quotedMask = prefixXor(candidates) ^ prevIterInsideQuote;
        long unjustified = unjustifiedRunStarts(candidates, delimiters, previousJustifiesQuote);
        long counted = candidates;
        // Nothing to undo in the normal case of a file with no malformed quote in it.
        if ((unjustified & ~(quotedMask ^ candidates)) != 0) {
            counted = countedQuotes(candidates, unjustified, prevIterInsideQuote);
            quotedMask = prefixXor(counted) ^ prevIterInsideQuote;
        }
        prevIterInsideQuote = quotedMask >> 63;
        previousJustifiesQuote = (delimiters | counted) < 0;
        return quotedMask;
    }

    /** {@link QuoteMode#ANYWHERE}: every unescaped quote toggles. */
    private long everyQuoteToggles(long candidates, long delimiters) {
        long quotedMask = prefixXor(candidates) ^ prevIterInsideQuote;
        prevIterInsideQuote = quotedMask >> 63;
        previousJustifiesQuote = (delimiters | candidates) < 0;
        return quotedMask;
    }

    /**
     * @param candidates the block's unescaped quotes.
     * @param delimiters the block's separators and line endings.
     * @param previousJustifiesQuote whether the byte before the block starts a field or is a counted quote.
     * @return the first quote of every run of adjacent quotes that has neither a field start nor a counted
     * quote before it, and so counts only inside a quoted field.
     */
    protected static long unjustifiedRunStarts(long candidates, long delimiters, boolean previousJustifiesQuote) {
        return candidates & ~(((candidates | delimiters) << 1) | (previousJustifiesQuote ? 1L : 0L));
    }

    /**
     * Drops the runs of quotes that mean nothing: those starting outside a quoted field with nothing before
     * them to justify a quote. Whether a run starts outside depends on every run before it, so they are
     * settled lowest first, recomputing the quoted state after each. Only malformed input gets here.
     *
     * @param candidates the block's unescaped quotes.
     * @param unjustified what {@link #unjustifiedRunStarts} returned for them.
     * @param carry the quoted state carried into the block, 0 or -1.
     * @return the quotes that count.
     */
    protected static long countedQuotes(long candidates, long unjustified, long carry) {
        // A quote's own bit in the prefix-xor includes its own toggle, so xor it back out for the state before it.
        long strays = unjustified & ~(prefixXor(candidates) ^ carry ^ candidates);
        while (strays != 0) {
            long first = strays & -strays;
            candidates &= ~(((candidates + first) ^ candidates) & candidates);
            unjustified &= -(first << 1);
            strays = unjustified & ~(prefixXor(candidates) ^ carry ^ candidates);
        }
        return candidates;
    }

    /**
     * @return whether a field starts immediately after {@code b}: after a separator, after a line ending, or
     * at the start of the input. Not after a carriage return, which is the byte before a line ending rather
     * than a line ending itself.
     */
    protected boolean startsField(int b) {
        return b < 0 || b == (separatorCharacter & 0xff) || b == (NEW_LINE_CHARACTER & 0xff);
    }

    /** {@link #step} found a byte that is not a boundary. */
    protected static final int NOTHING = 0;
    /** {@link #step} found a field separator outside any quoted field. */
    protected static final int SEPARATOR = 1;
    /** {@link #step} found a line ending outside any quoted field, so a row ends there. */
    protected static final int LINE_ENDING = 2;

    /**
     * Advances the quote and escape state by one byte, and says whether a row or field ends there. Every
     * scalar path goes through this so the same bytes parse the same wherever the block boundaries fall.
     *
     * @param position offset of the byte to consume.
     * @return {@link #NOTHING}, {@link #SEPARATOR} or {@link #LINE_ENDING}.
     */
    protected int step(ByteBuffer buffer, int position) {
        byte b = buffer.get(position);
        boolean escaped = nextIsEscaped != 0;
        nextIsEscaped = 0;
        boolean delimiter = b == separatorCharacter || b == NEW_LINE_CHARACTER;
        int kind = NOTHING;
        boolean countedQuote = false;
        if (legacyStyleEscape && !escaped && b == ESCAPE_CHARACTER) {
            nextIsEscaped = 1;
        } else if (b == quoteCharacter && !escaped) {
            countedQuote = !strictQuotes || previousJustifiesQuote || prevIterInsideQuote != 0;
            if (countedQuote) {
                // All ones, not 1: the vectorized path consumes this as a mask and XORs it across all 64
                // lanes. A plain 1 would only flip lane 0 of the next block.
                prevIterInsideQuote = ~prevIterInsideQuote;
            }
        } else if (delimiter && prevIterInsideQuote == 0) {
            kind = b == separatorCharacter ? SEPARATOR : LINE_ENDING;
        }
        previousJustifiesQuote = delimiter || countedQuote;
        lastByte = b & 0xff;
        return kind;
    }

    @Override
    public int nextRowStart(ByteBuffer buffer, int from) {
        for (int position = from; position < buffer.limit(); position++) {
            if (step(buffer, position) == LINE_ENDING) {
                return position + 1;
            }
        }
        return -1;
    }

    /**
     * Get the next escaped character
     * @param escapeBitmask bitmask of escape characters
     * @return bitmask of escaped characters
     */
    protected long nextEscapedBitmask(long escapeBitmask) {
        long previousIsEscaped = nextIsEscaped;
        if (escapeBitmask == 0) {
            // No new escape characters
            nextIsEscaped = 0;
            return previousIsEscaped;
        }

        // If last iteration ended with an escape, we can ignore the first escape character in this iteration
        long escapeBitmap = escapeBitmask & ~previousIsEscaped;

        // Shift over by 1 so the bitmask is now representing the characters that can be escaped
        long maybeEscapedBitmap = escapeBitmap << 1;

        // A character is only escaped if it is proceeded by an odd number of escape charters, e.g. \\" is not an
        // escaped quotation mark.
        long escapedAndOddBitmap = (maybeEscapedBitmap | ODD_BITS) - escapeBitmap ^ ODD_BITS;

        // Carry over to next iteration.
        nextIsEscaped = (escapedAndOddBitmap & escapeBitmask) >>> 63;

        return escapedAndOddBitmap ^ (escapeBitmask | previousIsEscaped);
    }
}
