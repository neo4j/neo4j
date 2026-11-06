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
package org.neo4j.internal.blockformat.consistency;

import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.function.ThrowingBiConsumer;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockIdType;
import org.neo4j.internal.blockformat.DynamicRecord;
import org.neo4j.internal.blockformat.LabelsFormat;
import org.neo4j.internal.blockformat.NodeFormat;
import org.neo4j.internal.blockformat.Properties;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.logging.Level;
import org.neo4j.test.Tokens;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenHolder;

abstract class BlockGraphDataConsistencyCheckerBaseIT extends BlockConsistencyCheckerBaseIT {
    protected static final int FOUR_BYTE_SIZE_MINIMUM_ID = 1 << (Integer.BYTES - 1) * Byte.SIZE;
    protected static final long HIGH_BIT_LONG = 1L << (Long.SIZE - 1);
    protected static final int X1_EXTENDED_LABEL_DATA_OFFSET =
            NodeFormat.X1_NODE_DATA_HEADER_SIZE + LabelsFormat.EXTENDED_VARIANT_HEADER_SIZE;
    protected static final int XD_DATA_OFFSET = NodeFormat.XD_NODE_DATA_HEADER_SIZE + DynamicRecord.OWNER_ID_SIZE;
    protected static final int XD_EXTENDED_LABEL_DATA_OFFSET =
            XD_DATA_OFFSET + LabelsFormat.EXTENDED_VARIANT_HEADER_SIZE;

    @BeforeEach
    protected void overrideFlags() {
        // The use of DirectDataCreator bypasses count stores; therefore, all non-transactional mutations in these
        // tests will cause additional 'expected' inconsistencies, purely due to the nature of this testing.
        flags = ConsistencyFlags.ALL.withoutCheckCounts();
    }

    protected static void markLabelTokenStoreHighId(Context context, long highId) {
        markLabelTokenStoreHighId(context.stores().labelTokenStore.idGenerator(), highId);
    }

    protected static void markLabelTokenStoreHighId(IdGenerator idGenerator, long highId) {
        idGenerator.setHighId(highId);
        idGenerator.markHighestWrittenAtHighId();
    }

    protected static BlockByteBuffer cloneBufferAndReplacePropertyKey(
            BlockByteBuffer beforeData, int offset, int numberOfPropertiesToSkip, int newKey) {
        final var keysHeader = Properties.readKeysHeader(beforeData.position(offset));
        final var smallKeys = Properties.smallKeysFromKeysHeader(keysHeader);
        final var requiredKeyPosition =
                beforeData.position() + Properties.keySize(smallKeys) * numberOfPropertiesToSkip;
        final var data = cloneToBuffer(beforeData).position(requiredKeyPosition);
        if (smallKeys) {
            final var prevSize = data.getShort(requiredKeyPosition) & Properties.MAX_INLINED_VALUE_SIZE;
            data.putShort(
                    requiredKeyPosition, (short) ((newKey << Properties.NUM_PROPERTY_VALUE_SIZE_BITS) | prevSize));
        } else {
            data.putInt(requiredKeyPosition, newKey);
        }
        return data;
    }

    protected void writeLabelsDirectly(Stores stores, int... labelTokens) throws IOException {
        writeTokensDirectly(stores.labelTokenStore, labelSupplier, tokenHolders.labelTokens(), labelTokens);
    }

    protected void writeRelationshipTypesDirectly(Stores stores, int... relTypes) throws IOException {
        writeTokensDirectly(
                stores.relationshipTypeTokenStore, relTypeSupplier, tokenHolders.relationshipTypeTokens(), relTypes);
    }

    protected void writePropertyKeysDirectly(Stores stores, int... propertyKeys) throws IOException {
        writeTokensDirectly(
                stores.propertyKeyTokenStore, propKeySupplier, tokenHolders.propertyKeyTokens(), propertyKeys);
    }

    private static <TOKEN> void writeTokensDirectly(
            GBPTreeTokenStore store,
            Tokens.Suppliers.Supplier<TOKEN> tagSupplier,
            TokenHolder tokenHolder,
            int... tokens)
            throws IOException {
        for (final var token : tokens) {
            var namedToken = new NamedToken(tagSupplier.get().toString(), token);
            store.writeToken(namedToken, NULL_CONTEXT);
            tokenHolder.addToken(namedToken);
        }
    }

    protected void testAndAssertIdMisMatch(
            ThrowingBiConsumer<Context, KernelTransaction, Exception> inTx, BlockIdType idType) throws Exception {
        testAndAssertIdMisMatch(inTx, c -> {}, idType, 1);
    }

    protected void testAndAssertIdMisMatch(
            ThrowingBiConsumer<Context, KernelTransaction, Exception> inTx,
            ThrowingConsumer<Context, Exception> afterTx,
            BlockIdType idType)
            throws Exception {
        testAndAssertIdMisMatch(inTx, afterTx, idType, 1);
    }

    protected void testAndAssertIdMisMatch(
            ThrowingBiConsumer<Context, KernelTransaction, Exception> inTx,
            ThrowingConsumer<Context, Exception> afterTx,
            BlockIdType idType,
            int numInconsistencies)
            throws Exception {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                inTx.accept(context, tx);
                tx.commit();
            }
            afterTx.accept(context);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.ID_GENERATOR, numInconsistencies)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "IDs for " + idType.name(),
                                    "have mismatching state between store and id generator"));
        }
    }
}
