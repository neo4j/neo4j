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

import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.token.api.NamedToken;

class BlockTokenConsistencyCheckerIT extends BlockGraphDataConsistencyCheckerBaseIT {

    private static final String smallToken = "a";
    private static final String twoPartitionToken = smallToken.repeat(PageCache.PAGE_SIZE * 3 / 2);
    private static final String threePartitionToken = smallToken.repeat(PageCache.PAGE_SIZE * 5 / 2);
    private static final String fourPartitionToken = smallToken.repeat(PageCache.PAGE_SIZE * 7 / 2);
    private int uniqueTokenCount = 0;

    @ConsistentDatabaseTest
    void shouldNotReportConsistentTokens() throws IOException {
        try (var context = new Context()) {
            addTokens(context.stores().labelTokenStore);
            addTokens(context.stores().relationshipTypeTokenStore);
            addTokens(context.stores().propertyKeyTokenStore);
        }
    }

    @InconsistentDatabaseTest
    void shouldReportTokenMissingStart() throws Exception {
        int tokenId;
        try (var context = new Context();
                var preventIdReuse = context.beginTx()) {
            GBPTreeTokenStore tokenStore = context.stores().labelTokenStore;
            addTokens(tokenStore);

            int id = allocateTokenId(tokenStore, twoPartitionToken);
            NamedToken token = new NamedToken(twoPartitionToken, id);
            tokenStore.writeToken(token, CursorContext.NULL_CONTEXT);
            tokenId = token.id();
            NamedToken overwriteToken = new NamedToken(smallToken, tokenId);
            tokenStore.writeToken(overwriteToken, CursorContext.NULL_CONTEXT);
            addTokens(tokenStore);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.LABEL_TOKEN_STORE, 1)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    "Encountered partitioned token with partition id: ",
                                    Integer.toString(tokenId + 1),
                                    " missing its first partition."));
        }
    }

    @InconsistentDatabaseTest
    void shouldReportTokenWithTooManyPartitions() throws Exception {
        int tokenId;
        int firstTokenId;
        try (var context = new Context();
                var preventIdReuse = context.beginTx()) {
            GBPTreeTokenStore tokenStore = context.stores().labelTokenStore;
            addTokens(tokenStore);
            NamedToken token1 = new NamedToken(fourPartitionToken, allocateTokenId(tokenStore, fourPartitionToken));
            firstTokenId = token1.id();
            NamedToken token2 =
                    new NamedToken(threePartitionToken, allocateTokenId(tokenStore, threePartitionToken) - 1);
            tokenStore.writeToken(token1, CursorContext.NULL_CONTEXT);
            tokenStore.writeToken(token2, CursorContext.NULL_CONTEXT);
            NamedToken token = new NamedToken(smallToken, token2.id());
            tokenStore.writeToken(token, CursorContext.NULL_CONTEXT);
            tokenStore.removeToken(token, CursorContext.NULL_CONTEXT);
            tokenId = token.id();
            addTokens(tokenStore);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.LABEL_TOKEN_STORE, 1)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    "Encountered partition with partition id: ",
                                    Integer.toString(tokenId + 2),
                                    " belonging to another token while reading partitioned token with id: ",
                                    Integer.toString(firstTokenId),
                                    "."));
        }
    }

    @InconsistentDatabaseTest
    void shouldReportTokenWithoutAllPartitions() throws Exception {
        int tokenId;
        try (var context = new Context();
                var preventIdReuse = context.beginTx()) {
            GBPTreeTokenStore tokenStore = context.stores().labelTokenStore;
            addTokens(tokenStore);
            NamedToken token1 = new NamedToken(fourPartitionToken, allocateTokenId(tokenStore, fourPartitionToken));
            tokenId = token1.id();
            tokenStore.writeToken(token1, CursorContext.NULL_CONTEXT);
            NamedToken token = new NamedToken(smallToken, token1.id() + 1);
            tokenStore.writeToken(token, CursorContext.NULL_CONTEXT);
            tokenStore.removeToken(token, CursorContext.NULL_CONTEXT);
            addTokens(tokenStore);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.LABEL_TOKEN_STORE, 1)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    "Encountered the end of partitioned token with id: ",
                                    Integer.toString(tokenId),
                                    " before finding all partitions."));
        }
    }

    @InconsistentDatabaseTest
    void shouldReportTokenMissingEnd() throws Exception {
        int tokenId;
        try (var context = new Context();
                var preventIdReuse = context.beginTx()) {
            GBPTreeTokenStore tokenStore = context.stores().labelTokenStore;
            addTokens(tokenStore);
            NamedToken token1 = new NamedToken(fourPartitionToken, allocateTokenId(tokenStore, fourPartitionToken));
            tokenId = token1.id();
            NamedToken token2 = new NamedToken(twoPartitionToken, token1.id() + 2);
            tokenStore.writeToken(token1, CursorContext.NULL_CONTEXT);
            tokenStore.writeToken(token2, CursorContext.NULL_CONTEXT);
            addTokens(tokenStore);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.LABEL_TOKEN_STORE, 1)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    "Encountered next token before reaching the end of previous partitioned token with id: ",
                                    Integer.toString(tokenId),
                                    "."));
        }
    }

    @InconsistentDatabaseTest
    void shouldReportTokenMissingEndAtEndOfTree() throws Exception {
        int tokenId;
        try (var context = new Context();
                var preventIdReuse = context.beginTx()) {
            GBPTreeTokenStore tokenStore = context.stores().labelTokenStore;
            NamedToken token1 = new NamedToken(twoPartitionToken, allocateTokenId(tokenStore, twoPartitionToken));
            tokenId = token1.id();
            NamedToken token2 = new NamedToken(smallToken, token1.id() + 1);
            tokenStore.writeToken(token1, CursorContext.NULL_CONTEXT);
            tokenStore.writeToken(token2, CursorContext.NULL_CONTEXT);
            tokenStore.removeToken(token2, CursorContext.NULL_CONTEXT);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(BlockConsistencyChecker.InconsistencyType.LABEL_TOKEN_STORE, 1)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    "Encountered next token before reaching the end of previous partitioned token with id: ",
                                    Integer.toString(tokenId),
                                    "."));
        }
    }

    private void addTokens(GBPTreeTokenStore store) throws IOException {
        for (int i = 0; i < 5; i++) {
            createToken("b", store);
            createToken("b".repeat(10000), store);
        }
    }

    private void createToken(String tokenStr, GBPTreeTokenStore tokenStore) throws IOException {
        String name = uniqueTokenCount++ + tokenStr;
        NamedToken token = new NamedToken(name, allocateTokenId(tokenStore, name));
        tokenStore.writeToken(token, CursorContext.NULL_CONTEXT);
    }

    private static int allocateTokenId(GBPTreeTokenStore tokenStore, String token) {
        return Math.toIntExact(tokenStore
                .idGenerator()
                .nextConsecutiveIdRange(numberOfPartitions(token), 0, NULL_CONTEXT)
                .id());
    }
}
