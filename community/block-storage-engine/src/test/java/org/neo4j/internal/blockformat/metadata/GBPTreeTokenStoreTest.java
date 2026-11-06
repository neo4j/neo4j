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

import static java.lang.Integer.max;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.metadata.TokenLayout.BYTES_PER_PARTITION;
import static org.neo4j.internal.blockformat.metadata.TokenLayout.MAX_PARTITIONS;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.needsPartitioning;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;
import static org.neo4j.internal.helpers.collection.Iterables.asSet;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.BlockTokenLengthValidator;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.IllegalTokenNameException;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.string.UTF8;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenType;

@PageCacheExtension
@RandomSupportExtension
class GBPTreeTokenStoreTest {
    @Inject
    private TestDirectory testDirectory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    @Inject
    private RandomSupport random;

    @Test
    void shouldCreateAndLoadTokens() throws Exception {
        // given
        try (GBPTreeTokenStore store = openStore()) {
            Set<NamedToken> expected = new HashSet<>();
            for (int i = 0; i < 10; i++) {
                String name = "Token_" + i;
                int id = allocateTokenId(store, name);
                NamedToken token = new NamedToken(name, id);
                store.writeToken(token, NULL_CONTEXT);
                expected.add(token);
            }

            // when
            Set<NamedToken> found = new HashSet<>(store.loadTokens(NULL_CONTEXT));

            // then
            assertThat(found).isEqualTo(expected);
            for (NamedToken expectedToken : expected) {
                NamedToken loadedToken = store.loadToken(expectedToken.id(), NULL_CONTEXT);
                assertThat(loadedToken).isEqualTo(expectedToken);
            }
        }
    }

    @Test
    void shouldKeepTokensBetweenRestarts() throws Exception {
        // given
        Set<NamedToken> expected = new HashSet<>();
        try (GBPTreeTokenStore store = openStore()) {
            store.start();
            for (int i = 0; i < 5; i++) {
                String name = "Token_" + i;
                int id = allocateTokenId(store, name);
                NamedToken token = new NamedToken(name, id, false);
                store.writeToken(token, NULL_CONTEXT);
                int skip = random.nextInt(1, 5);
                for (int s = 0; s < skip; s++) {
                    allocateTokenId(store, "skipToken" + s);
                }
                expected.add(token);
            }

            // when
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }

        // then
        try (GBPTreeTokenStore store = openStore()) {
            assertThat(asSet(store.loadTokens(NULL_CONTEXT))).isEqualTo(expected);
            int newId = allocateTokenId(store, "New token");
            NamedToken newToken = new NamedToken("New token", newId);
            store.writeToken(newToken, NULL_CONTEXT);
            expected.forEach(token -> assertThat(newId).isNotEqualTo(token.id()));
            expected.add(newToken);
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        // and even then another one after another restart
        try (GBPTreeTokenStore store = openStore()) {
            assertThat(asSet(store.loadTokens(NULL_CONTEXT))).isEqualTo(expected);
            int newId = allocateTokenId(store, "Last token");
            store.writeToken(new NamedToken("Last token", newId), NULL_CONTEXT);
            expected.forEach(token -> assertThat(newId).isNotEqualTo(token.id()));
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
    }

    @Test
    void shouldStartAllocatingAtIdZero() throws Exception {
        // given
        try (var store = openStore()) {
            // when
            var firstId = allocateTokenId(store, "token");

            // then
            assertThat(firstId).isZero();
        }
    }

    @Test
    void shouldRebuildIdGenerator() throws Exception {
        // given
        var tokens = new HashSet<NamedToken>();
        var highestId = -1;
        try (var store = openStore()) {
            // a couple of created tokens
            for (var i = 0; i < 100; i++) {
                String name = "Token" + i;
                var token = new NamedToken(name, allocateTokenId(store, name));
                store.writeToken(token, NULL_CONTEXT);
                tokens.add(token);
                highestId = max(highestId, token.id());
            }

            // some deleted here and there
            var tokensIterator = tokens.iterator();
            while (tokensIterator.hasNext()) {
                var token = tokensIterator.next();
                if (random.nextFloat() < 0.1 && token.id() != highestId) {
                    store.removeToken(token, NULL_CONTEXT);
                    tokensIterator.remove();
                }
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }

        // when deleting the .id file and opening the store again
        fileSystem.deleteFile(file().resolveSibling(file().getFileName() + ID_FILE_SUFFIX));
        try (var store = openStore()) {
            // then
            assertThat(new HashSet<>(store.loadTokens(NULL_CONTEXT))).isEqualTo(tokens);
            assertThat(store.idGenerator().getHighId()).isEqualTo(highestId + 1);
        }
    }

    @Test
    void shouldHandlePartitionMaxSizedToken() throws Exception {
        try (var store = openStore()) {
            String name = "a".repeat(BYTES_PER_PARTITION);
            var id = allocateTokenId(store, name);
            assertThat(needsPartitioning(name)).isFalse();
            store.writeToken(new NamedToken(name, id), NULL_CONTEXT);
            assertThat(store.getHighId()).isEqualTo(1);
            NamedToken loadedToken = store.loadToken(id, NULL_CONTEXT);
            assertThat(loadedToken.name()).isEqualTo(name);
        }
    }

    @Test
    void shouldAllocateManyIdsForHugeToken() throws Exception {
        try (var store = openStore()) {
            String name = getStringWithByteSize(20000);
            var id = allocateTokenId(store, name);
            store.writeToken(new NamedToken(name, id), NULL_CONTEXT);
            assertThat(store.getHighId()).isEqualTo(20000 / BYTES_PER_PARTITION + 1);
        }
    }

    @Test
    void shouldHandleMaxSizedGQLCompliantMaxLengthString() throws Exception {
        try (var store = openStore()) {
            // Let's take a 4B character 😃
            String name = "\uD83D\uDE03".repeat(BlockTokenLengthValidator.GQL_COMPLIANT_TOKEN_MAX_LIMIT);
            var id = allocateTokenId(store, name);
            NamedToken token = new NamedToken(name, id);
            store.writeToken(token, NULL_CONTEXT);
            NamedToken loadedToken = store.loadToken(id, NULL_CONTEXT);
            assertThat(loadedToken).isEqualTo(token);
        }
    }

    @Test
    void shouldReadAndWriteHugeTokens() throws Exception {
        // given
        Map<Integer, NamedToken> tokens = new HashMap<>();
        try (var store = openStore()) {
            for (int i = 0; i < 20; i++) {
                String name;
                if (i % 2 == 1) {
                    name = getStringWithByteSize(5000 * (i + 1));
                    assertThat(needsPartitioning(name)).isTrue();
                } else {
                    name = getStringWithByteSize(100); // interleave some small tokens
                }
                // when
                var id = allocateTokenId(store, name);
                NamedToken token = new NamedToken(name, id);
                store.writeToken(token, NULL_CONTEXT);

                // then
                NamedToken loadedToken = store.loadToken(id, NULL_CONTEXT);
                assertThat(loadedToken).isEqualTo(token);

                tokens.put(id, token);
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }

        // Should survive restart
        try (var store = openStore()) {
            List<NamedToken> loaded = store.loadTokens(NULL_CONTEXT);
            assertThat(loaded).hasSize(tokens.size());
            for (NamedToken token : loaded) {
                assertThat(token).isEqualTo(tokens.get(token.id()));
            }
        }
    }

    @Test
    void shouldNotWriteTokenExceedingMaxPartitions() throws Exception {
        try (var store = openStore()) {
            String name = getStringWithByteSize(BYTES_PER_PARTITION * MAX_PARTITIONS + 1);
            assertThatThrownBy(() -> allocateTokenId(store, name)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> store.writeToken(new NamedToken(name, 0), NULL_CONTEXT))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void shouldWriteAndRemoveHugeTokens() throws Exception {
        // given
        try (var store = openStore()) {
            List<NamedToken> tokens = new ArrayList<>();
            int idsPerToken = 20000 / BYTES_PER_PARTITION + 1;
            int numTokensToDelete = 3;
            int numSmallTokensToKeep = numTokensToDelete;
            for (int i = 0; i < numTokensToDelete; i++) {
                String name = getStringWithByteSize(20000);
                var id = allocateTokenId(store, name);
                NamedToken token = new NamedToken(name, id);
                store.writeToken(token, NULL_CONTEXT);
                tokens.add(token);
                assertThat(store.getHighId()).isEqualTo((i + 1) * idsPerToken + i);

                // interleave with small tokens we don't remove
                store.writeToken(new NamedToken("foo", allocateTokenId(store, "foo")), NULL_CONTEXT);
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

            int numIdsForHugeTokens = idsPerToken * numTokensToDelete;
            assertThat(store.getHighId()).isEqualTo(numIdsForHugeTokens + numSmallTokensToKeep);
            assertThat(store.idGenerator().getUnusedIdCount()).isZero();

            for (NamedToken token : tokens) {
                store.removeToken(token, NULL_CONTEXT);
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

            assertThat(store.idGenerator().getUnusedIdCount()).isEqualTo(numIdsForHugeTokens);
        }
    }

    @Test
    void shouldWriteSmallTokensBackwardsCompatible() throws Exception {
        List<NamedToken> tokens = new ArrayList<>();
        try (var store = openStore()) {
            for (int i = 0; i < 10; i++) {
                String name = random.nextAlphaNumericString(10, 5000);
                var id = allocateTokenId(store, name);
                NamedToken token = new NamedToken(name, id);
                store.writeToken(token, NULL_CONTEXT);
                tokens.add(token);
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }

        try (var store = openStore(new LegacyReadingTokenLayout())) {
            assertThat(store.loadTokens(NULL_CONTEXT)).isEqualTo(tokens);
        }
    }

    @Test
    void shouldHandleLargeTokensInRecoveryScenario() throws Exception {
        // This scenario mimics the recovery behavior
        NamedToken token;
        try (var store = openStore()) {
            String name = getStringWithByteSize(1000);
            var id = allocateTokenId(store, name);
            token = new NamedToken(name, id);
            store.writeToken(token, NULL_CONTEXT);
            // simulate crash with no checkpoint
        }

        try (var store = openStore()) {
            // reverse recovery
            store.removeToken(token, NULL_CONTEXT);
            // forward recovery
            store.writeToken(token, NULL_CONTEXT);
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var store = openStore()) {
            assertThat(store.loadToken(token.id(), NULL_CONTEXT)).isEqualTo(token);
        }
    }

    @Test
    void shouldRemoveNameDuplicatesWithLenient() throws Exception {
        try (var store = openStore()) {
            NamedToken token = new NamedToken("a", allocateTokenId(store, "a"));
            NamedToken tokenNameCopy = new NamedToken("a", allocateTokenId(store, "a"));

            store.writeToken(token, CursorContext.NULL_CONTEXT);
            store.writeToken(tokenNameCopy, CursorContext.NULL_CONTEXT);

            var tokens = store.loadTokens(true, NULL_CONTEXT);
            var tokens2 = store.loadTokens(NULL_CONTEXT);
            assertThat(tokens).hasSize(1);
            assertThat(tokens2).hasSize(2);
        }
    }

    @Test
    void shouldNotWriteEmptyToken() throws Exception {
        try (var store = openStore()) {
            // given
            var token = new NamedToken("", allocateTokenId(store, ""));

            // when/then
            assertThatThrownBy(() -> store.writeToken(token, NULL_CONTEXT))
                    .hasRootCauseInstanceOf(IllegalTokenNameException.class);
        }
    }

    private static int allocateTokenId(GBPTreeTokenStore store, String tokenName) {
        return Math.toIntExact(store.idGenerator()
                .nextConsecutiveIdRange(numberOfPartitions(tokenName), 0, NULL_CONTEXT)
                .id());
    }

    static class LegacyReadingTokenLayout extends TokenLayout {
        private static final int MAX_ARRAY_LENGTH = Short.MAX_VALUE;

        @Override
        public void readValue(PageCursor cursor, TokenValue into, int valueSize) {
            // This code is copied from 5.24 and must NOT be modified. It is used for backwards compatibility testing
            int length = cursor.getInt();
            if (length < 0 || length > MAX_ARRAY_LENGTH) {
                cursor.setCursorException("Unreasonable name length " + length);
                return;
            }
            byte[] nameBytes = new byte[length];
            cursor.getBytes(nameBytes);
            into.set(nameBytes);
        }
    }

    private String getStringWithByteSize(int approxUtf8Size) {
        String string = "";
        while (UTF8.encode(string).length < approxUtf8Size) {
            string += random.nextAlphaNumericString(10);
        }
        return string;
    }

    private GBPTreeTokenStore openStore() throws Exception {
        return openStore(new TokenLayout());
    }

    private GBPTreeTokenStore openStore(TokenLayout layout) throws Exception {
        GBPTreeTokenStore store = new GBPTreeTokenStore(
                "my db",
                layout,
                pageCache,
                fileSystem,
                new StoreFile(file()),
                Config.defaults(),
                new DefaultIdGeneratorFactory(fileSystem, immediate(), PageCacheTracer.NULL, "my db"),
                BlockStoreIdType.LABEL_TOKEN,
                Short.MAX_VALUE,
                immediate(),
                false,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                Sets.immutable.empty(),
                EmptyMemoryTracker.INSTANCE,
                TokenType.LABEL,
                EmptyDependencyResolver.EMPTY_RESOLVER);
        store.start();
        return store;
    }

    private Path file() {
        return testDirectory.file("store");
    }
}
