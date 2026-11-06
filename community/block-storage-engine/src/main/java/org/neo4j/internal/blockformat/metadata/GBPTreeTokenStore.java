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

import static org.neo4j.internal.blockformat.metadata.TokenLayout.BYTES_PER_PARTITION;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.impl.block.factory.HashingStrategies;
import org.neo4j.annotations.documented.Documented;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdType;
import org.neo4j.internal.kernel.api.TokenWrite;
import org.neo4j.internal.kernel.api.exceptions.schema.IllegalTokenNameException;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.string.UTF8;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.token.api.TokenType;

public class GBPTreeTokenStore extends BaseGBPTreeStore<TokenKey, TokenValue> {
    /** The maximum number of bytes for one partition of a token.  */
    public static final int PARTITION_MAX_LENGTH = BYTES_PER_PARTITION;

    private final MemoryTracker memoryTracker;
    public final TokenType tokenType;

    public GBPTreeTokenStore(
            String databaseName,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            IdType idType,
            int maxId,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            MemoryTracker memoryTracker,
            TokenType type,
            DependencyResolver databaseDependencies)
            throws IOException {
        this(
                databaseName,
                new TokenLayout(),
                pageCache,
                fileSystem,
                storeFile,
                config,
                idGeneratorFactory,
                idType,
                maxId,
                cleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions,
                memoryTracker,
                type,
                databaseDependencies);
    }

    GBPTreeTokenStore(
            String databaseName,
            TokenLayout layout,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            IdType idType,
            int maxId,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            MemoryTracker memoryTracker,
            TokenType type,
            DependencyResolver databaseDependencies)
            throws IOException {
        super(
                databaseName,
                "GB+Tree TokenStore",
                layout,
                pageCache,
                fileSystem,
                storeFile,
                config,
                idGeneratorFactory,
                idType,
                maxId,
                cleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                databaseDependencies);
        this.memoryTracker = memoryTracker;
        this.tokenType = type;
    }

    @Override
    protected long idOf(TokenKey tokenKey) {
        return tokenKey.id;
    }

    public int getHighId() {
        return (int) idGenerator().getHighId();
    }

    public List<NamedToken> loadTokens(CursorContext cursorContext) {
        return loadTokens(false, cursorContext);
    }

    public List<NamedToken> loadTokens(boolean lenient, CursorContext cursorContext) {
        MutableList<NamedToken> tokens = Lists.mutable.empty();
        MutableObject<BlockByteBuffer> partitionBuffer = new MutableObject<>();
        visitEntries(cursorContext, true, (key, value) -> {
            try {
                NamedToken loadedToken = handleLoadedToken(key, value, partitionBuffer);
                if (loadedToken != null) {
                    tokens.add(loadedToken);
                }
            } catch (RuntimeException e) {
                if (!lenient) {
                    throw e;
                }
                if (partitionBuffer.getValue() != null) {
                    partitionBuffer.getValue().position(0);
                }
            }
            return false;
        });
        if (partitionBuffer.getValue() != null) {
            int capacity = partitionBuffer.getValue().capacity();
            partitionBuffer.setValue(null);
            memoryTracker.releaseHeap(capacity);
        }
        if (lenient) {
            return tokens.distinct(HashingStrategies.fromFunction(NamedToken::name))
                    .distinct(HashingStrategies.fromIntFunction(NamedToken::id));
        }
        return tokens;
    }

    public NamedToken loadToken(int id, CursorContext cursorContext) {
        MutableObject<NamedToken> token = new MutableObject<>();
        final var specificKey = new TokenKey().set(id);

        MutableObject<BlockByteBuffer> partitionBuffer = new MutableObject<>();
        visitEntries(cursorContext, true, specificKey, specificKey, (key, value) -> {
            NamedToken loadedToken = handleLoadedToken(key, value, partitionBuffer);
            if (loadedToken == null && value.nextPartitionIsConsecutive) {
                specificKey.set(specificKey.id + 1);
                return false;
            }
            token.setValue(loadedToken);
            return true;
        });

        if (partitionBuffer.getValue() != null) {
            int capacity = partitionBuffer.getValue().capacity();
            partitionBuffer.setValue(null);
            memoryTracker.releaseHeap(capacity);
        }
        return token.getValue();
    }

    private NamedToken handleLoadedToken(
            TokenKey key, TokenValue value, MutableObject<BlockByteBuffer> partitionBuffer) {
        if (value.isPartitioned) {
            BlockByteBuffer buf = partitionBuffer.getValue();
            if (value.isFirstPartition) {
                if (buf == null || buf.capacity() < value.numberOfPartitions * PARTITION_MAX_LENGTH) {
                    int prevSize = buf != null ? buf.capacity() : 0;
                    memoryTracker.allocateHeap((long) value.numberOfPartitions * PARTITION_MAX_LENGTH);
                    buf = BlockByteBuffer.allocate(value.numberOfPartitions * PARTITION_MAX_LENGTH);
                    partitionBuffer.setValue(buf);
                    memoryTracker.releaseHeap(prevSize);
                }
                buf.position(0);
            }
            buf.put(value.nameBytes);
            assert value.nextPartitionIsConsecutive;
            if (value.isLastPartition) {
                return new NamedToken(
                        UTF8.decode(buf.array(), 0, buf.position()), key.id - value.numberOfPartitions + 1);
            }
        } else {
            return new NamedToken(UTF8.decode(value.nameBytes), key.id, false);
        }
        return null;
    }

    public synchronized void writeToken(NamedToken token, CursorContext cursorContext) throws IOException {
        try {
            TokenWrite.checkValidTokenName(token.name(), tokenType);
        } catch (IllegalTokenNameException e) {
            throw new IOException(e);
        }

        byte[] data = UTF8.encode(token.name());
        int partitions = TokenNamePartitioner.numberOfPartitions(data);
        if (partitions == 1) {
            write(
                    token.id(),
                    writer -> writer.put(new TokenKey().set(token.id()), new TokenValue().set(data)),
                    cursorContext);

        } else {
            write(
                    token.id(),
                    partitions,
                    writer -> {
                        for (int i = 0; i < partitions; i++) {
                            byte[] partition = Arrays.copyOfRange(
                                    data,
                                    i * PARTITION_MAX_LENGTH,
                                    Math.min((i + 1) * PARTITION_MAX_LENGTH, data.length));
                            TokenValue value = new TokenValue()
                                    .setPartitioned(partition, partitions, i == 0, i == partitions - 1, true);
                            writer.put(new TokenKey().set(token.id() + i), value);
                        }
                    },
                    cursorContext);
        }
    }

    public synchronized void removeToken(NamedToken token, CursorContext cursorContext) throws IOException {
        final var id = token.id();
        final var from = new TokenKey().set(id);
        final var to = new TokenKey().set(TokenConstants.NO_TOKEN);
        visitEntries(cursorContext, true, from, from, (key, value) -> {
            int partitions = value.isPartitioned ? value.numberOfPartitions : 1;
            to.set(key.id + partitions);
            return true;
        });
        if (to.id != TokenConstants.NO_TOKEN) {
            int numIds = to.id - from.id;
            assert numIds == numberOfPartitions(token.name());
            delete(id, numIds, from, to, cursorContext);
        }
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory,
            CursorContextFactory contextFactory,
            int numThreads,
            ProgressMonitorFactory progressMonitorFactory) {

        if (super.consistencyCheck(reporterFactory, contextFactory, numThreads, progressMonitorFactory)) {
            ConsistencyCheckContext checkContext = new ConsistencyCheckContext();

            var reporter = reporterFactory.getClass(GBPTreeTokenStoreConsistencyReporting.class);
            try (CursorContext context = contextFactory.create("Checker")) {
                visitEntries(context, true, (key, value) -> {
                    if (value.isPartitioned) {
                        if (value.isFirstPartition) {
                            if (checkContext.partitionRead != 0) {
                                reporter.tokenNotComplete(checkContext.prevPartitionTokenKey);
                                checkContext.consistent = false;
                            }
                            checkContext.partitionRead = value.numberOfPartitions;
                            checkContext.prevPartitionTokenKey = key.id;
                        }
                        checkContext.partitionRead--;

                        if (checkContext.partitionRead < 0) {
                            checkContext.consistent = false;
                            if (checkContext.prevPartitionTokenKey == TokenConstants.NO_TOKEN) {
                                reporter.noFirstFound(key.id);
                            } else {
                                reporter.wrongNumPartitions(key.id, checkContext.prevPartitionTokenKey);
                            }
                            checkContext.partitionRead = 0;
                        }

                        if (value.isLastPartition) {
                            if (checkContext.partitionRead != 0) {
                                reporter.lastFoundEarly(checkContext.prevPartitionTokenKey);
                                checkContext.foundInconsistencyReset();
                            }
                            checkContext.prevPartitionTokenKey = TokenConstants.NO_TOKEN;
                        }
                    } else if (checkContext.partitionRead != 0) {
                        reporter.tokenNotComplete(checkContext.prevPartitionTokenKey);
                        checkContext.foundInconsistencyReset();
                    }

                    return false;
                });
                if (checkContext.partitionRead != 0) {
                    reporter.tokenNotComplete(checkContext.prevPartitionTokenKey);
                    checkContext.foundInconsistencyReset();
                }
            }
            return checkContext.consistent;
        }
        return false;
    }

    private static class ConsistencyCheckContext {
        boolean consistent = true;
        int partitionRead = 0;
        int prevPartitionTokenKey = TokenConstants.NO_TOKEN;

        void foundInconsistencyReset() {
            consistent = false;
            partitionRead = 0;
            prevPartitionTokenKey = TokenConstants.NO_TOKEN;
        }
    }

    interface GBPTreeTokenStoreConsistencyReporting {
        @Documented("Encountered next token before reaching the end of previous partitioned token with id: %d.")
        void tokenNotComplete(int tokenId);

        @Documented("Encountered the end of partitioned token with id: %d before finding all partitions.")
        void lastFoundEarly(int tokenId);

        @Documented(
                "Encountered partition with partition id: %d belonging to another token while reading partitioned token with id: %d.")
        void wrongNumPartitions(int partitionId, int tokenId);

        @Documented("Encountered partitioned token with partition id: %d missing its first partition.")
        void noFirstFound(int partitionId);
    }

    @Override
    public String toString() {
        return String.format("%s[%s]", getClass().getSimpleName(), storeFile());
    }
}
