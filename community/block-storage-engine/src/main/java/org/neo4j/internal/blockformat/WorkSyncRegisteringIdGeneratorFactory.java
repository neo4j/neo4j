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
import java.nio.file.OpenOption;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.configuration.Config;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.internal.id.IdType;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;

/**
 * An {@link IdGeneratorFactory} that is instrumented to adds any opened or created
 * {@link IdGenerator}s to the provided {@link IdGeneratorUpdatesWorkSync}.
 */
public class WorkSyncRegisteringIdGeneratorFactory implements IdGeneratorFactory {
    private final IdGeneratorFactory delegate;
    private final IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync;

    public WorkSyncRegisteringIdGeneratorFactory(
            IdGeneratorFactory delegate, IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync) {
        this.delegate = Objects.requireNonNull(delegate);
        this.idGeneratorUpdatesWorkSync = Objects.requireNonNull(idGeneratorUpdatesWorkSync);
    }

    @Override
    public IdGenerator open(
            PageCache pageCache,
            StoreFile storeFile,
            IdType idType,
            LongSupplier highIdScanner,
            long maxId,
            boolean readOnly,
            Config config,
            CursorContextFactory contextFactory,
            ImmutableSet<OpenOption> openOptions,
            IdSlotDistribution slotDistribution)
            throws IOException {
        return addToWorkSync(delegate.open(
                pageCache,
                storeFile,
                idType,
                highIdScanner,
                maxId,
                readOnly,
                config,
                contextFactory,
                openOptions,
                slotDistribution));
    }

    @Override
    public IdGenerator create(
            PageCache pageCache,
            StoreFile storeFile,
            IdType idType,
            long highId,
            boolean throwIfFileExists,
            long maxId,
            boolean readOnly,
            Config config,
            CursorContextFactory contextFactory,
            ImmutableSet<OpenOption> openOptions,
            IdSlotDistribution slotDistribution)
            throws IOException {
        return addToWorkSync(delegate.create(
                pageCache,
                storeFile,
                idType,
                highId,
                throwIfFileExists,
                maxId,
                readOnly,
                config,
                contextFactory,
                openOptions,
                slotDistribution));
    }

    private IdGenerator addToWorkSync(IdGenerator gen) {
        idGeneratorUpdatesWorkSync.add(gen);
        return gen;
    }

    @Override
    public IdGenerator get(IdType idType) {
        return delegate.get(idType);
    }

    @Override
    public void visit(Consumer<IdGenerator> visitor) {
        delegate.visit(visitor);
    }

    @Override
    public void clearCache(boolean allocationEnabled, CursorContext cursorContext) {
        delegate.clearCache(allocationEnabled, cursorContext);
    }

    @Override
    public void notifyTransactionRollback(long transactionId) {
        delegate.notifyTransactionRollback(transactionId);
    }
}
