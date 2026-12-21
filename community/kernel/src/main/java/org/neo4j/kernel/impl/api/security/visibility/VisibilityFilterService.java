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
package org.neo4j.kernel.impl.api.security.visibility;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongSupplier;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.kernel.api.security.SecurityContext;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.api.security.visibility.BoundFilter;
import org.neo4j.kernel.api.security.visibility.Caller;
import org.neo4j.kernel.api.security.visibility.Entity;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilter;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilterFactory;
import org.neo4j.kernel.api.security.visibility.FilterConfig;
import org.neo4j.kernel.api.security.visibility.FilterContext;
import org.neo4j.kernel.api.security.visibility.VisibilityClass;
import org.neo4j.kernel.database.NamedDatabaseId;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.service.Services;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;
import org.neo4j.token.TokenHolders;

/**
 * A database's entity visibility filter binding, and the kernel's side of it.
 *
 * <ul>
 *   <li>{@link #restrict} binds the filter to a transaction when the kernel authorizes it
 *       ({@code KernelTransactions.newInstance}).</li>
 *   <li>{@link #prepareCommit} keeps the class store in step with the declared input properties, from the commit
 *       path. It only uses the storage engine API, so it works the same on every store format.</li>
 *   <li>{@link #bind}, {@link #unbind} and {@link #show} back the procedures {@code db.visibility.bind},
 *       {@code db.visibility.unbind} and {@code db.visibility.show}. A new binding re-reads the filter's declared
 *       inputs and rebuilds the class store. Writes wait during the rebuild; reads go on, deciding from the
 *       properties until it finishes.</li>
 * </ul>
 *
 * <p>Durability (reference implementation): the class store and counts are written to a file on clean shutdown and
 * read back on start. If the file is missing, stale or from another binding, they are rebuilt with one scan of the
 * nodes before the database accepts transactions. A production version would keep them in the storage engine,
 * written by its transaction applier, checkpointed with the count store and replayed by recovery.
 */
public final class VisibilityFilterService extends LifecycleAdapter {
    static final String FILE_NAME = "neostore.visibilityclasses";

    private final Config config;
    private final String databaseName;
    private final boolean classStoreEnabled;
    private final StorageEngine storageEngine;
    private final TokenHolders tokens;
    private final FileSystemAbstraction fs;
    private final Path classFile;
    private final Path bindingFile;
    private final CursorContextFactory contextFactory;
    private final LongSupplier lastCommittedTransactionId;
    private final InternalLog log;

    /** Commits hold the read lock from prepareCommit to publish or abort; a rebind holds the write lock. */
    private final ReentrantReadWriteLock commitLock = new ReentrantReadWriteLock();

    private volatile FilterBinding current;

    private VisibilityFilterService(
            Config config,
            String databaseName,
            StorageEngine storageEngine,
            TokenHolders tokens,
            FileSystemAbstraction fs,
            DatabaseLayout layout,
            CursorContextFactory contextFactory,
            LongSupplier lastCommittedTransactionId,
            InternalLog log) {
        this.config = config;
        this.databaseName = databaseName;
        this.classStoreEnabled = config.get(VisibilityFilterSettings.visibility_class_store);
        this.storageEngine = storageEngine;
        this.tokens = tokens;
        this.fs = fs;
        this.classFile = layout.databaseDirectory().resolve(FILE_NAME);
        this.bindingFile = layout.databaseDirectory().resolve(BindingFile.FILE_NAME);
        this.contextFactory = contextFactory;
        this.lastCommittedTransactionId = lastCommittedTransactionId;
        this.log = log;
    }

    /**
     * @return the service for a user database; {@code null} for the system database, which is never filtered.
     */
    public static VisibilityFilterService create(
            Config config,
            NamedDatabaseId databaseId,
            StorageEngine storageEngine,
            TokenHolders tokens,
            FileSystemAbstraction fs,
            DatabaseLayout layout,
            CursorContextFactory contextFactory,
            InternalLogProvider logProvider,
            LongSupplier lastCommittedTransactionId) {
        if (databaseId.isSystemDatabase()) {
            return null;
        }
        return new VisibilityFilterService(
                config,
                databaseId.name(),
                storageEngine,
                tokens,
                fs,
                layout,
                contextFactory,
                lastCommittedTransactionId,
                logProvider.getLog(VisibilityFilterService.class));
    }

    // ---- Lifecycle: bind, then load or rebuild the class store before transactions start; persist on shutdown --

    @Override
    public void start() throws Exception {
        BindingFile.StoredBinding stored = BindingFile.read(fs, bindingFile);
        String name = stored != null ? stored.name() : config.get(VisibilityFilterSettings.visibility_filter);
        if (name == null || name.isBlank()) {
            fs.deleteFile(classFile);
            return;
        }
        FilterBinding binding = newBinding(name, stored != null ? stored.config() : FilterConfig.EMPTY);
        if (binding.classStoreEnabled()) {
            if (!ClassStoreFile.load(fs, classFile, binding, lastCommittedTransactionId.getAsLong(), log)) {
                binding.rebuild(storageEngine, contextFactory, log);
            }
            binding.markReady();
        }
        // The file marks a clean shutdown. Remove it, so a crash before the next one forces a rebuild.
        fs.deleteFile(classFile);
        current = binding;
    }

    @Override
    public void stop() throws Exception {
        FilterBinding binding = current;
        if (binding == null || !binding.classStoreReady()) {
            return;
        }
        binding.retire();
        if (binding.counts().isReliable()
                && binding.relationshipCounts().state() != RelationshipClassCounts.State.UNKNOWN_CLASS) {
            ClassStoreFile.write(fs, classFile, binding, lastCommittedTransactionId.getAsLong(), log);
        }
    }

    private FilterBinding newBinding(String name, FilterConfig filterConfig) {
        EntityVisibilityFilterFactory factory = Services.loadAll(EntityVisibilityFilterFactory.class).stream()
                .filter(f -> f.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                        "No entity visibility filter named '" + name + "' was found on the class path"));
        EntityVisibilityFilter filter = factory.create(new FilterContext(databaseName, config, filterConfig, log));
        FilterBinding binding = new FilterBinding(
                name,
                filterConfig,
                filter,
                classStoreEnabled,
                config.get(VisibilityFilterSettings.relationship_count_cells_max),
                tokens);
        log.info(
                "Entity visibility filter '%s' version %s bound to database %s with %s%s",
                name,
                filter.version(),
                databaseName,
                filterConfig.settings(),
                binding.hasDeclaredInputs() ? ", declared inputs" : "");
        return binding;
    }

    // ---- Administration: db.visibility.bind, db.visibility.unbind, db.visibility.show ---------------------------

    /** What {@code db.visibility.show} and {@code db.visibility.bind} report. */
    public record BindingInfo(
            String filter,
            String version,
            Map<String, Object> config,
            List<String> declaredNodeInputs,
            List<String> declaredRelationshipInputs,
            boolean classStore,
            long classes) {}

    /**
     * Binds a filter to this database, replacing any binding. The kernel re-reads the filter's declared inputs for
     * the new settings and rebuilds the class store. Writes wait while it rebuilds.
     *
     * @param caller the security context of the transaction asking; a caller the current filter restricts may not
     *        change it.
     */
    public BindingInfo bind(String name, Map<String, Object> settings, SecurityContext caller) throws IOException {
        assertMayAdminister(caller);
        FilterBinding binding = newBinding(name, BindingFile.normalize(settings));
        Lock writeLock = commitLock.writeLock();
        writeLock.lock();
        try {
            FilterBinding old = current;
            if (old != null) {
                old.retire(); // transactions that started under it now decide from the properties
            }
            BindingFile.write(fs, bindingFile, name, binding.config());
            if (binding.classStoreEnabled()) {
                binding.rebuild(storageEngine, contextFactory, log);
                binding.markReady();
            }
            current = binding;
        } finally {
            writeLock.unlock();
        }
        return info(binding);
    }

    /** Removes the binding. Transactions that start afterwards are not filtered. */
    public void unbind(SecurityContext caller) throws IOException {
        assertMayAdminister(caller);
        Lock writeLock = commitLock.writeLock();
        writeLock.lock();
        try {
            FilterBinding old = current;
            if (old != null) {
                old.retire();
            }
            BindingFile.delete(fs, bindingFile);
            current = null;
        } finally {
            writeLock.unlock();
        }
    }

    /** @return the current binding, or {@code null} if no filter is bound. */
    public BindingInfo show() {
        FilterBinding binding = current;
        return binding == null ? null : info(binding);
    }

    private static BindingInfo info(FilterBinding binding) {
        boolean declared = binding.hasDeclaredInputs();
        return new BindingInfo(
                binding.name(),
                binding.filterVersion(),
                binding.config().settings(),
                declared ? Arrays.asList(binding.declaredInputs().nodeKeys()) : null,
                declared ? Arrays.asList(binding.declaredInputs().relationshipKeys()) : null,
                binding.classStoreReady(),
                declared ? binding.nodeClasses().size() - ClassTable.FIRST : 0);
    }

    /** A caller that the current filter restricts may not change the filter. */
    private void assertMayAdminister(SecurityContext caller) {
        FilterBinding binding = current;
        if (binding != null && bindFilter(binding, caller) != null) {
            throw new SecurityException("A caller restricted by the entity visibility filter may not change it");
        }
    }

    // ---- Install point ------------------------------------------------------------------------------------------

    /**
     * Binds the filter to a transaction's caller. Called once per transaction, right after authorization.
     *
     * @return the security context to run the transaction with: the given one if the caller is not filtered.
     */
    public SecurityContext restrict(SecurityContext securityContext) {
        FilterBinding binding = current;
        if (binding == null) {
            return securityContext;
        }
        BoundFilter bound = bindFilter(binding, securityContext);
        if (bound == null) {
            return securityContext;
        }
        return securityContext.withMode(new VisibilityFilteringAccessMode(securityContext.mode(), binding, bound));
    }

    private BoundFilter bindFilter(FilterBinding binding, SecurityContext securityContext) {
        Caller caller = new Caller(
                securityContext.subject().executingUser(),
                securityContext.mode().roles(),
                Set.of(), // user tags: Enterprise (native tags, authorization plugins, OIDC claims)
                Map.of(),
                Set.of());
        try {
            return binding.filter().bind(caller);
        } catch (RuntimeException e) {
            log.error("Entity visibility filter failed to bind; the transaction sees no filtered entity", e);
            return HIDE_ALL;
        }
    }

    private static final BoundFilter HIDE_ALL = new BoundFilter() {
        @Override
        public boolean accept(Entity entity) {
            return false;
        }

        @Override
        public boolean acceptClass(VisibilityClass visibilityClass) {
            return false;
        }
    };

    // ---- Commit path --------------------------------------------------------------------------------------------

    /**
     * Called by the committing transaction after its state is complete and before its commands are created. Works
     * out the new class of every node whose declared inputs, labels or existence change, and marks those nodes as
     * unknown in the class store, so that readers decide from the properties until
     * {@link CommitClassUpdates#publish} runs after the commit. The committing transaction holds exclusive locks on
     * these nodes and relationships, so no other writer changes them in between.
     *
     * @return the pending updates; the caller must call {@code publish} or {@code abort} on it.
     */
    public CommitClassUpdates prepareCommit(
            ReadableTransactionState txState,
            StorageReader reader,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            MemoryTracker memoryTracker)
            throws KernelException {
        Lock readLock = commitLock.readLock();
        readLock.lock();
        try {
            FilterBinding binding = current;
            if (binding == null || !binding.classStoreReady() || txState == null || !txState.hasDataChanges()) {
                return CommitClassUpdates.none(readLock);
            }
            return CommitClassUpdates.prepare(
                    binding, readLock, txState, reader, storeCursors, cursorContext, memoryTracker);
        } catch (KernelException | RuntimeException | Error e) {
            readLock.unlock();
            throw e;
        }
    }
}
