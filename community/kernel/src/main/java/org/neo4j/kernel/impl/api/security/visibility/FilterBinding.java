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

import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.IntPredicate;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.api.security.visibility.DeclaredInputs;
import org.neo4j.kernel.api.security.visibility.EntityVisibilityFilter;
import org.neo4j.kernel.api.security.visibility.FilterConfig;
import org.neo4j.logging.InternalLog;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * One binding of a filter to a database, and the state the kernel keeps for it: for a filter with declared inputs, a
 * {@link ClassTable} per entity kind, a {@link NodeClassStore} with the class of every node, and {@link ClassCounts}.
 * A new binding gets new state; transactions that started under an older binding keep it, and decide from the
 * properties once it is retired.
 */
final class FilterBinding {
    private final String name;
    private final FilterConfig config;
    private final EntityVisibilityFilter filter;
    private final DeclaredInputs declaredInputs;
    private final boolean classStoreEnabled;
    private final TokenHolders tokens;

    private final ClassTable nodeClasses;
    private final ClassTable relationshipClasses;
    private final Set<String> declaredKeyNames;
    private final NodeClassStore classStore = new NodeClassStore();
    private final ClassCounts counts = new ClassCounts();
    private final RelationshipClassStore relationshipClassStore = new RelationshipClassStore();
    private final RelationshipClassCounts relationshipCounts;
    private final Map<Integer, Boolean> protectedKeys = new ConcurrentHashMap<>();
    private final Map<Integer, Boolean> labelScope = new ConcurrentHashMap<>();
    private final Map<Integer, Boolean> typeScope = new ConcurrentHashMap<>();
    private final boolean allNodesInScope;
    private final boolean allRelationshipsInScope;
    private volatile int[] nodeKeyIds;
    private volatile int[] relationshipKeyIds;
    private volatile boolean classStoreReady;

    FilterBinding(
            String name,
            FilterConfig config,
            EntityVisibilityFilter filter,
            boolean classStoreEnabled,
            long maxRelationshipCountCells,
            TokenHolders tokens) {
        this.relationshipCounts = new RelationshipClassCounts(maxRelationshipCountCells);
        this.name = name;
        this.config = config;
        this.filter = filter;
        this.declaredInputs = filter.declaredInputs(config);
        this.classStoreEnabled = classStoreEnabled && declaredInputs != null;
        this.tokens = tokens;
        this.allNodesInScope = filter.filtersLabel(TokenConstants.ANY_LABEL);
        this.allRelationshipsInScope = filter.filtersRelationshipType(TokenConstants.ANY_RELATIONSHIP_TYPE);
        if (declaredInputs != null) {
            nodeClasses = new ClassTable(true, declaredInputs.nodeKeys(), declaredInputs);
            relationshipClasses = new ClassTable(false, declaredInputs.relationshipKeys(), declaredInputs);
            declaredKeyNames = new HashSet<>(Arrays.asList(declaredInputs.nodeKeys()));
            declaredKeyNames.addAll(Arrays.asList(declaredInputs.relationshipKeys()));
        } else {
            nodeClasses = null;
            relationshipClasses = null;
            declaredKeyNames = Set.of();
        }
        checkAdministratorDeclaration();
    }

    /** The kernel refuses a binding whose administrator-declared inputs disagree with the filter's own. */
    private void checkAdministratorDeclaration() {
        check(FilterConfig.DECLARED_NODE_INPUTS, declaredInputs == null ? null : declaredInputs.nodeKeys());
        check(
                FilterConfig.DECLARED_RELATIONSHIP_INPUTS,
                declaredInputs == null ? null : declaredInputs.relationshipKeys());
    }

    private void check(String key, String[] filterKeys) {
        List<String> declared = config.getStrings(key, null);
        if (declared == null) {
            return;
        }
        if (filterKeys == null || !declared.equals(List.of(filterKeys))) {
            throw new IllegalArgumentException("The binding declares " + key + " " + declared + " but filter '" + name
                    + "' declares " + (filterKeys == null ? "any property" : List.of(filterKeys)));
        }
    }

    /** Identifies what the class store was built for: a stored class store from another binding is not reused. */
    String identity() {
        return name + "/" + filter.version() + "/" + new TreeMap<>(config.settings());
    }

    // ---- Class store lifecycle ----------------------------------------------------------------------------------

    boolean classStoreEnabled() {
        return classStoreEnabled;
    }

    void markReady() {
        classStoreReady = true;
    }

    void retire() {
        classStoreReady = false;
    }

    /** Fills the class stores and counts with one scan of the nodes, then one of the relationships. */
    long rebuild(StorageEngine storageEngine, CursorContextFactory contextFactory, InternalLog log) {
        long start = System.nanoTime();
        long nodes = 0;
        long relationships = 0;
        int[] nodeKeys = nodeKeyIds();
        PropertySelection nodeSelection = selection(nodeKeys);
        int[] relationshipKeys = relationshipKeyIds();
        PropertySelection relationshipSelection = selection(relationshipKeys);
        try (CursorContext context = contextFactory.create("visibilityClassRebuild");
                StorageReader reader = storageEngine.newReader();
                StoreCursors storeCursors = storageEngine.createStorageCursors(context);
                StorageNodeCursor nodeCursor = reader.allocateNodeCursor(context, storeCursors, INSTANCE);
                StorageRelationshipScanCursor relationshipCursor =
                        reader.allocateRelationshipScanCursor(context, storeCursors, INSTANCE);
                StoragePropertyCursor propertyCursor = reader.allocatePropertyCursor(context, storeCursors, INSTANCE)) {
            nodeCursor.scan();
            while (nodeCursor.next()) {
                int classId = nodeClasses.idFor(read(nodeCursor, propertyCursor, nodeKeys, nodeSelection));
                classStore.set(nodeCursor.entityReference(), classId);
                counts.add(nodeCursor.labels(), classId, 1);
                nodes++;
            }
            relationshipCursor.scan();
            while (relationshipCursor.next()) {
                int classId = relationshipClasses.idFor(
                        read(relationshipCursor, propertyCursor, relationshipKeys, relationshipSelection));
                relationshipClassStore.set(relationshipCursor.entityReference(), classId);
                relationshipCounts.add(
                        relationshipCursor.type(),
                        classId,
                        classStore.get(relationshipCursor.sourceNodeReference()),
                        classStore.get(relationshipCursor.targetNodeReference()),
                        1);
                relationships++;
            }
        }
        log.info(
                "Rebuilt visibility classes of %d nodes (%d classes) and %d relationships (%d classes) in %d ms for "
                        + "filter %s; relationship counts %s",
                nodes,
                nodeClasses.size() - ClassTable.FIRST,
                relationships,
                relationshipClasses.size() - ClassTable.FIRST,
                (System.nanoTime() - start) / 1_000_000,
                name,
                relationshipCounts.state());
        return nodes + relationships;
    }

    // ---- What the access mode and the commit path read ----------------------------------------------------------

    String name() {
        return name;
    }

    FilterConfig config() {
        return config;
    }

    EntityVisibilityFilter filter() {
        return filter;
    }

    String filterVersion() {
        return filter.version();
    }

    DeclaredInputs declaredInputs() {
        return declaredInputs;
    }

    boolean hasDeclaredInputs() {
        return declaredInputs != null;
    }

    boolean classStoreReady() {
        return classStoreReady;
    }

    ClassTable nodeClasses() {
        return nodeClasses;
    }

    ClassTable relationshipClasses() {
        return relationshipClasses;
    }

    NodeClassStore classStore() {
        return classStore;
    }

    ClassCounts counts() {
        return counts;
    }

    RelationshipClassStore relationshipClassStore() {
        return relationshipClassStore;
    }

    RelationshipClassCounts relationshipCounts() {
        return relationshipCounts;
    }

    int relationshipClass(long relationshipId) {
        return classStoreReady ? relationshipClassStore.get(relationshipId) : ClassTable.UNKNOWN;
    }

    boolean allNodesInScope() {
        return allNodesInScope;
    }

    TokenHolders tokens() {
        return tokens;
    }

    int nodeClass(long nodeId) {
        return classStoreReady ? classStore.get(nodeId) : ClassTable.UNKNOWN;
    }

    long countNodes(int label, IntPredicate visible) {
        return counts.count(label, nodeClasses.size(), visible);
    }

    int[] nodeKeyIds() {
        int[] ids = nodeKeyIds;
        if (ids == null || contains(ids, TokenConstants.NO_TOKEN)) {
            ids = resolve(nodeClasses.keys());
            nodeKeyIds = ids;
        }
        return ids;
    }

    int[] relationshipKeyIds() {
        int[] ids = relationshipKeyIds;
        if (ids == null || contains(ids, TokenConstants.NO_TOKEN)) {
            ids = resolve(relationshipClasses.keys());
            relationshipKeyIds = ids;
        }
        return ids;
    }

    private int[] resolve(String[] names) {
        int[] ids = new int[names.length];
        for (int i = 0; i < names.length; i++) {
            ids[i] = tokens.propertyKeyTokens().getIdByName(names[i]);
        }
        return ids;
    }

    private static boolean contains(int[] ids, int id) {
        for (int i : ids) {
            if (i == id) {
                return true;
            }
        }
        return false;
    }

    boolean labelInScope(int label) {
        return allNodesInScope || labelScope.computeIfAbsent(label, l -> safe(() -> filter.filtersLabel(l)));
    }

    /** True if a node with this label is certainly in scope, whatever its other labels. */
    boolean everyNodeInScope(int label) {
        return allNodesInScope || (label != TokenConstants.ANY_LABEL && labelInScope(label));
    }

    boolean nodeInScope(int[] labels) {
        if (allNodesInScope) {
            return true;
        }
        for (int label : labels) {
            if (labelInScope(label)) {
                return true;
            }
        }
        return false;
    }

    boolean relationshipInScope(int type) {
        return allRelationshipsInScope
                || typeScope.computeIfAbsent(type, t -> safe(() -> filter.filtersRelationshipType(t)));
    }

    boolean isProtected(int propertyKey) {
        return protectedKeys.computeIfAbsent(propertyKey, key -> {
            String keyName = tokens.propertyKeyGetName(key);
            return declaredKeyNames.contains(keyName) || safe(() -> filter.isProtected(keyName));
        });
    }

    /** A filter that throws while answering a scope or protection question is treated as answering "yes". */
    private static boolean safe(BooleanSupplier question) {
        try {
            return question.getAsBoolean();
        } catch (RuntimeException e) {
            return true;
        }
    }

    static PropertySelection selection(int[] keyIds) {
        int[] known =
                Arrays.stream(keyIds).filter(k -> k != TokenConstants.NO_TOKEN).toArray();
        return known.length == 0 ? null : PropertySelection.selection(known);
    }

    /** Reads the declared inputs of the entity a storage cursor is positioned on. */
    static Value[] read(
            StorageEntityCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            int[] keyIds,
            PropertySelection selection) {
        Value[] inputs = new Value[keyIds.length];
        Arrays.fill(inputs, Values.NO_VALUE);
        if (selection != null) {
            nodeCursor.properties(propertyCursor, selection);
            while (propertyCursor.next()) {
                int key = propertyCursor.propertyKey();
                for (int i = 0; i < keyIds.length; i++) {
                    if (keyIds[i] == key) {
                        inputs[i] = propertyCursor.propertyValue();
                    }
                }
            }
        }
        return inputs;
    }
}
