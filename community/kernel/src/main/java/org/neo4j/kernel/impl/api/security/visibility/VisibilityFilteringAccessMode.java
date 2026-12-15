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

import java.net.InetAddress;
import java.net.URI;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.internal.kernel.api.LabelsSupplier;
import org.neo4j.internal.kernel.api.RelTypeSupplier;
import org.neo4j.internal.kernel.api.TokenSet;
import org.neo4j.internal.kernel.api.security.AccessMode;
import org.neo4j.internal.kernel.api.security.PermissionState;
import org.neo4j.internal.kernel.api.security.PrivilegeAction;
import org.neo4j.internal.kernel.api.security.PropertyRule;
import org.neo4j.internal.kernel.api.security.SelectedPropertiesProvider;
import org.neo4j.internal.kernel.api.security.VisibilityById;
import org.neo4j.kernel.api.security.visibility.BoundFilter;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * The access mode of a filtered transaction: {@code original && filter}. Installed by
 * {@link VisibilityFilterService#restrict} when the kernel authorizes a transaction.
 *
 * <p>Rules the kernel owns, so that no plugin author has to get them right:
 * <ul>
 *   <li><b>Per-entity checks</b> ({@link #allowsTraverseNode(LabelsSupplier, SelectedPropertiesProvider)} and
 *       {@link #allowsTraverseRelationship}) ask the filter only after the original mode allowed the entity, and
 *       only for entities in the filter's scope.</li>
 *   <li><b>"Everything allowed" fast paths answer {@code false}</b>, so that label and index cursors, the count
 *       store and degree lookups cannot skip the filter. In their place the filter-aware shortcuts
 *       ({@link #nodeVisibilityById}, {@link #countVisibleNodes}) decide from the node's visibility class.</li>
 *   <li><b>Token-only relationship type checks answer {@code false}</b>: relationship counts would otherwise come
 *       from the count store, which counts hidden relationships.</li>
 *   <li><b>No procedure or function boost</b>: a boosted call runs under {@code OverriddenAccessMode}, which ignores
 *       this mode's traversal checks.</li>
 *   <li><b>Write protection</b> of the filter's protected properties and declared inputs, and of the labels that
 *       put a node in scope.</li>
 *   <li><b>The security-aware planner sees the original mode.</b> Its inputs (granted and denied labels, types and
 *       PBAC rules) come from the original, so it plans exactly what it would plan without the filter. That is safe
 *       because it only adds predicates and every kernel check stays on, and the filter is enforced here.</li>
 * </ul>
 *
 * <p>One instance serves one transaction and may be called from several workers of the parallel runtime.
 */
final class VisibilityFilteringAccessMode implements AccessMode {
    private final AccessMode original;
    private final FilterBinding binding;
    private final BoundFilter bound;
    private final ClassDecisions nodeDecisions;
    private final ClassDecisions relationshipDecisions;

    VisibilityFilteringAccessMode(AccessMode original, FilterBinding binding, BoundFilter bound) {
        this.original = original;
        this.binding = binding;
        this.bound = bound;
        this.nodeDecisions = binding.hasDeclaredInputs() ? new ClassDecisions(bound, binding.nodeClasses()) : null;
        this.relationshipDecisions =
                binding.hasDeclaredInputs() ? new ClassDecisions(bound, binding.relationshipClasses()) : null;
    }

    AccessMode original() {
        return original;
    }

    // ---- The two per-entity checks ------------------------------------------------------------------------------

    @Override
    public boolean allowsTraverseNode(LabelsSupplier labels, SelectedPropertiesProvider provider) {
        if (!original.allowsTraverseNode(labels, provider)) {
            return false;
        }
        int[] labelIds = labels.getLabels().all();
        if (!binding.nodeInScope(labelIds)) {
            return true;
        }
        if (nodeDecisions == null) {
            return accept(new EntityView(true, labelIds, provider, binding.tokens()));
        }
        long nodeId = provider.committedEntityReference();
        if (nodeId >= 0) {
            int classId = binding.nodeClass(nodeId);
            if (classId != ClassTable.UNKNOWN) {
                return nodeDecisions.visible(classId);
            }
        }
        Value[] inputs = inputs(provider, binding.nodeKeyIds());
        return nodeDecisions.visible(binding.nodeClasses().idFor(inputs));
    }

    @Override
    public boolean allowsTraverseRelationship(int type, SelectedPropertiesProvider provider) {
        if (!original.allowsTraverseRelationship(type, provider)) {
            return false;
        }
        if (!binding.relationshipInScope(type)) {
            return true;
        }
        if (relationshipDecisions == null) {
            return accept(new EntityView(false, new int[] {type}, provider, binding.tokens()));
        }
        long relationshipId = provider.committedEntityReference();
        if (relationshipId >= 0) {
            int classId = binding.relationshipClass(relationshipId);
            if (classId != ClassTable.UNKNOWN) {
                return relationshipDecisions.visible(classId);
            }
        }
        Value[] inputs = inputs(provider, binding.relationshipKeyIds());
        return relationshipDecisions.visible(binding.relationshipClasses().idFor(inputs));
    }

    private boolean accept(EntityView entity) {
        try {
            return bound.accept(entity);
        } catch (RuntimeException e) {
            return false; // fail closed
        }
    }

    private static Value[] inputs(SelectedPropertiesProvider provider, int[] keyIds) {
        Value[] inputs = new Value[keyIds.length];
        int known = 0;
        for (int keyId : keyIds) {
            if (keyId != TokenConstants.NO_TOKEN) {
                known++;
            }
        }
        IntObjectMap<Value> values = null;
        if (known > 0) {
            int[] select = new int[known];
            int i = 0;
            for (int keyId : keyIds) {
                if (keyId != TokenConstants.NO_TOKEN) {
                    select[i++] = keyId;
                }
            }
            values = provider.get(PropertySelection.selection(select));
        }
        for (int i = 0; i < keyIds.length; i++) {
            Value value = values == null || keyIds[i] == TokenConstants.NO_TOKEN ? null : values.get(keyIds[i]);
            inputs[i] = value == null ? Values.NO_VALUE : value;
        }
        return inputs;
    }

    // ---- Filter-aware shortcuts ---------------------------------------------------------------------------------

    private boolean classStoreUsable() {
        return nodeDecisions != null && binding.classStoreReady();
    }

    private VisibilityById byId() {
        return nodeId -> {
            int classId = binding.nodeClass(nodeId);
            if (classId == ClassTable.UNKNOWN) {
                return VisibilityById.UNKNOWN;
            }
            return nodeDecisions.visible(classId) ? VisibilityById.VISIBLE : VisibilityById.HIDDEN;
        };
    }

    @Override
    public VisibilityById nodeVisibilityById(int label) {
        boolean originalAllowsAll = label == TokenConstants.ANY_LABEL
                ? original.allowsTraverseAllLabels()
                : original.allowsTraverseAllNodesWithLabel(label);
        if (classStoreUsable() && binding.everyNodeInScope(label) && originalAllowsAll) {
            return byId();
        }
        return null;
    }

    @Override
    public VisibilityById nodeVisibilityById(int[] labels, int[] propertyKeys) {
        if (!classStoreUsable() || labels.length == 0) {
            return null;
        }
        for (int label : labels) {
            if (!binding.everyNodeInScope(label)) {
                return null;
            }
        }
        return original.allowsTraverseAndReadAllMatchingNodeProperties(labels, propertyKeys) ? byId() : null;
    }

    @Override
    public long countVisibleNodes(int label) {
        boolean originalAllowsAll = label == TokenConstants.ANY_LABEL
                ? original.allowsTraverseAllLabels()
                : original.allowsTraverseAllNodesWithLabel(label);
        if (!classStoreUsable() || !binding.everyNodeInScope(label) || !originalAllowsAll) {
            return -1;
        }
        return binding.countNodes(label, nodeDecisions::visible);
    }

    @Override
    public VisibilityById relationshipRejectionById(int[] relTypes) {
        if (relationshipDecisions == null || !binding.classStoreReady() || relTypes.length == 0) {
            return null;
        }
        for (int type : relTypes) {
            if (!binding.relationshipInScope(type)) {
                return null; // the relationship's own class does not decide for this type
            }
        }
        return relationshipId -> {
            int classId = binding.relationshipClass(relationshipId);
            return classId != ClassTable.UNKNOWN && !relationshipDecisions.visible(classId)
                    ? VisibilityById.HIDDEN
                    : VisibilityById.UNKNOWN;
        };
    }

    @Override
    public long countVisibleRelationships(int relType) {
        boolean originalAllowsAll = original.allowsTraverseAllLabels()
                && (relType == TokenConstants.ANY_RELATIONSHIP_TYPE
                        ? original.allowsTraverseAllRelTypes()
                        : original.allowsTraverseAllRelsWithType(relType));
        // End nodes are counted by class, so every node must be in the filter's scope whatever its labels
        if (!classStoreUsable() || relationshipDecisions == null || !binding.allNodesInScope() || !originalAllowsAll) {
            return -1;
        }
        IntPredicate relationshipVisible;
        if (relType == TokenConstants.ANY_RELATIONSHIP_TYPE) {
            if (!binding.relationshipInScope(TokenConstants.ANY_RELATIONSHIP_TYPE)) {
                return -1; // scope differs per type: the cells of all types cannot be summed with one predicate
            }
            relationshipVisible = relationshipDecisions::visible;
        } else {
            relationshipVisible = binding.relationshipInScope(relType) ? relationshipDecisions::visible : null;
        }
        return binding.relationshipCounts().count(relType, relationshipVisible, nodeDecisions::visible);
    }

    // ---- Fast paths that would bypass the filter: always "no" ---------------------------------------------------

    @Override
    public boolean allowsTraverseAllLabels() {
        return false;
    }

    @Override
    public boolean allowsTraverseAllNodesWithLabel(int label) {
        return false;
    }

    @Override
    public boolean allowsTraverseAllRelTypes() {
        return false;
    }

    @Override
    public boolean allowsTraverseAllRelsWithType(int relType) {
        return false;
    }

    @Override
    public boolean allowsTraverseAndReadAllMatchingNodeProperties(int[] labels, int[] propertyKeys) {
        return false;
    }

    @Override
    public boolean allowsTraverseAndReadAllMatchingRelProperties(int[] relTypes, int[] propertyKeys) {
        return false;
    }

    /** Token-only relationship type check: false keeps relationship counts off the count store. */
    @Override
    public boolean allowsTraverseRelType(int relType) {
        return false;
    }

    /** Token-only label check: feeds label listings and schema reads, not a count path, so it is delegated. */
    @Override
    public boolean allowsTraverseNode(int... labels) {
        return original.allowsTraverseNode(labels);
    }

    /** Keeps relationship types listed where the original mode allows them. */
    @Override
    public boolean hasApplicableTraverseRelAllowPropertyRules(int type) {
        return original.allowsTraverseRelType(type) || original.hasApplicableTraverseRelAllowPropertyRules(type);
    }

    @Override
    public boolean hasApplicableTraverseNodeAllowPropertyRules(int label) {
        return original.hasApplicableTraverseNodeAllowPropertyRules(label);
    }

    @Override
    public boolean disallowsTraverseLabel(int label) {
        return original.disallowsTraverseLabel(label);
    }

    @Override
    public boolean disallowsTraverseRelType(int relType) {
        return original.disallowsTraverseRelType(relType);
    }

    @Override
    public boolean hasNoTraverseNodePrivilege() {
        return original.hasNoTraverseNodePrivilege();
    }

    // ---- No boost -----------------------------------------------------------------------------------------------

    @Override
    public PermissionState shouldBoostProcedure(int procedureId) {
        return PermissionState.NOT_GRANTED;
    }

    @Override
    public PermissionState shouldBoostFunction(int id) {
        return PermissionState.NOT_GRANTED;
    }

    @Override
    public PermissionState shouldBoostAggregatingFunction(int id) {
        return PermissionState.NOT_GRANTED;
    }

    // ---- Write protection ---------------------------------------------------------------------------------------

    @Override
    public boolean allowsSetProperty(LabelsSupplier labels, int propertyKey) {
        return !binding.isProtected(propertyKey) && original.allowsSetProperty(labels, propertyKey);
    }

    @Override
    public boolean allowsSetProperty(RelTypeSupplier relType, int propertyKey) {
        return !binding.isProtected(propertyKey) && original.allowsSetProperty(relType, propertyKey);
    }

    /** Removing a label in scope could take a node out of the filter's scope and show it to everyone. */
    @Override
    public boolean allowsRemoveLabel(int labelId) {
        return !binding.labelInScope(labelId) && original.allowsRemoveLabel(labelId);
    }

    // ---- The security-aware planner's inputs: the original mode ------------------------------------------------

    @Override
    public boolean grantedTraverseAllLabelsButMaybeDeniedSome() {
        return original.grantedTraverseAllLabelsButMaybeDeniedSome();
    }

    @Override
    public boolean grantedTraverseAllTypesButMaybeDeniedSome() {
        return original.grantedTraverseAllTypesButMaybeDeniedSome();
    }

    @Override
    public boolean deniedTraverseAllLabels() {
        return original.deniedTraverseAllLabels();
    }

    @Override
    public boolean deniedTraverseAllTypes() {
        return original.deniedTraverseAllTypes();
    }

    @Override
    public IntSet grantedLabelsToTraverse() {
        return original.grantedLabelsToTraverse();
    }

    @Override
    public IntSet grantedTypesToTraverse() {
        return original.grantedTypesToTraverse();
    }

    @Override
    public IntSet deniedLabelsToTraverse() {
        return original.deniedLabelsToTraverse();
    }

    @Override
    public IntSet deniedTypesToTraverse() {
        return original.deniedTypesToTraverse();
    }

    @Override
    public IntObjectMap<Set<PropertyRule>> grantedLabelsToTraversePBAC() {
        return original.grantedLabelsToTraversePBAC();
    }

    @Override
    public IntObjectMap<Set<PropertyRule>> grantedTypesToTraversePBAC() {
        return original.grantedTypesToTraversePBAC();
    }

    @Override
    public IntObjectMap<Set<PropertyRule>> deniedLabelsToTraversePBAC() {
        return original.deniedLabelsToTraversePBAC();
    }

    @Override
    public IntObjectMap<Set<PropertyRule>> deniedTypesToTraversePBAC() {
        return original.deniedTypesToTraversePBAC();
    }

    @Override
    public boolean hasDeniedTraversePropertyRulesForAllLabels() {
        return original.hasDeniedTraversePropertyRulesForAllLabels();
    }

    @Override
    public boolean hasDeniedTraversePropertyRulesForAllTypes() {
        return original.hasDeniedTraversePropertyRulesForAllTypes();
    }

    @Override
    public boolean allowsReadPropertyAllLabels(int propertyKey) {
        return original.allowsReadPropertyAllLabels(propertyKey);
    }

    @Override
    public boolean allowsReadPropertyAllRelTypes(int propertyKey) {
        return original.allowsReadPropertyAllRelTypes(propertyKey);
    }

    // ---- Plain delegation ---------------------------------------------------------------------------------------

    @Override
    public boolean allowsWrites() {
        return original.allowsWrites();
    }

    @Override
    public PermissionState allowsTokenCreates(PrivilegeAction action) {
        return original.allowsTokenCreates(action);
    }

    @Override
    public boolean allowsSchemaWrites() {
        return original.allowsSchemaWrites();
    }

    @Override
    public PermissionState allowsSchemaWrites(PrivilegeAction action) {
        return original.allowsSchemaWrites(action);
    }

    @Override
    public boolean allowsShowIndex() {
        return original.allowsShowIndex();
    }

    @Override
    public boolean allowsShowConstraint() {
        return original.allowsShowConstraint();
    }

    @Override
    public boolean allowsShowOntology() {
        return original.allowsShowOntology();
    }

    @Override
    public boolean allowsReadNodeProperties(
            LabelsSupplier labels, int[] propertyKeys, Supplier<SelectedPropertiesProvider> propertyProvider) {
        return original.allowsReadNodeProperties(labels, propertyKeys, propertyProvider);
    }

    @Override
    public IntPredicate allowedToReadNodeProperties(
            LabelsSupplier labels, Supplier<SelectedPropertiesProvider> propertyProvider, PropertySelection selection) {
        return original.allowedToReadNodeProperties(labels, propertyProvider, selection);
    }

    @Override
    public boolean allowsReadRelProperties(
            RelTypeSupplier relType, int[] propertyKeys, Supplier<SelectedPropertiesProvider> propertyProvider) {
        return original.allowsReadRelProperties(relType, propertyKeys, propertyProvider);
    }

    @Override
    public IntPredicate allowedToReadRelationshipProperties(
            RelTypeSupplier relType,
            Supplier<SelectedPropertiesProvider> propertyProvider,
            PropertySelection selection) {
        return original.allowedToReadRelationshipProperties(relType, propertyProvider, selection);
    }

    @Override
    public boolean allowsSeePropertyKeyToken(int propertyKey) {
        return original.allowsSeePropertyKeyToken(propertyKey);
    }

    @Override
    public PermissionState allowsExecuteProcedure(int procedureId) {
        return original.allowsExecuteProcedure(procedureId);
    }

    @Override
    public PermissionState allowExecuteAdminProcedures() {
        return original.allowExecuteAdminProcedures();
    }

    @Override
    public PermissionState allowsExecuteFunction(int id) {
        return original.allowsExecuteFunction(id);
    }

    @Override
    public PermissionState allowsExecuteAggregatingFunction(int id) {
        return original.allowsExecuteAggregatingFunction(id);
    }

    @Override
    public PermissionState allowsShowSetting(String setting) {
        return original.allowsShowSetting(setting);
    }

    @Override
    public boolean allowsSetLabel(int labelId) {
        return original.allowsSetLabel(labelId);
    }

    @Override
    public boolean allowsCreateNode(int[] labelIds) {
        return original.allowsCreateNode(labelIds);
    }

    @Override
    public boolean allowsDeleteNode(Supplier<TokenSet> labelSupplier) {
        return original.allowsDeleteNode(labelSupplier);
    }

    @Override
    public boolean allowsCreateRelationship(int relType) {
        return original.allowsCreateRelationship(relType);
    }

    @Override
    public boolean allowsDeleteRelationship(int relType) {
        return original.allowsDeleteRelationship(relType);
    }

    @Override
    public PermissionState allowsLoadAllData() {
        return original.allowsLoadAllData();
    }

    @Override
    public PermissionState allowsLoadUri(URI url, InetAddress inetAddress) {
        return original.allowsLoadUri(url, inetAddress);
    }

    @Override
    public String name() {
        return original.name() + " filtered by " + binding.filterVersion();
    }

    @Override
    public Set<String> roles() {
        return original.roles();
    }

    @Override
    public boolean isOverridden() {
        return original.isOverridden();
    }
}
