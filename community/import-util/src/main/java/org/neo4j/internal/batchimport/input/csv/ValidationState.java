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
package org.neo4j.internal.batchimport.input.csv;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.neo4j.batchimport.api.input.Group;

/** Mutable validation state; one instance per extractHeadersAndValidate/validateAndEstimate call. */
final class ValidationState {
    private final Set<String> seenSourceFiles = new HashSet<>();
    private final List<Header> cachedNodeHeaders = new ArrayList<>();
    private boolean nodesHasAction;
    private boolean relationshipsHasAction;
    private boolean hasCompositeIdColumns;
    private boolean singleStartEndIdColumnRefersToCompositeId;
    private boolean multipleStartEndIdColumnsRefersToCompositeId;

    /** -1 value = same group got differing ID-column counts across files */
    private final Map<Group, Integer> numberOfIdsPerGroup = new HashMap<>();

    boolean addSeenSourceFile(String source) {
        return seenSourceFiles.add(source);
    }

    List<Header> getCachedNodeHeaders() {
        return Collections.unmodifiableList(cachedNodeHeaders);
    }

    void addNodeHeader(Header header) {
        cachedNodeHeaders.add(header);
    }

    int numberOfIdsForGroup(Group group, int defaultValue) {
        return numberOfIdsPerGroup.getOrDefault(group, defaultValue);
    }

    void setNumberOfIdsForGroup(Group group, int count) {
        numberOfIdsPerGroup.put(group, count);
    }

    boolean nodesHasAction() {
        return nodesHasAction;
    }

    void markNodesHasAction() {
        this.nodesHasAction = true;
    }

    boolean relationshipsHasAction() {
        return relationshipsHasAction;
    }

    void markRelationshipsHasAction() {
        this.relationshipsHasAction = true;
    }

    boolean hasCompositeIdColumns() {
        return hasCompositeIdColumns;
    }

    void markHasCompositeIdColumns() {
        this.hasCompositeIdColumns = true;
    }

    boolean singleStartEndIdColumnRefersToCompositeId() {
        return singleStartEndIdColumnRefersToCompositeId;
    }

    void markSingleStartEndIdColumnRefersToCompositeId() {
        this.singleStartEndIdColumnRefersToCompositeId = true;
    }

    boolean multipleStartEndIdColumnsRefersToCompositeId() {
        return multipleStartEndIdColumnsRefersToCompositeId;
    }

    void markMultipleStartEndIdColumnsRefersToCompositeId() {
        this.multipleStartEndIdColumnsRefersToCompositeId = true;
    }
}
