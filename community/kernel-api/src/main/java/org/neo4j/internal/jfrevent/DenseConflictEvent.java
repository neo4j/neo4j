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
package org.neo4j.internal.jfrevent;

import jdk.jfr.Category;
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;

@Name(DenseConflictEvent.NAME)
@Label("Dense Conflict")
@Category({"Neo4j", "Transaction"})
@Description("Multi-version transaction validation of a dense relationship or dense node failed")
public final class DenseConflictEvent extends Event {
    public static final String NAME = "org.neo4j.DenseConflict";
    public static final String OWNER_NODE = "OWNER_NODE";
    public static final String OTHER_NODE = "OTHER_NODE";
    public static final String RELATIONSHIP = "RELATIONSHIP";
    public static final String DELETED_NODE_DEGREES = "DELETED_NODE_DEGREES";

    @Label("Check")
    @Description("OWNER_NODE or OTHER_NODE: the x1 page of a dense relationship's endpoint; "
            + "RELATIONSHIP: the dense relationship itself; "
            + "DELETED_NODE_DEGREES: the degrees of a deleted dense node changed")
    String check;

    @Label("Reason")
    @Description("LOCK_BUSY: a concurrent commit is validating it; "
            + "NEWER_VERSION: it changed after the transaction's snapshot")
    String reason;

    @Label("Node")
    @Description("The node that was checked")
    long node;

    @Label("Page")
    @Description("x1 page of the node, or -1 for RELATIONSHIP")
    long page;

    @Label("Relationship")
    @Description("Dense relationship id, or -1 for DELETED_NODE_DEGREES")
    long relationship;

    @Label("Mode")
    @Description("Mode of the validated command: CREATE, UPDATE or DELETE")
    String mode;

    public static void record(String check, String reason, long node, long page, long relationship, String mode) {
        var event = new DenseConflictEvent();
        if (event.isEnabled()) {
            event.check = check;
            event.reason = reason;
            event.node = node;
            event.page = page;
            event.relationship = relationship;
            event.mode = mode;
            event.commit();
        }
    }
}
