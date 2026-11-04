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
import org.neo4j.io.layout.DatabaseFile;

@Name(PageConflictEvent.NAME)
@Label("Page Conflict")
@Category({"Neo4j", "Transaction"})
@Description("Multi-version transaction validation of a store page failed")
public final class PageConflictEvent extends Event {
    public static final String NAME = "org.neo4j.PageConflict";
    public static final String LOCK_BUSY = "LOCK_BUSY";
    public static final String NEWER_VERSION = "NEWER_VERSION";

    @Label("Store")
    String store;

    @Label("Page")
    long page;

    @Label("Reason")
    @Description("LOCK_BUSY: a concurrent commit is validating the page; "
            + "NEWER_VERSION: the page changed after the transaction's snapshot")
    String reason;

    @Label("Node")
    @Description("Node id of the validated command, or -1 for ghost writes and token index checks")
    long node;

    @Label("Mode")
    @Description("Mode of the validated command: CREATE, UPDATE or DELETE")
    String mode;

    public static void record(DatabaseFile databaseFile, long page, String reason, long node, String mode) {
        var event = new PageConflictEvent();
        if (event.isEnabled()) {
            event.store = databaseFile.getName();
            event.page = page;
            event.reason = reason;
            event.node = node;
            event.mode = mode;
            event.commit();
        }
    }
}
