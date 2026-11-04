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

@Name(ValidationErrorEvent.NAME)
@Label("Validation Error")
@Category({"Neo4j", "Transaction"})
@Description("Multi-version transaction validation threw an unexpected exception, reported as a conflict")
public final class ValidationErrorEvent extends Event {
    public static final String NAME = "org.neo4j.ValidationError";

    @Label("Cause")
    Class<?> cause;

    public static void record(Class<?> cause) {
        var event = new ValidationErrorEvent();
        if (event.isEnabled()) {
            event.cause = cause;
            event.commit();
        }
    }
}
