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
package org.neo4j.cypher.util

import org.neo4j.test.TestDatabaseManagementServiceFactorySupplier.isSpd
import org.neo4j.test.extension.SkipOnSpd.Note

/**
 * Mix into a suite to skip all of its tests when running on SPD.
 *
 * This is the suite-wide counterpart to the per-test [[SkipOnSpd]] tag. Both are evaluated before
 * `beforeAll`, but this trait guarantees that every test is tagged: a single runnable test is enough
 * to make `beforeAll` run, so partial tagging does not help suites whose shared setup does not work
 * on SPD.
 *
 * Override [[spdSkip]] to document why the suite is skipped, in the same way [[SkipOnSpd]] documents
 * individual skips.
 */
trait DontRunOnSpdBuild extends IgnoreAllTests {

  protected def spdSkip: SkipOnSpd = SkipOnSpd(note = Note.temporary)

  override protected def ignoreAllTests: Boolean = isSpd

  override protected def ignoreTag: String = spdSkip.name
}
