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
package org.neo4j.cypher.internal.runtime.spec

import org.junit.platform.engine.FilterResult
import org.junit.platform.engine.TestDescriptor
import org.junit.platform.engine.support.descriptor.ClassSource
import org.junit.platform.launcher.PostDiscoveryFilter

import scala.annotation.tailrec

/**
 * Keeps only the spec classes that run under the selected [[RuntimeSpecVariants]] variant. Includes everything when
 * no variant is selected.
 *
 * Judges every descriptor by the nearest class at or above it: the launcher only removes an excluded descriptor that
 * has no children, so the tests of a class have to be excluded for the class to go.
 */
class RuntimeSpecVariantFilter extends PostDiscoveryFilter {

  override def apply(descriptor: TestDescriptor): FilterResult =
    RuntimeSpecVariants.selectedName match {
      case Some(name) =>
        RuntimeSpecVariants.requireKnown(name)
        enclosingClass(descriptor) match {
          case Some(suiteClass) if RuntimeSpecVariants.selectedFor(suiteClass).isEmpty =>
            FilterResult.excluded(s"does not run in runtime spec variant $name")
          case _ =>
            FilterResult.included(s"runs in runtime spec variant $name")
        }
      case None =>
        FilterResult.included("no runtime spec variant selected")
    }

  @tailrec
  private def enclosingClass(descriptor: TestDescriptor): Option[Class[_]] =
    descriptor.getSource.orElse(null) match {
      case source: ClassSource => Some(source.getJavaClass)
      case _ =>
        val parent = descriptor.getParent
        if (parent.isPresent) enclosingClass(parent.get) else None
    }
}
