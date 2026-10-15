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
package org.neo4j.cypher.internal.planner.spi

import org.eclipse.collections.api.map.primitive.IntObjectMap
import org.eclipse.collections.api.set.primitive.IntSet

import scala.collection.mutable
import scala.jdk.CollectionConverters.CollectionHasAsScala

/**
 * Extension methods for converting Eclipse collections to Scala collections.
 */
extension (javaIntSet: IntSet)
  def toScala: Set[Int] = javaIntSet.toArray.toSet

extension [T](javaIntObjectMap: IntObjectMap[java.util.Set[T]])

  def toScala: Map[Int, Set[T]] = {
    val scalaMutableMap = mutable.Map[Int, Set[T]]()
    javaIntObjectMap.forEachKeyValue((k, v) => scalaMutableMap.put(k, v.asScala.toSet))
    scalaMutableMap.toMap
  }
