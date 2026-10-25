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

import org.neo4j.graphdb.config.Setting

import java.util.ServiceLoader

import scala.jdk.CollectionConverters.IteratorHasAsScala

/**
 * A configuration that the spec suites of a [[RuntimeSpecVariants]] family run under for a whole test run.
 */
case class RuntimeSpecVariant(
  additionalConfigs: Array[(Setting[_], Object)] = Array.empty[(Setting[_], Object)],
  runtimeTestParameters: RuntimeTestParameters = RuntimeTestParameters(),
  excludeTestClasses: Set[String] = Set.empty[String]
)

/**
 * A family of runtime spec suites and the variants they run under, by name.
 *
 * A test run selects one variant name with the system property [[RuntimeSpecVariants.PROPERTY]]. It then runs only the
 * spec classes of the families that define that name, each under its own family's configuration, and each class
 * reports under its own name. Implementations are registered in
 * `META-INF/services/org.neo4j.cypher.internal.runtime.spec.RuntimeSpecVariants`.
 */
trait RuntimeSpecVariants {

  /**
   * Whether `suiteClass` is a spec suite of this family.
   */
  def includes(suiteClass: Class[_]): Boolean

  def variants: Map[String, RuntimeSpecVariant]

  final def variantFor(suiteClass: Class[_], variantName: String): Option[RuntimeSpecVariant] =
    if (includes(suiteClass))
      variants.get(variantName).filterNot(_.excludeTestClasses.contains(suiteClass.getSimpleName))
    else None
}

object RuntimeSpecVariants {
  val PROPERTY = "cypher.runtime.spec.variant"

  lazy val registered: Seq[RuntimeSpecVariants] =
    ServiceLoader.load(classOf[RuntimeSpecVariants], classOf[RuntimeSpecVariants].getClassLoader)
      .iterator().asScala.toSeq

  def selectedName: Option[String] = Option(System.getProperty(PROPERTY)).filter(_.nonEmpty)

  /**
   * The selected variant of `suiteClass`, or `None` if no variant is selected or `suiteClass` does not run under it.
   */
  def selectedFor(suiteClass: Class[_]): Option[(String, RuntimeSpecVariant)] =
    selectedName.flatMap(name =>
      registered.iterator.flatMap(_.variantFor(suiteClass, name)).nextOption().map(name -> _)
    )

  def requireKnown(variantName: String): Unit = {
    if (!registered.exists(_.variants.contains(variantName))) {
      val known = registered.flatMap(_.variants.keys).distinct.sorted
      throw new IllegalArgumentException(
        s"Unknown $PROPERTY '$variantName', expected one of ${known.mkString(", ")}"
      )
    }
  }
}
