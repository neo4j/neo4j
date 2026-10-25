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

import org.neo4j.cypher.internal.runtime.spec.RuntimeSpecVariantsTestBase.CiTask
import org.neo4j.cypher.internal.runtime.spec.RuntimeSpecVariantsTestBase.TasksFile
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.util.Using

/**
 * Checks the [[RuntimeSpecVariants]] families of a test module against the test classes the module compiles, so that
 * a variant run cannot silently miss a spec class.
 */
abstract class RuntimeSpecVariantsTestBase(families: RuntimeSpecVariants*) extends CypherFunSuite {

  private lazy val testClasses: Path = Paths.get(getClass.getProtectionDomain.getCodeSource.getLocation.toURI)

  private lazy val moduleClasses: Seq[Class[_]] = {
    Using.resource(Files.walk(testClasses)) { paths =>
      paths.iterator().asScala
        .map(testClasses.relativize(_).toString)
        .filter(path => path.endsWith(".class") && !path.contains("$"))
        .map(path => path.stripSuffix(".class").replace(java.io.File.separatorChar, '.'))
        .map(Class.forName(_, false, getClass.getClassLoader))
        .toSeq
    }
  }

  private def isConcrete(c: Class[_]): Boolean = !c.isInterface && !Modifier.isAbstract(c.getModifiers)

  private def specClasses(family: RuntimeSpecVariants): Seq[Class[_]] =
    moduleClasses.filter(c => isConcrete(c) && family.includes(c))

  // Surefire's default includes, minus the root pom's excludes
  private def runBySurefire(c: Class[_]): Boolean = {
    val name = c.getSimpleName
    (name.startsWith("Test") || name.endsWith("Test") || name.endsWith("Tests") || name.endsWith("TestCase")) &&
    !name.endsWith("IntegrationTest")
  }

  test("every family has spec classes") {
    families.filter(specClasses(_).isEmpty).map(_.getClass.getSimpleName) shouldBe empty
  }

  test("every spec class is a runtime spec suite that surefire runs") {
    val misfits = families.flatMap(specClasses).filterNot(c =>
      classOf[BaseRuntimeTestSuite[_]].isAssignableFrom(c) && runBySurefire(c)
    )
    misfits.map(_.getName) shouldBe empty
  }

  test("no spec class belongs to two families") {
    val shared = moduleClasses.filter(c => isConcrete(c) && RuntimeSpecVariants.registered.count(_.includes(c)) > 1)
    shared.map(_.getName) shouldBe empty
  }

  test("every excluded test class is a spec class of its family") {
    val unknown = for {
      family <- families
      names = specClasses(family).map(_.getSimpleName).toSet
      (variantName, variant) <- family.variants
      excluded <- variant.excludeTestClasses if !names.contains(excluded)
    } yield s"$variantName: $excluded"
    unknown shouldBe empty
  }

  test("every family is registered") {
    val registered = RuntimeSpecVariants.registered.map(_.getClass).toSet
    families.map(_.getClass).filterNot(registered.contains).map(_.getName) shouldBe empty
  }

  test(s"every variant runs in the $CiTask task") {
    ciVariants shouldBe families.flatMap(_.variants.keys).toSet
  }

  /**
   * The variant names that the [[CiTask]] task in `.tasks/tests.yml` runs on this module.
   */
  private def ciVariants: Set[String] = {
    val root = Iterator.iterate(testClasses)(_.getParent).takeWhile(_ != null)
      .find(dir => Files.exists(dir.resolve(TasksFile)))
      .getOrElse(fail(s"No $TasksFile above $testClasses"))
    val module = root.relativize(testClasses.getParent.getParent).toString.replace(java.io.File.separatorChar, '/')
    val lines = Files.readAllLines(root.resolve(TasksFile)).asScala.toSeq
    val task = lines.dropWhile(_ != s"  $CiTask:").drop(1).takeWhile(line => !line.matches("  \\S.*"))
    if (task.isEmpty) fail(s"No task $CiTask in $TasksFile")
    val items = task.mkString("\n").split("\n\\s*- ").toSeq
    val variantLists = for {
      item <- items
      projects <- """projects:\s*"([^"]*)"""".r.findFirstMatchIn(item).map(_.group(1)) if projects == module
      names <- """(?s)for:\s*\[([^\]]*)]""".r.findFirstMatchIn(item).map(_.group(1))
    } yield names.split(",").map(_.trim).filter(_.nonEmpty)
    variantLists.flatten.toSet
  }
}

object RuntimeSpecVariantsTestBase {
  private val TasksFile = ".tasks/tests.yml"
  private val CiTask = "cypher-runtime-spec-variants"
}
