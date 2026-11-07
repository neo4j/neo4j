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
package org.neo4j.cypher.internal.runtime.spec.tests

import org.neo4j.cypher.internal.CypherRuntime
import org.neo4j.cypher.internal.RuntimeContext
import org.neo4j.cypher.internal.logical.plans.GetValue
import org.neo4j.cypher.internal.logical.plans.ManyQueryExpression
import org.neo4j.cypher.internal.logical.plans.Prober
import org.neo4j.cypher.internal.runtime.CypherRow
import org.neo4j.cypher.internal.runtime.spec.Edition
import org.neo4j.cypher.internal.runtime.spec.LogicalQueryBuilder
import org.neo4j.cypher.internal.runtime.spec.RuntimeTestSuite
import org.neo4j.graphdb.Label
import org.neo4j.graphdb.Node
import org.neo4j.graphdb.schema.IndexType
import org.neo4j.lock.LockType.EXCLUSIVE
import org.neo4j.lock.LockType.SHARED
import org.neo4j.lock.ResourceType.INDEX_ENTRY
import org.neo4j.lock.ResourceType.LABEL
import org.neo4j.values.storable.NumberValue

import scala.util.Random

abstract class NodeLockingUniqueIndexSeekTestBase[CONTEXT <: RuntimeContext](
  edition: Edition[CONTEXT],
  runtime: CypherRuntime[CONTEXT],
  sizeHint: Int
) extends RuntimeTestSuite[CONTEXT](edition, runtime) {

  test("should grab shared lock when finding a node") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop" -> i)
        },
        "Honey"
      )
    }
    val propToFind = Random.nextInt(sizeHint)

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(s"x:Honey(prop = $propToFind)", unique = true, indexType = IndexType.RANGE)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes(propToFind)
    runtimeResult should beColumns("x").withSingleRow(expected).withLocks((SHARED, INDEX_ENTRY), (SHARED, LABEL))
  }

  test("should grab shared lock when finding a node (multiple properties)") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop1", "prop2")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop1" -> i, "prop2" -> s"$i")
        },
        "Honey"
      )
    }
    val propToFind = Random.nextInt(sizeHint)

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(s"x:Honey(prop1 = $propToFind, prop2 = '$propToFind')", unique = true)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes(propToFind)
    runtimeResult should beColumns("x").withSingleRow(expected).withLocks((SHARED, INDEX_ENTRY), (SHARED, LABEL))
  }

  test("should grab an exclusive lock when not finding a node") {
    givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop" -> i)
        },
        "Honey"
      )
    }
    val propToFind = sizeHint + 1

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(s"x:Honey(prop = $propToFind)", unique = true)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("x").withNoRows().withLocks((EXCLUSIVE, INDEX_ENTRY), (SHARED, LABEL))
  }

  test("should not grab any lock when readOnly = true") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop" -> i)
        },
        "Honey"
      )
    }
    val propToFind = Random.nextInt(sizeHint)

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(s"x:Honey(prop = $propToFind)", unique = true)
      .build()

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes(propToFind)
    runtimeResult should beColumns("x").withSingleRow(expected).withLocks()
  }

  test("should exact (multiple, but identical) seek nodes of a locking unique index with a property") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i if i % 10 == 0 => Map("prop" -> i)
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator("x:Honey(prop = 20 OR 20)", unique = true)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = Seq(nodes(20))
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withLocks(
      (SHARED, INDEX_ENTRY),
      (SHARED, LABEL)
    )
  }

  test("should not grab any lock when range seeking a composite unique index with readOnly = false") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop1", "prop2")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i if i % 10 == 0 => Map("prop1" -> i, "prop2" -> s"$i")
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(s"x:Honey(prop1 > ${sizeHint / 2}, prop2)", unique = true)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes.zipWithIndex.filter { case (_, i) => i % 10 == 0 && i > sizeHint / 2 }.map(_._1)
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withLocks()
  }

  test("should support composite index and unique locking") {
    val nodes = givenGraph {
      nodeIndex(IndexType.RANGE, "Honey", "prop", "prop2")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i if i % 10 == 0 => Map("prop" -> i, "prop2" -> i.toString)
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator("x:Honey(prop = 10, prop2 = '10')", unique = true, indexType = IndexType.RANGE)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes(10)
    runtimeResult should beColumns("x").withSingleRow(expected).withLocks((SHARED, INDEX_ENTRY), (SHARED, LABEL))
  }

  test("should cache properties in locking unique index") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i if i % 10 == 0 => Map("prop" -> i)
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "prop")
      .projection("cache[x.prop] AS prop")
      .nodeIndexOperator("x:Honey(prop = 10)", _ => GetValue, unique = true)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("x", "prop").withSingleRow(nodes(10), 10).withLocks(
      (SHARED, INDEX_ENTRY),
      (SHARED, LABEL)
    )
  }

  test("should verify that two nodes are identical with locking reads") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop" -> i)
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .assertSameNode("x")
      .|.nodeIndexOperator("x:Honey(prop = 20)", unique = true)
      .nodeIndexOperator("x:Honey(prop = 20)", unique = true)
      .build(false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expected = nodes(20)
    runtimeResult should beColumns("x").withSingleRow(expected).withLocks((SHARED, INDEX_ENTRY), (SHARED, LABEL))
  }

  test("should multi seek nodes of a unique index with locking") {
    val nodes = givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
      nodePropertyGraph(sizeHint, { case i if i % 10 == 0 => Map("prop" -> i) }, "Honey")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator(
        "x:Honey(prop)",
        customQueryExpression = Some(ManyQueryExpression(listOf(Seq(-1L, 0L, 1L, 10L, 20L).map(literalInt): _*))),
        unique = true
      )
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expectedLocks = Seq(
      (EXCLUSIVE, INDEX_ENTRY),
      (EXCLUSIVE, INDEX_ENTRY),
      (SHARED, INDEX_ENTRY),
      (SHARED, INDEX_ENTRY),
      (SHARED, INDEX_ENTRY),
      (SHARED, LABEL)
    )
    val expected = Seq(Array(nodes.head), Array(nodes(10)), Array(nodes(20)))
    runtimeResult should beColumns("x").withRows(expected).withLocks(expectedLocks: _*)
  }

  test("should handle null in exact unique multiple seek") {
    givenGraph {
      uniqueNodeIndex(IndexType.RANGE, "Honey", "prop1", "prop2")
      nodeGraph(5, "Milk")
      nodePropertyGraph(
        sizeHint,
        {
          case i => Map("prop1" -> i, "prop2" -> i)
        },
        "Honey"
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .filter("true")
      .nodeIndexOperator("x:Honey(prop1 = 10, prop2 = ???)", unique = true, paramExpr = Some(nullLiteral))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("x").withNoRows()
  }

  private val rhsKinds = Seq(false -> "[read-only RHS]", true -> "[updating RHS]")

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(s"locking visibility: a node deleted on an earlier row is not found by a later seek of its key $rhs") {
      val (p0, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("a"), createKeyedNode("b"), createKeyedNode("target"))
      }
      val change = new ChangeOnRow(4, tx.getNodeById(n.getId).delete())
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "m1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(4L, "target", n, "target"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "m1") -> EXCLUSIVE,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node whose key property is removed on an earlier row is not found by a later seek of the key $rhs"
    ) {
      val (p0, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("a"), createKeyedNode("b"), createKeyedNode("target"))
      }
      val change = new ChangeOnRow(4, tx.getNodeById(n.getId).removeProperty("prop"))
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "m1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(4L, "target", n, "target"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "m1") -> EXCLUSIVE,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(s"locking visibility: a node created on an earlier row is found by a later seek of its key $rhs") {
      val (p0, p1, a, b) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("p1"), createKeyedNode("a"), createKeyedNode("b"))
      }
      var n: Node = null
      val change = new ChangeOnRow(5, { n = createKeyedNode("target") })
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 5 runs:
      //    - with an updating RHS, after row 5's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )
      consume(runtimeResult)

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(1L, "p1", p1, "p1"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b"),
            Array(7L, "target", n, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "p1") -> SHARED,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node the tx created before the query and deleted on an earlier row is not found by a later seek of its key $rhs"
    ) {
      val (p0, a, b) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("a"), createKeyedNode("b"))
      }
      val n = createKeyedNode("target")
      val change = new ChangeOnRow(4, n.delete())
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "m1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(4L, "target", n, "target"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "m1") -> EXCLUSIVE,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node created on an earlier row to replace a deleted node is found by a later seek of the key $rhs"
    ) {
      val (p0, p1, p2, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (
          createKeyedNode("p0"),
          createKeyedNode("p1"),
          createKeyedNode("p2"),
          createKeyedNode("a"),
          createKeyedNode("b"),
          createKeyedNode("target")
        )
      }
      var n2: Node = null
      val change = new ChangeOnRow(
        4, {
          tx.getNodeById(n.getId).delete()
          n2 = createKeyedNode("target")
        }
      )
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 4, before
      //      row 4's seek finishes
      // 3. that seek returns row 5's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "p2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "target"),
          Array(6L, "a"),
          Array(7L, "b")
        )
      )
      consume(runtimeResult)

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(1L, "p1", p1, "p1"),
            Array(2L, "p2", p2, "p2"),
            Array(4L, "target", n, "target"),
            Array(5L, "target", n2, "target"),
            Array(6L, "a", a, "a"),
            Array(7L, "b", b, "b")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "p1") -> SHARED,
        Seq("prop" -> "p2") -> SHARED,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node whose key is changed and set back on an earlier row is found by a later seek of the key $rhs"
    ) {
      val (p0, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("a"), createKeyedNode("b"), createKeyedNode("target"))
      }
      val change = new ChangeOnRow(
        4, {
          tx.getNodeById(n.getId).setProperty("prop", "other")
          tx.getNodeById(n.getId).setProperty("prop", "target")
        }
      )
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "m1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(4L, "target", n, "target"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b"),
            Array(7L, "target", n, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "m1") -> EXCLUSIVE,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED,
        Seq("prop" -> "other") -> EXCLUSIVE
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node whose key the tx removed before the query and set back on an earlier row is found by a later seek of the key $rhs"
    ) {
      val (p0, p1, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (
          createKeyedNode("p0"),
          createKeyedNode("p1"),
          createKeyedNode("a"),
          createKeyedNode("b"),
          createKeyedNode("target")
        )
      }
      tx.getNodeById(n.getId).removeProperty("prop")
      val change = new ChangeOnRow(5, tx.getNodeById(n.getId).setProperty("prop", "target"))
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 5 runs:
      //    - with an updating RHS, after row 5's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(1L, "p1", p1, "p1"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b"),
            Array(7L, "target", n, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "p1") -> SHARED,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node that gets its key back on an earlier row from a node the tx created before the query is found by a later seek of the key $rhs"
    ) {
      val (p0, a, b, n) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("a"), createKeyedNode("b"), createKeyedNode("target"))
      }
      tx.getNodeById(n.getId).removeProperty("prop")
      val n2 = createKeyedNode("target")
      val change = new ChangeOnRow(
        4, {
          n2.delete()
          tx.getNodeById(n.getId).setProperty("prop", "target")
        }
      )
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 4 runs:
      //    - with an updating RHS, after row 4's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "m1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(4L, "target", n2, "target"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b"),
            Array(7L, "target", n, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "m1") -> EXCLUSIVE,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a node created and deleted on an earlier row is not found by a later seek of its key $rhs"
    ) {
      val (p0, p1, a, b) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("p1"), createKeyedNode("a"), createKeyedNode("b"))
      }
      val change = new ChangeOnRow(5, createKeyedNode("target").delete())
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 5 runs:
      //    - with an updating RHS, after row 5's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(1L, "p1", p1, "p1"),
            Array(5L, "a", a, "a"),
            Array(6L, "b", b, "b")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "p1") -> SHARED,
        Seq("prop" -> "m2") -> EXCLUSIVE,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "target") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "b") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(s"locking visibility: a node created on an earlier row is found by a later seek of its composite key $rhs") {
      def createCompositeKeyedNode(key: String): Node = {
        val node = tx.createNode(Label.label("Honey"))
        node.setProperty("prop", key)
        node.setProperty("fixed", "fixed")
        node
      }

      val (p0, p1, a, b) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop", "fixed")
        (
          createCompositeKeyedNode("p0"),
          createCompositeKeyedNode("p1"),
          createCompositeKeyedNode("a"),
          createCompositeKeyedNode("b")
        )
      }
      var n: Node = null
      val change = new ChangeOnRow(5, { n = createCompositeKeyedNode("target") })
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey", "cachedFixed")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey", "cache[x.fixed] AS cachedFixed")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???, fixed = 'fixed')",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 5 runs:
      //    - with an updating RHS, after row 5's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 6
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "m2"),
          Array(3L, "m3"),
          Array(4L, "target"),
          Array(5L, "a"),
          Array(6L, "b"),
          Array(7L, "target")
        )
      )
      consume(runtimeResult)

      runtimeResult should beColumns("position", "k", "x", "cachedKey", "cachedFixed").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0", "fixed"),
            Array(1L, "p1", p1, "p1", "fixed"),
            Array(5L, "a", a, "a", "fixed"),
            Array(6L, "b", b, "b", "fixed"),
            Array(7L, "target", n, "target", "fixed")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0", "fixed" -> "fixed") -> SHARED,
        Seq("prop" -> "p1", "fixed" -> "fixed") -> SHARED,
        Seq("prop" -> "m2", "fixed" -> "fixed") -> EXCLUSIVE,
        Seq("prop" -> "m3", "fixed" -> "fixed") -> EXCLUSIVE,
        Seq("prop" -> "target", "fixed" -> "fixed") -> EXCLUSIVE,
        Seq("prop" -> "a", "fixed" -> "fixed") -> SHARED,
        Seq("prop" -> "b", "fixed" -> "fixed") -> SHARED
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(s"locking visibility: a key change made between two queries of a tx is seen by the second query $rhs") {
      val n = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        createKeyedNode("target")
      }
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      val firstResult = execute(query, runtime, inputValues(Array(0L, "target"), Array(1L, "new")))
      firstResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(Seq(Array(0L, "target", n, "target")))
      )

      tx.getNodeById(n.getId).setProperty("prop", "new")

      val secondResult = execute(query, runtime, inputValues(Array(0L, "target"), Array(1L, "new")))
      secondResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(Seq(Array(1L, "new", n, "new")))
      )
      () should haveIndexEntryLocks("Honey", Seq("prop" -> "target") -> EXCLUSIVE, Seq("prop" -> "new") -> EXCLUSIVE)
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: with an unrelated tx write, a found key keeps a shared lock and a missing key an exclusive lock $rhs"
    ) {
      val (n, unlabelled) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("target"), tx.createNode())
      }
      tx.getNodeById(unlabelled.getId).setProperty("touched", true)
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      val runtimeResult = execute(
        query,
        runtime,
        inputValues(Array(0L, "target"), Array(1L, "missing"), Array(2L, "target"), Array(3L, "missing"))
      )

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "target", n, "target"),
            Array(2L, "target", n, "target")
          )
        )
      )
      () should haveIndexEntryLocks("Honey", Seq("prop" -> "target") -> SHARED, Seq("prop" -> "missing") -> EXCLUSIVE)
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(s"locking visibility: null keys do not change which row a later seek's result belongs to $rhs") {
      val (p0, p1, p2, a) = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        (createKeyedNode("p0"), createKeyedNode("p1"), createKeyedNode("p2"), createKeyedNode("a"))
      }
      var n: Node = null
      val change = new ChangeOnRow(5, { n = createKeyedNode("target") })
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(4)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 4:
      // 1. a seek that reads a whole input morsel at once reads rows 4-7
      // 2. the change on row 5 runs:
      //    - with an updating RHS, after row 5's seek
      //    - with a read-only RHS and the pipeline breaker, when the RHS output morsel fills on row 5
      // 3. that seek returns row 7's result
      val runtimeResult = execute(
        query,
        runtime,
        inputValues(
          Array(0L, "p0"),
          Array(1L, "p1"),
          Array(2L, "p2"),
          Array(3L, "m3"),
          Array(4L, null),
          Array(5L, "a"),
          Array(6L, null),
          Array(7L, "target")
        )
      )
      consume(runtimeResult)

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "p0", p0, "p0"),
            Array(1L, "p1", p1, "p1"),
            Array(2L, "p2", p2, "p2"),
            Array(5L, "a", a, "a"),
            Array(7L, "target", n, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks(
        "Honey",
        Seq("prop" -> "p0") -> SHARED,
        Seq("prop" -> "p1") -> SHARED,
        Seq("prop" -> "p2") -> SHARED,
        Seq("prop" -> "m3") -> EXCLUSIVE,
        Seq("prop" -> "a") -> SHARED,
        Seq("prop" -> "target") -> EXCLUSIVE
      )
    }
  }

  for ((rhsWrites, rhs) <- rhsKinds) {
    test(
      s"locking visibility: a change made after a seek returned its row does not give the same seek a second row $rhs"
    ) {
      val n = givenGraph {
        uniqueNodeIndex(IndexType.RANGE, "Honey", "prop")
        createKeyedNode("target")
      }
      var n2: Node = null
      val change = new ChangeOnRow(
        0, {
          tx.getNodeById(n.getId).delete()
          n2 = createKeyedNode("target")
        }
      )
      val query = new LogicalQueryBuilder(this)
        .produceResults("position", "k", "x", "cachedKey")
        .pipelineBreaker()
        .apply()
        .|.planAny(q => if (rhsWrites) q.setProperty("x", "unusedProperty", "null") else q.filter("true"))
        .|.prober(change)
        .|.projection("cache[x.prop] AS cachedKey")
        .|.nodeIndexOperator(
          "x:Honey(prop = ???)",
          _ => GetValue,
          paramExpr = Some(varFor("k")),
          argumentIds = Set("position", "k"),
          unique = true
        )
        .input(variables = Seq("position", "k"))
        .withMorselSize(1)
        .build(readOnly = false)

      // in pipelined runtime, with morsels of 1, the change on row 0 runs before row 0's seek finishes
      val runtimeResult = execute(query, runtime, inputValues(Array(0L, "target"), Array(1L, "target")))
      consume(runtimeResult)

      runtimeResult should beColumns("position", "k", "x", "cachedKey").withRows(
        inOrder(
          Seq(
            Array(0L, "target", n, "target"),
            Array(1L, "target", n2, "target")
          )
        )
      )
      change.runs shouldBe 1
      () should haveIndexEntryLocks("Honey", Seq("prop" -> "target") -> EXCLUSIVE)
    }
  }

  private def createKeyedNode(key: String): Node = {
    val node = tx.createNode(Label.label("Honey"))
    node.setProperty("prop", key)
    node
  }

  /** A probe that runs `change` on the output row whose `position` is `changeRow`, and counts the runs. */
  private class ChangeOnRow(changeRow: Int, change: => Unit) extends Prober.Probe {
    var runs = 0

    override def onRow(row: AnyRef, state: AnyRef): Unit = {
      if (row.asInstanceOf[CypherRow].getByName("position").asInstanceOf[NumberValue].longValue() == changeRow) {
        runs += 1
        change
      }
    }
  }
}
