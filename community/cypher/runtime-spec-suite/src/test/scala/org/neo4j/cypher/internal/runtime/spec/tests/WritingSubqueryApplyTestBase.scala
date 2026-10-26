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
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.createNode
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.createNodeWithProperties
import org.neo4j.cypher.internal.logical.plans.IndexOrderNone
import org.neo4j.cypher.internal.runtime.spec.Edition
import org.neo4j.cypher.internal.runtime.spec.LogicalQueryBuilder
import org.neo4j.cypher.internal.runtime.spec.RuntimeTestSuite
import org.neo4j.cypher.internal.util.UpperBound.Limited
import org.neo4j.graphdb.Label
import org.neo4j.graphdb.Node
import org.neo4j.graphdb.RelationshipType
import org.neo4j.graphdb.schema.IndexType
import org.neo4j.kernel.impl.util.ValueUtils
import org.neo4j.values.storable.Values

import scala.jdk.CollectionConverters.IteratorHasAsScala

object WritingSubqueryApplyTestBase

abstract class WritingSubqueryApplyTestBase[CONTEXT <: RuntimeContext](
  edition: Edition[CONTEXT],
  runtime: CypherRuntime[CONTEXT]
) extends RuntimeTestSuite[CONTEXT](edition, runtime) {

  test("RHS should be lazy when LHS is empty") {
    assertRhsLazy(lhsRows = 0, rhsRows = 2, limit = 1, withSort = false)
  }

  test("RHS should be lazy when 1024 LHS rows, 2x cardinality increase, and limit 1") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 2, limit = 1, withSort = false)
  }

  test("RHS should be lazy when 1024 LHS rows, 16x cardinality increase, and limit 1") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 16, limit = 1, withSort = false)
  }

  test("RHS should be lazy when 1024 LHS rows, 2x cardinality increase, and limit 3") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 2, limit = 3, withSort = false)
  }

  test("RHS should be lazy when 1024 LHS rows, 16x cardinality increase, and limit 3") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 16, limit = 3, withSort = false)
  }

  test("RHS should be lazy when 1024 LHS rows, 2x cardinality increase, limit 3, and sort on top") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 2, limit = 3, withSort = true)
  }

  test("RHS should be lazy when 1024 LHS rows, 16x cardinality increase, limit 3, and sort on top") {
    assertRhsLazy(lhsRows = 1024, rhsRows = 16, limit = 3, withSort = true)
  }

  private def assertRhsLazy(lhsRows: Long, rhsRows: Long, limit: Long, withSort: Boolean): Unit = {
    // given
    val aNode = givenGraph {
      nodeGraph(1, "A").head
    }

    var maybeSortId: Option[Int] = None
    val builder = if (withSort) {
      maybeSortId = Some(1)
      new LogicalQueryBuilder(this)
        .produceResults("a")
        .sort("a ASC")
    } else {
      new LogicalQueryBuilder(this)
        .produceResults("a")
    }

    // when
    val logicalQuery = builder
      .limit(limit)
      .apply()
      // NOTE: create is only here to force single-row execution on RHS
      .|.create(createNode("c", "C"))
      .|.unwind(s"range(1,$rhsRows) AS b")
      .|.nonFuseable()
      .|.argument("a")
      .unwind(s"range(1,$lhsRows) AS ignore")
      .nodeByLabelScan("a", "A")
      .build(readOnly = false)

    val runtimeResult = profile(logicalQuery, runtime)

    val totalRows = lhsRows * rhsRows
    val expectedResultRows = math.min(limit, totalRows)
    val expected = (0 until expectedResultRows.toInt).map(_ => aNode).toArray

    // then
    runtimeResult should beColumns("a").withRows(singleColumn(expected))

    val produceResultsId = 0
    val limitId = 1 + maybeSortId.getOrElse(0)
    val createId = 3 + maybeSortId.getOrElse(0)
    val unwindId = 4 + maybeSortId.getOrElse(0)
    val nonFuseableId = 5 + maybeSortId.getOrElse(0)
    val argumentId = 6 + maybeSortId.getOrElse(0)

    val queryProfile = runtimeResult.runtimeResult.queryProfile()
    queryProfile.operatorProfile(produceResultsId).rows() shouldBe expectedResultRows
    maybeSortId.foreach(sortId =>
      queryProfile.operatorProfile(sortId).rows() shouldBe expectedResultRows
    )
    queryProfile.operatorProfile(limitId).rows() shouldBe expectedResultRows
    val beExpectedRowsTopRhs = be >= expectedResultRows and be <= (rhsRows + limit)
    withClue(
      s"LHS:$lhsRows, RHS:$rhsRows, LIMIT:$limit, expectedResultRows:$expectedResultRows, Top RHS: $beExpectedRowsTopRhs\n"
    ) {
      queryProfile.operatorProfile(createId).rows() should beExpectedRowsTopRhs
      queryProfile.operatorProfile(unwindId).rows() should beExpectedRowsTopRhs
    }
    val beExpectedRowsBottomRhs = if (expectedResultRows % rhsRows == 0)
      be >= expectedResultRows / rhsRows and be <= expectedResultRows
    else
      be >= expectedResultRows / rhsRows + 1 and be <= expectedResultRows
    withClue(
      s"LHS:$lhsRows, RHS:$rhsRows, LIMIT:$limit, expectedResultRows:$expectedResultRows, Bottom RHS: $beExpectedRowsBottomRhs\n"
    ) {
      queryProfile.operatorProfile(nonFuseableId).rows() should beExpectedRowsBottomRhs
      queryProfile.operatorProfile(argumentId).rows() should beExpectedRowsBottomRhs
    }
  }

  test("should handle limit on RHS") {
    // given
    val sizeHint = 2

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.limit(1)
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies - with AllNodesScan on RHS") {
    // given
    val sizeHint = 16
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputVals.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies - with Filter (cancels rows) under Apply") {
    // given
    val sizeHint = 16
    val inputValsToCancel = (0 until sizeHint).map(_ => sizeHint).toArray
    val inputValsToPassThrough = (0 until sizeHint).toArray
    val inputVals = inputValsToCancel ++ inputValsToPassThrough ++ inputValsToCancel
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.eager()
      .|.create(createNode("n"))
      .|.argument("x")
      .filter(s"x <> $sizeHint")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputValsToPassThrough

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies - with Filter under Apply and Sort on RHS") {
    // given
    val sizeHint = 16
    val inputValsToCancel = (0 until sizeHint).map(_ => sizeHint).toArray
    val inputValsToPassThrough = (0 until sizeHint).toArray
    val inputVals = inputValsToCancel ++ inputValsToPassThrough ++ inputValsToCancel
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.sort("y ASC")
      .|.create(createNode("n"))
      .|.eager()
      .|.allNodeScan("y", "x")
      .filter(s"x <> $sizeHint")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputValsToPassThrough.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies - with Filter on LHS of Apply, Sort on RHS, and Sort on top") {
    // given
    val sizeHint = 16
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .sort("x ASC")
      .apply()
      .|.sort("y ASC")
      .|.create(createNode("n"))
      .|.eager()
      .|.allNodeScan("y", "x")
      .filter(s"x%2=0")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputVals.filter(_ % 2 == 0).flatMap(i => (0 until Math.pow(2, i / 2).toInt).map(_ => i))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle node creation in nested apply - with Filter on RHS") {
    // given
    val sizeHint = 16
    val inputValsToCancel = (0 until sizeHint).map(_ => sizeHint).toArray
    val inputValsToPassThrough = (0 until sizeHint).toArray
    val inputVals = inputValsToCancel ++ inputValsToPassThrough ++ inputValsToCancel
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.sort("y ASC")
      .|.apply()
      .|.|.top(1, "x ASC")
      .|.|.deleteNode("m")
      .|.|.argument("x", "m")
      .|.create(createNode("m"))
      .|.create(createNode("n"))
      .|.eager()
      .|.allNodeScan("y", "x")
      .filter(s"x <> $sizeHint")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputValsToPassThrough.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(
      nodesCreated = expected.length * 2,
      nodesDeleted = expected.length
    )
  }

  test("should handle RHS with R/W dependencies - with Argument on RHS") {
    // given
    val sizeHint = 16

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies - with aggregation on top of Apply and AllNodesScan on RHS") {
    // given
    val sizeHint = 16
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputVals.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i)).length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies - with aggregation on top of Apply and Argument on RHS") {
    // given
    val sizeHint = 16

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies on top of join and AllNodesScan on RHS") {
    // given
    val sizeHint = 16
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.nodeHashJoin("y")
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputVals.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies on top of join and Argument on RHS") {
    // given
    val sizeHint = 16

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.nodeHashJoin("x")
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test(
    "should handle RHS with R/W dependencies on top of join - with aggregation on top of Apply and AllNodesScan on RHS"
  ) {
    // given
    val sizeHint = 16
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(1)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.nodeHashJoin("y")
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = inputVals.flatMap(i => (0 until Math.pow(2, i).toInt).map(_ => i)).length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test(
    "should handle RHS with R/W dependencies on top of join - with aggregation on top of Apply and Argument on RHS"
  ) {
    // given
    val sizeHint = 16

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.nodeHashJoin("x")
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies on top of union - with AllNodesScan on RHS") {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.union()
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val unionOutputRows = nodeCount * 2
        val inputValRepetitions = (0 until unionOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies on top of union - with Argument on RHS") {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.union()
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.flatMap(node => Seq(node, node))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test(
    "should handle RHS with R/W dependencies on top of union - with aggregation on top of Apply and AllNodesScan on RHS"
  ) {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.union()
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val unionOutputRows = nodeCount * 2
        val inputValRepetitions = (0 until unionOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test(
    "should handle RHS with R/W dependencies on top of union - with aggregation on top of Apply and Argument on RHS"
  ) {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.union()
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length * 2

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies on both branches of union - with aggregation on top of Apply") {
    // given
    val nodeCountA = 7
    val nodeCountB = 3
    val nodeCountC = 5
    givenGraph {
      for (_ <- 0 until nodeCountA) yield runtimeTestSupport.tx.createNode(Label.label("A"))
      for (_ <- 0 until nodeCountB) yield runtimeTestSupport.tx.createNode(Label.label("B"))
      for (_ <- 0 until nodeCountC) yield runtimeTestSupport.tx.createNode(Label.label("C"))
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .aggregation(Seq.empty, Seq("count(*) AS x"))
      .apply()
      .|.union()
      .|.|.create(createNode("cc", "C"))
      .|.|.eager()
      .|.|.nodeByLabelScan("c", "C")
      .|.create(createNode("bb", "B"))
      .|.eager()
      .|.nodeByLabelScan("b", "B")
      .nodeByLabelScan("a", "A")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    val expectedCount = (nodeCountB + nodeCountC) * (Math.pow(2, nodeCountA).toInt - 1)
    runtimeResult should beColumns("x")
      .withSingleRow(expectedCount)
      .withStatistics(nodesCreated = expectedCount, labelsAdded = expectedCount)
  }

  test("should handle RHS with R/W dependencies on top of cartesian product - with AllNodesScan on RHS") {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.cartesianProduct()
      .|.|.allNodeScan("z", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val cartesianProductOutputRows = nodeCount * nodeCount
        val inputValRepetitions = (0 until cartesianProductOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies on top of cartesian product - with Argument on RHS") {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.cartesianProduct()
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test(
    "should handle RHS with R/W dependencies on top of cartesian product - with aggregation on top of Apply and AllNodesScan on RHS"
  ) {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.cartesianProduct()
      .|.|.allNodeScan("z", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val cartesianProductOutputRows = nodeCount * nodeCount
        val inputValRepetitions = (0 until cartesianProductOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test(
    "should handle RHS with R/W dependencies on top of cartesian product - with aggregation on top of Apply and Argument on RHS"
  ) {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.cartesianProduct()
      .|.|.argument()
      .|.argument()
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle RHS with R/W dependencies on top of nested unions - with AllNodesScan on RHS") {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.union()
      .|.|.union()
      .|.|.|.limit(1)
      .|.|.|.allNodeScan("y", "x")
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val unionOutputRows = nodeCount * 2 + 1
        val inputValRepetitions = (0 until unionOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test("should handle RHS with R/W dependencies on top of nested unions - with Argument on RHS") {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("n"))
      .|.union()
      .|.|.union()
      .|.|.|.limit(1)
      .|.|.|.argument("x")
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.flatMap(node => Seq(node, node, node))

    // then
    runtimeResult should beColumns("x").withRows(singleColumn(expected)).withStatistics(nodesCreated = expected.length)
  }

  test(
    "should handle RHS with R/W dependencies on top of nested unions - with aggregation on top of Apply and AllNodesScan on RHS"
  ) {
    // given
    val sizeHint = 4
    val initialNodeCount = 1
    val inputVals = (0 until sizeHint).toArray
    val input = inputValues(inputVals.map(Array[Any](_)): _*)

    givenGraph {
      nodeGraph(initialNodeCount)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.eager()
      .|.union()
      .|.|.union()
      .|.|.|.limit(1)
      .|.|.|.allNodeScan("y", "x")
      .|.|.allNodeScan("y", "x")
      .|.allNodeScan("y", "x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, input)

    val expected = {
      var nodeCount = initialNodeCount
      for {
        inputVal <- inputVals
      } yield {
        val unionOutputRows = nodeCount * 2 + 1
        val inputValRepetitions = (0 until unionOutputRows).map(_ => inputVal)
        nodeCount += inputValRepetitions.size
        inputValRepetitions
      }
    }.flatten.length

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test(
    "should handle RHS with R/W dependencies on top of nested unions - with aggregation on top of Apply and Argument on RHS"
  ) {
    // given
    val sizeHint = 4

    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("c")
      .aggregation(Seq.empty, Seq("count(x) AS c"))
      .apply()
      .|.create(createNode("n"))
      .|.union()
      .|.|.union()
      .|.|.|.limit(1)
      .|.|.|.argument("x")
      .|.|.argument("x")
      .|.argument("x")
      .allNodeScan("x")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    val expected = nodes.length * 3

    // then
    runtimeResult should beColumns("c").withSingleRow(expected).withStatistics(nodesCreated = expected)
  }

  test("should handle node creation in deeply nested apply") {
    val sizeHint = 4
    val nodes = givenGraph {
      nodeGraph(sizeHint)
    }

    val logicalQuery0 = new LogicalQueryBuilder(this)
      .produceResults("n")
      .create(createNode("a", "Label")) // 6
      .optional("n")
      .apply()
      .|.create(createNode("a", "Label")) // 5
      .|.optional("n")
      .|.apply()
      .|.|.create(createNode("a", "Label")) // 4
      .|.|.optional("n")
      .|.|.apply()
      .|.|.|.create(createNode("a", "Label")) // 3
      .|.|.|.optional("n")
      .|.|.|.apply()
      .|.|.|.|.create(createNode("a", "Label")) // 2
    val logicalQuery = logicalQuery0
      .|.|.|.|.optional("n")
      .|.|.|.|.apply()
      .|.|.|.|.|.create(createNode("a", "Label")) // 1
      .|.|.|.|.|.argument("n")
      .|.|.|.|.argument("n")
      .|.|.|.argument("n")
      .|.|.argument("n")
      .|.argument("n")
      .allNodeScan("n")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("n")
      .withStatistics(nodesCreated = 6 * sizeHint, labelsAdded = 6 * sizeHint)
      .withRows(nodes.map(Array[Any](_)))
  }

  test("should handle nested apply and exhaustive limit") {
    val sizeHint = 4
    givenGraph {
      nodeGraph(sizeHint)
    }

    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("n")
      .exhaustiveLimit(0)
      .create(createNode("a", "Label"))
      .apply()
      .|.exhaustiveLimit(0)
      .|.create(createNode("a", "Label"))
      .|.apply()
      .|.|.exhaustiveLimit(0)
      .|.|.create(createNode("a", "Label")) // only here nodes will be created
      .|.|.argument("n")
      .|.argument("n")
      .allNodeScan("n")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("n")
      .withStatistics(nodesCreated = sizeHint, labelsAdded = sizeHint)
      .withNoRows()
  }

  test("should handle nested apply and unwind") {
    val sizeHint = 4

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("xmax", "xmin")
      .apply()
      .|.apply()
      .|.|.aggregation(Seq(), Seq("min(x) AS xmin"))
      .|.|.create(createNodeWithProperties("anon_1", Seq("Label_2"), "{id: x}"))
      .|.|.argument("x")
      .|.apply()
      .|.|.aggregation(Seq(), Seq("max(x) AS xmax"))
      .|.|.create(createNodeWithProperties("anon_0", Seq("Label"), "{id: x}"))
      .|.|.argument("x")
      .|.argument("x")
      .unwind(s"range(0, ${sizeHint - 1}) AS x")
      .argument()
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("xmax", "xmin")
      .withStatistics(nodesCreated = sizeHint * 2, propertiesSet = sizeHint * 2, labelsAdded = sizeHint * 2)
      .withRows(rowCount(sizeHint))
  }

  test("should handle nested apply and exhaustive limit and skip") {
    val sizeHint = 4
    givenGraph {
      nodeGraph(sizeHint)
    }

    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("n")
      .skip(sizeHint)
      .exhaustiveLimit(add(literalInt(1), literalInt(2)))
      .create(createNode("a", "Label")) // 3
      .apply()
      .|.create(createNode("a", "Label")) // 2
      .|.apply()
      .|.|.create(createNode("a", "Label")) // 1
      .|.|.argument("n")
      .|.argument("n")
      .allNodeScan("n")
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime)

    // then
    runtimeResult should beColumns("n")
      .withStatistics(nodesCreated = 3 * sizeHint, labelsAdded = 3 * sizeHint)
      .withNoRows()
  }

  test("should handle RHS with R/W dependencies - with indexed SET on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    val items = givenGraph {
      nodePropertyGraph(7, { case _ => Map("k" -> 1) }, "Item")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "n")
      .apply()
      .|.setNodeProperty("n", "k", "2")
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      // in pipelined runtime, 7 matches over morsels of 3 let the SET run before the seek returns its last match
      .withMorselSize(3)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x", "n")
      .withRows(items.map(n => Array[Any](0, n)))
      .withStatistics(propertiesSet = 7)
    items.map(_.getProperty("k")) shouldBe Seq.fill(7)(2L)
  }

  test("should handle RHS with R/W dependencies - with indexed DELETE on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    givenGraph {
      nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Item")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.deleteNode("n")
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x").withSingleRow(0).withStatistics(nodesDeleted = 1)
    nodesWithLabel("Item") shouldBe empty
  }

  test("should handle RHS with R/W dependencies - with indexed miss then CREATE on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "missing")
      .apply()
      .|.create(createNodeWithProperties("m", Seq("Item"), "{k: 1}"))
      .|.projection("n IS NULL AS missing")
      .|.optional("x")
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x", "missing")
      .withRows(Seq(Array[Any](0, true), Array[Any](1, false)))
      .withStatistics(nodesCreated = 2, labelsAdded = 2, propertiesSet = 2)
  }

  test("should handle RHS with R/W dependencies - with index seek on a property SET by the previous argument") {
    assertSeekValueSetByPreviousArgument(cachedProperty = false)
  }

  test("should handle RHS with R/W dependencies - with index seek on a cached property SET by the previous argument") {
    assertSeekValueSetByPreviousArgument(cachedProperty = true)
  }

  private def assertSeekValueSetByPreviousArgument(cachedProperty: Boolean): Unit = {
    // given
    // index: :L(p) , nodes: [C{v: 1}, L{p: 1}, L{p: 2}]
    nodeIndex(IndexType.RANGE, "L", "p")
    val (c, ls) = givenGraph {
      (
        nodePropertyGraph(1, { case _ => Map("v" -> 1) }, "C").head,
        nodePropertyGraph(2, { case i => Map("p" -> (i + 1)) }, "L")
      )
    }

    // when
    val seekValue = if (cachedProperty) "cacheN[c.v]" else "c.v"
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "l")
      .apply()
      .|.setNodeProperty("c", "v", "c.v + 1")
      .|.nodeIndexOperator(s"l:L(p = $seekValue)", argumentIds = Set("x", "c"))
      .input(nodes = Seq("c"), variables = Seq("x"))
      // in pipelined runtime, both arguments share an input morsel, so the second is readable before the first writes
      .withMorselSize(2)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](c, 0), Array[Any](c, 1)))

    // then
    runtimeResult should beColumns("x", "l")
      .withRows(Seq(Array[Any](0, ls(0)), Array[Any](1, ls(1))))
      .withStatistics(propertiesSet = 2)
  }

  // r is a map in the first row and node c in the second, so the second row's r.v must see the first row's SET
  test(
    "should handle RHS with R/W dependencies - with index seek on a map property, then on a node property SET by the previous argument"
  ) {
    // given
    // index: :L(p) , nodes: [C{v: 1}, L{p: 1}, L{p: 2}]
    nodeIndex(IndexType.RANGE, "L", "p")
    val (c: Node, ls: Seq[Node]) = givenGraph {
      (
        nodePropertyGraph(1, { case _ => Map("v" -> 1) }, "C").head,
        nodePropertyGraph(2, { case i => Map("p" -> (i + 1)) }, "L")
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "l")
      .apply()
      .|.setNodeProperty("c", "v", "2")
      .|.nodeIndexOperator("l:L(p = r.v)", argumentIds = Set("x", "r", "c"))
      .input(nodes = Seq("c"), variables = Seq("x", "r"))
      // in pipelined runtime, both arguments share an input morsel, so the second is readable before the first writes
      .withMorselSize(2)
      .build(readOnly = false)

    val runtimeResult =
      execute(logicalQuery, runtime, inputValues(Array[Any](c, 0, java.util.Map.of("v", 1)), Array[Any](c, 1, c)))

    // then
    runtimeResult should beColumns("x", "l")
      .withRows(Seq(Array[Any](0, ls(0)), Array[Any](1, ls(1))))
      .withStatistics(propertiesSet = 2)
  }

  test("should handle RHS with R/W dependencies on top of union - with index seeks on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    givenGraph {
      nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Item")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNodeWithProperties("m", Seq("Item"), "{k: 1}"))
      .|.eager()
      .|.union()
      .|.|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x")
      .withRows(singleColumn(Seq.fill(2)(0) ++ Seq.fill(6)(1)))
      .withStatistics(nodesCreated = 8, labelsAdded = 8, propertiesSet = 8)
    nodesWithLabel("Item") should have size 9
  }

  test("should handle RHS with R/W dependencies on top of ordered union - with an empty index seek branch on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    nodeIndex(IndexType.RANGE, "Empty", "k")
    val item = givenGraph {
      nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Item")
    }.head

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "n")
      .apply()
      .|.create(createNodeWithProperties("m", Seq("Item"), "{k: 1}"))
      .|.eager()
      .|.orderedUnion("n ASC")
      .|.|.sort("n ASC")
      .|.|.nodeIndexOperator("n:Empty(k = 1)", argumentIds = Set("x"))
      .|.sort("n ASC")
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))
    val rows = consume(runtimeResult)

    // then
    val firstArgumentNodes = rows.filter(_(0) == Values.intValue(0)).map(_(1))
    val secondArgumentNodes = rows.filter(_(0) == Values.intValue(1)).map(_(1))
    firstArgumentNodes shouldBe Seq(ValueUtils.asNodeValue(item))
    secondArgumentNodes should have size 2
    secondArgumentNodes should contain(ValueUtils.asNodeValue(item))
    secondArgumentNodes shouldBe secondArgumentNodes.sorted(ANY_VALUE_ORDERING)
    runtimeResult should beColumns("x", "n")
      .withRows(rowCount(3))
      .withStatistics(nodesCreated = 3, labelsAdded = 3, propertiesSet = 3)
    nodesWithLabel("Item") should have size 4
  }

  test("should handle RHS with R/W dependencies on top of union - with limit on one of two index seek branches") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    val items = givenGraph {
      nodePropertyGraph(3, { case _ => Map("k" -> 1) }, "Item")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "n", "limited")
      .apply()
      .|.setNodeProperty("n", "seen", "x")
      .|.union()
      .|.|.projection("false AS limited")
      .|.|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .|.projection("true AS limited")
      .|.limit(1)
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))
    val rows = consume(runtimeResult)

    // then
    for (x <- 0 to 1) {
      val argumentRows = rows.filter(_(0) == Values.intValue(x))
      argumentRows.count(_(2) == Values.TRUE) shouldBe 1
      argumentRows.filter(_(2) == Values.FALSE).map(_(1)) should contain theSameElementsAs items.map(
        ValueUtils.asNodeValue
      )
    }
    runtimeResult should beColumns("x", "n", "limited").withRows(rowCount(8)).withStatistics(propertiesSet = 8)
  }

  test("should handle RHS with R/W dependencies on top of cartesian product - with index seeks on RHS") {
    assertIndexedCartesianProduct(nLeft = 7, nRight = 2)
  }

  test("should handle RHS with R/W dependencies on top of cartesian product - with index seeks on RHS and empty LHS") {
    assertIndexedCartesianProduct(nLeft = 0, nRight = 2)
  }

  test("should handle RHS with R/W dependencies on top of cartesian product - with index seeks on RHS and empty RHS") {
    assertIndexedCartesianProduct(nLeft = 7, nRight = 0)
  }

  private def assertIndexedCartesianProduct(nLeft: Int, nRight: Int): Unit = {
    // given
    nodeIndex(IndexType.RANGE, "Left", "k")
    nodeIndex(IndexType.RANGE, "Right", "k")
    val (lefts, rights) = givenGraph {
      (
        nodePropertyGraph(nLeft, { case _ => Map("k" -> 1) }, "Left"),
        nodePropertyGraph(nRight, { case _ => Map("k" -> 1) }, "Right")
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "l", "r")
      .apply()
      .|.create(createNode("w", "Written"))
      .|.eager()
      .|.cartesianProduct()
      .|.|.nodeIndexOperator("r:Right(k = 1)", argumentIds = Set("x"))
      // keeps pipelined from combining the product of two seeks into one MultiNodeIndexSeek
      .|.nonFuseable()
      .|.nodeIndexOperator("l:Left(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      // in pipelined runtime, 7 left rows split into morsels of 3 and run the right seek three times per argument
      .withMorselSize(3)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    val expected = for {
      x <- 0 to 1
      l <- lefts
      r <- rights
    } yield Array[Any](x, l, r)
    runtimeResult should beColumns("x", "l", "r")
      .withRows(expected)
      .withStatistics(nodesCreated = expected.size, labelsAdded = expected.size)
  }

  test("should handle node creation in nested apply over index seeks - with no parents") {
    assertNestedIndexedApply(nParents = 0)
  }

  test("should handle node creation in nested apply over index seeks - with one parent") {
    assertNestedIndexedApply(nParents = 1)
  }

  test("should handle node creation in nested apply over index seeks - with two parents") {
    assertNestedIndexedApply(nParents = 2)
  }

  private def assertNestedIndexedApply(nParents: Int): Unit = {
    // given
    nodeIndex(IndexType.RANGE, "Parent", "k")
    nodeIndex(IndexType.RANGE, "Child", "k")
    val (parents, initialChild) = givenGraph {
      (
        nodePropertyGraph(nParents, { case _ => Map("k" -> 1) }, "Parent"),
        nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Child").head
      )
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("p", "m", "c")
      .apply()
      .|.apply()
      .|.|.apply()
      .|.|.|.setNodeProperty("c", "seen", "true")
      .|.|.|.nodeIndexOperator("c:Child(k = 1)", argumentIds = Set("x", "p", "m"))
      .|.|.create(createNodeWithProperties("m", Seq("Child"), "{k: 1}"))
      .|.|.argument("x", "p")
      .|.nodeIndexOperator("p:Parent(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0)))
    val rows = consume(runtimeResult)

    // then
    // parent order is unknown: the i-th parent to run sees the initial child and the children of the first i+1 parents
    val invocations = rows.groupBy(_(0)).values.toSeq.sortBy(_.size)
    invocations.map(_.head(0)) should contain theSameElementsAs parents.map(ValueUtils.asNodeValue)
    val createdChildren = invocations.map(_.head(1))
    val expected = for {
      i <- invocations.indices
      c <- ValueUtils.asNodeValue(initialChild) +: createdChildren.take(i + 1)
    } yield Array[Any](invocations(i).head(0), createdChildren(i), c)
    val childrenSeen = (0 until nParents).map(_ + 2).sum
    runtimeResult should beColumns("p", "m", "c")
      .withRows(expected)
      .withStatistics(nodesCreated = nParents, labelsAdded = nParents, propertiesSet = nParents + childrenSeen)
  }

  test("should handle RHS with R/W dependencies on top of join - with index seeks on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    givenGraph {
      nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Item")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNodeWithProperties("m", Seq("Item"), "{k: 1}"))
      .|.eager()
      .|.nodeHashJoin("n")
      .|.|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x")
      .withRows(singleColumn(Seq(0, 1, 1)))
      .withStatistics(nodesCreated = 3, labelsAdded = 3, propertiesSet = 3)
    nodesWithLabel("Item") should have size 4
  }

  test(
    "should handle RHS with R/W dependencies on top of join - with index seek on probe side and empty build side for odd arguments"
  ) {
    // given
    // index: :B(k) , for x in 0 to 5: (:B{k: x})-[:S]->(c), and for even x: (:A{p: x})-[:R]->(c)
    nodeIndex(IndexType.RANGE, "B", "k")
    givenGraph {
      val bs = nodePropertyGraph(6, { case i => Map("k" -> i) }, "B")
      val as = nodePropertyGraph(3, { case i => Map("p" -> 2 * i) }, "A")
      val cs = nodeGraph(6)
      for (x <- 0 to 5) bs(x).createRelationshipTo(cs(x), RelationshipType.withName("S"))
      for (i <- 0 to 2) as(i).createRelationshipTo(cs(2 * i), RelationshipType.withName("R"))
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.create(createNode("m", "M"))
      // the build side runs first, and for odd x its empty result cancels x on the probe side before the seek runs for x
      .|.nodeHashJoin("c")
      .|.|.expandAll("(b)-[:S]->(c)")
      .|.|.nodeIndexOperator("b:B(k = ???)", paramExpr = Some(varFor("x")), argumentIds = Set("x"))
      .|.expandAll("(a)-[:R]->(c)")
      .|.filter("a.p = x")
      .|.nodeByLabelScan("a", "A", IndexOrderNone, "x")
      .input(variables = Seq("x"))
      .withMorselSize(4)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues((0 to 5).map(x => Array[Any](x)): _*))

    // then
    runtimeResult should beColumns("x")
      .withRows(singleColumn(Seq(0, 2, 4)))
      .withStatistics(nodesCreated = 3, labelsAdded = 3)
  }

  test("should handle RHS with R/W dependencies on top of left outer join - with index seeks on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Left", "k")
    nodeIndex(IndexType.RANGE, "Right", "k")
    val nodes = givenGraph {
      nodePropertyGraphFunctional(2, _ => Map("k" -> 1), i => if (i == 0) Seq("Left") else Seq("Left", "Right"))
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "n", "marker")
      .apply()
      .|.setNodeProperty("n", "seen", "x")
      .|.leftOuterHashJoin("n")
      .|.|.projection("1 AS marker")
      .|.|.nodeIndexOperator("n:Right(k = 1)", argumentIds = Set("x"))
      .|.nodeIndexOperator("n:Left(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    val expected = for {
      x <- 0 to 1
      row <- Seq(Array[Any](x, nodes(0), null), Array[Any](x, nodes(1), 1))
    } yield row
    runtimeResult should beColumns("x", "n", "marker").withRows(expected).withStatistics(propertiesSet = 4)
  }

  test("should handle RHS with R/W dependencies on top of conditional apply - with index seek on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "A", "p")
    val nodes = givenGraph {
      nodePropertyGraph(2, { case i => Map("p" -> (i + 1) * 10) }, "A")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "k", "n")
      .apply()
      .|.setNodeProperty("n", "seen", "x")
      .|.conditionalApply("k")
      .|.|.nodeIndexOperator("n:A(p = ???)", paramExpr = Some(varFor("k")), argumentIds = Set("x", "k"))
      .|.unwind("[10, 20, null] AS k")
      .|.argument("x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    val expected = for {
      x <- 0 to 1
      row <- Seq(Seq[Any](10, nodes(0)), Seq[Any](20, nodes(1)), Seq[Any](null, null))
    } yield (x +: row).toArray
    runtimeResult should beColumns("x", "k", "n")
      .withRows(expected)
      .withStatistics(propertiesSet = 4)
  }

  test("should handle RHS with R/W dependencies on top of anti conditional apply - with index seek on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "A", "p")
    val nodes = givenGraph {
      nodePropertyGraph(2, { case i => Map("p" -> (i + 1) * 10) }, "A")
    }

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x", "k", "n")
      .apply()
      .|.setNodeProperty("n", "seen", "x")
      .|.antiConditionalApply("k")
      .|.|.nodeIndexOperator(
        "n:A(p = ???)",
        paramExpr = Some(function("coalesce", varFor("k"), literalInt(10))),
        argumentIds = Set("x", "k")
      )
      .|.unwind("[10, 20, null] AS k")
      .|.argument("x")
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    val expected = for {
      x <- 0 to 1
      row <- Seq(Seq[Any](10, null), Seq[Any](20, null), Seq[Any](null, nodes(0)))
    } yield (x +: row).toArray
    runtimeResult should beColumns("x", "k", "n")
      .withRows(expected)
      .withStatistics(propertiesSet = 2)
  }

  test("should handle chained writing subqueries separated by eager - with index seeks on RHS") {
    // given
    nodeIndex(IndexType.RANGE, "Item", "k")
    val item = givenGraph {
      nodePropertyGraph(1, { case _ => Map("k" -> 1) }, "Item")
    }.head

    // when
    val logicalQuery = new LogicalQueryBuilder(this)
      .produceResults("x")
      .apply()
      .|.setNodeProperty("m", "k", "2")
      .|.nodeIndexOperator("m:Item(k = 1)", argumentIds = Set("x", "n"))
      .eager()
      .apply()
      .|.setNodeProperty("n", "seen", "x")
      .|.nodeIndexOperator("n:Item(k = 1)", argumentIds = Set("x"))
      .input(variables = Seq("x"))
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](0), Array[Any](1)))

    // then
    runtimeResult should beColumns("x").withSingleRow(0).withStatistics(propertiesSet = 3)
    item.getProperty("seen") should equal(1)
    item.getProperty("k") should equal(2L)
  }

  test("should handle index seek with a cached property seek value on RHS of Repeat under a write") {
    assertCachedPropertySeekOnRepeatRhs(leveragedOrder = false)
  }

  test("should handle index seek with a cached property seek value on RHS of ordered Repeat under a write") {
    assertCachedPropertySeekOnRepeatRhs(leveragedOrder = true)
  }

  private def assertCachedPropertySeekOnRepeatRhs(leveragedOrder: Boolean): Unit = {
    // given
    // index: :N(k) , chain: (n0:N{k: 0})-[:R]->(n1:N{k: 1})-[:R]->(n2:N{k: 2})
    nodeIndex(IndexType.RANGE, "N", "k")
    val Seq(n0, n1, n2) = givenGraph {
      val nodes = nodePropertyGraph(3, { case i => Map("k" -> i) }, "N")
      nodes(0).createRelationshipTo(nodes(1), RelationshipType.withName("R"))
      nodes(1).createRelationshipTo(nodes(2), RelationshipType.withName("R"))
      nodes
    }

    // when
    val builder = new LogicalQueryBuilder(this)
      .produceResults("me", "you")
      .setNodeProperty("you", "seen", "true")
      .repeatTrail(RepeatTrailTestBase.createMeYouTrailParameters(min = 1, max = Limited(2)))
    if (leveragedOrder) {
      builder.withLeveragedOrder()
    }
    val logicalQuery = builder
      .|.filter(isRepeatTrailUnique("r_inner"))
      .|.expandInto("(a_inner)-[r_inner]->(b_inner)")
      .|.nodeIndexOperator(
        "b_inner:N(k = ???)",
        paramExpr = Some(add(cachedNodeProp("a_inner", "k"), literalInt(1))),
        argumentIds = Set("me", "a_inner")
      )
      .input(nodes = Seq("me"))
      // in pipelined runtime, both inputs share a morsel, so the ordered Repeat's second initial input is at physical row 1
      .withMorselSize(4)
      .build(readOnly = false)

    val runtimeResult = execute(logicalQuery, runtime, inputValues(Array[Any](n0), Array[Any](n1)))

    // then
    val rowsByStart = Seq(
      Seq(Array[Any](n0, n1), Array[Any](n0, n2)),
      Seq(Array[Any](n1, n2))
    )
    val expected = if (leveragedOrder) inPartialOrder(rowsByStart) else inAnyOrder(rowsByStart.flatten)
    runtimeResult should beColumns("me", "you").withRows(expected).withStatistics(propertiesSet = 3)
  }

  private def nodesWithLabel(label: String): Seq[Node] = tx.findNodes(Label.label(label)).asScala.toSeq
}
