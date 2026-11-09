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
package org.neo4j.cypher.internal.compiler.planner.logical.steps.leafplanner.index

import org.neo4j.cypher.internal.ast.AstConstructionTestSupport.VariableStringInterpolator
import org.neo4j.cypher.internal.ast.semantics.SemanticTable
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningTestSupport2
import org.neo4j.cypher.internal.compiler.planner.logical.LogicalPlanningContext
import org.neo4j.cypher.internal.compiler.planner.logical.ordering.InterestingOrderConfig
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.IndexCompatiblePredicate
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.IndexRequirement
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.NotExactPredicate
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.SingleExactPredicate
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.nodeIndexScanPlanProvider
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.nodeIndexSeekPlanProvider
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.nodeIndexStringSearchScanPlanProvider
import org.neo4j.cypher.internal.expressions.CachedProperty
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.IsNotNull
import org.neo4j.cypher.internal.expressions.LabelToken
import org.neo4j.cypher.internal.expressions.NODE_TYPE
import org.neo4j.cypher.internal.expressions.PartialPredicate
import org.neo4j.cypher.internal.expressions.PropertyKeyToken
import org.neo4j.cypher.internal.expressions.TemporalInstantBound
import org.neo4j.cypher.internal.ir.QueryGraph
import org.neo4j.cypher.internal.ir.Selections
import org.neo4j.cypher.internal.ir.helpers.ExpressionConverters.PredicateConverter
import org.neo4j.cypher.internal.logical.plans.CanGetValue
import org.neo4j.cypher.internal.logical.plans.CompositeQueryExpression
import org.neo4j.cypher.internal.logical.plans.DoNotGetValue
import org.neo4j.cypher.internal.logical.plans.ExclusiveBound
import org.neo4j.cypher.internal.logical.plans.ExistenceQueryExpression
import org.neo4j.cypher.internal.logical.plans.IndexOrderNone
import org.neo4j.cypher.internal.logical.plans.IndexedProperty
import org.neo4j.cypher.internal.logical.plans.InequalitySeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.ManyQueryExpression
import org.neo4j.cypher.internal.logical.plans.NodeIndexContainsScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexEndsWithScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexSeek
import org.neo4j.cypher.internal.logical.plans.PrefixRange
import org.neo4j.cypher.internal.logical.plans.PrefixSeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.RangeLessThan
import org.neo4j.cypher.internal.logical.plans.RangeQueryExpression
import org.neo4j.cypher.internal.logical.plans.SingleQueryExpression
import org.neo4j.cypher.internal.util.LabelId
import org.neo4j.cypher.internal.util.NonEmptyList
import org.neo4j.cypher.internal.util.PropertyKeyId
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTDateTime
import org.neo4j.cypher.internal.util.symbols.CTFloat
import org.neo4j.cypher.internal.util.symbols.CTInteger
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.graphdb.schema.IndexType
import org.neo4j.internal.schema.IndexQuery.IndexQueryType

class NodeIndexLeafPlannerTest extends CypherPlannerTestSuite with LogicalPlanningTestSupport2 {

  private def nodeIndexLeafPlanner =
    NodeIndexLeafPlanner(
      Seq(nodeIndexSeekPlanProvider, nodeIndexStringSearchScanPlanProvider, nodeIndexScanPlanProvider)
    )

  test("finds all types of index plans") {

    val lit42: Expression = literalInt(42)
    val lit6: Expression = literalInt(6)
    val litFoo = literalString("foo")
    val litBar = literalString("bar")

    val nProp = prop("n", "prop")
    val mProp = prop("m", "prop")
    val oProp = prop("o", "prop")
    val oFoo = prop("o", "foo")
    val oBar = prop("o", "bar")
    val oAaa = prop("o", "aaa")
    val oBbb = prop("o", "bbb")
    val oCcc = prop("o", "ccc")
    val xProp = prop("x", "prop")

    val nPropEqualsXProp = Equals(nProp, xProp)(pos)
    val nPropEqualsLit42 = equals(lit42, nProp)
    val nPropEqualsLitFoo = equals(litFoo, nProp)
    val nPropInLit6Lit42 = in(nProp, listOf(lit6, lit42))
    val nPropInLitFooLitBar = in(nProp, listOf(litFoo, litBar))
    val nPropLessThanLit6 = lessThan(nProp, lit6)
    val nPropLessThanLitFoo = lessThan(nProp, litFoo)
    val nPropStartsWithLitFoo = startsWith(nProp, litFoo)
    val nPropEndsWithLitFoo = endsWith(nProp, litFoo)
    val nPropContainsLitFoo = contains(nProp, litFoo)
    val point = function("point", mapOfInt("x" -> 1, "y" -> 2))
    val nPropDistance = greaterThan(lit42, function(List("point"), "distance", nProp, point))
    val mPropEqualsXProp = Equals(mProp, xProp)(pos)
    val mPropIsNotNull = isNotNull(mProp)
    val oPropIsNotNull = isNotNull(oProp)
    val oFooEqualsLit6 = equals(oFoo, lit6)
    val oBarEqualsLit42 = equals(oBar, lit42)
    val oAaaEqualsLit42 = equals(oAaa, lit42)
    val oBbbLessThan6 = lessThan(oBbb, lit6)
    val oCccLessThan6 = lessThan(oCcc, lit6)
    new givenConfig {
      addTypeToSemanticTable(nProp, CTInteger.invariant)
      addTypeToSemanticTable(mProp, CTInteger.invariant)
      addTypeToSemanticTable(oProp, CTInteger.invariant)
      addTypeToSemanticTable(lit42, CTInteger.invariant)
      addTypeToSemanticTable(lit6, CTInteger.invariant)
      addTypeToSemanticTable(litFoo, CTString.invariant)
      addTypeToSemanticTable(litBar, CTString.invariant)

      val predicates: Set[Expression] = Set(
        hasLabels("n", "Awesome"),
        hasLabels("m", "Awesome"),
        hasLabels("o", "Awesome"),
        hasLabels("x", "Awesome"),
        nPropInLit6Lit42,
        nPropInLitFooLitBar,
        nPropLessThanLit6,
        nPropLessThanLitFoo,
        nPropEqualsLit42,
        nPropEqualsLitFoo,
        nPropStartsWithLitFoo,
        nPropEndsWithLitFoo,
        nPropContainsLitFoo,
        nPropDistance,
        nPropEqualsXProp,
        mPropEqualsXProp,
        mPropIsNotNull,
        oPropIsNotNull,
        oFooEqualsLit6,
        oBarEqualsLit42,
        oAaaEqualsLit42,
        oBbbLessThan6,
        oCccLessThan6
      )

      qg = QueryGraph(
        selections = Selections(predicates.flatMap(_.asPredicates)),
        patternNodes = Set(v"n", v"m", v"o", v"x"),
        argumentIds = Set(v"x")
      )

      indexOn("Awesome", "prop")
      textIndexOn("Awesome", "prop")
      indexOn("Awesome", "foo", "bar")
      indexOn("Awesome", "aaa", "bbb", "ccc")
    }.withLogicalPlanningContext { (cfg, ctx) =>
      // when
      val resultPlans = nodeIndexLeafPlanner(cfg.qg, InterestingOrderConfig.empty, ctx)

      // then
      val labelToken = LabelToken("Awesome", LabelId(0))
      val propToken = PropertyKeyToken("prop", PropertyKeyId(0))
      val fooToken = PropertyKeyToken("foo", PropertyKeyId(1))
      val barToken = PropertyKeyToken("bar", PropertyKeyId(2))
      val aaaToken = PropertyKeyToken("aaa", PropertyKeyId(3))
      val bbbToken = PropertyKeyToken("bbb", PropertyKeyId(4))
      val cccToken = PropertyKeyToken("ccc", PropertyKeyId(5))

      resultPlans shouldEqual Set(
        // nPropInLit6Lit42
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          ManyQueryExpression(listOf(lit6, lit42)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = false
        ),
        // nPropInLitFooLitBar
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          ManyQueryExpression(listOf(litFoo, litBar)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = false
        ),
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          ManyQueryExpression(listOf(litFoo, litBar)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT,
          supportPartitionedScan = false
        ),
        // nPropLessThanLit6
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          RangeQueryExpression(InequalitySeekRangeWrapper(RangeLessThan(NonEmptyList(ExclusiveBound(lit6))))(pos)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // nPropLessThanLitFoo
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          RangeQueryExpression(InequalitySeekRangeWrapper(RangeLessThan(NonEmptyList(ExclusiveBound(litFoo))))(pos)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // nPropEqualsLit42
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          SingleQueryExpression(lit42),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // nPropEqualsLitFoo
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          SingleQueryExpression(litFoo),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          SingleQueryExpression(litFoo),
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT,
          supportPartitionedScan = false
        ),
        // nPropStartsWithLitFoo
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          RangeQueryExpression(PrefixSeekRangeWrapper(PrefixRange(litFoo))(pos)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          RangeQueryExpression(PrefixSeekRangeWrapper(PrefixRange(litFoo))(pos)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT,
          supportPartitionedScan = false
        ),
        // nPropEqualsXProp
        NodeIndexSeek(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          SingleQueryExpression(xProp),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // mPropEqualsXProp
        NodeIndexSeek(
          v"m",
          labelToken,
          Seq(IndexedProperty(propToken, CanGetValue, NODE_TYPE)),
          SingleQueryExpression(xProp),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        NodeIndexScan(
          v"m",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // oFooEqualsLit6, oBarEqualsLit42
        NodeIndexSeek(
          v"o",
          labelToken,
          Seq(IndexedProperty(fooToken, CanGetValue, NODE_TYPE), IndexedProperty(barToken, CanGetValue, NODE_TYPE)),
          CompositeQueryExpression(Seq(SingleQueryExpression(lit6), SingleQueryExpression(lit42))),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = false
        ),
        // oAaaEqualsLit42, oBbbLessThan6, oCccLessThan6
        NodeIndexSeek(
          v"o",
          labelToken,
          Seq(
            IndexedProperty(aaaToken, CanGetValue, NODE_TYPE),
            IndexedProperty(bbbToken, DoNotGetValue, NODE_TYPE),
            IndexedProperty(cccToken, DoNotGetValue, NODE_TYPE)
          ),
          CompositeQueryExpression(Seq(
            SingleQueryExpression(lit42),
            RangeQueryExpression(InequalitySeekRangeWrapper(RangeLessThan(NonEmptyList(ExclusiveBound(lit6))))(pos)),
            ExistenceQueryExpression
          )),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = false
        ),
        // nPropContainsLitFoo
        NodeIndexContainsScan(
          v"n",
          labelToken,
          IndexedProperty(propToken, DoNotGetValue, NODE_TYPE),
          litFoo,
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE
        ),
        NodeIndexContainsScan(
          v"n",
          labelToken,
          IndexedProperty(propToken, DoNotGetValue, NODE_TYPE),
          litFoo,
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT
        ),
        // nPropEndsWithLitFoo
        NodeIndexEndsWithScan(
          v"n",
          labelToken,
          IndexedProperty(propToken, DoNotGetValue, NODE_TYPE),
          litFoo,
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE
        ),
        NodeIndexEndsWithScan(
          v"n",
          labelToken,
          IndexedProperty(propToken, DoNotGetValue, NODE_TYPE),
          litFoo,
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT
        ),
        // ..several..
        NodeIndexScan(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        NodeIndexScan(
          v"n",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.TEXT,
          supportPartitionedScan = false
        ),
        // oPropIsNotNull
        NodeIndexScan(
          v"o",
          labelToken,
          Seq(IndexedProperty(propToken, DoNotGetValue, NODE_TYPE)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // oFooEqualsLit6, oBarEqualsLit42,
        NodeIndexScan(
          v"o",
          labelToken,
          Seq(IndexedProperty(fooToken, DoNotGetValue, NODE_TYPE), IndexedProperty(barToken, DoNotGetValue, NODE_TYPE)),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        ),
        // oAaaEqualsLit42, oBbbLessThan6, oCccLessThan6
        NodeIndexScan(
          v"o",
          labelToken,
          Seq(
            IndexedProperty(aaaToken, DoNotGetValue, NODE_TYPE),
            IndexedProperty(bbbToken, DoNotGetValue, NODE_TYPE),
            IndexedProperty(cccToken, DoNotGetValue, NODE_TYPE)
          ),
          Set(v"x"),
          IndexOrderNone,
          IndexType.RANGE,
          supportPartitionedScan = true
        )
      )
    }
  }

  test("testFindIndexCompatiblePredicates on hasLabel with label with constraint") {

    new givenConfig {
      qg = QueryGraph()
      nodeConstraints = Set(("A", Set("prop1")))
    } withLogicalPlanningContext { (_, context) =>
      val compatiblePredicates = NodeIndexLeafPlanner.findIndexCompatiblePredicates(
        Set(hasLabels("n", "A")),
        Set.empty,
        context.semanticTable,
        context.staticComponents.planContext,
        context.plannerState.indexCompatiblePredicatesProviderContext
      )
      compatiblePredicates.size shouldBe 1
      val predicate = isNotNull(prop("n", "prop1"))
      compatiblePredicates.foreach { compatiblePredicate =>
        compatiblePredicate.predicate should be(predicate)
      }
    }
  }

  test("testFindIndexCompatiblePredicates on hasLabel with label without constraint") {

    new givenConfig {
      qg = QueryGraph()
    } withLogicalPlanningContext { (_, context) =>
      val compatiblePredicates = NodeIndexLeafPlanner.findIndexCompatiblePredicates(
        Set(hasLabels("n", "A")),
        Set.empty,
        context.semanticTable,
        context.staticComponents.planContext,
        context.plannerState.indexCompatiblePredicatesProviderContext
      )
      compatiblePredicates shouldBe empty
    }
  }

  test("finds a range index seek plan for a chronological comparison") {
    val nAt = prop("n", "at")
    val bound = literalString("2020-01-01T00:00Z")
    val predicate = isBefore(nAt, bound)

    new givenConfig {
      qg = QueryGraph(
        selections = Selections(Set(hasLabels("n", "Awesome"), predicate).flatMap(_.asPredicates)),
        patternNodes = Set(v"n"),
        argumentIds = Set.empty
      )
      indexOn("Awesome", "at")
      addTypeToSemanticTable(bound, CTDateTime.invariant)
    }.withLogicalPlanningContext { (cfg, context) =>
      val seeks = nodeIndexLeafPlanner(cfg.qg, InterestingOrderConfig.empty, context).collect {
        case seek: NodeIndexSeek => seek
      }

      seeks should have size 1
      seeks.head.valueExpr shouldBe
        RangeQueryExpression(InequalitySeekRangeWrapper(
          RangeLessThan(NonEmptyList(ExclusiveBound(temporalInstantBound(bound, TemporalInstantBound.Lower))))
        )(pos))
    }
  }

  test("findIndexCompatiblePredicates on IS BEFORE returns a solved RANGE predicate") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isBefore(prop("n", "at"), bound)

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      val compatiblePredicate = rangePredicates.head
      compatiblePredicate.variable shouldBe v"n"
      compatiblePredicate.property shouldBe prop("n", "at")
      compatiblePredicate.predicate shouldBe predicate
      compatiblePredicate.predicateExactness shouldBe NotExactPredicate
      compatiblePredicate.solvedPredicate shouldBe Some(predicate)
      compatiblePredicate.dependencies shouldBe Set.empty
    }
  }

  test("findIndexCompatiblePredicates on IS AFTER returns a solved RANGE predicate") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isAfter(prop("n", "at"), bound)

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates finds the seekable when value IS BEFORE n.prop") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isBefore(bound, prop("n", "at"))

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.variable shouldBe v"n"
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on NOT IS BEFORE returns a solved RANGE predicate") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = not(isBefore(prop("n", "at"), bound))

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on NOT IS AFTER returns a solved RANGE predicate") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = not(isAfter(prop("n", "at"), bound))

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on IS SAME INSTANT returns a solved RANGE predicate with both bounds") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isSameInstant(prop("n", "at"), bound)

      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)
      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on NOT IS SAME INSTANT returns a scan predicate that keeps the filter") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = not(isSameInstant(prop("n", "at"), bound))

      val scanPredicates = findScanPredicates(Set(predicate), context, context.semanticTable)

      scanPredicates should have size 1
      scanPredicates.head.predicate shouldBe predicate
      scanPredicates.head.solvedPredicate match {
        case Some(PartialPredicate.PartialPredicateWrapper(IsNotNull(property), covered)) =>
          property shouldBe prop("n", "at")
          covered shouldBe predicate
        case other => fail(s"Expected the scan to solve only IS NOT NULL, got $other")
      }
    }
  }

  test("findIndexCompatiblePredicates on NOT IS SAME REPRESENTATION returns a scan predicate that keeps the filter") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = not(isSameRepresentation(prop("n", "at"), bound))

      val scanPredicates = findScanPredicates(Set(predicate), context, context.semanticTable)

      scanPredicates should have size 1
      scanPredicates.head.predicate shouldBe predicate
      scanPredicates.head.solvedPredicate match {
        case Some(PartialPredicate.PartialPredicateWrapper(IsNotNull(property), covered)) =>
          property shouldBe prop("n", "at")
          covered shouldBe predicate
        case other => fail(s"Expected the scan to solve only IS NOT NULL, got $other")
      }
    }
  }

  test("findIndexCompatiblePredicates keeps the filter for a non-temporal bound") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isBefore(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTString.covariant)

      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe None
    }
  }

  test("findIndexCompatiblePredicates does not seek a non-deterministic bound that keeps a filter") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = function("rand")
      val predicate = isBefore(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTFloat.covariant)

      findRangePredicates(Set(predicate), context, semanticTable) shouldBe empty
    }
  }

  test("findIndexCompatiblePredicates solves a non-deterministic temporal bound") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = function("rand")
      val predicate = isBefore(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)

      val rangePredicates = findRangePredicates(Set(predicate), context, semanticTable)

      rangePredicates should have size 1
      rangePredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on IS SAME REPRESENTATION returns a solved EXACT predicate") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isSameRepresentation(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)

      val exactPredicates = findExactPredicates(Set(predicate), context, semanticTable)

      exactPredicates should have size 1
      val compatiblePredicate = exactPredicates.head
      compatiblePredicate.variable shouldBe v"n"
      compatiblePredicate.property shouldBe prop("n", "at")
      compatiblePredicate.predicate shouldBe predicate
      compatiblePredicate.queryExpression shouldBe SingleQueryExpression(bound)
      compatiblePredicate.predicateExactness shouldBe SingleExactPredicate
      compatiblePredicate.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates finds the seekable when value IS SAME REPRESENTATION n.prop") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val predicate = isSameRepresentation(bound, prop("n", "at"))
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)

      val exactPredicates = findExactPredicates(Set(predicate), context, semanticTable)

      exactPredicates should have size 1
      exactPredicates.head.variable shouldBe v"n"
      exactPredicates.head.queryExpression shouldBe SingleQueryExpression(bound)
      exactPredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates on IS SAME REPRESENTATION finds a cached property") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("2020-01-01T00:00Z")
      val cachedProperty = CachedProperty(v"n", v"n", propName("at"), NODE_TYPE)(pos)
      val predicate = isSameRepresentation(cachedProperty, bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTDateTime.covariant)

      val exactPredicates = findExactPredicates(Set(predicate), context, semanticTable)

      exactPredicates should have size 1
      exactPredicates.head.property shouldBe cachedProperty
      exactPredicates.head.solvedPredicate shouldBe Some(predicate)
    }
  }

  test("findIndexCompatiblePredicates does not seek IS SAME REPRESENTATION on a non-temporal value") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = literalString("not a temporal")
      val predicate = isSameRepresentation(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTString.covariant)

      findExactPredicates(Set(predicate), context, semanticTable) shouldBe empty
    }
  }

  test("findIndexCompatiblePredicates does not seek IS SAME REPRESENTATION on a parameter of unknown type") {
    new givenConfig {
      qg = QueryGraph()
      indexOn("Awesome", "at")
    } withLogicalPlanningContext { (_, context) =>
      val bound = parameter("p", CTAny)
      val predicate = isSameRepresentation(prop("n", "at"), bound)
      val semanticTable = context.semanticTable.addTypeInfo(bound, CTAny.covariant)

      findExactPredicates(Set(predicate), context, semanticTable) shouldBe empty
    }
  }

  private def findRangePredicates(
    predicates: Set[Expression],
    context: LogicalPlanningContext,
    semanticTable: SemanticTable
  ): Set[IndexCompatiblePredicate] =
    findIndexCompatiblePredicates(predicates, context, semanticTable, IndexQueryType.RANGE)

  private def findExactPredicates(
    predicates: Set[Expression],
    context: LogicalPlanningContext,
    semanticTable: SemanticTable
  ): Set[IndexCompatiblePredicate] =
    findIndexCompatiblePredicates(predicates, context, semanticTable, IndexQueryType.EXACT)

  private def findScanPredicates(
    predicates: Set[Expression],
    context: LogicalPlanningContext,
    semanticTable: SemanticTable
  ): Set[IndexCompatiblePredicate] =
    findIndexCompatiblePredicates(predicates, context, semanticTable, IndexQueryType.EXISTS)

  private def findIndexCompatiblePredicates(
    predicates: Set[Expression],
    context: LogicalPlanningContext,
    semanticTable: SemanticTable,
    queryType: IndexQueryType
  ): Set[IndexCompatiblePredicate] =
    NodeIndexLeafPlanner
      .findIndexCompatiblePredicates(
        predicates,
        Set.empty,
        semanticTable,
        context.staticComponents.planContext,
        context.plannerState.indexCompatiblePredicatesProviderContext
      )
      .filter(_.indexRequirements.contains(IndexRequirement.SupportsIndexQuery(queryType)))
}
