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
package org.neo4j.cypher.internal.compiler.test_helpers

import org.mockito.Mockito.when
import org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature
import org.neo4j.cypher.internal.compiler.CypherPlannerConfiguration
import org.neo4j.cypher.internal.compiler.ExecutionModel
import org.neo4j.cypher.internal.compiler.UpdateStrategy
import org.neo4j.cypher.internal.compiler.defaultUpdateStrategy
import org.neo4j.cypher.internal.compiler.helpers.TestExpressionEvaluator
import org.neo4j.cypher.internal.compiler.helpers.TestGraphTargetVerifier
import org.neo4j.cypher.internal.compiler.phases.PlannerContext
import org.neo4j.cypher.internal.compiler.phases.PlannerContextImpl
import org.neo4j.cypher.internal.compiler.planner.CypherPlannerVersionWithOptimisations
import org.neo4j.cypher.internal.compiler.planner.logical.ExpressionEvaluator
import org.neo4j.cypher.internal.compiler.planner.logical.Metrics
import org.neo4j.cypher.internal.compiler.planner.logical.QueryGraphSolver
import org.neo4j.cypher.internal.compiler.planner.logical.cardinality.assumeIndependence.LabelInferenceStrategy
import org.neo4j.cypher.internal.compiler.planner.logical.cardinality.assumeIndependence.LabelInferenceStrategy.NoInference
import org.neo4j.cypher.internal.frontend.notification.InternalNotificationStats
import org.neo4j.cypher.internal.frontend.phases.CompilationPhaseTracer
import org.neo4j.cypher.internal.frontend.phases.CompilationPhaseTracer.NO_TRACING
import org.neo4j.cypher.internal.frontend.phases.InternalUsageStats
import org.neo4j.cypher.internal.frontend.phases.Monitors
import org.neo4j.cypher.internal.notification.InternalNotificationLogger
import org.neo4j.cypher.internal.notification.devNullLogger
import org.neo4j.cypher.internal.options.CypherDebugOptions
import org.neo4j.cypher.internal.options.CypherParallelRepeatHeuristicOption
import org.neo4j.cypher.internal.options.CypherPlanVarExpandInto
import org.neo4j.cypher.internal.options.CypherPlannerVersionOption
import org.neo4j.cypher.internal.options.CypherStatefulShortestPlanningModeOption
import org.neo4j.cypher.internal.options.CypherTransactionBatchStrategyOption
import org.neo4j.cypher.internal.planner.spi.NotImplementedPlanContext
import org.neo4j.cypher.internal.planner.spi.PlanContext
import org.neo4j.cypher.internal.planner.spi.TraverseAccessSnapshot
import org.neo4j.cypher.internal.util.CancellationChecker
import org.neo4j.cypher.internal.util.CypherExceptionFactory
import org.neo4j.cypher.internal.util.Neo4jCypherExceptionFactory
import org.neo4j.cypher.internal.util.attribution.IdGen
import org.neo4j.cypher.internal.util.attribution.SequentialIdGen
import org.neo4j.internal.kernel.api.security.CommunitySecurityLog
import org.neo4j.kernel.database.DatabaseReference
import org.neo4j.kernel.database.NamedDatabaseId
import org.neo4j.logging.NullLog
import org.neo4j.values.virtual.MapValue
import org.scalatestplus.mockito.MockitoSugar

import java.time.Clock

import scala.reflect.ClassTag

object ContextHelper extends MockitoSugar {

  def create(
    version: CypherVersion,
    cypherExceptionFactory: CypherExceptionFactory = Neo4jCypherExceptionFactory("<QUERY>", None),
    tracer: CompilationPhaseTracer = NO_TRACING,
    notificationLogger: InternalNotificationLogger = devNullLogger,
    planContext: PlanContext = new NotImplementedPlanContext,
    monitors: Monitors = MockedMonitors,
    metrics: Metrics = mock[Metrics],
    config: CypherPlannerConfiguration = mock[CypherPlannerConfiguration],
    queryGraphSolver: QueryGraphSolver = mock[QueryGraphSolver],
    updateStrategy: UpdateStrategy = defaultUpdateStrategy,
    debugOptions: CypherDebugOptions = CypherDebugOptions.default,
    clock: Clock = Clock.systemUTC(),
    logicalPlanIdGen: IdGen = new SequentialIdGen(),
    params: MapValue = MapValue.EMPTY,
    executionModel: ExecutionModel = ExecutionModel.default,
    cancellationChecker: CancellationChecker = CancellationChecker.NeverCancelled,
    materializedEntitiesMode: Boolean = false,
    statefulShortestPlanningMode: CypherStatefulShortestPlanningModeOption =
      CypherStatefulShortestPlanningModeOption.default,
    planVarExpandInto: CypherPlanVarExpandInto = CypherPlanVarExpandInto.default,
    plannerVersion: CypherPlannerVersionWithOptimisations =
      CypherPlannerVersionWithOptimisations.fromQueryOption(CypherPlannerVersionOption.latest),
    parallelRepeatHeuristic: CypherParallelRepeatHeuristicOption = CypherParallelRepeatHeuristicOption.disabled,
    databaseId: NamedDatabaseId = mockDatabaseId,
    internalNotificationStats: InternalNotificationStats = new InternalNotificationStats(),
    internalSyntaxUsageStats: InternalUsageStats = InternalUsageStats.newImpl(),
    labelInferenceStrategy: LabelInferenceStrategy = NoInference,
    sessionDatabase: DatabaseReference = null,
    semanticFeatures: Seq[SemanticFeature] = Seq.empty,
    transactionBatchStrategy: CypherTransactionBatchStrategyOption = CypherTransactionBatchStrategyOption.default,
    expressionEvaluator: ExpressionEvaluator = TestExpressionEvaluator.noEval,
    maybeTraverseAccessSnapshot: Option[TraverseAccessSnapshot] = None
  ): PlannerContext = {
    new PlannerContextImpl(
      version,
      cypherExceptionFactory,
      tracer,
      notificationLogger,
      planContext,
      monitors,
      metrics,
      config,
      queryGraphSolver,
      updateStrategy,
      debugOptions,
      clock,
      logicalPlanIdGen,
      params,
      executionModel,
      cancellationChecker,
      materializedEntitiesMode,
      statefulShortestPlanningMode,
      planVarExpandInto,
      plannerVersion.allSupportedOptimisations,
      parallelRepeatHeuristic,
      databaseId,
      NullLog.getInstance(),
      CommunitySecurityLog.NULL_LOG,
      internalNotificationStats,
      internalSyntaxUsageStats,
      labelInferenceStrategy,
      sessionDatabase,
      semanticFeatures,
      shadowedFunctions = Set.empty,
      transactionBatchStrategy = transactionBatchStrategy,
      expressionEvaluator = expressionEvaluator,
      graphTargetVerifier = TestGraphTargetVerifier,
      maybeTraverseAccessSnapshot = maybeTraverseAccessSnapshot
    )
  }

  def mockDatabaseId: NamedDatabaseId = {
    val mockDbId = mock[NamedDatabaseId]
    when(mockDbId.name()).thenReturn(DEFAULT_DATABASE_NAME)
    mockDbId
  }

  object MockedMonitors extends Monitors {
    override def addMonitorListener[T](monitor: T, tags: String*): Unit = {}

    override def newMonitor[T <: AnyRef : ClassTag](tags: String*): T = {
      mock[T]
    }
  }
}
