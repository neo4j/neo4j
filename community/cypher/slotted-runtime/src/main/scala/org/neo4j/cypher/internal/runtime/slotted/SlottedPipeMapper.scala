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
package org.neo4j.cypher.internal.runtime.slotted

import org.neo4j.cypher.internal
import org.neo4j.cypher.internal.ast.semantics.TokenTable
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.SignedDecimalIntegerLiteral
import org.neo4j.cypher.internal.ir.CreateNode
import org.neo4j.cypher.internal.ir.CreatePattern
import org.neo4j.cypher.internal.ir.CreateRelationship
import org.neo4j.cypher.internal.ir.RemoveLabelPattern
import org.neo4j.cypher.internal.ir.SelectivePathPattern
import org.neo4j.cypher.internal.ir.SetDynamicPropertyPattern
import org.neo4j.cypher.internal.ir.SetLabelPattern
import org.neo4j.cypher.internal.ir.SetNodePropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetNodePropertiesPattern
import org.neo4j.cypher.internal.ir.SetNodePropertyPattern
import org.neo4j.cypher.internal.ir.SetPropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetPropertiesPattern
import org.neo4j.cypher.internal.ir.SetPropertyPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertiesPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertyPattern
import org.neo4j.cypher.internal.ir.SimpleMutatingPattern
import org.neo4j.cypher.internal.ir.VarPatternLength
import org.neo4j.cypher.internal.logical.plans
import org.neo4j.cypher.internal.logical.plans.Aggregation
import org.neo4j.cypher.internal.logical.plans.AllNodesScan
import org.neo4j.cypher.internal.logical.plans.AntiConditionalApply
import org.neo4j.cypher.internal.logical.plans.Apply
import org.neo4j.cypher.internal.logical.plans.Argument
import org.neo4j.cypher.internal.logical.plans.AssertSameRelationship
import org.neo4j.cypher.internal.logical.plans.BFSPruningVarExpand
import org.neo4j.cypher.internal.logical.plans.CartesianProduct
import org.neo4j.cypher.internal.logical.plans.ConditionalApply
import org.neo4j.cypher.internal.logical.plans.Create
import org.neo4j.cypher.internal.logical.plans.DeleteExpression
import org.neo4j.cypher.internal.logical.plans.DeleteNode
import org.neo4j.cypher.internal.logical.plans.DeletePath
import org.neo4j.cypher.internal.logical.plans.DeleteRelationship
import org.neo4j.cypher.internal.logical.plans.DetachDeleteExpression
import org.neo4j.cypher.internal.logical.plans.DetachDeleteNode
import org.neo4j.cypher.internal.logical.plans.DetachDeletePath
import org.neo4j.cypher.internal.logical.plans.DirectedAllRelationshipsScan
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipFulltextIndexSearch
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipIndexContainsScan
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipIndexEndsWithScan
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipIndexScan
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipIndexSeek
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipTypeScan
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipUniqueIndexSeek
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipVectorIndexSearch
import org.neo4j.cypher.internal.logical.plans.DirectedUnionRelationshipTypesScan
import org.neo4j.cypher.internal.logical.plans.Distinct
import org.neo4j.cypher.internal.logical.plans.DynamicDirectedRelationshipTypeLookup
import org.neo4j.cypher.internal.logical.plans.DynamicElement
import org.neo4j.cypher.internal.logical.plans.DynamicLabelNodeLookup
import org.neo4j.cypher.internal.logical.plans.DynamicUndirectedRelationshipTypeLookup
import org.neo4j.cypher.internal.logical.plans.Eager
import org.neo4j.cypher.internal.logical.plans.EmptyResult
import org.neo4j.cypher.internal.logical.plans.ErrorPlan
import org.neo4j.cypher.internal.logical.plans.ExhaustiveLimit
import org.neo4j.cypher.internal.logical.plans.Expand
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandAll
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandInto
import org.neo4j.cypher.internal.logical.plans.FindShortestPaths
import org.neo4j.cypher.internal.logical.plans.FindShortestPaths.DisallowSameNode
import org.neo4j.cypher.internal.logical.plans.Foreach
import org.neo4j.cypher.internal.logical.plans.ForeachApply
import org.neo4j.cypher.internal.logical.plans.IndexOrderNone
import org.neo4j.cypher.internal.logical.plans.InjectCompilationError
import org.neo4j.cypher.internal.logical.plans.IntersectionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.Limit
import org.neo4j.cypher.internal.logical.plans.LoadCSV
import org.neo4j.cypher.internal.logical.plans.LockNodes
import org.neo4j.cypher.internal.logical.plans.LogicalPlan
import org.neo4j.cypher.internal.logical.plans.Merge
import org.neo4j.cypher.internal.logical.plans.MergeInto
import org.neo4j.cypher.internal.logical.plans.MergeUniqueNode
import org.neo4j.cypher.internal.logical.plans.MultiNodeIndexSeek
import org.neo4j.cypher.internal.logical.plans.NodeByLabelScan
import org.neo4j.cypher.internal.logical.plans.NodeFulltextIndexSearch
import org.neo4j.cypher.internal.logical.plans.NodeHashJoin
import org.neo4j.cypher.internal.logical.plans.NodeIndexContainsScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexEndsWithScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexScan
import org.neo4j.cypher.internal.logical.plans.NodeIndexSeek
import org.neo4j.cypher.internal.logical.plans.NodeUniqueIndexSeek
import org.neo4j.cypher.internal.logical.plans.NodeVectorIndexSearch
import org.neo4j.cypher.internal.logical.plans.NonFuseable
import org.neo4j.cypher.internal.logical.plans.Optional
import org.neo4j.cypher.internal.logical.plans.OptionalExpand
import org.neo4j.cypher.internal.logical.plans.OrderedAggregation
import org.neo4j.cypher.internal.logical.plans.OrderedDistinct
import org.neo4j.cypher.internal.logical.plans.OrderedUnion
import org.neo4j.cypher.internal.logical.plans.PartialSort
import org.neo4j.cypher.internal.logical.plans.PartialTop
import org.neo4j.cypher.internal.logical.plans.PartitionedAllNodesScan
import org.neo4j.cypher.internal.logical.plans.PartitionedDirectedAllRelationshipsScan
import org.neo4j.cypher.internal.logical.plans.PartitionedDirectedRelationshipIndexScan
import org.neo4j.cypher.internal.logical.plans.PartitionedDirectedRelationshipIndexSeek
import org.neo4j.cypher.internal.logical.plans.PartitionedDirectedRelationshipTypeScan
import org.neo4j.cypher.internal.logical.plans.PartitionedDirectedUnionRelationshipTypesScan
import org.neo4j.cypher.internal.logical.plans.PartitionedIntersectionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.PartitionedNodeByLabelScan
import org.neo4j.cypher.internal.logical.plans.PartitionedNodeIndexScan
import org.neo4j.cypher.internal.logical.plans.PartitionedNodeIndexSeek
import org.neo4j.cypher.internal.logical.plans.PartitionedSubtractionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUndirectedAllRelationshipsScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUndirectedRelationshipIndexScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUndirectedRelationshipIndexSeek
import org.neo4j.cypher.internal.logical.plans.PartitionedUndirectedRelationshipTypeScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUndirectedUnionRelationshipTypesScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUnionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.PartitionedUnwindCollection
import org.neo4j.cypher.internal.logical.plans.PipelineBreaker
import org.neo4j.cypher.internal.logical.plans.Prober
import org.neo4j.cypher.internal.logical.plans.ProduceResult
import org.neo4j.cypher.internal.logical.plans.Projection
import org.neo4j.cypher.internal.logical.plans.RemoteNodeIndexSeek
import org.neo4j.cypher.internal.logical.plans.RemoteNodeUniqueIndexSeek
import org.neo4j.cypher.internal.logical.plans.RemoveLabels
import org.neo4j.cypher.internal.logical.plans.RepeatAcyclic
import org.neo4j.cypher.internal.logical.plans.RepeatTrail
import org.neo4j.cypher.internal.logical.plans.RepeatWalk
import org.neo4j.cypher.internal.logical.plans.RollUpApply
import org.neo4j.cypher.internal.logical.plans.SelectOrAntiSemiApply
import org.neo4j.cypher.internal.logical.plans.SelectOrSemiApply
import org.neo4j.cypher.internal.logical.plans.Selection
import org.neo4j.cypher.internal.logical.plans.SetDynamicProperty
import org.neo4j.cypher.internal.logical.plans.SetLabels
import org.neo4j.cypher.internal.logical.plans.SetNodeProperties
import org.neo4j.cypher.internal.logical.plans.SetNodePropertiesFromMap
import org.neo4j.cypher.internal.logical.plans.SetNodeProperty
import org.neo4j.cypher.internal.logical.plans.SetProperties
import org.neo4j.cypher.internal.logical.plans.SetPropertiesFromMap
import org.neo4j.cypher.internal.logical.plans.SetProperty
import org.neo4j.cypher.internal.logical.plans.SetRelationshipProperties
import org.neo4j.cypher.internal.logical.plans.SetRelationshipPropertiesFromMap
import org.neo4j.cypher.internal.logical.plans.SetRelationshipProperty
import org.neo4j.cypher.internal.logical.plans.Skip
import org.neo4j.cypher.internal.logical.plans.Sort
import org.neo4j.cypher.internal.logical.plans.StatefulShortestPath
import org.neo4j.cypher.internal.logical.plans.SubtractionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.Top
import org.neo4j.cypher.internal.logical.plans.Top1WithTies
import org.neo4j.cypher.internal.logical.plans.TransactionApply
import org.neo4j.cypher.internal.logical.plans.TransactionConcurrency
import org.neo4j.cypher.internal.logical.plans.TransactionForeach
import org.neo4j.cypher.internal.logical.plans.UndirectedAllRelationshipsScan
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipFulltextIndexSearch
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipIndexContainsScan
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipIndexEndsWithScan
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipIndexScan
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipIndexSeek
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipTypeScan
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipUniqueIndexSeek
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipVectorIndexSearch
import org.neo4j.cypher.internal.logical.plans.UndirectedUnionRelationshipTypesScan
import org.neo4j.cypher.internal.logical.plans.Union
import org.neo4j.cypher.internal.logical.plans.UnionNodeByLabelsScan
import org.neo4j.cypher.internal.logical.plans.UnwindCollection
import org.neo4j.cypher.internal.logical.plans.ValueHashJoin
import org.neo4j.cypher.internal.logical.plans.VarExpand
import org.neo4j.cypher.internal.macros.AssertMacros3.checkOnlyWhenAssertionsAreEnabled
import org.neo4j.cypher.internal.physicalplanning.LongSlot
import org.neo4j.cypher.internal.physicalplanning.PhysicalPlan
import org.neo4j.cypher.internal.physicalplanning.RefSlot
import org.neo4j.cypher.internal.physicalplanning.Slot
import org.neo4j.cypher.internal.physicalplanning.SlotAllocation
import org.neo4j.cypher.internal.physicalplanning.SlotAllocation.LOAD_CSV_METADATA_KEY
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.ApplyPlanSlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.CachedPropertySlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.DuplicatedSlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.MetaDataSlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.OuterNestedApplyPlanSlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.SlotWithKeyAndAliases
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.VariableSlotKey
import org.neo4j.cypher.internal.physicalplanning.SlotConfiguration.isRefSlotAndNotAlias
import org.neo4j.cypher.internal.physicalplanning.SlotConfigurationUtils
import org.neo4j.cypher.internal.physicalplanning.SlottedIndexedProperty
import org.neo4j.cypher.internal.physicalplanning.ast.NodeFromSlot
import org.neo4j.cypher.internal.physicalplanning.ast.NullCheckVariable
import org.neo4j.cypher.internal.physicalplanning.ast.RelationshipFromSlot
import org.neo4j.cypher.internal.planner.spi.PlanningAttributes.StableLeafPlans
import org.neo4j.cypher.internal.runtime.CypherRow
import org.neo4j.cypher.internal.runtime.QueryIndexRegistrator
import org.neo4j.cypher.internal.runtime.ReadableRow
import org.neo4j.cypher.internal.runtime.interpreted.GroupingExpression
import org.neo4j.cypher.internal.runtime.interpreted.commands
import org.neo4j.cypher.internal.runtime.interpreted.commands.CommandNFA
import org.neo4j.cypher.internal.runtime.interpreted.commands.convert.ExpressionConverters
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.AggregationExpression
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.DeleteOperation
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.Expression
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.Literal
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.SideEffect
import org.neo4j.cypher.internal.runtime.interpreted.commands.predicates.Predicate
import org.neo4j.cypher.internal.runtime.interpreted.pipes.EagerAggregationPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.EmptyResultPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.IndexSeekMode
import org.neo4j.cypher.internal.runtime.interpreted.pipes.LazyLabel
import org.neo4j.cypher.internal.runtime.interpreted.pipes.LazyPropertyKey
import org.neo4j.cypher.internal.runtime.interpreted.pipes.LazyType
import org.neo4j.cypher.internal.runtime.interpreted.pipes.MergePipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.MergePropertySets
import org.neo4j.cypher.internal.runtime.interpreted.pipes.OrderedAggregationPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.PartialSortPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.PartialTop1Pipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.PartialTopNPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.Pipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.PipeMapper
import org.neo4j.cypher.internal.runtime.interpreted.pipes.ProduceResultsPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.ProjectionPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.QueryState
import org.neo4j.cypher.internal.runtime.interpreted.pipes.RelationshipTypes
import org.neo4j.cypher.internal.runtime.interpreted.pipes.SetDynamicPropertyOperation
import org.neo4j.cypher.internal.runtime.interpreted.pipes.SetPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.SetPropertiesOperation
import org.neo4j.cypher.internal.runtime.interpreted.pipes.SetPropertyFromMapOperation
import org.neo4j.cypher.internal.runtime.interpreted.pipes.SetPropertyOperation
import org.neo4j.cypher.internal.runtime.interpreted.pipes.Top1Pipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.Top1WithTiesPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.TopNPipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.TransactionRetryPolicy
import org.neo4j.cypher.internal.runtime.interpreted.pipes.TraversalPredicates
import org.neo4j.cypher.internal.runtime.slotted
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.DistinctAllPrimitive
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.DistinctWithReferences
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.computeSlotMappings
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.computeSlotsDifference
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.createProjectionForVariable
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.createProjectionsForResult
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.findDistinctPhysicalOp
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.partitionGroupingExpressions
import org.neo4j.cypher.internal.runtime.slotted.SlottedPipeMapper.translateColumnOrder
import org.neo4j.cypher.internal.runtime.slotted.aggregation.SlottedGroupingAggTable
import org.neo4j.cypher.internal.runtime.slotted.aggregation.SlottedNonGroupingAggTable
import org.neo4j.cypher.internal.runtime.slotted.aggregation.SlottedOrderedGroupingAggTable
import org.neo4j.cypher.internal.runtime.slotted.aggregation.SlottedOrderedNonGroupingAggTable
import org.neo4j.cypher.internal.runtime.slotted.aggregation.SlottedPrimitiveGroupingAggTable
import org.neo4j.cypher.internal.runtime.slotted.expressions.CreateSlottedNode
import org.neo4j.cypher.internal.runtime.slotted.expressions.CreateSlottedRelationship
import org.neo4j.cypher.internal.runtime.slotted.expressions.SlottedRemoveLabelsOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.AllNodesScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.AllOrderedDistinctSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.AllOrderedDistinctSlottedPrimitivePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.AntiConditionalApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ArgumentSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.AssertSameRelationshipSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.BFSPruningVarLengthExpandSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.CartesianProductSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ConcurrentTransactionApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ConcurrentTransactionForeachSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ConditionalApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.CreateNodeSlottedCommand
import org.neo4j.cypher.internal.runtime.slotted.pipes.CreateRelationshipSlottedCommand
import org.neo4j.cypher.internal.runtime.slotted.pipes.CreateSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedAllRelationshipsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipFulltextIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipIndexContainsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipIndexEndsWithScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipIndexScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipIndexSeekSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipTypeScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedRelationshipVectorIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DirectedUnionRelationshipTypesScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DistinctSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DistinctSlottedPrimitivePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DistinctSlottedSinglePrimitivePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DynamicDirectedRelationshipTypeLookupSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DynamicLabelNodeLookupSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.DynamicUndirectedRelationshipTypeLookupSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.EagerSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ExpandAllSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ExpandIntoSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ForeachSlottedApplyPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ForeachSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.GroupSlot
import org.neo4j.cypher.internal.runtime.slotted.pipes.IntersectionNodesByLabelsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.LoadCSVSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.LockNodesSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.LockingMergeSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.MergeIntoSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.MergeUniqueNodeSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeFulltextIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeHashJoinSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeHashJoinSlottedPipe.KeyOffsets
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeHashJoinSlottedPipe.SlotMapping
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeHashJoinSlottedSingleNodePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeIndexContainsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeIndexEndsWithScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeIndexScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeIndexSeekSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodeVectorIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.NodesByLabelScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OptionalExpandAllSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OptionalExpandIntoSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OptionalSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OrderedDistinctSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OrderedDistinctSlottedPrimitivePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OrderedDistinctSlottedSinglePrimitivePipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.OrderedUnionSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe.AcyclicModeConstraint
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe.SlottedAllReduceAcc
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe.TrailModeConstraint
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe.WalkModeConstraint
import org.neo4j.cypher.internal.runtime.slotted.pipes.RollUpApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.SelectOrSemiApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ShortestPathSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetLabelsOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetNodePropertiesOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetNodePropertyFromMapOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetNodePropertyOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetRelationshipPropertiesOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetRelationshipPropertyFromMapOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SlottedSetRelationshipPropertyOperation
import org.neo4j.cypher.internal.runtime.slotted.pipes.SortSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.StatefulShortestPathSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.SubtractionNodesByLabelsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.TransactionApplySlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.TransactionForeachSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedAllRelationshipsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipFulltextIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipIndexContainsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipIndexEndsWithScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipIndexScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipIndexSeekSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipTypeScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedRelationshipVectorIndexSearchSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UndirectedUnionRelationshipTypesScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UnionNodesByLabelsScanSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UnionSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.UnwindSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.ValueHashJoinSlottedPipe
import org.neo4j.cypher.internal.runtime.slotted.pipes.VarLengthExpandSlottedPipe
import org.neo4j.cypher.internal.util.CancellationChecker
import org.neo4j.cypher.internal.util.attribution.Id
import org.neo4j.cypher.internal.util.attribution.SameId
import org.neo4j.cypher.internal.util.symbols.CTNode
import org.neo4j.cypher.internal.util.symbols.CTRelationship
import org.neo4j.exceptions.CantCompileQueryException
import org.neo4j.exceptions.InternalException
import org.neo4j.exceptions.ShortestPathCommonEndNodesForbiddenException.shortestPathCommonEndNodes
import org.neo4j.graphdb.schema.IndexType
import org.neo4j.internal.kernel.api.helpers.traversal.SlotOrName
import org.neo4j.kernel.api.StatementConstants
import org.neo4j.values.storable.Values
import org.neo4j.values.storable.Values.NO_VALUE

import scala.annotation.nowarn
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

class SlottedPipeMapper(
  fallback: PipeMapper,
  expressionConverters: ExpressionConverters,
  physicalPlan: PhysicalPlan,
  readOnly: Boolean,
  indexRegistrator: QueryIndexRegistrator,
  stableLeafPlans: StableLeafPlans
)(implicit semanticTable: TokenTable)
    extends PipeMapper {

  override def onBeginMap(
    rootPlan: LogicalPlan,
    cancellationChecker: CancellationChecker,
    isNestedPlan: Boolean
  ): Unit = {}

  override def onLeaf(plan: LogicalPlan): Pipe = {

    val id = plan.id
    val convertExpressions = (e: internal.expressions.Expression) => expressionConverters.toCommandExpression(id, e)
    val slots = physicalPlan.slotConfigurations(id)
    val argumentSize = physicalPlan.argumentSizes(id)

    val pipe = plan match {
      case AllNodesScan(column, _) =>
        AllNodesScanSlottedPipe(
          column.name,
          slots,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      // Note: this plan shouldn't really be used here, but having it mapped here helps
      //      fallback and makes testing easier
      case PartitionedAllNodesScan(column, _) =>
        AllNodesScanSlottedPipe(column.name, slots, includeChangesFromThisTransaction = true)(id)

      case NodeIndexScan(column, label, properties, _, indexOrder, indexType, _) =>
        NodeIndexScanSlottedPipe(
          column.name,
          label,
          properties.map(SlottedIndexedProperty(column, _, slots)),
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          indexOrder,
          slots,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedNodeIndexScan(column, label, properties, _, indexType) =>
        NodeIndexScanSlottedPipe(
          column.name,
          label,
          properties.map(SlottedIndexedProperty(column, _, slots)),
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          IndexOrderNone,
          slots,
          includeChangesFromThisTransaction = true
        )(id)

      case NodeIndexContainsScan(column, label, property, valueExpr, _, indexOrder, indexType) =>
        NodeIndexContainsScanSlottedPipe(
          column.name,
          label,
          SlottedIndexedProperty(column, property, slots),
          indexRegistrator.registerQueryIndex(indexType, label, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case NodeIndexEndsWithScan(column, label, property, valueExpr, _, indexOrder, indexType) =>
        NodeIndexEndsWithScanSlottedPipe(
          column.name,
          label,
          SlottedIndexedProperty(column, property, slots),
          indexRegistrator.registerQueryIndex(indexType, label, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case NodeVectorIndexSearch(
          node,
          labels,
          properties,
          score,
          indexName,
          vector,
          limit,
          entityFilterPredicate,
          maybeFilter,
          _
        ) =>
        NodeVectorIndexSearchSlottedPipe(
          slots.longOffset(node.name),
          score.map(s => slots.refOffset(s.name)),
          properties.map(_.propertyKeyId).toArray,
          convertExpressions(vector),
          convertExpressions(limit),
          indexRegistrator.registerNamedQueryIndex(indexName, IndexType.VECTOR, labels, properties),
          entityFilterPredicate.map(convertExpressions),
          maybeFilter.map(_.map(convertExpressions))
        )(id)

      case NodeFulltextIndexSearch(
          node,
          labels,
          properties,
          score,
          indexName,
          queryString,
          analyzer,
          skip,
          limit,
          entityFilter,
          _
        ) =>
        NodeFulltextIndexSearchSlottedPipe(
          slots.longOffset(node.name),
          score.map(s => slots.refOffset(s.name)),
          convertExpressions(queryString),
          analyzer.map(convertExpressions),
          skip.map(convertExpressions),
          convertExpressions(limit),
          indexRegistrator.registerNamedQueryIndex(indexName, IndexType.FULLTEXT, labels, properties),
          entityFilter.map(convertExpressions)
        )(id)

      case NodeIndexSeek(column, label, properties, valueExpr, _, indexOrder, indexType, _) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        NodeIndexSeekSlottedPipe(
          column.name,
          label,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          slots,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedNodeIndexSeek(column, label, properties, valueExpr, _, indexType) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        NodeIndexSeekSlottedPipe(
          column.name,
          label,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          IndexOrderNone,
          slots,
          includeChangesFromThisTransaction = true
        )(id)

      case NodeUniqueIndexSeek(column, label, properties, valueExpr, _, indexOrder, indexType, _) =>
        val indexSeekMode = IndexSeekMode(unique = true, readOnly = readOnly, valueExpr)
        NodeIndexSeekSlottedPipe(
          column.name,
          label,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          slots,
          includeChangesFromThisTransaction = true
        )(id = id)

      case MergeUniqueNode(
          idName,
          label,
          properties,
          seekExpressions,
          _,
          _,
          indexType,
          onMatchProperties,
          onCreateProperties,
          onMatchLabels,
          onCreateLabels
        ) =>
        new MergeUniqueNodeSlottedPipe(
          slots.longOffset(idName.name),
          label.name,
          indexRegistrator.registerQueryIndex(indexType, label, properties),
          properties.map(SlottedIndexedProperty(idName, _, slots)).toArray,
          seekExpressions.map(convertExpressions).toArray,
          MergePropertySets(compilePropertyExpressions(id, onMatchProperties)),
          MergePropertySets(compilePropertyExpressions(id, onCreateProperties)),
          onMatchLabels.map(l => LazyLabel(l)(semanticTable)).toSeq,
          onCreateLabels.map(l => LazyLabel(l)(semanticTable)).toSeq
        )(id)

      case NodeByLabelScan(column, label, _, indexOrder) =>
        indexRegistrator.registerLabelScan()
        NodesByLabelScanSlottedPipe(
          column.name,
          LazyLabel(label)(semanticTable),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case DynamicLabelNodeLookup(column, DynamicElement.Simple(expr, operator), _, propertyConstraints) =>
        indexRegistrator.registerLabelScan()

        DynamicLabelNodeLookupSlottedPipe(
          slots.longOffset(column.name),
          expressionConverters.toCommandExpression(id, expr),
          operator,
          propertyConstraints.map { case (property, expr) =>
            property -> expressionConverters.toCommandExpression(id, expr)
          },
          readOnly = readOnly,
          includeChangesFromThisTransaction = stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id = id)

      // Note: this plan shouldn't really be used here, but having it mapped here helps
      //      fallback and makes testing easier
      case PartitionedNodeByLabelScan(column, label, _) =>
        indexRegistrator.registerLabelScan()
        NodesByLabelScanSlottedPipe(
          column.name,
          LazyLabel(label)(semanticTable),
          slots,
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case UnionNodeByLabelsScan(column, labels, _, indexOrder) =>
        indexRegistrator.registerLabelScan()
        UnionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          labels.map(label => LazyLabel(label)(semanticTable)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedUnionNodeByLabelsScan(column, labels, _) =>
        indexRegistrator.registerLabelScan()
        UnionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          labels.map(label => LazyLabel(label)(semanticTable)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case IntersectionNodeByLabelsScan(column, labels, _, indexOrder) =>
        indexRegistrator.registerLabelScan()
        IntersectionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          labels.map(label => LazyLabel(label)(semanticTable)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedIntersectionNodeByLabelsScan(column, labels, _) =>
        indexRegistrator.registerLabelScan()
        IntersectionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          labels.map(label => LazyLabel(label)(semanticTable)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case SubtractionNodeByLabelsScan(column, positiveLabels, negativeLabels, _, indexOrder) =>
        indexRegistrator.registerLabelScan()
        SubtractionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          positiveLabels.map(l => LazyLabel(l)(semanticTable)),
          negativeLabels.map(l => LazyLabel(l)(semanticTable)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedSubtractionNodeByLabelsScan(column, positiveLabels, negativeLabels, _) =>
        indexRegistrator.registerLabelScan()
        SubtractionNodesByLabelsScanSlottedPipe(
          slots.longOffset(column),
          positiveLabels.map(l => LazyLabel(l)(semanticTable)),
          negativeLabels.map(l => LazyLabel(l)(semanticTable)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedRelationshipUniqueIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        val indexSeekMode = IndexSeekMode(unique = true, readOnly = readOnly, valueExpr)
        DirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedRelationshipIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexOrder,
          indexType,
          _
        ) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        DirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedDirectedRelationshipIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexType
        ) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        DirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case UndirectedRelationshipUniqueIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        val indexSeekMode = IndexSeekMode(unique = true, readOnly = readOnly, valueExpr)
        UndirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          includeChangesFromThisTransaction = true
        )(id)

      case UndirectedRelationshipIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexOrder,
          indexType,
          _
        ) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        UndirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedUndirectedRelationshipIndexSeek(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          valueExpr,
          _,
          indexType
        ) =>
        val indexSeekMode = IndexSeekMode(unique = false, readOnly = readOnly, valueExpr)
        UndirectedRelationshipIndexSeekSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          valueExpr.map(convertExpressions),
          indexSeekMode,
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedRelationshipIndexScan(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          _,
          indexOrder,
          indexType,
          _
        ) =>
        DirectedRelationshipIndexScanSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case UndirectedRelationshipIndexScan(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          _,
          indexOrder,
          indexType,
          _
        ) =>
        UndirectedRelationshipIndexScanSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedDirectedRelationshipIndexScan(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          _,
          indexType
        ) =>
        DirectedRelationshipIndexScanSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case PartitionedUndirectedRelationshipIndexScan(
          column,
          leftNode,
          rightNode,
          typeToken,
          properties,
          _,
          indexType
        ) =>
        UndirectedRelationshipIndexScanSlottedPipe(
          column.map(r => slots.longOffset(r.name)),
          leftNode.map(n => slots.longOffset(n)),
          rightNode.map(n => slots.longOffset(n)),
          typeToken,
          properties.map(SlottedIndexedProperty(column, _, slots)).toIndexedSeq,
          indexRegistrator.registerQueryIndex(indexType, typeToken, properties),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedAllRelationshipsScan(name, start, end, _) =>
        DirectedAllRelationshipsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          end.map(n => slots.longOffset(n)),
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case UndirectedAllRelationshipsScan(name, start, end, _) =>
        UndirectedAllRelationshipsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          end.map(n => slots.longOffset(n)),
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedDirectedAllRelationshipsScan(name, start, end, _) =>
        DirectedAllRelationshipsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          end.map(n => slots.longOffset(n)),
          includeChangesFromThisTransaction = true
        )(id)

      case PartitionedUndirectedAllRelationshipsScan(name, start, end, _) =>
        UndirectedAllRelationshipsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          end.map(n => slots.longOffset(n)),
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedRelationshipTypeScan(name, start, typ, end, _, indexOrder) =>
        indexRegistrator.registerTypeScan()
        DirectedRelationshipTypeScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          LazyType(typ),
          end.map(n => slots.longOffset(n)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case DynamicDirectedRelationshipTypeLookup(name, start, relTypeLabel, end, _, _, propertyPredicates) =>
        indexRegistrator.registerTypeScan()

        relTypeLabel match {
          case DynamicElement.Simple(expr, operator) =>
            DynamicDirectedRelationshipTypeLookupSlottedPipe(
              name.map(r => slots.longOffset(r)),
              start.map(n => slots.longOffset(n)),
              expressionConverters.toCommandExpression(id, expr),
              end.map(n => slots.longOffset(n)),
              operator,
              propertyPredicates.transform((_, v) => expressionConverters.toCommandExpression(id, v)),
              readOnly,
              stableLeafPlans.includeChangesFromThisTransaction(id)
            )(id)
        }

      case UndirectedRelationshipTypeScan(name, start, typ, end, _, indexOrder) =>
        indexRegistrator.registerTypeScan()
        UndirectedRelationshipTypeScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          LazyType(typ),
          end.map(n => slots.longOffset(n)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case DynamicUndirectedRelationshipTypeLookup(name, start, relTypeLabel, end, _, _, propertyPredicates) =>
        indexRegistrator.registerTypeScan()

        relTypeLabel match {
          case DynamicElement.Simple(expr, operator) =>
            DynamicUndirectedRelationshipTypeLookupSlottedPipe(
              name.map(r => slots.longOffset(r)),
              start.map(n => slots.longOffset(n)),
              expressionConverters.toCommandExpression(id, expr),
              end.map(n => slots.longOffset(n)),
              operator,
              propertyPredicates.transform((_, v) => expressionConverters.toCommandExpression(id, v)),
              readOnly,
              stableLeafPlans.includeChangesFromThisTransaction(id)
            )(id)
        }

      case PartitionedDirectedRelationshipTypeScan(name, start, typ, end, _) =>
        indexRegistrator.registerTypeScan()
        DirectedRelationshipTypeScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          LazyType(typ),
          end.map(n => slots.longOffset(n)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case PartitionedUndirectedRelationshipTypeScan(name, start, typ, end, _) =>
        indexRegistrator.registerTypeScan()
        UndirectedRelationshipTypeScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          LazyType(typ),
          end.map(n => slots.longOffset(n)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedUnionRelationshipTypesScan(name, start, types, end, _, indexOrder) =>
        indexRegistrator.registerTypeScan()
        DirectedUnionRelationshipTypesScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          types.map(t => LazyType(t)(semanticTable)),
          end.map(n => slots.longOffset(n)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case UndirectedUnionRelationshipTypesScan(name, start, types, end, _, indexOrder) =>
        indexRegistrator.registerTypeScan()
        UndirectedUnionRelationshipTypesScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          types.map(t => LazyType(t)(semanticTable)),
          end.map(n => slots.longOffset(n)),
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case PartitionedDirectedUnionRelationshipTypesScan(name, start, types, end, _) =>
        indexRegistrator.registerTypeScan()
        DirectedUnionRelationshipTypesScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          types.map(t => LazyType(t)(semanticTable)),
          end.map(n => slots.longOffset(n)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case PartitionedUndirectedUnionRelationshipTypesScan(name, start, types, end, _) =>
        indexRegistrator.registerTypeScan()
        UndirectedUnionRelationshipTypesScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          start.map(n => slots.longOffset(n)),
          types.map(t => LazyType(t)(semanticTable)),
          end.map(n => slots.longOffset(n)),
          IndexOrderNone,
          includeChangesFromThisTransaction = true
        )(id)

      case DirectedRelationshipIndexContainsScan(
          name,
          startNode,
          endNode,
          typeToken,
          property,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        DirectedRelationshipIndexContainsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          startNode.map(n => slots.longOffset(n)),
          endNode.map(n => slots.longOffset(n)),
          SlottedIndexedProperty(name, property, slots),
          indexRegistrator.registerQueryIndex(indexType, typeToken, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case UndirectedRelationshipIndexContainsScan(
          name,
          startNode,
          endNode,
          typeToken,
          property,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        UndirectedRelationshipIndexContainsScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          startNode.map(n => slots.longOffset(n)),
          endNode.map(n => slots.longOffset(n)),
          SlottedIndexedProperty(name, property, slots),
          indexRegistrator.registerQueryIndex(indexType, typeToken, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case DirectedRelationshipIndexEndsWithScan(
          name,
          startNode,
          endNode,
          typeToken,
          property,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        DirectedRelationshipIndexEndsWithScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          startNode.map(n => slots.longOffset(n)),
          endNode.map(n => slots.longOffset(n)),
          SlottedIndexedProperty(name, property, slots),
          indexRegistrator.registerQueryIndex(indexType, typeToken, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)

      case UndirectedRelationshipIndexEndsWithScan(
          name,
          startNode,
          endNode,
          typeToken,
          property,
          valueExpr,
          _,
          indexOrder,
          indexType
        ) =>
        UndirectedRelationshipIndexEndsWithScanSlottedPipe(
          name.map(r => slots.longOffset(r)),
          startNode.map(n => slots.longOffset(n)),
          endNode.map(n => slots.longOffset(n)),
          SlottedIndexedProperty(name, property, slots),
          indexRegistrator.registerQueryIndex(indexType, typeToken, property),
          convertExpressions(valueExpr),
          slots,
          indexOrder,
          stableLeafPlans.includeChangesFromThisTransaction(id)
        )(id)
      case DirectedRelationshipVectorIndexSearch(
          relationship,
          left,
          right,
          types,
          properties,
          score,
          indexName,
          vector,
          limit,
          entityFilter,
          maybePropertyFilter,
          _
        ) =>
        DirectedRelationshipVectorIndexSearchSlottedPipe(
          relationship.map(r => slots.longOffset(r)),
          left.map(n => slots.longOffset(n)),
          right.map(n => slots.longOffset(n)),
          score.map(s => slots.refOffset(s)),
          properties.map(_.propertyKeyId).toArray,
          convertExpressions(vector),
          convertExpressions(limit),
          indexRegistrator.registerNamedRelationshipQueryIndex(indexName, IndexType.VECTOR, types, properties),
          entityFilter.map(convertExpressions),
          maybePropertyFilter.map(_.map(convertExpressions))
        )(id)

      case UndirectedRelationshipVectorIndexSearch(
          relationship,
          left,
          right,
          types,
          properties,
          score,
          indexName,
          vector,
          limit,
          entityFilter,
          maybePropertyFilter,
          _
        ) =>
        UndirectedRelationshipVectorIndexSearchSlottedPipe(
          relationship.map(r => slots.longOffset(r)),
          left.map(n => slots.longOffset(n)),
          right.map(n => slots.longOffset(n)),
          score.map(s => slots.refOffset(s)),
          properties.map(_.propertyKeyId).toArray,
          convertExpressions(vector),
          convertExpressions(limit),
          indexRegistrator.registerNamedRelationshipQueryIndex(indexName, IndexType.VECTOR, types, properties),
          entityFilter.map(convertExpressions),
          maybePropertyFilter.map(_.map(convertExpressions))
        )(id)

      case DirectedRelationshipFulltextIndexSearch(
          relationship,
          left,
          right,
          types,
          properties,
          score,
          indexName,
          queryString,
          limit,
          analyzer,
          skip,
          entityFilter,
          _
        ) =>
        DirectedRelationshipFulltextIndexSearchSlottedPipe(
          relationship.map(r => slots.longOffset(r.name)),
          left.map(n => slots.longOffset(n.name)),
          right.map(n => slots.longOffset(n.name)),
          score.map(s => slots.refOffset(s.name)),
          convertExpressions(queryString),
          analyzer.map(convertExpressions),
          skip.map(convertExpressions),
          convertExpressions(limit),
          indexRegistrator.registerNamedRelationshipQueryIndex(indexName, IndexType.FULLTEXT, types, properties),
          entityFilter.map(convertExpressions)
        )(id)

      case UndirectedRelationshipFulltextIndexSearch(
          relationship,
          left,
          right,
          types,
          properties,
          score,
          indexName,
          queryString,
          limit,
          analyzer,
          skip,
          entityFilter,
          _
        ) =>
        UndirectedRelationshipFulltextIndexSearchSlottedPipe(
          relationship.map(r => slots.longOffset(r.name)),
          left.map(n => slots.longOffset(n.name)),
          right.map(n => slots.longOffset(n.name)),
          score.map(s => slots.refOffset(s.name)),
          convertExpressions(queryString),
          analyzer.map(convertExpressions),
          skip.map(convertExpressions),
          convertExpressions(limit),
          indexRegistrator.registerNamedRelationshipQueryIndex(indexName, IndexType.FULLTEXT, types, properties),
          entityFilter.map(convertExpressions)
        )(id)

      case _: Argument =>
        ArgumentSlottedPipe()(id)

      // Currently used for testing only
      case _: MultiNodeIndexSeek =>
        throw CantCompileQueryException.unsupportedInSlotted(String.valueOf(plan))

      case RemoteNodeIndexSeek(
          idName,
          label,
          properties,
          valueExpr,
          argumentIds,
          indexOrder,
          indexType,
          supportPartitionedScan
        ) =>
        onLeaf(NodeIndexSeek(
          idName,
          label,
          properties,
          valueExpr,
          argumentIds,
          indexOrder,
          indexType,
          supportPartitionedScan
        )(SameId(id)))

      case RemoteNodeUniqueIndexSeek(
          idName,
          label,
          properties,
          valueExpr,
          argumentIds,
          indexOrder,
          indexType,
          supportPartitionedScan
        ) =>
        onLeaf(NodeUniqueIndexSeek(
          idName,
          label,
          properties,
          valueExpr,
          argumentIds,
          indexOrder,
          indexType,
          supportPartitionedScan
        )(
          SameId(id)
        ))

      case _ =>
        fallback.onLeaf(plan)
    }
    pipe.rowFactory = SlottedCypherRowFactory(slots, argumentSize)
    pipe
  }

  override def onOneChildPlan(plan: LogicalPlan, source: Pipe): Pipe = {

    val id = plan.id
    val convertExpressions = (e: internal.expressions.Expression) => expressionConverters.toCommandExpression(id, e)

    val slots = physicalPlan.slotConfigurations(id)
    // some operators will overwrite this value
    var argumentSize = physicalPlan.argumentSizes.getOrElse(id, SlotConfiguration.Size.zero)

    def compileEffects(sideEffect: SimpleMutatingPattern): Seq[SideEffect] = sideEffect match {

      case CreatePattern(commands) =>
        commands.map {
          case CreateNode(node, labels, labelExpressions, properties) =>
            CreateSlottedNode(
              CreateNodeSlottedCommand(
                slots.longOffset(node),
                labels.toSeq.map(l => LazyLabel(l)(semanticTable)),
                labelExpressions.toSeq.map(convertExpressions),
                properties.map(convertExpressions)
              ),
              allowNullOrNaNProperty = true
            )
          case r: CreateRelationship =>
            CreateSlottedRelationship(
              CreateRelationshipSlottedCommand(
                slots.longOffset(r.variable),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.startNode).slot),
                LazyType(r.relType, semanticTable, convertExpressions),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.endNode).slot),
                r.properties.map(convertExpressions),
                r.variable.name,
                r.startNode.name,
                r.endNode.name
              ),
              allowNullOrNaNProperty = true
            )
        }
      case org.neo4j.cypher.internal.ir.DeleteExpression(expression, forced) =>
        Seq(DeleteOperation(convertExpressions(expression), forced))
      case SetLabelPattern(node, labelNames, dynamicLabels) =>
        Seq(SlottedSetLabelsOperation(
          slots(node).slot,
          labelNames.map(l => LazyLabel(l)(semanticTable)),
          dynamicLabels.map(l => convertExpressions(l))
        ))
      case RemoveLabelPattern(node, labelNames, dynamicLabels) =>
        Seq(SlottedRemoveLabelsOperation(
          slots(node).slot,
          labelNames.map(l => LazyLabel(l)(semanticTable)),
          dynamicLabels.map(l => convertExpressions(l))
        ))
      case SetNodePropertyPattern(node, propertyKey, value) =>
        val needsExclusiveLock = internal.expressions.Expression.hasPropertyReadDependency(node, value, propertyKey)
        Seq(SlottedSetNodePropertyOperation(
          slots(node).slot,
          LazyPropertyKey(propertyKey),
          convertExpressions(value),
          needsExclusiveLock
        ))
      case SetNodePropertiesPattern(node, items) =>
        val needsExclusiveLock = items.exists {
          case (p, e) => internal.expressions.Expression.hasPropertyReadDependency(node, e, p)
        }
        val (keys, values) = compilePropertyExpressions(id, items)
        Seq(SlottedSetNodePropertiesOperation(slots(node).slot, keys, values, needsExclusiveLock))
      case SetNodePropertiesFromMapPattern(node, map, removeOtherProps) =>
        val needsExclusiveLock = internal.expressions.Expression.mapExpressionHasPropertyReadDependency(node, map)
        Seq(SlottedSetNodePropertyFromMapOperation(
          slots(node).slot,
          convertExpressions(map),
          removeOtherProps,
          needsExclusiveLock
        ))
      case SetRelationshipPropertyPattern(relationship, propertyKey, value) =>
        val needsExclusiveLock =
          internal.expressions.Expression.hasPropertyReadDependency(relationship, value, propertyKey)
        Seq(SlottedSetRelationshipPropertyOperation(
          slots(relationship).slot,
          LazyPropertyKey(propertyKey),
          convertExpressions(value),
          needsExclusiveLock
        ))
      case SetRelationshipPropertiesPattern(rel, items) =>
        val needsExclusiveLock = items.exists {
          case (p, e) => internal.expressions.Expression.hasPropertyReadDependency(rel, e, p)
        }
        val (keys, values) = compilePropertyExpressions(id, items)
        Seq(SlottedSetRelationshipPropertiesOperation(slots(rel).slot, keys, values, needsExclusiveLock))
      case SetRelationshipPropertiesFromMapPattern(relationship, map, removeOtherProps) =>
        val needsExclusiveLock =
          internal.expressions.Expression.mapExpressionHasPropertyReadDependency(relationship, map)
        Seq(SlottedSetRelationshipPropertyFromMapOperation(
          slots(relationship).slot,
          convertExpressions(map),
          removeOtherProps,
          needsExclusiveLock
        ))
      case SetPropertyPattern(entityExpression, propertyKeyName, expression) =>
        Seq(SetPropertyOperation(
          convertExpressions(entityExpression),
          LazyPropertyKey(propertyKeyName),
          convertExpressions(expression)
        ))

      case SetDynamicPropertyPattern(entityExpression, propertyKey, expression) =>
        Seq(SetDynamicPropertyOperation(
          convertExpressions(entityExpression),
          convertExpressions(propertyKey),
          convertExpressions(expression)
        ))

      case SetPropertiesPattern(entity, items) =>
        val (keys, values) = compilePropertyExpressions(id, items)
        Seq(SetPropertiesOperation(convertExpressions(entity), keys, values))
      case SetPropertiesFromMapPattern(entityExpression, expression, removeOtherProps) =>
        Seq(SetPropertyFromMapOperation(
          convertExpressions(entityExpression),
          convertExpressions(expression),
          removeOtherProps
        ))

      case null => throw new IllegalStateException("Cannot merge with null")
    }

    val pipe = plan match {
      case ProduceResult(_, columns) =>
        val columnExpressions = columns.map(c =>
          c.variable -> c.cachedProperties.map(e =>
            LazyPropertyKey(e.propertyKey)(semanticTable) -> convertExpressions(e)
          )
        )
        val runtimeColumns = createProjectionsForResult(columnExpressions, slots)
        ProduceResultsPipe(source, runtimeColumns.toArray)(id)

      case Expand(_, from, dir, types, to, relName, ExpandAll) =>
        val fromSlot = slots(from).slot
        val relOffset = relName.map(slots.longOffset)
        val toOffset = to.map(slots.longOffset)
        ExpandAllSlottedPipe(source, fromSlot, relOffset, toOffset, dir, RelationshipTypes(types.toArray), slots)(id)

      case Expand(_, from, dir, types, Some(to), relName, ExpandInto) =>
        val fromSlot = slots(from).slot
        val relOffset = relName.map(slots.longOffset)
        val toSlot = slots(to).slot
        ExpandIntoSlottedPipe(source, fromSlot, relOffset, toSlot, dir, RelationshipTypes(types.toArray), slots)(id)

      case OptionalExpand(_, fromName, dir, types, toName, relName, ExpandAll, predicate) =>
        val fromSlot = slots(fromName).slot
        val relOffset = relName.map(slots.longOffset)
        val toOffset = toName.map(slots.longOffset)
        OptionalExpandAllSlottedPipe(
          source,
          fromSlot,
          relOffset,
          toOffset,
          dir,
          RelationshipTypes(types.toArray),
          slots,
          predicate.map(convertExpressions)
        )(id)

      case OptionalExpand(_, fromName, dir, types, Some(toName), relName, ExpandInto, predicate) =>
        val fromSlot = slots(fromName).slot
        val relOffset = relName.map(slots.longOffset)
        val toSlot = slots(toName).slot

        OptionalExpandIntoSlottedPipe(
          source,
          fromSlot,
          relOffset,
          toSlot,
          dir,
          RelationshipTypes(types.toArray),
          slots,
          predicate.map(convertExpressions)
        )(id)

      case VarExpand(
          sourcePlan,
          fromName,
          dir,
          projectedDir,
          types,
          toName,
          relName,
          VarPatternLength(min, max),
          expansionMode,
          nodePredicates,
          relationshipPredicates,
          matchMode
        ) =>
        val shouldExpandAll = expansionMode match {
          case ExpandAll  => true
          case ExpandInto => false
        }
        val fromSlot = slots(fromName).slot
        val relOffset = relName.map(slots.refOffset)
        val toSlot = toName.map(slots(_).slot)

        // The node/relationship predicates are evaluated on the source pipeline, not the produced one
        val sourceSlots = physicalPlan.slotConfigurations(sourcePlan.id)

        val predicates = TraversalPredicates.create(
          nodePredicates,
          relationshipPredicates,
          expressionConverters.toCommandExpression(id, _)
        )

        argumentSize = SlotConfiguration.Size(sourceSlots.numberOfLongs, sourceSlots.numberOfReferences)
        VarLengthExpandSlottedPipe(
          source,
          fromSlot,
          relOffset,
          toSlot,
          dir,
          projectedDir,
          RelationshipTypes(types.toArray),
          min,
          max,
          shouldExpandAll,
          slots,
          predicates,
          argumentSize,
          matchMode
        )(id)

      case BFSPruningVarExpand(
          _,
          from,
          dir,
          types,
          to,
          includeStartNode,
          max,
          depthName,
          mode,
          nodePredicates,
          relationshipPredicates,
          matchMode
        ) =>
        val fromSlot = slots(from).slot
        val toSlot = to.map(slots(_).slot)
        val depthOffset = depthName.map(slots.refOffset)

        // The node/relationship predicates are evaluated on the source pipeline, not the produced one
        val sourceSlots = physicalPlan.slotConfigurations(source.id)

        val predicates = TraversalPredicates.create(
          nodePredicates,
          relationshipPredicates,
          expressionConverters.toCommandExpression(id, _)
        )

        argumentSize = SlotConfiguration.Size(sourceSlots.numberOfLongs, sourceSlots.numberOfReferences)
        BFSPruningVarLengthExpandSlottedPipe(
          source,
          fromSlot,
          toSlot,
          depthOffset,
          RelationshipTypes(types.toArray),
          dir,
          includeStartNode,
          max,
          slots,
          mode,
          matchMode,
          predicates
        )(id = id)

      case FindShortestPaths(
          _,
          shortestPathPattern,
          perStepNodePredicates,
          perStepRelPredicates,
          pathPredicates,
          withFallBack,
          sameNodeMode,
          traversalMode
        ) =>
        val rel = shortestPathPattern.expr.element match {
          case internal.expressions.RelationshipChain(_, relationshipPattern, _) =>
            relationshipPattern
          case _ =>
            throw new IllegalStateException("This should be caught during semantic checking")
        }

        val single = shortestPathPattern.expr.single

        val patternRelationship = shortestPathPattern.rel

        val (sourceNodeName, targetNodeName) = patternRelationship.boundaryNodes

        if (sameNodeMode == DisallowSameNode && sourceNodeName == targetNodeName) {
          throw shortestPathCommonEndNodes()
        }

        val pathName = shortestPathPattern.maybePathVar.get // Should always be given anonymous name
        val relsName = rel.variable.get.name // Should always be given anonymous name

        val sourceSlot = slots(sourceNodeName).slot
        val targetSlot = slots(targetNodeName).slot
        val pathOffset = slots.refOffset(pathName)
        val relsOffset = slots.refOffset(relsName)

        val (allowZeroLength, maxDepth) = rel.length match {
          case Some(Some(internal.expressions.Range(lower, max))) =>
            (lower.exists(_.value == 0L), max.map(_.value.toInt))
          case None => (false, Some(1)) // non-varlength case
          case _    => (false, None)
        }

        val predicates = TraversalPredicates.create(
          perStepNodePredicates,
          perStepRelPredicates,
          expressionConverters.toCommandExpression(id, _)
        )

        val pathCommandPredicates =
          pathPredicates.map(expressionConverters.toCommandExpression(id, _)).map(_.rewriteAsPredicate(identity))

        ShortestPathSlottedPipe(
          source,
          sourceSlot,
          targetSlot,
          pathOffset,
          relsOffset,
          RelationshipTypes(patternRelationship.types.toArray),
          patternRelationship.dir,
          predicates,
          pathCommandPredicates,
          returnOneShortestPathOnly = single,
          sameNodeMode = sameNodeMode,
          allowZeroLength = allowZeroLength,
          maxDepth = maxDepth,
          needOnlyOnePath = single && !withFallBack,
          traversalMode = traversalMode,
          slots = slots
        )(id)

      case StatefulShortestPath(
          _,
          sourceNode,
          targetNode,
          nfa,
          mode,
          nonInlinedPreFilters,
          nodeVariableGroupings,
          relationshipVariableGroupings,
          singletonNodeVariables,
          singletonRelationshipVariables,
          selector,
          _,
          reverseGroupVariableProjections,
          bounds,
          matchMode
        ) =>
        val groupMap = (nodeVariableGroupings ++ relationshipVariableGroupings)
          .map(grouping => grouping.singleton.name -> slots(grouping.group.name))
          .toMap

        val singletonMap = (singletonNodeVariables ++ singletonRelationshipVariables)
          .map(mapping => mapping.nfaExprVar.name -> mapping.rowVar.name)
          .toMap

        def getSlot(variable: LogicalVariable): SlotOrName = {
          groupMap.get(variable.name) match {
            case Some(slot) =>
              SlotOrName.Slotted(slot.offset, isGroup = true)
            case None =>
              singletonMap.get(variable.name)
                .flatMap(slots.get).map { slot =>
                  SlotOrName.Slotted(slot.offset, isGroup = false)
                }.getOrElse(SlotOrName.None)
          }
        }

        val commandNFA = CommandNFA.fromLogicalNFA(
          nfa,
          expressionConverters.toCommandPredicate(id, _),
          getSlot
        )

        val commandPreFilters: Option[Predicate] =
          nonInlinedPreFilters.map(expressionConverters.toCommandExpression(id, _)).map(_.rewriteAsPredicate(identity))

        val intoTargetName = mode match {
          case ExpandInto => Some(slots(targetNode).slot)
          case ExpandAll  => None
        }

        val kExpression: Expression = selector.k match {
          case SelectivePathPattern.CountInteger(k) =>
            Literal(Values.numberValue(k))
          case SelectivePathPattern.CountParam(param) =>
            expressionConverters.toCommandExpression(id, param)
        }

        StatefulShortestPathSlottedPipe(
          source,
          slots(sourceNode).slot,
          intoTargetName,
          commandNFA,
          bounds,
          commandPreFilters,
          selector,
          kExpression,
          groupMap.values.map(_.offset).toList,
          slots,
          reverseGroupVariableProjections,
          matchMode
        )(id = id)

      case Optional(inner, symbols) =>
        val nullableSlots = computeSlotsDifference(inner.availableSymbols, symbols, slots)
        OptionalSlottedPipe(source, nullableSlots)(id)

      case Projection(_, expressions) =>
        val toProject = expressions collect {
          case (k, e) if isRefSlotAndNotAlias(slots, k.name) => k -> e
        }
        ProjectionPipe(source, expressionConverters.toCommandProjection(id, toProject))(id)

      case Create(_, commands) =>
        CreateSlottedPipe(
          source,
          commands.map {
            case n: CreateNode =>
              CreateNodeSlottedCommand(
                slots.longOffset(n.variable),
                n.labels.toSeq.map(l => LazyLabel(l)(semanticTable)),
                n.labelExpressions.toSeq.map(convertExpressions),
                n.properties.map(convertExpressions)
              )

            case r: CreateRelationship =>
              CreateRelationshipSlottedCommand(
                slots.longOffset(r.variable),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.startNode).slot),
                LazyType(r.relType, semanticTable, convertExpressions),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.endNode).slot),
                r.properties.map(convertExpressions),
                r.variable.name,
                r.startNode.name,
                r.endNode.name
              )
          }.toIndexedSeq
        )(id)

      case LockNodes(_, nodesToLock) =>
        new LockNodesSlottedPipe(source, nodesToLock.map(n => slots(n).slot).toArray)(id)

      case MergeInto(
          _,
          idName,
          leftNode,
          direction,
          relType,
          rightNode,
          onMatchProperties,
          onCreateProperties
        ) =>
        new MergeIntoSlottedPipe(
          source,
          slots(leftNode.name).slot,
          direction,
          slots.longOffset(idName.name),
          slots(rightNode).slot,
          LazyType(relType)(semanticTable),
          MergePropertySets(compilePropertyExpressions(id, onMatchProperties)),
          MergePropertySets(compilePropertyExpressions(id, onCreateProperties)),
          slots,
          leftNode.name,
          idName.name,
          rightNode.name
        )(id)

      case Merge(_, createNodes, createRelationships, onMatch, onCreate, nodesToLock) =>
        val creates = createNodes.map {
          case CreateNode(node, labels, labelExpressions, properties) =>
            CreateSlottedNode(
              CreateNodeSlottedCommand(
                slots.longOffset(node),
                labels.toSeq.map(l => LazyLabel(l)(semanticTable)),
                labelExpressions.toSeq.map(convertExpressions),
                properties.map(convertExpressions)
              ),
              allowNullOrNaNProperty = false
            )
        } ++ createRelationships.map {
          (r: CreateRelationship) =>
            CreateSlottedRelationship(
              CreateRelationshipSlottedCommand(
                slots.longOffset(r.variable),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.startNode).slot),
                LazyType(r.relType, semanticTable, convertExpressions),
                SlotConfigurationUtils.makeGetPrimitiveNodeFromSlotFunctionFor(slots(r.endNode).slot),
                r.properties.map(convertExpressions),
                r.variable.name,
                r.startNode.name,
                r.endNode.name
              ),
              allowNullOrNaNProperty = false
            )
        }

        if (nodesToLock.isEmpty) new MergePipe(
          source,
          (creates ++ onCreate.flatMap(compileEffects)).toArray,
          onMatch.flatMap(compileEffects).toArray
        )(id = id)
        else new LockingMergeSlottedPipe(
          source,
          (creates ++ onCreate.flatMap(compileEffects)).toArray,
          onMatch.flatMap(compileEffects).toArray,
          nodesToLock.map(n => slots(n).slot).toArray
        )(id = id)

      case Foreach(_, variable, expression, mutations) =>
        val innerVariableSlot =
          slots.get(variable).getOrElse(throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Foreach variable '$variable' has no slot"
          ))
        ForeachSlottedPipe(
          source,
          innerVariableSlot.slot,
          convertExpressions(expression),
          mutations.flatMap(compileEffects).toArray
        )(id = id)

      case SetNodeProperty(_, name, propertyKey, expression) =>
        val needsExclusiveLock =
          internal.expressions.Expression.hasPropertyReadDependency(name, expression, propertyKey)
        SetPipe(
          source,
          SlottedSetNodePropertyOperation(
            slots(name).slot,
            LazyPropertyKey(propertyKey),
            convertExpressions(expression),
            needsExclusiveLock
          )
        )(id = id)

      case SetNodeProperties(_, name, items) =>
        val needsExclusiveLock = items.exists {
          case (p, e) => internal.expressions.Expression.hasPropertyReadDependency(name, e, p)
        }
        val (keys, values) = compilePropertyExpressions(id, items)
        SetPipe(source, SlottedSetNodePropertiesOperation(slots(name).slot, keys, values, needsExclusiveLock))(id =
          id
        )

      case SetNodePropertiesFromMap(_, name, expression, removeOtherProps) =>
        val needsExclusiveLock =
          internal.expressions.Expression.mapExpressionHasPropertyReadDependency(name, expression)
        SetPipe(
          source,
          SlottedSetNodePropertyFromMapOperation(
            slots(name).slot,
            convertExpressions(expression),
            removeOtherProps,
            needsExclusiveLock
          )
        )(id = id)

      case SetRelationshipProperty(_, name, propertyKey, expression) =>
        val needsExclusiveLock =
          internal.expressions.Expression.hasPropertyReadDependency(name, expression, propertyKey)
        SetPipe(
          source,
          SlottedSetRelationshipPropertyOperation(
            slots(name).slot,
            LazyPropertyKey(propertyKey),
            convertExpressions(expression),
            needsExclusiveLock
          )
        )(id = id)

      case SetRelationshipProperties(_, name, items) =>
        val needsExclusiveLock = items.exists {
          case (p, e) => internal.expressions.Expression.hasPropertyReadDependency(name, e, p)
        }
        val (keys, values) = compilePropertyExpressions(id, items)
        SetPipe(
          source,
          SlottedSetRelationshipPropertiesOperation(slots(name).slot, keys, values, needsExclusiveLock)
        )(id =
          id
        )

      case SetRelationshipPropertiesFromMap(_, name, expression, removeOtherProps) =>
        val needsExclusiveLock =
          internal.expressions.Expression.mapExpressionHasPropertyReadDependency(name, expression)
        SetPipe(
          source,
          SlottedSetRelationshipPropertyFromMapOperation(
            slots(name).slot,
            convertExpressions(expression),
            removeOtherProps,
            needsExclusiveLock
          )
        )(id = id)

      case EmptyResult(_) =>
        EmptyResultPipe(source)(id)

      case UnwindCollection(_, maybeName, expression) =>
        val maybeOffset = maybeName.map(name => slots.refOffset(name))
        UnwindSlottedPipe(source, convertExpressions(expression), maybeOffset, slots)(id)

      // Note: this plan shouldn't really be used here, but having it mapped here helps
      //      fallback and makes testing easier
      case PartitionedUnwindCollection(_, maybeName, expression) =>
        val maybeOffset = maybeName.map(name => slots.refOffset(name))
        UnwindSlottedPipe(source, convertExpressions(expression), maybeOffset, slots)(id)

      case Aggregation(_, groupingExpressions, aggregationExpression) =>
        val aggregation = aggregationExpression.map {
          case (key, expression) =>
            slots.refOffset(key) -> convertExpressions(expression).asInstanceOf[AggregationExpression]
        }

        val keys = groupingExpressions.keys.toArray

        val longSlotGroupingValues = keys.collect {
          case key if slots(key).isLongSlot =>
            groupingExpressions(key) match {
              case NodeFromSlot(offset, _)                               => offset
              case RelationshipFromSlot(offset, _)                       => offset
              case NullCheckVariable(_, NodeFromSlot(offset, _))         => offset
              case NullCheckVariable(_, RelationshipFromSlot(offset, _)) => offset
              case x => throw InternalException.internalError(
                  this.getClass.getSimpleName,
                  s"Cannot build slotted aggregation pipe. Unexpected grouping expression: $x"
                )
            }
        }

        val longSlotGroupingKeys: Array[Int] = keys.collect {
          case x if slots(x).isLongSlot => slots(x).offset
        }

        // Choose the right kind of aggregation table factory based on what grouping columns we have
        val tableFactory =
          if (groupingExpressions.isEmpty) {
            SlottedNonGroupingAggTable.Factory(slots, aggregation, physicalPlan.argumentSizes(plan.id))
          } else if (
            longSlotGroupingValues.length == groupingExpressions.size &&
            longSlotGroupingValues.length == longSlotGroupingKeys.length
          ) {
            // If we are able to use primitive for all incoming and outgoing grouping columns, we can use the more effective
            // Primitive table that leverages that the fact that grouping can be done a single array of longs
            SlottedPrimitiveGroupingAggTable.Factory(
              slots,
              longSlotGroupingValues,
              longSlotGroupingKeys,
              aggregation,
              physicalPlan.argumentSizes(plan.id)
            )
          } else {
            SlottedGroupingAggTable.Factory(
              slots,
              expressionConverters.toGroupingExpression(id, groupingExpressions, Seq.empty),
              aggregation,
              physicalPlan.argumentSizes(plan.id)
            )
          }

        EagerAggregationPipe(source, tableFactory)(id)

      case OrderedAggregation(_, groupingExpressions, aggregationExpression, orderToLeverage) =>
        val aggregation = aggregationExpression.map {
          case (key, expression) =>
            slots.refOffset(key) -> convertExpressions(expression).asInstanceOf[AggregationExpression]
        }

        val (orderedGroupingColumns, unorderedGroupingColumns) =
          partitionGroupingExpressions(expressionConverters, groupingExpressions, orderToLeverage, id)

        val tableFactory =
          if (unorderedGroupingColumns.isEmpty) {
            SlottedOrderedNonGroupingAggTable.Factory(
              slots,
              orderedGroupingColumns,
              aggregation,
              physicalPlan.argumentSizes(plan.id)
            )
          } else {
            SlottedOrderedGroupingAggTable.Factory(
              slots,
              orderedGroupingColumns,
              unorderedGroupingColumns,
              aggregation,
              physicalPlan.argumentSizes(plan.id)
            )
          }
        OrderedAggregationPipe(source, tableFactory)(id = id)

      case Distinct(_, groupingExpressions) =>
        val isTopLevel = physicalPlan.applyPlans.isInOutermostScope(plan)
        chooseDistinctPipe(groupingExpressions, Seq.empty, slots, source, id, isTopLevel)

      case OrderedDistinct(_, groupingExpressions, orderToLeverage) =>
        val isTopLevel = physicalPlan.applyPlans.isInOutermostScope(plan)
        chooseDistinctPipe(groupingExpressions, orderToLeverage, slots, source, id, isTopLevel)

      case Top(_, sortItems, _) if sortItems.isEmpty => source

      case Top(_, sortItems, SignedDecimalIntegerLiteral("1")) =>
        Top1Pipe(source, SlottedExecutionContextOrdering.asComparator(sortItems.map(translateColumnOrder(slots, _))))(
          id = id
        )

      case Top1WithTies(_, sortItems) =>
        Top1WithTiesPipe(
          source,
          SlottedExecutionContextOrdering.asComparator(sortItems.map(translateColumnOrder(slots, _)))
        )(id = id)

      case Top(_, sortItems, limit) =>
        TopNPipe(
          source,
          convertExpressions(limit),
          SlottedExecutionContextOrdering.asComparator(sortItems.map(translateColumnOrder(slots, _)))
        )(id = id)

      case PartialTop(_, _, stillToSortSuffix, _, _) if stillToSortSuffix.isEmpty => source

      case PartialTop(_, alreadySortedPrefix, stillToSortSuffix, SignedDecimalIntegerLiteral("1"), _) =>
        PartialTop1Pipe(
          source,
          SlottedExecutionContextOrdering.asComparator(alreadySortedPrefix.map(translateColumnOrder(slots, _)).toList),
          SlottedExecutionContextOrdering.asComparator(stillToSortSuffix.map(translateColumnOrder(slots, _)).toList)
        )(id = id)

      case PartialTop(_, alreadySortedPrefix, stillToSortSuffix, limit, skipSortingPrefixLength) =>
        PartialTopNPipe(
          source,
          convertExpressions(limit),
          skipSortingPrefixLength.map(convertExpressions),
          SlottedExecutionContextOrdering.asComparator(alreadySortedPrefix.map(translateColumnOrder(slots, _)).toList),
          SlottedExecutionContextOrdering.asComparator(stillToSortSuffix.map(translateColumnOrder(slots, _)).toList)
        )(id = id)

      // Pipes that do not themselves read/write slots should be fine to use the fallback (non-slot aware pipes)
      case _: Selection |
        _: Limit |
        _: ExhaustiveLimit |
        _: ErrorPlan |
        _: Skip |
        _: NonFuseable |
        _: PipelineBreaker |
        _: InjectCompilationError |
        _: Prober =>
        fallback.onOneChildPlan(plan, source)

      case Sort(_, sortItems) =>
        SortSlottedPipe(
          source,
          SlottedExecutionContextOrdering.asComparator(sortItems.map(translateColumnOrder(slots, _)))
        )(id = id)

      case PartialSort(_, alreadySortedPrefix, stillToSortSuffix, skipSortingPrefixLength) =>
        PartialSortPipe(
          source,
          SlottedExecutionContextOrdering.asComparator(alreadySortedPrefix.map(translateColumnOrder(slots, _))),
          SlottedExecutionContextOrdering.asComparator(stillToSortSuffix.map(translateColumnOrder(slots, _))),
          skipSortingPrefixLength.map(convertExpressions)
        )(id = id)

      case Eager(_, _) =>
        EagerSlottedPipe(source, slots)(id)

      case _: DeleteNode |
        _: DeleteRelationship |
        _: DeletePath |
        _: DeleteExpression |
        _: DetachDeleteNode |
        _: DetachDeletePath |
        _: DetachDeleteExpression =>
        fallback.onOneChildPlan(plan, source)

      case _: SetLabels |
        _: SetProperty |
        _: SetDynamicProperty |
        _: SetProperties |
        _: SetPropertiesFromMap |
        _: RemoveLabels =>
        fallback.onOneChildPlan(plan, source)

      case LoadCSV(_, url, variableName, format, fieldTerminator, legacyCsvQuoteEscaping, bufferSize) =>
        val lineVariableOffset = slots.refOffset(variableName)
        val metaDataOffset = slots.metaDataOffset(LOAD_CSV_METADATA_KEY)
        LoadCSVSlottedPipe(
          source,
          format,
          convertExpressions(url),
          lineVariableOffset,
          metaDataOffset,
          fieldTerminator,
          legacyCsvQuoteEscaping,
          bufferSize
        )(id)

      case _ =>
        fallback.onOneChildPlan(plan, source)
    }
    pipe.rowFactory = SlottedCypherRowFactory(slots, argumentSize)
    pipe
  }

  override def onTwoChildPlan(plan: LogicalPlan, lhs: Pipe, rhs: Pipe): Pipe = {

    val slotConfigs = physicalPlan.slotConfigurations
    val id = plan.id
    val convertExpressions = (e: internal.expressions.Expression) => expressionConverters.toCommandExpression(id, e)
    val slots = slotConfigs(id)
    // some plans (e.g. Apply) have no argument size attribute set
    val argumentSize = physicalPlan.argumentSizes.getOrElse(id, SlotConfiguration.Size.zero)

    val pipe = plan match {
      case Apply(_, _) =>
        ApplySlottedPipe(lhs, rhs)(id)

      case RollUpApply(_, rhsPlan, collectionName, identifierToCollect) =>
        val rhsSlots = slotConfigs(rhsPlan.id)
        val identifierToCollectExpression = createProjectionForVariable(rhsSlots, identifierToCollect)
        val collectionRefSlotOffset = slots.refOffset(collectionName)
        RollUpApplySlottedPipe(lhs, rhs, collectionRefSlotOffset, identifierToCollectExpression, slots)(id = id)

      case _: CartesianProduct =>
        val lhsPlan = plan.lhs.get
        val lhsSlots = slotConfigs(lhsPlan.id)

        // Verify the assumption that the only shared slots we have are arguments which are identical on both lhs and rhs.
        // This assumption enables us to use array copy within CartesianProductSlottedPipe.
        checkOnlyWhenAssertionsAreEnabled(verifyOnlyArgumentsAreSharedSlots(plan, physicalPlan))

        CartesianProductSlottedPipe(lhs, rhs, lhsSlots.numberOfLongs, lhsSlots.numberOfReferences, slots, argumentSize)(
          id
        )

      case joinPlan: NodeHashJoin =>
        val nodes = joinPlan.nodes.toArray // Make sure that leftNodes and rightNodes have the same order

        val lhsSlots = slotConfigs(joinPlan.left.id)
        val rhsSlots = slotConfigs(joinPlan.right.id)

        val leftNodes = KeyOffsets.create(lhsSlots, nodes)
        val rightNodes = KeyOffsets.create(rhsSlots, nodes)

        // Verify the assumption that the argument slots are the same on both sides
        checkOnlyWhenAssertionsAreEnabled(verifyArgumentsAreTheSameOnBothSides(plan, physicalPlan))
        val rhsSlotMappings = computeSlotMappings(rhsSlots, argumentSize, slots)

        if (leftNodes.isSingle) {
          NodeHashJoinSlottedSingleNodePipe(leftNodes.asSingle, rightNodes.asSingle, lhs, rhs, slots, rhsSlotMappings)(
            id
          )
        } else {
          NodeHashJoinSlottedPipe(leftNodes, rightNodes, lhs, rhs, slots, rhsSlotMappings)(id)
        }

      case ValueHashJoin(lhsPlan, rhsPlan, Equals(lhsAstExp, rhsAstExp)) =>
        val lhsCmdExp = convertExpressions(lhsAstExp)
        val rhsCmdExp = convertExpressions(rhsAstExp)
        val rhsSlots = slotConfigs(rhsPlan.id)

        // Verify the assumption that the only shared slots we have are arguments which are identical on both lhs and rhs.
        // This assumption enables us to use array copy within ValueHashJoin.
        checkOnlyWhenAssertionsAreEnabled(verifyArgumentsAreTheSameOnBothSides(plan, physicalPlan))
        val rhsSlotMappings = computeSlotMappings(rhsSlots, argumentSize, slots)

        ValueHashJoinSlottedPipe(lhsCmdExp, rhsCmdExp, lhs, rhs, slots, rhsSlotMappings)(id)

      case ConditionalApply(left, right, items) =>
        val (longIds, refIds) = items.partition(idName =>
          slots.getSlot(idName) match {
            case Some(_: LongSlot) => true
            case Some(_: RefSlot)  => false
            case _ => throw InternalException.internalError(
                this.getClass.getSimpleName,
                "We expect only an existing LongSlot or RefSlot here"
              )
          }
        )
        val longOffsets = longIds.map(e => slots.longOffset(e))
        val refOffsets = refIds.map(e => slots.refOffset(e))
        val nullableSlots = computeSlotsDifference(right.availableSymbols, left.availableSymbols, slots)
        ConditionalApplySlottedPipe(lhs, rhs, longOffsets.toArray, refOffsets.toArray, slots, nullableSlots)(id)

      case AntiConditionalApply(left, right, items) =>
        val (longIds, refIds) = items.partition(idName =>
          slots.getSlot(idName) match {
            case Some(_: LongSlot) => true
            case Some(_: RefSlot)  => false
            case _ => throw InternalException.internalError(
                this.getClass.getSimpleName,
                "We expect only an existing LongSlot or RefSlot here"
              )
          }
        )
        val longOffsets = longIds.map(e => slots.longOffset(e))
        val refOffsets = refIds.map(e => slots.refOffset(e))
        val nullableSlots = computeSlotsDifference(right.availableSymbols, left.availableSymbols, slots)
        AntiConditionalApplySlottedPipe(lhs, rhs, longOffsets.toArray, refOffsets.toArray, slots, nullableSlots)(id)

      case ForeachApply(_, _, variable, expression) =>
        val innerVariableSlot =
          slots.get(variable).map(_.slot).getOrElse(throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Foreach variable '$variable' has no slot"
          ))
        ForeachSlottedApplyPipe(lhs, rhs, innerVariableSlot, convertExpressions(expression))(id)

      case TransactionForeach(
          _,
          _,
          batchSize,
          TransactionConcurrency.Serial,
          onErrorBehaviour,
          maybeReportAs,
          _,
          _
        ) =>
        val retryPolicy =
          TransactionRetryPolicy.forRuntime(onErrorBehaviour, expressionConverters.toCommandExpression(id, _))
        TransactionForeachSlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, batchSize),
          onErrorBehaviour.recovery,
          maybeReportAs.map(v => slots(v).slot),
          retryPolicy
        )(id = id)

      case TransactionApply(
          lhsPlan,
          rhsPlan,
          batchSize,
          TransactionConcurrency.Serial,
          onErrorBehaviour,
          maybeReportAs,
          _,
          _
        ) =>
        val retryPolicy =
          TransactionRetryPolicy.forRuntime(onErrorBehaviour, expressionConverters.toCommandExpression(id, _))
        TransactionApplySlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, batchSize),
          onErrorBehaviour.recovery,
          (rhsPlan.availableSymbols.map(_.name) -- lhsPlan.availableSymbols.map(_.name)).map(n => slots(n).slot),
          maybeReportAs.map(n => slots(n).slot),
          argumentSize,
          retryPolicy
        )(id = id)

      case TransactionForeach(
          _,
          _,
          batchSize,
          TransactionConcurrency.Concurrent(maybeConcurrency),
          onErrorBehaviour,
          maybeReportAs,
          _,
          effectiveDisjointBy
        ) =>
        val retryPolicy =
          TransactionRetryPolicy.forRuntime(onErrorBehaviour, expressionConverters.toCommandExpression(id, _))
        ConcurrentTransactionForeachSlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, batchSize),
          maybeConcurrency.map(expressionConverters.toCommandExpression(id, _)),
          onErrorBehaviour.recovery,
          maybeReportAs.map(n => slots(n).slot),
          retryPolicy,
          effectiveDisjointBy.map(expressionConverters.toCommandExpression(id, _))
        )(id = id)

      case TransactionApply(
          lhsPlan,
          rhsPlan,
          batchSize,
          TransactionConcurrency.Concurrent(maybeConcurrency),
          onErrorBehaviour,
          maybeReportAs,
          _,
          effectiveDisjointBy
        ) =>
        val retryPolicy =
          TransactionRetryPolicy.forRuntime(onErrorBehaviour, expressionConverters.toCommandExpression(id, _))
        ConcurrentTransactionApplySlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, batchSize),
          maybeConcurrency.map(expressionConverters.toCommandExpression(id, _)),
          onErrorBehaviour.recovery,
          (rhsPlan.availableSymbols.map(_.name) -- lhsPlan.availableSymbols.map(_.name)).map(n => slots(n).slot),
          maybeReportAs.map(n => slots(n).slot),
          argumentSize,
          retryPolicy,
          effectiveDisjointBy.map(expressionConverters.toCommandExpression(id, _))
        )(id = id)

      case SelectOrSemiApply(_, _, expression) =>
        SelectOrSemiApplySlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, expression),
          negated = false,
          slots
        )(id)

      case SelectOrAntiSemiApply(_, _, expression) =>
        SelectOrSemiApplySlottedPipe(
          lhs,
          rhs,
          expressionConverters.toCommandExpression(id, expression),
          negated = true,
          slots
        )(id)

      case Union(_, _) =>
        val lhsSlots = slotConfigs(lhs.id)
        val rhsSlots = slotConfigs(rhs.id)
        UnionSlottedPipe(
          lhs,
          rhs,
          slots,
          SlottedPipeMapper.computeUnionRowMapping(lhsSlots, slots),
          SlottedPipeMapper.computeUnionRowMapping(rhsSlots, slots)
        )(id = id)

      case OrderedUnion(_, _, sortedColumns) =>
        val lhsSlots = slotConfigs(lhs.id)
        val rhsSlots = slotConfigs(rhs.id)
        OrderedUnionSlottedPipe(
          lhs,
          rhs,
          slots,
          SlottedPipeMapper.computeUnionRowMapping(lhsSlots, slots),
          SlottedPipeMapper.computeUnionRowMapping(rhsSlots, slots),
          SlottedExecutionContextOrdering.asComparator(sortedColumns.map(translateColumnOrder(slots, _)))
        )(id = id)

      case AssertSameRelationship(relationship, _, _) =>
        AssertSameRelationshipSlottedPipe(lhs, rhs, relationship.name, slots(relationship).slot)(id = id)

      case repeat @ RepeatAcyclic(
          _,
          _,
          repetition,
          start,
          end,
          innerStart,
          innerEnd,
          groupNodes,
          innerNodes,
          previouslyBoundNodes,
          previouslyBoundNodeGroups,
          groupRelationships,
          innerRelationships,
          previouslyBoundRelationships,
          previouslyBoundRelationshipGroups,
          reverseGroupVariableProjections,
          expansionMode,
          accumulators
        ) =>
        val nodeInScope = expansionMode match {
          case ExpandAll  => false
          case ExpandInto => true
        }
        val rhsSlots = slotConfigs(rhs.id)
        val lhsSlots = slotConfigs(lhs.id)

        RepeatSlottedPipe(
          lhs,
          rhs,
          repetition,
          slots(start).slot,
          slots(end).slot,
          rhsSlots.longOffset(innerStart),
          rhsSlots(innerEnd).slot,
          groupNodes.map(n => GroupSlot(rhsSlots(n.singleton).slot, slots(n.group).slot)).toArray,
          groupRelationships.map(r => GroupSlot(rhsSlots(r.singleton).slot, slots(r.group).slot)).toArray,
          AcyclicModeConstraint(
            rhsSlots.metaDataOffset(SlotAllocation.ACYCLIC_STATE_METADATA_KEY, id),
            innerRelationships.map(r => rhsSlots(r).slot).toArray,
            previouslyBoundRelationships.map(r => lhsSlots(r).slot).toArray,
            previouslyBoundRelationshipGroups.map(r => lhsSlots(r).slot).toArray,
            innerNodes.toArray.sortBy(repeat.orderInnerNode).map(n => rhsSlots(n).slot), // ensure node to skip is first
            previouslyBoundNodes.map(n => lhsSlots(n).slot).toArray,
            previouslyBoundNodeGroups.map(n => lhsSlots(n).slot).toArray
          ),
          slots,
          rhsSlots,
          argumentSize,
          reverseGroupVariableProjections,
          nodeInScope,
          accumulators.map(acc =>
            SlottedAllReduceAcc(
              expressionConverters.toCommandExpression(id, acc.initial),
              rhsSlots(acc.previous).slot,
              rhsSlots(acc.next).slot
            )
          ).toArray
        )(id = id)

      case RepeatTrail(
          _,
          _,
          repetition,
          start,
          end,
          innerStart,
          innerEnd,
          groupNodes,
          groupRelationships,
          innerRelationships,
          previouslyBoundRelationships,
          previouslyBoundRelationshipGroups,
          reverseGroupVariableProjections,
          expansionMode,
          accumulators
        ) =>
        val nodeInScope = expansionMode match {
          case ExpandAll  => false
          case ExpandInto => true
        }
        val rhsSlots = slotConfigs(rhs.id)
        val lhsSlots = slotConfigs(lhs.id)
        RepeatSlottedPipe(
          lhs,
          rhs,
          repetition,
          slots(start).slot,
          slots(end).slot,
          rhsSlots.longOffset(innerStart),
          rhsSlots(innerEnd).slot,
          groupNodes.map(n => GroupSlot(rhsSlots(n.singleton).slot, slots(n.group).slot)).toArray,
          groupRelationships.map(r => GroupSlot(rhsSlots(r.singleton).slot, slots(r.group).slot)).toArray,
          TrailModeConstraint(
            rhsSlots.metaDataOffset(SlotAllocation.TRAIL_STATE_METADATA_KEY, id),
            innerRelationships.map(r => rhsSlots(r).slot).toArray,
            previouslyBoundRelationships.map(r => lhsSlots(r).slot).toArray,
            previouslyBoundRelationshipGroups.map(r => lhsSlots(r).slot).toArray
          ),
          slots,
          rhsSlots,
          argumentSize,
          reverseGroupVariableProjections,
          nodeInScope,
          accumulators.map(acc =>
            SlottedAllReduceAcc(
              expressionConverters.toCommandExpression(id, acc.initial),
              rhsSlots(acc.previous).slot,
              rhsSlots(acc.next).slot
            )
          ).toArray
        )(id = id)

      case RepeatWalk(
          _,
          _,
          repetition,
          start,
          end,
          innerStart,
          innerEnd,
          groupNodes,
          groupRelationships,
          reverseGroupVariableProjections,
          _,
          expansionMode,
          accumulators
        ) =>
        val nodeInScope = expansionMode match {
          case ExpandAll  => false
          case ExpandInto => true
        }
        val rhsSlots = slotConfigs(rhs.id)
        RepeatSlottedPipe(
          lhs,
          rhs,
          repetition,
          slots(start).slot,
          slots(end).slot,
          rhsSlots.longOffset(innerStart),
          rhsSlots(innerEnd).slot,
          groupNodes.map(n => GroupSlot(rhsSlots(n.singleton).slot, slots(n.group).slot)).toArray,
          groupRelationships.map(r => GroupSlot(rhsSlots(r.singleton).slot, slots(r.group).slot)).toArray,
          WalkModeConstraint,
          slots,
          rhsSlots,
          argumentSize,
          reverseGroupVariableProjections,
          nodeInScope,
          accumulators.map(acc =>
            SlottedAllReduceAcc(
              expressionConverters.toCommandExpression(id, acc.initial),
              rhsSlots(acc.previous).slot,
              rhsSlots(acc.next).slot
            )
          ).toArray
        )(id = id)

      case _ =>
        fallback.onTwoChildPlan(plan, lhs, rhs)
    }
    pipe.rowFactory = SlottedCypherRowFactory(slots, argumentSize)
    pipe
  }

  private def chooseDistinctPipe(
    groupingExpressions: Map[LogicalVariable, internal.expressions.Expression],
    orderToLeverage: Seq[internal.expressions.Expression],
    slots: SlotConfiguration,
    source: Pipe,
    id: Id,
    isTopLevel: Boolean
  ): Pipe = {
    val convertExpressions = (e: internal.expressions.Expression) => expressionConverters.toCommandExpression(id, e)

    val runtimeProjections: Map[Slot, commands.expressions.Expression] = groupingExpressions.map {
      case (key, expression) =>
        slots(key).slot -> convertExpressions(expression)
    }

    val physicalDistinctOp = findDistinctPhysicalOp(groupingExpressions, orderToLeverage)

    physicalDistinctOp match {
      case DistinctAllPrimitive(offsets, orderedOffsets) if offsets.size == 1 && orderedOffsets.isEmpty =>
        val (toSlot, runtimeExpression) = runtimeProjections.head
        DistinctSlottedSinglePrimitivePipe(source, slots, toSlot, offsets.head, runtimeExpression)(id)

      case DistinctAllPrimitive(offsets, orderedOffsets) if offsets.size == 1 && orderedOffsets == offsets =>
        val (toSlot, runtimeExpression) = runtimeProjections.head
        OrderedDistinctSlottedSinglePrimitivePipe(source, slots, toSlot, offsets.head, runtimeExpression)(id)

      case DistinctAllPrimitive(offsets, orderedOffsets) =>
        if (orderToLeverage.isEmpty) {
          DistinctSlottedPrimitivePipe(
            source,
            slots,
            offsets.sorted.toArray,
            expressionConverters.toGroupingExpression(id, groupingExpressions, orderToLeverage)
          )(id)
        } else if (orderedOffsets == offsets) {
          AllOrderedDistinctSlottedPrimitivePipe(
            source,
            slots,
            offsets.sorted.toArray,
            expressionConverters.toGroupingExpression(id, groupingExpressions, orderToLeverage)
          )(id)
        } else {
          OrderedDistinctSlottedPrimitivePipe(
            source,
            slots,
            orderedOffsets.sorted.toArray,
            offsets.filterNot(orderedOffsets.contains(_)).sorted.toArray,
            expressionConverters.toGroupingExpression(id, groupingExpressions, orderToLeverage)
          )(id)
        }

      case DistinctWithReferences =>
        if (orderToLeverage.isEmpty) {
          DistinctSlottedPipe(
            source,
            slots,
            expressionConverters.toGroupingExpression(id, groupingExpressions, orderToLeverage),
            enableScopedHeapEstimatorCache = isTopLevel
          )(id)
        } else if (groupingExpressions.values.forall(orderToLeverage.contains)) {
          AllOrderedDistinctSlottedPipe(
            source,
            slots,
            expressionConverters.toGroupingExpression(id, groupingExpressions, orderToLeverage)
          )(id)
        } else {
          val (ordered, unordered) =
            partitionGroupingExpressions(expressionConverters, groupingExpressions, orderToLeverage, id)
          OrderedDistinctSlottedPipe(source, slots, ordered, unordered)(id)
        }
    }
  }

  // Verifies the assumption that all shared slots are arguments with slot offsets within the first argument size number of slots
  // and the number of shared slots are identical to the argument size.
  private def verifyOnlyArgumentsAreSharedSlots(plan: LogicalPlan, physicalPlan: PhysicalPlan): Boolean = {
    val argumentSize = physicalPlan.argumentSizes(plan.id)
    val lhsPlan = plan.lhs.get
    val rhsPlan = plan.rhs.get
    val lhsSlots = physicalPlan.slotConfigurations(lhsPlan.id)
    val rhsSlots = physicalPlan.slotConfigurations(rhsPlan.id)
    val (sharedLongSlots, sharedRefSlots) = rhsSlots.legacyView.iterableWithAliases
      .collect {
        case (VariableSlotKey(k), slots) if lhsSlots.contains(k) => slots
        case (key: CachedPropertySlotKey, slot) if slot.offset < argumentSize.nReferences && lhsSlots.contains(key) =>
          slot
        case (key: DuplicatedSlotKey, slot) if lhsSlots.contains(key)                                         => slot
        case (key: MetaDataSlotKey, slot) if slot.offset < argumentSize.nReferences && lhsSlots.contains(key) => slot
        case (key: ApplyPlanSlotKey, slot) if slot.offset < argumentSize.nLongs && lhsSlots.contains(key)     => slot
        case (key: OuterNestedApplyPlanSlotKey, slot)
          if slot.offset < argumentSize.nLongs && lhsSlots.contains(key) => slot
      }
      .toSeq
      .partition(_.isLongSlot)

    @nowarn("msg=return statement")
    def checkSharedSlots(slots: Seq[Slot], expectedSlots: Int): Boolean = {
      val sorted = slots.sortBy(_.offset)
      var prevOffset = -1
      var valid = true
      for (slot <- sorted if valid) {
        if (
          slot.offset == prevOffset || // if we have aliases for the same slot, we will get it again
          slot.offset == prevOffset + 1
        ) { // otherwise we expect the next shared slot to sit at the next offset
          prevOffset = slot.offset
        } else {
          valid = false
        }
      }
      valid && prevOffset + 1 == expectedSlots
    }

    val longSlotsOk = checkSharedSlots(sharedLongSlots, argumentSize.nLongs)
    val refSlotsOk = checkSharedSlots(sharedRefSlots, argumentSize.nReferences)

    if (!longSlotsOk || !refSlotsOk) {
      val longSlotsMessage =
        if (longSlotsOk) "" else s"#long arguments=${argumentSize.nLongs} shared long slots: $sharedLongSlots "
      val refSlotsMessage =
        if (refSlotsOk) "" else s"#ref arguments=${argumentSize.nReferences} shared ref slots: $sharedRefSlots "
      throw InternalException.internalError(
        this.getClass.getSimpleName,
        s"Unexpected slot configuration. Shared slots not only within argument size: $longSlotsMessage$refSlotsMessage"
      )
    }

    true
  }

  private def verifyArgumentsAreTheSameOnBothSides(plan: LogicalPlan, physicalPlan: PhysicalPlan): Boolean = {
    val argumentSize = physicalPlan.argumentSizes(plan.id)
    val lhsPlan = plan.lhs.get
    val rhsPlan = plan.rhs.get
    val lhsSlots = physicalPlan.slotConfigurations(lhsPlan.id)
    val rhsSlots = physicalPlan.slotConfigurations(rhsPlan.id)

    val lhsArgLongSlots = mutable.ArrayBuffer.empty[(String, Slot)]
    val lhsArgRefSlots = mutable.ArrayBuffer.empty[(String, Slot)]
    val rhsArgLongSlots = mutable.ArrayBuffer.empty[(String, Slot)]
    val rhsArgRefSlots = mutable.ArrayBuffer.empty[(String, Slot)]
    lhsSlots.legacyView.keyedSlots.foreach {
      case SlotWithKeyAndAliases(VariableSlotKey(key), slot, aliases) =>
        if (slot.isLongSlot && slot.offset < argumentSize.nLongs) {
          lhsArgLongSlots += (key -> slot)
          aliases.foreach(alias => lhsArgLongSlots += (alias -> slot))
        } else if (!slot.isLongSlot && slot.offset < argumentSize.nReferences) {
          lhsArgRefSlots += (key -> slot)
          aliases.foreach(alias => lhsArgRefSlots += (alias -> slot))
        }
      case SlotWithKeyAndAliases(CachedPropertySlotKey(key), slot, _) =>
        if (slot.offset < argumentSize.nReferences) {
          lhsArgRefSlots += (key.asCanonicalStringVal -> slot)
        }
      case SlotWithKeyAndAliases(key: MetaDataSlotKey, slot, _) =>
        if (slot.offset < argumentSize.nReferences) {
          lhsArgRefSlots += (key.toString -> slot)
        }
      case SlotWithKeyAndAliases(key: ApplyPlanSlotKey, _, _) =>
        throw InternalException.internalError(this.getClass.getSimpleName, s"Unexpected slot key $key")
      case SlotWithKeyAndAliases(key: OuterNestedApplyPlanSlotKey, _, _) =>
        throw InternalException.internalError(this.getClass.getSimpleName, s"Unexpected slot key $key")
      case SlotWithKeyAndAliases(key: DuplicatedSlotKey, slot, _) =>
        if (slot.isLongSlot && slot.offset < argumentSize.nLongs) {
          lhsArgLongSlots += (key.toString -> slot)
        } else if (!slot.isLongSlot && slot.offset < argumentSize.nReferences) {
          lhsArgRefSlots += (key.toString -> slot)
        }
    }
    rhsSlots.legacyView.keyedSlots.foreach {
      case SlotWithKeyAndAliases(VariableSlotKey(key), slot, aliases) =>
        if (slot.isLongSlot && slot.offset < argumentSize.nLongs) {
          rhsArgLongSlots += (key -> slot)
          aliases.foreach(alias => rhsArgLongSlots += (alias -> slot))
        } else if (!slot.isLongSlot && slot.offset < argumentSize.nReferences) {
          rhsArgRefSlots += (key -> slot)
          aliases.foreach(alias => rhsArgRefSlots += (alias -> slot))
        }
      case SlotWithKeyAndAliases(CachedPropertySlotKey(key), slot, _) =>
        if (slot.offset < argumentSize.nReferences) {
          rhsArgRefSlots += (key.asCanonicalStringVal -> slot)
        }
      case SlotWithKeyAndAliases(key: MetaDataSlotKey, slot, _) =>
        if (slot.offset < argumentSize.nReferences) {
          rhsArgRefSlots += (key.toString -> slot)
        }
      case SlotWithKeyAndAliases(key: ApplyPlanSlotKey, _, _) =>
        throw InternalException.internalError(this.getClass.getSimpleName, s"Unexpected slot key $key")
      case SlotWithKeyAndAliases(key: OuterNestedApplyPlanSlotKey, _, _) =>
        throw InternalException.internalError(this.getClass.getSimpleName, s"Unexpected slot key $key")
      case SlotWithKeyAndAliases(key: DuplicatedSlotKey, slot, _) =>
        if (slot.isLongSlot && slot.offset < argumentSize.nLongs) {
          lhsArgLongSlots += (key.toString -> slot)
        } else if (!slot.isLongSlot && slot.offset < argumentSize.nReferences) {
          lhsArgRefSlots += (key.toString -> slot)
        }
    }

    def sameSlotsInOrder(a: ArrayBuffer[(String, Slot)], b: ArrayBuffer[(String, Slot)]): Boolean =
      a.sortBy(_._1).zip(b.sortBy(_._1)) forall {
        case ((k1, slot1), (k2, slot2)) =>
          k1 == k2 && slot1.offset == slot2.offset && slot1.isTypeCompatibleWith(slot2)
      }

    val longSlotsOk = lhsArgLongSlots.size == rhsArgLongSlots.size && sameSlotsInOrder(lhsArgLongSlots, rhsArgLongSlots)
    val refSlotsOk = lhsArgRefSlots.size == rhsArgRefSlots.size && sameSlotsInOrder(lhsArgRefSlots, rhsArgRefSlots)

    if (!longSlotsOk || !refSlotsOk) {
      val longSlotsMessage =
        if (longSlotsOk) "" else s"#long arguments=${argumentSize.nLongs} lhs: $lhsArgLongSlots rhs: $rhsArgLongSlots "
      val refSlotsMessage =
        if (refSlotsOk) "" else s"#ref arguments=${argumentSize.nReferences} lhs: $lhsArgRefSlots rhs: $rhsArgRefSlots "
      throw InternalException.internalError(
        this.getClass.getSimpleName,
        s"Unexpected slot configuration. Arguments differ between lhs and rhs: $longSlotsMessage$refSlotsMessage"
      )
    }
    true
  }

  private def compilePropertyExpressions(
    id: Id,
    items: Seq[(PropertyKeyName, internal.expressions.Expression)]
  ): (Array[LazyPropertyKey], Array[Expression]) = {
    val size = items.size
    val keys = new Array[LazyPropertyKey](size)
    val values = new Array[Expression](size)
    items.zipWithIndex.foreach {
      case ((k, e), i) =>
        keys(i) = LazyPropertyKey(k)(semanticTable)
        values(i) = expressionConverters.toCommandExpression(id, e)
    }
    (keys, values)
  }
}

object SlottedPipeMapper {

  case class SlotMappings(
    slotMapping: Array[SlotMapping],
    cachedPropertyMappings: Array[(Int, Int)]
  )

  /** Computes slot mappings from one slot configuration to another
   *
   * Given the values:
   *                  0,    1, 2, 3, 4, 5, 6      0, 1,  2,  3,  4, 5
   *  fromSlots = [arg1, arg2, a, b, c]       [arg3, k, p1,  m, p2, d]
   *  toSlots =   [arg1, arg2, a, c, d, e, b] [arg3, k,  m, p1, p2]
   *  argumentSize.nLongs = 2
   *  argumentSize.nReferences = 1
   *
   * it produces the output:
   * SlotMapping:
   *  SlotMapping(fromOffset=2, toOffset=2, fromIsLongSlot=true, toIsLongSlot=true)
   *  SlotMapping(fromOffset=3, toOffset=6, fromIsLongSlot=true, toIsLongSlot=true)
   *  SlotMapping(fromOffset=4, toOffset=3, fromIsLongSlot=true, toIsLongSlot=true)
   *  SlotMapping(fromOffset=1, toOffset=1, fromIsLongSlot=false, toIsLongSlot=false)
   *  SlotMapping(fromOffset=3, toOffset=2, fromIsLongSlot=false, toIsLongSlot=false)
   *  SlotMapping(fromOffset=5, toOffset=4, fromIsLongSlot=false, toIsLongSlot=true)
   *
   * CachedPropertyMapping:
   *  (2 -> 3)
   *  (4 -> 4)
   *
   * */
  def computeSlotMappings(
    fromSlots: SlotConfiguration,
    argumentSize: SlotConfiguration.Size,
    toSlots: SlotConfiguration
  ): SlotMappings = {
    val slotMappings = collection.mutable.ArrayBuffer.newBuilder[SlotMapping]
    val cachedPropertyMappings = collection.mutable.ArrayBuffer.newBuilder[(Int, Int)]

    fromSlots.legacyView.keyedSlotsOrdered().foreach {
      case SlotWithKeyAndAliases(VariableSlotKey(key), fromSlot, _)
        if (fromSlot.isLongSlot && fromSlot.offset >= argumentSize.nLongs) || (!fromSlot.isLongSlot && fromSlot.offset >= argumentSize.nReferences) =>
        toSlots.get(key).foreach { toSlot =>
          slotMappings += SlotMapping(fromSlot.offset, toSlot.offset, fromSlot.isLongSlot, toSlot.isLongSlot)
        }
      case SlotWithKeyAndAliases(_: VariableSlotKey, _, _)             => // do nothing, part of arguments
      case SlotWithKeyAndAliases(_: ApplyPlanSlotKey, _, _)            => // do nothing, part of arguments
      case SlotWithKeyAndAliases(_: OuterNestedApplyPlanSlotKey, _, _) => // do nothing, part of arguments
      case SlotWithKeyAndAliases(_: DuplicatedSlotKey, _, _)           => // do nothing
      case SlotWithKeyAndAliases(CachedPropertySlotKey(cnp), _, _) =>
        val offset = fromSlots.cachedPropOffset(cnp)
        if (offset >= argumentSize.nReferences) {
          cachedPropertyMappings += offset -> toSlots.cachedPropOffset(cnp)
        }
      case SlotWithKeyAndAliases(key: MetaDataSlotKey, _, _) =>
        val fromOffset = fromSlots.metaDataOffset(key)
        if (fromOffset >= argumentSize.nReferences) {
          val toOffset = toSlots.metaDataOffset(key)
          slotMappings += SlotMapping(fromOffset, toOffset, fromIsLongSlot = false, toIsLongSlot = false)
        }

    }

    SlotMappings(slotMappings.result().toArray, cachedPropertyMappings.result().toArray)
  }

  /**
   * We use these objects to figure out:
   * a) can we use the primitive distinct pipe?
   * b) if we can, what offsets are interesting
   */
  sealed trait DistinctPhysicalOp {
    def addExpression(e: internal.expressions.Expression, ordered: Boolean): DistinctPhysicalOp
  }

  case class DistinctAllPrimitive(offsets: Seq[Int], orderedOffsets: Seq[Int]) extends DistinctPhysicalOp {

    override def addExpression(e: internal.expressions.Expression, ordered: Boolean): DistinctPhysicalOp = e match {
      case v: NodeFromSlot =>
        val oo = if (ordered) orderedOffsets :+ v.offset else orderedOffsets
        DistinctAllPrimitive(offsets :+ v.offset, oo)
      case v: RelationshipFromSlot =>
        val oo = if (ordered) orderedOffsets :+ v.offset else orderedOffsets
        DistinctAllPrimitive(offsets :+ v.offset, oo)
      case _ =>
        DistinctWithReferences
    }
  }

  case object DistinctWithReferences extends DistinctPhysicalOp {

    override def addExpression(e: internal.expressions.Expression, ordered: Boolean): DistinctPhysicalOp =
      DistinctWithReferences
  }

  def findDistinctPhysicalOp(
    groupingExpressions: Map[LogicalVariable, internal.expressions.Expression],
    orderToLeverage: Seq[internal.expressions.Expression]
  ): DistinctPhysicalOp = {
    groupingExpressions.foldLeft[DistinctPhysicalOp](DistinctAllPrimitive(Seq.empty, Seq.empty)) {
      case (acc: DistinctPhysicalOp, (_, expression)) =>
        acc.addExpression(expression, orderToLeverage.contains(expression))
    }
  }

  def createProjectionsForResult(
    columns: Seq[(LogicalVariable, Set[(LazyPropertyKey, Expression)])],
    slots: SlotConfiguration
  ): Seq[Expression] = {
    columns.map {
      case (v, cps) => createProjectionForVariable(slots, v, cps)._2
    }
  }

  private def createProjectionForVariable(
    slots: SlotConfiguration,
    variable: LogicalVariable,
    cachedProperties: Set[(LazyPropertyKey, Expression)] = Set.empty
  ): (String, Expression) = {
    val identifier = variable.name
    val slot = slots(identifier).slot
    identifier -> SlottedPipeMapper.projectSlotExpression(slot, cachedProperties)
  }

  private def projectSlotExpression(
    slot: Slot,
    cachedProperties: Set[(LazyPropertyKey, Expression)] = Set.empty
  ): commands.expressions.Expression = {
    def createNodeFromSlot(offset: Int) = {
      if (cachedProperties.nonEmpty) {
        slotted.expressions.ValuePopulatingNodeFromSlot(offset, cachedProperties.toArray)
      } else {
        slotted.expressions.NodeFromSlot(offset)
      }
    }
    def createRelationshipFromSlot(offset: Int) = {
      if (cachedProperties.nonEmpty) {
        slotted.expressions.ValuePopulatingRelationshipFromSlot(offset, cachedProperties.toArray)
      } else {
        slotted.expressions.RelationshipFromSlot(offset)
      }
    }

    slot match {
      case LongSlot(offset, false, CTNode) => createNodeFromSlot(offset)
      case LongSlot(offset, true, CTNode) =>
        slotted.expressions.NullCheck(offset, createNodeFromSlot(offset))
      case LongSlot(offset, false, CTRelationship) =>
        createRelationshipFromSlot(offset)
      case LongSlot(offset, true, CTRelationship) =>
        slotted.expressions.NullCheck(offset, createRelationshipFromSlot(offset))

      case RefSlot(offset, _, _) =>
        slotted.expressions.ReferenceFromSlot(offset)

      case _ =>
        throw InternalException.internalError(this.getClass.getSimpleName, s"Do not know how to project $slot")
    }
  }

  /**
   * A mapping from one input slot configuration to the output slot configuration that dictates what to copy in a Union.
   */
  sealed trait UnionSlotMapping
  case class CopyLongSlot(sourceOffset: Int, targetOffset: Int) extends UnionSlotMapping
  case class CopyRefSlot(sourceOffset: Int, targetOffset: Int) extends UnionSlotMapping
  case class CopyCachedProperty(sourceOffset: Int, targetOffset: Int) extends UnionSlotMapping
  case class ProjectLongToRefSlot(sourceSlot: LongSlot, targetOffset: Int) extends UnionSlotMapping

  /**
   * A [[UnionSlotMapping]] is a function that actually performs the copying.
   */
  trait RowMapping {
    def mapRows(incoming: ReadableRow, outgoing: CypherRow, state: QueryState): Unit
  }

  /**
   * compute mapping from incoming to outgoing pipeline, the slot order may differ
   * between the output and the input (lhs and rhs) and it may be the case that
   * we have a reference slot in the output but a long slot on one of the inputs,
   * e.g. MATCH (n) RETURN n UNION RETURN 42 AS n
   */
  def computeUnionSlotMappings(in: SlotConfiguration, out: SlotConfiguration): Iterable[UnionSlotMapping] = {
    in.legacyView.iterableWithAliases
      .flatMap {
        case (k: VariableSlotKey, inLongSlot: LongSlot) =>
          out.getSlot(k).map {
            case l: LongSlot => CopyLongSlot(inLongSlot.offset, l.offset)
            case r: RefSlot  => ProjectLongToRefSlot(inLongSlot, r.offset)
          }
        case (k: VariableSlotKey, inSlot: RefSlot) =>
          // This means out must be a ref slot as well, if it exists, otherwise slot allocation was wrong
          out.getSlot(k).map {
            case l: LongSlot =>
              throw new IllegalStateException(s"Expected Union output slot to be a refslot but was: $l")
            case r: RefSlot => CopyRefSlot(inSlot.offset, r.offset)
          }
        case (key: CachedPropertySlotKey, inRefSlot) =>
          out.getSlot(key).map {
            outRefSlot => CopyCachedProperty(inRefSlot.offset, outRefSlot.offset)
          }
        case (key: MetaDataSlotKey, inRefSlot) =>
          out.getSlot(key).map {
            outRefSlot => CopyRefSlot(inRefSlot.offset, outRefSlot.offset)
          }
        case (key: ApplyPlanSlotKey, slot) =>
          out.getSlot(key).map {
            outArgumentSlot => CopyLongSlot(slot.offset, outArgumentSlot.offset)
          }
        case (key: OuterNestedApplyPlanSlotKey, slot) =>
          out.get(key).map {
            outArgumentSlot => CopyLongSlot(slot.offset, outArgumentSlot.offset)
          }
        case (DuplicatedSlotKey(_, _), _) => None
      }
      .toSeq
  }

  /**
   * Compute the [[RowMapping]] from [[UnionSlotMapping]]s, which can be then applied to Rows at runtime.
   */
  def computeUnionRowMapping(
    in: SlotConfiguration,
    out: SlotConfiguration,
    longsToNull: Array[Int] = Array.empty,
    refsToNull: Array[Int] = Array.empty
  ): RowMapping = {
    val mappings = computeUnionSlotMappings(in, out)

    // Collect all 4 types of mappings
    case class ProjectExpressionToRefSlot(expression: Expression, targetOffset: Int)
    val copyLongSlots = mappings.collect { case c: CopyLongSlot => c }.toArray.sortBy(_.targetOffset)
    val copyRefSlots = mappings.collect { case c: CopyRefSlot => c }.toArray.sortBy(_.targetOffset)
    val copyCachedProperties = mappings.collect { case c: CopyCachedProperty => c }.toArray.sortBy(_.targetOffset)
    val projectExpressionToRefSlots = mappings.collect {
      case c: ProjectLongToRefSlot =>
        // Pre-compute projection expression
        val projectionExpression = projectSlotExpression(c.sourceSlot)
        ProjectExpressionToRefSlot(projectionExpression, c.targetOffset)
    }.toArray.sortBy(_.targetOffset)

    // Apply all transformations
    (in, out, state) => {
      var i = 0
      while (i < copyLongSlots.length) {
        val x = copyLongSlots(i)
        out.setLongAt(x.targetOffset, in.getLongAt(x.sourceOffset))
        i += 1
      }
      i = 0
      while (i < copyRefSlots.length) {
        val x = copyRefSlots(i)
        out.setRefAt(x.targetOffset, in.getRefAt(x.sourceOffset))
        i += 1
      }
      i = 0
      while (i < copyCachedProperties.length) {
        val x = copyCachedProperties(i)
        out.setCachedPropertyAt(x.targetOffset, in.getCachedPropertyAt(x.sourceOffset))
        i += 1
      }
      i = 0
      while (i < projectExpressionToRefSlots.length) {
        val x = projectExpressionToRefSlots(i)
        out.setRefAt(x.targetOffset, x.expression(in, state))
        i += 1
      }
      i = 0
      while (i < longsToNull.length) {
        out.setLongAt(longsToNull(i), StatementConstants.NO_SUCH_ENTITY)
        i += 1
      }
      i = 0
      while (i < refsToNull.length) {
        out.setRefAt(refsToNull(i), NO_VALUE)
        i += 1
      }
    }
  }

  /**
   * Translate a [[plans.ColumnOrder]] into a [[slotted.ColumnOrder]] where every row is expected to have the same slot configuration
   */
  def translateColumnOrder(slots: SlotConfiguration, s: plans.ColumnOrder): slotted.ColumnOrder = s match {
    case plans.Ascending(name) =>
      slots.getSlot(name) match {
        case Some(slot) => slotted.Ascending(slot)
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
    case plans.Descending(name) =>
      slots.getSlot(name) match {
        case Some(slot) => slotted.Descending(slot)
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
  }

  /**
   * Translate a [[plans.ColumnOrder]] into a [[slotted.ColumnOrder2]] where rows have different slot configurations depending
   * on which downstream they originate from (lhs or rhs).
   */
  def translateColumnOrder2(
    lhsSlots: SlotConfiguration,
    rhsSlots: SlotConfiguration,
    s: plans.ColumnOrder
  ): slotted.ColumnOrder2 = s match {
    case plans.Ascending(name) =>
      val lhsSlot = lhsSlots.getSlot(name) match {
        case Some(slot) => slot
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
      val rhsSlot = rhsSlots.getSlot(name) match {
        case Some(slot) => slot
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
      Ascending2(lhsSlot, rhsSlot)

    case plans.Descending(name) =>
      val lhsSlot = lhsSlots.getSlot(name) match {
        case Some(slot) => slot
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
      val rhsSlot = rhsSlots.getSlot(name) match {
        case Some(slot) => slot
        case None => throw InternalException.internalError(
            this.getClass.getSimpleName,
            s"Did not find `$name` in the pipeline information"
          )
      }
      Descending2(lhsSlot, rhsSlot)
  }

  def partitionGroupingExpressions(
    expressionConverters: ExpressionConverters,
    groupingExpressions: Map[LogicalVariable, internal.expressions.Expression],
    orderToLeverage: Seq[internal.expressions.Expression],
    id: Id
  ): (GroupingExpression, GroupingExpression) = {
    val (orderedGroupingExpressions, unorderedGroupingExpressions) = groupingExpressions.partition { case (_, v) =>
      orderToLeverage.contains(v)
    }
    val orderedGroupingColumns =
      expressionConverters.toGroupingExpression(id, orderedGroupingExpressions, orderToLeverage)
    val unorderedGroupingColumns =
      expressionConverters.toGroupingExpression(id, unorderedGroupingExpressions, orderToLeverage)
    (orderedGroupingColumns, unorderedGroupingColumns)
  }

  def computeSlotsDifference(
    left: Set[LogicalVariable],
    right: Set[LogicalVariable],
    slotConfiguration: SlotConfiguration
  ): Array[Slot] = {
    val leftSlots = left.map(slotConfiguration(_).slot)
    val rightSlots = right.map(slotConfiguration(_).slot)
    (leftSlots -- rightSlots).toArray
  }
}
