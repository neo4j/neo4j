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
package org.neo4j.cypher.internal.runtime.slotted.pipes

import org.neo4j.cypher.internal.physicalplanning.SlotConfigurationBuilder
import org.neo4j.cypher.internal.runtime.ClosingIterator
import org.neo4j.cypher.internal.runtime.CypherRow
import org.neo4j.cypher.internal.runtime.interpreted.QueryStateHelper
import org.neo4j.cypher.internal.runtime.interpreted.pipes.Pipe
import org.neo4j.cypher.internal.runtime.interpreted.pipes.QueryState
import org.neo4j.cypher.internal.runtime.slotted.SlottedRow
import org.neo4j.cypher.internal.runtime.slotted.expressions.NodeUniquenessExpression
import org.neo4j.cypher.internal.runtime.slotted.pipes.RepeatSlottedPipe.AcyclicModeConstraint
import org.neo4j.cypher.internal.util.Repetition
import org.neo4j.cypher.internal.util.UpperBound.Limited
import org.neo4j.cypher.internal.util.attribution.Id
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTNode
import org.neo4j.cypher.internal.util.symbols.CTRelationship
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite
import org.neo4j.values.AnyValue
import org.neo4j.values.storable.Values
import org.neo4j.values.virtual.VirtualValues

class RepeatSlottedPipeTest extends CypherFunSuite {

  test("acyclic repeat accepts a one-hop path from a reference slot") {
    repeatOneHop(start = "a", end = 2L, previouslyBound = Seq("a")) shouldBe List(2L)
  }

  test("acyclic repeat rejects a first hop to another previously bound node in a reference slot") {
    repeatOneHop(start = "b", end = 1L, previouslyBound = Seq("b", "a")) shouldBe empty
  }

  test("acyclic repeat checks a nullable bound node only when it has a value") {
    val bound = Seq("b", "a")
    repeatOneHop("b", 1L, bound, nullable = true) shouldBe empty
    repeatOneHop("b", 1L, bound, nullable = true, a = Values.NO_VALUE) shouldBe List(1L)
  }

  private def repeatOneHop(
    start: String,
    end: Long,
    previouslyBound: Seq[String],
    nullable: Boolean = false,
    a: AnyValue = VirtualValues.node(1L)
  ): List[Long] = {
    // a and b share offset 0 in different slot arrays.
    val lhsBuilder = SlotConfigurationBuilder.empty
      .newLong("b", nullable = false, CTNode)
      .newLong("end", nullable = false, CTNode)
      .newReference("a", nullable, CTAny)
    val rhsSlots = lhsBuilder.copy()
      .newLong("innerStart", nullable = false, CTNode)
      .newLong("innerEnd", nullable = false, CTNode)
      .newLong("r", nullable = false, CTRelationship)
      .newMetaData("acyclic")
      .build()
    val slots = lhsBuilder.build()
    val metadataOffset = rhsSlots.metaDataOffset("acyclic")

    val source = FakeSlottedPipe(
      Seq(Map("a" -> a, "b" -> 2L, "end" -> end)),
      slots
    )
    val uniqueNode = NodeUniquenessExpression(metadataOffset, rhsSlots("innerEnd").slot)
    val inner = new Pipe {
      override val id: Id = Id.INVALID_ID

      override protected def internalCreateResults(state: QueryState): ClosingIterator[CypherRow] = {
        val row = SlottedRow(rhsSlots)
        row.copyFrom(state.initialContext.get, rhsSlots.numberOfLongs, rhsSlots.numberOfReferences)
        row.setLongAt(rhsSlots("r").offset, 10L)
        row.setLongAt(rhsSlots("innerEnd").offset, end)
        if (uniqueNode(row, state) == Values.TRUE) ClosingIterator.single(row)
        else ClosingIterator.empty
      }
    }

    val pipe = RepeatSlottedPipe(
      source = source,
      inner = inner,
      repetition = Repetition(1, Limited(1)),
      startSlot = slots(start).slot,
      endSlot = slots("end").slot,
      innerStartOffset = rhsSlots("innerStart").offset,
      innerEndSlot = rhsSlots("innerEnd").slot,
      groupNodes = Array.empty,
      groupRelationships = Array.empty,
      uniquenessConstraint = AcyclicModeConstraint(
        acyclicStateMetadataSlot = metadataOffset,
        innerRelationships = Array(rhsSlots("r").slot),
        previouslyBoundRelationships = Array.empty,
        previouslyBoundRelationshipGroups = Array.empty,
        innerNodes = Array(rhsSlots("innerStart").slot, rhsSlots("innerEnd").slot),
        previouslyBoundNodes = previouslyBound.map(name => slots(name).slot).toArray,
        previouslyBoundNodeGroups = Array.empty
      ),
      slots = slots,
      rhsSlots = rhsSlots,
      argumentSize = slots.size(),
      reverseGroupVariableProjections = false,
      nodeInScope = true,
      accumulatorMappings = Array.empty
    )()
    val result = pipe.createResults(QueryStateHelper.empty)
    try {
      result.map(_.getLongAt(slots("end").offset)).toList
    } finally {
      result.close()
    }
  }
}
