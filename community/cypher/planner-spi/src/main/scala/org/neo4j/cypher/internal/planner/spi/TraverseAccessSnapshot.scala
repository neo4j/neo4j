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

import org.neo4j.internal.kernel.api.security.AccessMode
import org.neo4j.internal.kernel.api.security.PropertyRule

/**
 * Details from the user's access mode that are needed during planning for a security-aware planner.
 * This is added to the cache-keys for the executable query cache and the logical plan cache,
 * since the query plan depends on these values.
 *
 * @param allowsTraverseAllLabels All labels are granted to traverse and none are denied
 * @param allowsTraverseAllRelTypes All types are granted to traverse and none are denied
 * @param grantedTraverseAllLabelsButMaybeDeniedSome All labels are granted to traverse (some might be denied, which will override the granted permission for those labels)
 * @param grantedTraverseAllRelTypesButMaybeDeniedSome All types are granted to traverse (some might be denied, which will override the granted permission for those types)
 * @param deniedTraverseAllLabels All labels are denied to traverse
 * @param deniedTraverseAllRelTypes All types are denied to traverse
 * @param grantedLabelsToTraverse The set of labels that are granted (by RBAC rules)
 * @param grantedRelTypesToTraverse The set of types that are granted (by RBAC rules)
 * @param deniedLabelsToTraverse The set of labels that are denied (by RBAC rules)
 * @param deniedRelTypesToTraverse The set of types that are denied (by RBAC rules)
 * @param grantedLabelsToTraversePBAC The labels and property rules that are granted by PBAC rules.
 *                                    The map consists of the set of PBAC property rules per node label id.
 *                                    Rules that apply to all nodes labels are stored under the key
 *                                    {@link org.neo4j.token.api.TokenConstants#NO_TOKEN},
 *                                    which is not a real node label id.
 * @param grantedRelTypesToTraversePBAC The types and property rules that are granted by PBAC rules.
 *                                      The map consists of the set of PBAC property rules per relationship type id.
 *                                      Rules that apply to all relationship types are stored under the key
 *                                      {@link org.neo4j.token.api.TokenConstants#NO_TOKEN},
 *                                      which is not a real relationship type id.
 * @param deniedLabelsToTraversePBAC The labels and property rules that are denied by PBAC rules
 * @param deniedRelTypesToTraversePBAC The types and property rules that are denied by PBAC rules
 * @param readablePbacNodeProperties Property identifiers among the label PBAC traverse rules whose properties the user has READ access for
 * @param readablePbacRelProperties Property identifiers among the relationship PBAC traverse rules whose properties the user has READ access for
 */
case class TraverseAccessSnapshot(
  allowsTraverseAllLabels: Boolean,
  allowsTraverseAllRelTypes: Boolean,
  grantedTraverseAllLabelsButMaybeDeniedSome: Boolean,
  grantedTraverseAllRelTypesButMaybeDeniedSome: Boolean,
  deniedTraverseAllLabels: Boolean,
  deniedTraverseAllRelTypes: Boolean,
  grantedLabelsToTraverse: Set[Int],
  grantedRelTypesToTraverse: Set[Int],
  deniedLabelsToTraverse: Set[Int],
  deniedRelTypesToTraverse: Set[Int],
  grantedLabelsToTraversePBAC: Map[Int, Set[PropertyRule]],
  grantedRelTypesToTraversePBAC: Map[Int, Set[PropertyRule]],
  deniedLabelsToTraversePBAC: Map[Int, Set[PropertyRule]],
  deniedRelTypesToTraversePBAC: Map[Int, Set[PropertyRule]],
  readablePbacNodeProperties: Set[Int],
  readablePbacRelProperties: Set[Int]
) {}

object TraverseAccessSnapshot {

  def apply(accessMode: AccessMode): TraverseAccessSnapshot = {
    val grantedLabelsToTraversePBAC = accessMode.grantedLabelsToTraversePBAC().toScala
    val deniedLabelsToTraversePBAC = accessMode.deniedLabelsToTraversePBAC().toScala
    val grantedTypesToTraversePBAC = accessMode.grantedTypesToTraversePBAC().toScala
    val deniedTypesToTraversePBAC = accessMode.deniedTypesToTraversePBAC().toScala
    TraverseAccessSnapshot(
      allowsTraverseAllLabels = accessMode.allowsTraverseAllLabels(),
      allowsTraverseAllRelTypes = accessMode.allowsTraverseAllRelTypes(),
      grantedTraverseAllLabelsButMaybeDeniedSome = accessMode.grantedTraverseAllLabelsButMaybeDeniedSome(),
      grantedTraverseAllRelTypesButMaybeDeniedSome = accessMode.grantedTraverseAllTypesButMaybeDeniedSome(),
      deniedTraverseAllLabels = accessMode.deniedTraverseAllLabels(),
      deniedTraverseAllRelTypes = accessMode.deniedTraverseAllTypes(),
      grantedLabelsToTraverse = accessMode.grantedLabelsToTraverse().toScala,
      grantedRelTypesToTraverse = accessMode.grantedTypesToTraverse().toScala,
      deniedLabelsToTraverse = accessMode.deniedLabelsToTraverse().toScala,
      deniedRelTypesToTraverse = accessMode.deniedTypesToTraverse().toScala,
      grantedLabelsToTraversePBAC = grantedLabelsToTraversePBAC,
      grantedRelTypesToTraversePBAC = grantedTypesToTraversePBAC,
      deniedLabelsToTraversePBAC = deniedLabelsToTraversePBAC,
      deniedRelTypesToTraversePBAC = deniedTypesToTraversePBAC,
      readablePbacNodeProperties = TraverseAccessSnapshot.readablePbacProperties(
        grantedLabelsToTraversePBAC,
        deniedLabelsToTraversePBAC,
        propertyId => accessMode.allowsReadPropertyAllLabels(propertyId)
      ),
      readablePbacRelProperties = TraverseAccessSnapshot.readablePbacProperties(
        grantedTypesToTraversePBAC,
        deniedTypesToTraversePBAC,
        propertyId => accessMode.allowsReadPropertyAllRelTypes(propertyId)
      )
    )
  }

  /**
   * The propertyIds from the given PBAC traverse rules (grant + deny) whose
   * property the user may READ, per {@code canRead}.
   */
  private def readablePbacProperties(
    grantedPBAC: Map[Int, Set[PropertyRule]],
    deniedPBAC: Map[Int, Set[PropertyRule]],
    canReadProperty: Int => Boolean
  ): Set[Int] = {
    def getProperties(m: Map[Int, Set[PropertyRule]]): Seq[Int] =
      m.flatMap(_._2.map(_.property())).toSeq

    (
      getProperties(grantedPBAC)
        ++ getProperties(deniedPBAC)
    ).filter(canReadProperty(_)).toSet
  }
}

/**
 * A traverse access snapshot where all traversals are denied
 */
object DenyAllTraverseAccessSnapshot extends TraverseAccessSnapshot(
      allowsTraverseAllLabels = false,
      allowsTraverseAllRelTypes = false,
      grantedTraverseAllLabelsButMaybeDeniedSome = false,
      grantedTraverseAllRelTypesButMaybeDeniedSome = false,
      deniedTraverseAllLabels = true,
      deniedTraverseAllRelTypes = true,
      grantedLabelsToTraverse = Set.empty,
      grantedRelTypesToTraverse = Set.empty,
      deniedLabelsToTraverse = Set.empty,
      deniedRelTypesToTraverse = Set.empty,
      grantedLabelsToTraversePBAC = Map.empty,
      grantedRelTypesToTraversePBAC = Map.empty,
      deniedLabelsToTraversePBAC = Map.empty,
      deniedRelTypesToTraversePBAC = Map.empty,
      readablePbacNodeProperties = Set.empty,
      readablePbacRelProperties = Set.empty
    ) {}

/**
 * A traverse access snapshot where all traversals are granted
 */
object GrantAllTraverseAccessSnapshot extends TraverseAccessSnapshot(
      allowsTraverseAllLabels = true,
      allowsTraverseAllRelTypes = true,
      grantedTraverseAllLabelsButMaybeDeniedSome = true,
      grantedTraverseAllRelTypesButMaybeDeniedSome = true,
      deniedTraverseAllLabels = false,
      deniedTraverseAllRelTypes = false,
      grantedLabelsToTraverse = Set.empty,
      grantedRelTypesToTraverse = Set.empty,
      deniedLabelsToTraverse = Set.empty,
      deniedRelTypesToTraverse = Set.empty,
      grantedLabelsToTraversePBAC = Map.empty,
      grantedRelTypesToTraversePBAC = Map.empty,
      deniedLabelsToTraversePBAC = Map.empty,
      deniedRelTypesToTraversePBAC = Map.empty,
      readablePbacNodeProperties = Set.empty,
      readablePbacRelProperties = Set.empty
    ) {}
