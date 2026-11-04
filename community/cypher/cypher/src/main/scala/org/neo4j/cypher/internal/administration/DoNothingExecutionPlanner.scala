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
package org.neo4j.cypher.internal.administration

import org.neo4j.cypher.internal.AdministrationCommandRuntime.Show
import org.neo4j.cypher.internal.AdministrationCommandRuntime.Show.showDatabaseName
import org.neo4j.cypher.internal.AdministrationCommandRuntime.Show.showString
import org.neo4j.cypher.internal.AdministrationCommandRuntime.checkNamespaceExists
import org.neo4j.cypher.internal.AdministrationCommandRuntime.getDatabaseNameFields
import org.neo4j.cypher.internal.AdministrationCommandRuntime.getNameFields
import org.neo4j.cypher.internal.AdministrationCommandRuntime.internalKey
import org.neo4j.cypher.internal.AdministrationCommandRuntime.resolved_databaseName
import org.neo4j.cypher.internal.AdministrationCommandRuntime.resolved_databaseUuid
import org.neo4j.cypher.internal.AdministrationCommandRuntime.runtimeStringValue
import org.neo4j.cypher.internal.AdministrationCommandRuntimeContext
import org.neo4j.cypher.internal.ExecutionEngine
import org.neo4j.cypher.internal.ExecutionPlan
import org.neo4j.cypher.internal.ast.DatabaseName
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.logical.plans.AdministrationEntity
import org.neo4j.cypher.internal.logical.plans.AuthRuleEntity
import org.neo4j.cypher.internal.logical.plans.DatabaseTypeFilter
import org.neo4j.cypher.internal.logical.plans.NameValidator
import org.neo4j.cypher.internal.logical.plans.RoleEntity
import org.neo4j.cypher.internal.logical.plans.SecretEntity
import org.neo4j.cypher.internal.logical.plans.UserEntity
import org.neo4j.cypher.internal.procs.InitAndFinally
import org.neo4j.cypher.internal.procs.InitAndFinallyFunctions
import org.neo4j.cypher.internal.procs.NoInitAndFinally
import org.neo4j.cypher.internal.procs.ParameterTransformer
import org.neo4j.cypher.internal.procs.QueryHandler
import org.neo4j.cypher.internal.procs.ThrowException
import org.neo4j.cypher.internal.procs.UpdateContextParams
import org.neo4j.cypher.internal.procs.UpdatingSystemCommandExecutionPlan
import org.neo4j.dbms.systemgraph.SecretManagerSystemGraphDbmsModelConstants.SECRET
import org.neo4j.dbms.systemgraph.SecretManagerSystemGraphDbmsModelConstants.SECRET_NAME_PROPERTY
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.AUTH_RULE
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.AUTH_RULE_NAME_PROPERTY
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.ROLE
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.ROLE_NAME_PROPERTY
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.USER
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.USER_NAME_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.COMPOSITE_DATABASE
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DATABASE
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DATABASE_NAME
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DATABASE_NAME_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DATABASE_UUID_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DEFAULT_NAMESPACE
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.NAMESPACE_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.NAME_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.PRIMARY_PROPERTY
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.REMOTE_DATABASE
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.TARGETS
import org.neo4j.exceptions.CypherExecutionException
import org.neo4j.exceptions.DatabaseAdministrationOnFollowerException
import org.neo4j.exceptions.InternalException
import org.neo4j.internal.kernel.api.security.SecurityAuthorizationHandler
import org.neo4j.kernel.api.exceptions.Status
import org.neo4j.kernel.api.exceptions.Status.HasStatus
import org.neo4j.values.virtual.MapValue
import org.neo4j.values.virtual.VirtualValues

case class DoNothingExecutionPlanner(
  normalExecutionEngine: ExecutionEngine,
  securityAuthorizationHandler: SecurityAuthorizationHandler
) {

  def planDoNothingIfNotExists(
    command: String,
    entity: AdministrationEntity,
    name: Either[String, Parameter],
    valueMapper: String => String,
    operation: String,
    sourcePlan: Option[ExecutionPlan]
  ): ExecutionPlan = {
    val (label, namePropKey) = getLabelAndNamePropKey(entity)
    planDoNothing(
      "DoNothingIfNotExists",
      label,
      namePropKey,
      name,
      valueMapper,
      QueryHandler
        .ignoreNoResult()
        .handleError(handleErrorFn(command, operation, label, name)),
      sourcePlan,
      initAndFinally = secretNameValidation(entity, name)
    )
  }

  private def secretNameValidation(entity: AdministrationEntity, name: Either[String, Parameter]): InitAndFinally =
    entity match {
      case SecretEntity =>
        InitAndFinallyFunctions(initFunction =
          params => NameValidator.assertValidSecretName(runtimeStringValue(name, params))
        )
      case _ => NoInitAndFinally
    }

  def planDoNothingIfExists(
    command: String,
    entity: AdministrationEntity,
    name: Either[String, Parameter],
    valueMapper: String => String,
    sourcePlan: Option[ExecutionPlan]
  ): ExecutionPlan = {
    val (label, namePropKey) = getLabelAndNamePropKey(entity)
    planDoNothing(
      "DoNothingIfExists",
      label,
      namePropKey,
      name,
      valueMapper,
      QueryHandler
        .ignoreOnResult()
        .handleError(handleErrorFn(command, "create", label, name)),
      sourcePlan
    )
  }

  def planDoNothingIfDatabaseNotExists(
    command: String,
    name: DatabaseName,
    operation: String,
    sourcePlan: Option[ExecutionPlan],
    databaseTypeFilter: DatabaseTypeFilter,
    context: AdministrationCommandRuntimeContext
  ): ExecutionPlan = {
    planDoNothingDatabase(
      "DoNothingIfDatabaseNotExists",
      name,
      QueryHandler
        .ignoreNoResult()
        .handleError(handleErrorFn(command, operation, DATABASE, name)),
      sourcePlan,
      databaseTypeFilter,
      context
    )
  }

  def planDoNothingIfDatabaseNotExistsUpdateContext(
    command: String,
    name: DatabaseName,
    operation: String,
    sourcePlan: Option[ExecutionPlan],
    databaseTypeFilter: DatabaseTypeFilter,
    context: AdministrationCommandRuntimeContext
  ): ExecutionPlan = {
    val nameFields = getDatabaseNameFields("name", name)
    UpdatingSystemCommandExecutionPlan(
      "DoNothingIfDatabaseNotExists",
      normalExecutionEngine,
      securityAuthorizationHandler,
      // going from the DATABASE_NAME node to the DATABASE node is only possible when it's not a remote alias,
      // thus we needed to split up into this and the method above
      // since we need to save the database uuid for the wait part of the plan
      s"""
          CALL () {
            MATCH (dn:$DATABASE_NAME ${nameFields.asNodeFilter(context.runtimeContext.cypherVersion)}) RETURN dn
            UNION
            MATCH (dn:$DATABASE_NAME {$NAME_PROPERTY: $$`${nameFields.nameKey}`})
              WHERE dn.$NAMESPACE_PROPERTY IS NULL AND $$`${nameFields.namespaceKey}`='$DEFAULT_NAMESPACE' RETURN dn
          } WITH dn ${filterByDatabaseType(databaseTypeFilter)}
          MATCH (dn)-[:$TARGETS]->(d)
          RETURN d.$DATABASE_NAME_PROPERTY, d.$DATABASE_UUID_PROPERTY
        """.stripMargin,
      VirtualValues.map(
        nameFields.keys,
        nameFields.values
      ),
      QueryHandler
        .ignoreNoResult()
        .handleResult {
          case (0, value, _) =>
            UpdateContextParams(VirtualValues.map(Array(internalKey(resolved_databaseName)), Array(value)))
          case (1, value, _) =>
            UpdateContextParams(VirtualValues.map(Array(internalKey(resolved_databaseUuid)), Array(value)))
          case _ => ThrowException(CypherExecutionException.internalError(
              "DoNothingPlanner",
              "Unexpected column returned from internal query"
            ))
        }
        .handleError(handleErrorFn(command, operation, DATABASE, name)),
      sourcePlan,
      parameterTransformer =
        ParameterTransformer().convert(nameFields.nameConverter).validate(checkNamespaceExists(nameFields, context))
    )
  }

  def planDoNothingIfDatabaseExists(
    command: String,
    name: DatabaseName,
    sourcePlan: Option[ExecutionPlan],
    databaseTypeFilter: DatabaseTypeFilter,
    context: AdministrationCommandRuntimeContext
  ): ExecutionPlan =
    planDoNothingDatabase(
      "DoNothingIfDatabaseExists",
      name,
      QueryHandler
        .ignoreOnResult()
        .handleError(handleErrorFn(command, "create", DATABASE, name)),
      sourcePlan,
      databaseTypeFilter,
      context
    )

  private def planDoNothing(
    planName: String,
    label: String,
    namePropKey: String,
    name: Either[String, Parameter],
    valueMapper: String => String,
    queryHandler: QueryHandler,
    sourcePlan: Option[ExecutionPlan],
    initAndFinally: InitAndFinally = NoInitAndFinally
  ): ExecutionPlan = {
    val nameFields = getNameFields("name", name, valueMapper = valueMapper)
    UpdatingSystemCommandExecutionPlan(
      planName,
      normalExecutionEngine,
      securityAuthorizationHandler,
      s"""
         |MATCH (node:$label {$namePropKey: $$`${nameFields.nameKey}`})
         |RETURN node.$namePropKey AS name
        """.stripMargin,
      VirtualValues.map(Array(nameFields.nameKey), Array(nameFields.nameValue)),
      queryHandler,
      sourcePlan,
      initAndFinally = initAndFinally,
      parameterTransformer = ParameterTransformer().convert(nameFields.nameConverter)
    )
  }

  private def planDoNothingDatabase(
    planName: String,
    name: DatabaseName,
    queryHandler: QueryHandler,
    sourcePlan: Option[ExecutionPlan],
    databaseTypeFilter: DatabaseTypeFilter,
    context: AdministrationCommandRuntimeContext
  ) = {
    val nameFields = getDatabaseNameFields("name", name)
    UpdatingSystemCommandExecutionPlan(
      planName,
      normalExecutionEngine,
      securityAuthorizationHandler,
      // Need to be backward compatible to 4.4 here because the upgrade to 5.0 uses CREATE DATABASE IF NOT EXISTS
      s"""
          CALL () {
            MATCH (dn:$DATABASE_NAME ${nameFields.asNodeFilter(context.runtimeContext.cypherVersion)}) RETURN dn
            UNION
            MATCH (dn:$DATABASE_NAME {$NAME_PROPERTY: $$`${nameFields.nameKey}`})
              WHERE dn.$NAMESPACE_PROPERTY IS NULL AND $$`${nameFields.namespaceKey}`='$DEFAULT_NAMESPACE' RETURN dn
          } WITH dn ${filterByDatabaseType(databaseTypeFilter)} RETURN dn.$NAME_PROPERTY
        """.stripMargin,
      VirtualValues.map(
        nameFields.keys,
        nameFields.values
      ),
      queryHandler,
      sourcePlan,
      parameterTransformer =
        ParameterTransformer().convert(nameFields.nameConverter).validate(checkNamespaceExists(nameFields, context))
    )
  }

  private def handleErrorFn[T](
    command: String,
    operation: String,
    labelDescription: String,
    name: T
  )(implicit show: Show[T]): (Throwable, MapValue) => Throwable = {
    case (error: HasStatus, p) if error.status() == Status.Cluster.NotALeader =>
      DatabaseAdministrationOnFollowerException.notALeader(
        command,
        s"Failed to $operation the specified ${labelDescription.toLowerCase} '${show(name, p)}'",
        error
      )
    case (error, p) => InternalException.internalError(
        this.getClass.getSimpleName,
        s"Failed to $operation the specified ${labelDescription.toLowerCase} '${show(name, p)}'.",
        error
      ) // should not get here but need a default case
  }

  private def filterByDatabaseType(databaseTypeFilter: DatabaseTypeFilter) = databaseTypeFilter match {
    case DatabaseTypeFilter.All                  => ""
    case DatabaseTypeFilter.DatabaseOrLocalAlias => s"""WHERE NOT dn:$REMOTE_DATABASE"""
    case DatabaseTypeFilter.CompositeDatabase    => s"""WHERE EXISTS { (dn)-[:$TARGETS]->(d:$COMPOSITE_DATABASE) }"""
    case DatabaseTypeFilter.Alias                => s"""WHERE NOT dn.$PRIMARY_PROPERTY"""
  }

  private def getLabelAndNamePropKey(entity: AdministrationEntity): (String, String) = entity match {
    case UserEntity     => (USER, USER_NAME_PROPERTY)
    case RoleEntity     => (ROLE, ROLE_NAME_PROPERTY)
    case AuthRuleEntity => (AUTH_RULE, AUTH_RULE_NAME_PROPERTY)
    case SecretEntity   => (SECRET, SECRET_NAME_PROPERTY)
  }
}
