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

import org.neo4j.configuration.Config
import org.neo4j.cypher.internal.AdministrationCommandRuntime.getPasswordExpression
import org.neo4j.cypher.internal.AdministrationCommandRuntime.getValidPasswordParameter
import org.neo4j.cypher.internal.AdministrationCommandRuntime.internalKey
import org.neo4j.cypher.internal.AdministrationCommandRuntime.validateStringParameterType
import org.neo4j.cypher.internal.ExecutionEngine
import org.neo4j.cypher.internal.ExecutionPlan
import org.neo4j.cypher.internal.expressions
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.procs.Continue
import org.neo4j.cypher.internal.procs.InitAndFinallyFunctions
import org.neo4j.cypher.internal.procs.NonTransactionalUpdatingSystemCommandExecutionPlan
import org.neo4j.cypher.internal.procs.ParameterTransformer
import org.neo4j.cypher.internal.procs.QueryHandler
import org.neo4j.cypher.internal.procs.ThrowException
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.USER
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.USER_CREDENTIALS_EXPIRED_PROPERTY
import org.neo4j.dbms.systemgraph.SecurityGraphDbmsModel.USER_CREDENTIALS_PROPERTY
import org.neo4j.exceptions.CypherExecutionException
import org.neo4j.exceptions.DatabaseAdministrationOnFollowerException
import org.neo4j.exceptions.InternalException
import org.neo4j.exceptions.InvalidArgumentException
import org.neo4j.exceptions.Neo4jException
import org.neo4j.exceptions.SecurityAdministrationException
import org.neo4j.internal.helpers.NameUtil.escapeBackticks
import org.neo4j.internal.kernel.api.security.AbstractSecurityLog
import org.neo4j.internal.kernel.api.security.SecurityAuthorizationHandler
import org.neo4j.internal.kernel.api.security.SecurityExceptionLogger
import org.neo4j.kernel.api.exceptions.Status
import org.neo4j.kernel.api.exceptions.Status.HasStatus
import org.neo4j.server.security.SecureHasher
import org.neo4j.server.security.SystemGraphCredential
import org.neo4j.values.storable.ByteArray
import org.neo4j.values.storable.NoValue
import org.neo4j.values.storable.TextValue
import org.neo4j.values.storable.Value
import org.neo4j.values.storable.Values
import org.neo4j.values.virtual.MapValue
import org.neo4j.values.virtual.VirtualValues

case class SetOwnPasswordExecutionPlanner(
  normalExecutionEngine: ExecutionEngine,
  securityAuthorizationHandler: SecurityAuthorizationHandler,
  config: Config,
  securityLog: AbstractSecurityLog
) {
  private val secureHasher = new SecureHasher

  def planSetOwnPassword(
    newPassword: Expression,
    currentPassword: Expression,
    sourcePlan: Option[ExecutionPlan]
  ): ExecutionPlan = {
    val usernameKey = internalKey("username")
    val (currentKeyBytes, currentValueBytes, currentConverterBytes) = getPasswordFieldsCurrent(currentPassword)
    val newPw =
      getPasswordExpression(newPassword, isEncryptedPassword = false, Array(usernameKey, currentKeyBytes))(config)
    def currentUser(p: MapValue): String = p.get(usernameKey).asInstanceOf[TextValue].stringValue()
    val query =
      s"""MATCH (user:$USER {name: $$`$usernameKey`})
         |WITH user, user.$USER_CREDENTIALS_PROPERTY AS oldCredentials
         |SET user.$USER_CREDENTIALS_PROPERTY = $$`${escapeBackticks(newPw.key)}`
         |SET user.$USER_CREDENTIALS_EXPIRED_PROPERTY = false
         |RETURN oldCredentials""".stripMargin

    val exceptionLogger = new SecurityExceptionLogger(securityLog)
    NonTransactionalUpdatingSystemCommandExecutionPlan(
      "AlterCurrentUserSetPassword",
      normalExecutionEngine,
      securityAuthorizationHandler,
      query,
      VirtualValues.map(
        Array(newPw.key, newPw.bytesKey, currentKeyBytes),
        Array(newPw.value, newPw.bytesValue, currentValueBytes)
      ),
      QueryHandler
        .handleError {
          case (error: HasStatus, p) if error.status() == Status.Cluster.NotALeader =>
            DatabaseAdministrationOnFollowerException.notALeader(
              "ALTER CURRENT USER SET PASSWORD",
              s"User '${currentUser(p)}' failed to alter their own password",
              error
            )
          case (error: Neo4jException, _) => error
          case (error, p) =>
            exceptionLogger.logAndGet(CypherExecutionException.alterOwnPassword(currentUser(p), error))
        }
        .handleResult((_, value, p) => {
          if (value.isInstanceOf[NoValue]) {
            ThrowException(
              exceptionLogger.logAndGet(InvalidArgumentException.invalidCredentialsDuringAlterPassword(currentUser(p)))
            )
          }
          val oldCredentials =
            SystemGraphCredential.deserialize(value.asInstanceOf[TextValue].stringValue(), secureHasher)
          val newValue = p.get(newPw.bytesKey).asInstanceOf[ByteArray].asObject()
          val currentValue = p.get(currentKeyBytes).asInstanceOf[ByteArray].asObject()
          if (!oldCredentials.matchesPassword(currentValue)) {
            ThrowException(
              exceptionLogger.logAndGet(InvalidArgumentException.invalidCredentialsDuringAlterPassword(currentUser(p)))
            )
          } else if (oldCredentials.matchesPassword(newValue))
            ThrowException(exceptionLogger.logAndGet(InvalidArgumentException.oldPasswordEqualsNew(
              currentUser(p),
              true
            )))
          else
            Continue
        })
        .handleNoResult(p => {
          if (
            currentUser(p).isEmpty
          ) // This is true if the securityContext is AUTH_DISABLED (both for community and enterprise)
            Some(ThrowException(SecurityAdministrationException.unsupportedWithAuthDisabled(
              "ALTER CURRENT USER SET PASSWORD",
              "User failed to alter their own password: Command not available with auth disabled."
            )))
          else // The 'current user' doesn't exist in the system graph
            Some(ThrowException(InternalException.internalError(
              this.getClass.getSimpleName,
              s"User '${currentUser(p)}' failed to alter their own password: User does not exist."
            )))
        }),
      checkCredentialsExpired = false,
      initAndFinally = InitAndFinallyFunctions(finallyFunction = p => {
        p.get(newPw.bytesKey).asInstanceOf[ByteArray].zero()
        p.get(currentKeyBytes).asInstanceOf[ByteArray].zero()
      }),
      parameterTransformer = ParameterTransformer((_, securityContext, _) =>
        VirtualValues.map(Array(usernameKey), Array(Values.utf8Value(securityContext.subject().executingUser())))
      )
        .convert((tx, m) => newPw.mapValueConverter(tx, currentConverterBytes(m))),
      source = sourcePlan
    )
  }

  private def getPasswordFieldsCurrent(password: expressions.Expression): (String, Value, MapValue => MapValue) = {
    password match {
      case parameterPassword: Parameter =>
        validateStringParameterType(parameterPassword)
        val passwordParameter = parameterPassword.name
        val renamedParameter = internalKey("current_password") + "_bytes"
        def convertPasswordParameters(params: MapValue): MapValue = {
          val encodedPassword = getValidPasswordParameter(params, passwordParameter)
          params.updatedWith(renamedParameter, Values.byteArray(encodedPassword))
        }
        (renamedParameter, Values.NO_VALUE, convertPasswordParameters)
      case _ => throw InternalException.internalError(
          this.getClass.getSimpleName,
          s"Internal error when processing password."
        )
    }
  }
}
