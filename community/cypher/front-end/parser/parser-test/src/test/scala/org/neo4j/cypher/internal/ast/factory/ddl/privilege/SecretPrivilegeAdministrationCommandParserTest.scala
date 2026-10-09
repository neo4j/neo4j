/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.cypher.internal.ast.factory.ddl.privilege

import org.neo4j.cypher.internal.ast.AccessSecretAction
import org.neo4j.cypher.internal.ast.AllExternalSecretManagementActions
import org.neo4j.cypher.internal.ast.AllSecretManagementActions
import org.neo4j.cypher.internal.ast.CreateSecretAction
import org.neo4j.cypher.internal.ast.DbmsAction
import org.neo4j.cypher.internal.ast.DropSecretAction
import org.neo4j.cypher.internal.ast.SecretAllQualifier
import org.neo4j.cypher.internal.ast.SecretQualifier
import org.neo4j.cypher.internal.ast.ShowExternalSecretAction
import org.neo4j.cypher.internal.ast.ShowSecretAction
import org.neo4j.cypher.internal.ast.Statements
import org.neo4j.cypher.internal.ast.WriteExternalSecretAction
import org.neo4j.cypher.internal.ast.factory.ddl.AdministrationAndSchemaCommandParserTestBase
import org.neo4j.cypher.internal.ast.prettifier.Prettifier.maybeImmutable
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class SecretPrivilegeAdministrationCommandParserTest extends AdministrationAndSchemaCommandParserTestBase {

  private val dbmsSecretPrivileges: Seq[(String, DbmsAction)] = Seq(
    ("CREATE SECRET", CreateSecretAction),
    ("DROP SECRET", DropSecretAction),
    ("SHOW SECRET", ShowSecretAction),
    ("SECRET MANAGEMENT", AllSecretManagementActions),
    ("EXTERNAL SECRET MANAGEMENT", AllExternalSecretManagementActions),
    ("SHOW EXTERNAL SECRET", ShowExternalSecretAction),
    ("WRITE EXTERNAL SECRET", WriteExternalSecretAction)
  )

  Seq[(String, String, dbmsPrivilegeFunc)](
    ("GRANT", "TO", grantDbmsPrivilege),
    ("DENY", "TO", denyDbmsPrivilege),
    ("REVOKE GRANT", "FROM", revokeGrantDbmsPrivilege),
    ("REVOKE DENY", "FROM", revokeDenyDbmsPrivilege),
    ("REVOKE", "FROM", revokeDbmsPrivilege)
  ).foreach {
    case (command: String, preposition: String, func: dbmsPrivilegeFunc) =>
      Seq[Immutable](true, false).foreach {
        immutable =>
          val immutableString = maybeImmutable(immutable)
          dbmsSecretPrivileges.foreach {
            case (privilege, action) =>
              test(s"$command$immutableString $privilege ON DBMS $preposition role") {
                parsesIn[Statements] {
                  case Cypher5 => _.withSyntaxErrorContaining(command)
                  case _       => _.toAst(Statements(Seq(func(action, Seq(literalRole), immutable)(pos))))
                }
              }
          }
      }
  }

  // ACCESS SECRET is resource-scoped: the qualifier names a secret in the system database, given as an
  // identifier or a parameter.
  Seq[(String, String, qualifiedDbmsPrivilegeFunc)](
    ("GRANT", "TO", grantQualifiedDbmsPrivilege),
    ("DENY", "TO", denyQualifiedDbmsPrivilege),
    ("REVOKE GRANT", "FROM", revokeGrantQualifiedDbmsPrivilege),
    ("REVOKE DENY", "FROM", revokeDenyQualifiedDbmsPrivilege),
    ("REVOKE", "FROM", revokeQualifiedDbmsPrivilege)
  ).foreach {
    case (command: String, preposition: String, func: qualifiedDbmsPrivilegeFunc) =>
      Seq[Immutable](true, false).foreach {
        immutable =>
          val immutableString = maybeImmutable(immutable)
          test(s"$command$immutableString ACCESS SECRET mySecret ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ =>
                _.toAst(Statements(Seq(func(
                  AccessSecretAction,
                  List(SecretQualifier(literalString("mySecret"))(pos)),
                  Seq(literalRole),
                  immutable
                )(pos))))
            }
          }

          test(s"""$command$immutableString ACCESS SECRET `A"B``C^*'` ON DBMS $preposition role""") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ =>
                _.toAst(Statements(Seq(func(
                  AccessSecretAction,
                  List(SecretQualifier(literalString("""A"B`C^*'"""))(pos)),
                  Seq(literalRole),
                  immutable
                )(pos))))
            }
          }

          test(s"$command$immutableString ACCESS SECRET * ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ =>
                _.toAst(Statements(Seq(func(
                  AccessSecretAction,
                  List(SecretAllQualifier()(pos)),
                  Seq(literalRole),
                  immutable
                )(pos))))
            }
          }

          test(s"$command$immutableString ACCESS SECRET $$foo ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ =>
                _.toAst(Statements(Seq(func(
                  AccessSecretAction,
                  List(SecretQualifier(paramFoo)(pos)),
                  Seq(literalRole),
                  immutable
                )(pos))))
            }
          }

          test(s"$command$immutableString ACCESS SECRET mySecretA, mySecretB ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ => _.withSyntaxErrorContaining(
                  s"Invalid input ',': expected 'ON DBMS'",
                  GqlStatusInfoCodes.STATUS_42I06,
                  "error: syntax error or access rule violation - invalid input. Invalid input ',', expected: 'ON DBMS'."
                )
            }
          }

          test(s"$command$immutableString ACCESS SECRET [mySecretA, mySecretB] ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ => _.withSyntaxErrorContaining(
                  s"Invalid input '[': expected a parameter, an identifier or '*'",
                  GqlStatusInfoCodes.STATUS_42I06,
                  "error: syntax error or access rule violation - invalid input. Invalid input '[', expected: a parameter, an identifier or '*'."
                )
            }
          }

          test(s"$command$immutableString ACCESS SECRET (mySecretA, mySecretB) ON DBMS $preposition role") {
            parsesIn[Statements] {
              case Cypher5 => _.withSyntaxErrorContaining(command)
              case _ => _.withSyntaxErrorContaining(
                  s"Invalid input '(': expected a parameter, an identifier or '*'",
                  GqlStatusInfoCodes.STATUS_42I06,
                  "error: syntax error or access rule violation - invalid input. Invalid input '(', expected: a parameter, an identifier or '*'."
                )

            }
          }
      }
  }
}
