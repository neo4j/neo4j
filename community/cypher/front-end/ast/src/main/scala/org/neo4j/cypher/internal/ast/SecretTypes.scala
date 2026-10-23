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
package org.neo4j.cypher.internal.ast

/**
 * The secret types accepted by `CREATE SECRET`, and the fields each type requires.
 * This is the single source of truth for the type/field mapping, shared with the runtime.
 */
sealed abstract class SecretType(val name: String, val fields: Seq[SecretFieldSpec] = Seq.empty) {

  // Everything downstream assumes that sensitive content exists only in the external secret provider and
  // reaches us solely as a reference: the security log and query log print field values verbatim, and
  // literals are stored in plaintext in the system database. A `Sensitive` field of kind `Value` would
  // break that silently, so reject it here - at the single place the table is defined - rather than
  // trusting every log call site to check.
  fields.foreach {
    case SecretFieldSpec(fieldName, SecretFieldKind.Value, SecretFieldSensitivity.Sensitive) =>
      throw new IllegalArgumentException(
        s"Secret type '$name': sensitive field '$fieldName' must be a reference to an external secret, not a literal value"
      )
    case _ => ()
  }

  override def toString: String = name
}

object SecretType {

  case object Aws extends SecretType(
        "aws",
        Seq(
          SecretFieldSpec("access_key_id", SecretFieldKind.Reference, SecretFieldSensitivity.NonSensitive),
          SecretFieldSpec("secret_access_key", SecretFieldKind.Reference, SecretFieldSensitivity.Sensitive)
        )
      )

  case object Gcp extends SecretType(
        "gcp",
        Seq(
          SecretFieldSpec("project_id", SecretFieldKind.Value, SecretFieldSensitivity.NonSensitive),
          SecretFieldSpec("service_account_key", SecretFieldKind.Reference, SecretFieldSensitivity.Sensitive)
        )
      )

  case object Azure extends SecretType(
        "azure",
        Seq(
          SecretFieldSpec("tenant_id", SecretFieldKind.Value, SecretFieldSensitivity.NonSensitive),
          SecretFieldSpec("client_id", SecretFieldKind.Value, SecretFieldSensitivity.NonSensitive),
          SecretFieldSpec("client_secret", SecretFieldKind.Reference, SecretFieldSensitivity.Sensitive)
        )
      )

  case object Basic extends SecretType(
        "basic",
        Seq(
          SecretFieldSpec("username", SecretFieldKind.Value, SecretFieldSensitivity.NonSensitive),
          SecretFieldSpec("password", SecretFieldKind.Reference, SecretFieldSensitivity.Sensitive)
        )
      )

  case object StringType extends SecretType(
        "string",
        Seq(SecretFieldSpec("secret_string", SecretFieldKind.Reference, SecretFieldSensitivity.Sensitive))
      )

  val values: Seq[SecretType] = Seq(Aws, Gcp, Azure, Basic, StringType)

  def fromName(name: String): Option[SecretType] = values.find(_.name.equalsIgnoreCase(name))

  /** The canonical spelling of the type name, matching case insensitively; unknown names are returned unchanged. */
  def canonicalName(name: String): String = fromName(name).map(_.name).getOrElse(name)

  /** The canonical spelling of a field of the given type, matching case insensitively; unknown fields are returned unchanged. */
  def canonicalFieldName(secretTypeName: String, fieldName: String): String =
    fromName(
      secretTypeName
    ).flatMap(t => t.fields.find(_.name.equalsIgnoreCase(fieldName))).map(_.name).getOrElse(fieldName)
}

/**
 * Whether a secret field is given as a literal value or as a reference to an external secret.
 */
sealed trait SecretFieldKind

object SecretFieldKind {
  case object Value extends SecretFieldKind
  case object Reference extends SecretFieldKind
}

/**
 * Whether the content a field stands for may be shown: for a [[SecretFieldKind.Value]] that is the literal stored
 * in the system database, for a [[SecretFieldKind.Reference]] it is whatever the external secret holds. A sensitive
 * field must never be written to logs, error messages or query output - this is what the resolution layer consults
 * so it does not echo a resolved value back to the caller.
 */
sealed trait SecretFieldSensitivity

object SecretFieldSensitivity {
  case object Sensitive extends SecretFieldSensitivity
  case object NonSensitive extends SecretFieldSensitivity
}

final case class SecretFieldSpec(name: String, kind: SecretFieldKind, sensitivity: SecretFieldSensitivity)
