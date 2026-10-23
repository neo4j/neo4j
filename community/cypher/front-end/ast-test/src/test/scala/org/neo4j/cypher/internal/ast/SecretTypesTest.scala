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

import org.neo4j.cypher.internal.ast.SecretFieldKind.Reference
import org.neo4j.cypher.internal.ast.SecretFieldKind.Value
import org.neo4j.cypher.internal.ast.SecretFieldSensitivity.NonSensitive
import org.neo4j.cypher.internal.ast.SecretFieldSensitivity.Sensitive
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class SecretTypesTest extends CypherFunSuite {

  // Pinned because the classification decides what the resolution layer may write to logs and error messages,
  // and nothing else would catch an accidental change to it.
  test("should classify every field of every secret type") {
    SecretType.values.map(t => t.name -> t.fields.map(f => (f.name, f.kind, f.sensitivity))).toMap shouldBe Map(
      "aws" -> Seq(
        ("access_key_id", Reference, NonSensitive),
        ("secret_access_key", Reference, Sensitive)
      ),
      "gcp" -> Seq(
        ("project_id", Value, NonSensitive),
        ("service_account_key", Reference, Sensitive)
      ),
      "azure" -> Seq(
        ("tenant_id", Value, NonSensitive),
        ("client_id", Value, NonSensitive),
        ("client_secret", Reference, Sensitive)
      ),
      "basic" -> Seq(
        ("username", Value, NonSensitive),
        ("password", Reference, Sensitive)
      ),
      "string" -> Seq(
        ("secret_string", Reference, Sensitive)
      )
    )
  }

  test("should resolve secret types case insensitively") {
    SecretType.fromName("AWS") shouldBe Some(SecretType.Aws)
    SecretType.fromName("aws") shouldBe Some(SecretType.Aws)
    SecretType.fromName("nosuchtype") shouldBe None
  }

  test("should resolve secret field names case insensitively to the canonical spelling") {
    SecretType.canonicalFieldName("aws", "ACCESS_KEY_ID") shouldBe "access_key_id"
    SecretType.canonicalFieldName("AWS", "access_key_id") shouldBe "access_key_id"
    // unknown fields and unknown types are returned unchanged
    SecretType.canonicalFieldName("aws", "No_Such_Field") shouldBe "No_Such_Field"
    SecretType.canonicalFieldName("No_Such_Type", "access_key_id") shouldBe "access_key_id"
  }

  test("should resolve secret type names case insensitively to the canonical spelling") {
    SecretType.canonicalName("AWS") shouldBe "aws"
    SecretType.canonicalName("aws") shouldBe "aws"
    SecretType.canonicalName("No_Such_Field") shouldBe "No_Such_Field"
  }
}
