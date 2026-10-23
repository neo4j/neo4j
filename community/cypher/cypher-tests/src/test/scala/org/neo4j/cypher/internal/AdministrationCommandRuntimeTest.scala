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

package org.neo4j.cypher.internal;

import org.neo4j.cypher.CommunityCypherTestSuite
import org.neo4j.cypher.internal.ast.NamespacedName
import org.neo4j.cypher.internal.ast.ParameterName
import org.neo4j.cypher.internal.expressions.ExplicitParameter
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.symbols.CTInteger
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.test_helpers.GqlExceptionMatchers.gqlStatus
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModelConstants.DEFAULT_NAMESPACE
import org.neo4j.exceptions.ParameterWrongTypeException
import org.neo4j.gqlstatus.GqlStatusInfoCodes
import org.neo4j.values.storable.Values
import org.neo4j.values.virtual.VirtualValues;

class AdministrationCommandRuntimeTest extends CommunityCypherTestSuite {

  test("databaseNameFields should convert namespaced name to parameters") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      NamespacedName(List("a", "b"), Some("c"))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )
    databaseNameFields.values shouldBe Array(
      Values.stringValue("a.b"),
      Values.stringValue("c"),
      Values.stringValue("c.a.b"),
      Values.stringValue("c.`a.b`")
    )
  }

  test("databaseNameFields should convert default namespaced name to parameters") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      NamespacedName(List("a", "b"), None)(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )
    databaseNameFields.values shouldBe Array(
      Values.stringValue("a.b"),
      Values.stringValue(DEFAULT_NAMESPACE),
      Values.stringValue("a.b"),
      Values.stringValue("`a.b`")
    )
  }

  test("databaseNameFields should convert default namespaced name to parameters if it is specified explicitly") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      NamespacedName(List("a", "b"), Some(DEFAULT_NAMESPACE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )
    databaseNameFields.values shouldBe Array(
      Values.stringValue("a.b"),
      Values.stringValue(DEFAULT_NAMESPACE),
      Values.stringValue("a.b"),
      Values.stringValue("`a.b`")
    )
  }

  test("databaseNameFields should convert parameter to namespaced parameter") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      ParameterName(ExplicitParameter("param", CTString)(InputPosition.NONE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )

    val initialParams = VirtualValues.map(databaseNameFields.keys, databaseNameFields.values)
    val convertedParams =
      databaseNameFields.nameConverter(null, initialParams.updatedWith("param", Values.stringValue("a.b.c")))
    convertedParams.get("__internal_name") shouldBe Values.stringValue("b.c")
    convertedParams.get("__internal_name_namespace") shouldBe Values.stringValue("a")
    convertedParams.get("__internal_name_displayName") shouldBe Values.stringValue("a.b.c")
    convertedParams.get("__internal_name_quotedDisplayName") shouldBe Values.stringValue("a.`b.c`")
  }

  test("databaseNameFields should convert parameter to namespaced parameter when including backticks") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      ParameterName(ExplicitParameter("param", CTString)(InputPosition.NONE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )

    val initialParams = VirtualValues.map(databaseNameFields.keys, databaseNameFields.values)
    val convertedParams =
      databaseNameFields.nameConverter(null, initialParams.updatedWith("param", Values.stringValue("`a.b`.c")))
    convertedParams.get("__internal_name") shouldBe Values.stringValue("b`.c")
    convertedParams.get("__internal_name_namespace") shouldBe Values.stringValue("`a")
    convertedParams.get("__internal_name_displayName") shouldBe Values.stringValue("`a.b`.c")
    convertedParams.get("__internal_name_quotedDisplayName") shouldBe Values.stringValue("```a`.`b``.c`")
    // the quoted display name has escaped the backticks (and wrapped name and namespace in backticks)
  }

  test("databaseNameFields should convert parameter to default namespaced parameter") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      ParameterName(ExplicitParameter("param", CTString)(InputPosition.NONE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )

    val initialParams = VirtualValues.map(databaseNameFields.keys, databaseNameFields.values)
    val convertedParams =
      databaseNameFields.nameConverter(null, initialParams.updatedWith("param", Values.stringValue("a")))
    convertedParams.get("__internal_name") shouldBe Values.stringValue("a")
    convertedParams.get("__internal_name_namespace") shouldBe Values.stringValue(DEFAULT_NAMESPACE)
    convertedParams.get("__internal_name_displayName") shouldBe Values.stringValue("a")
    convertedParams.get("__internal_name_quotedDisplayName") shouldBe Values.stringValue("a")
  }

  test("databaseNameFields should convert parameter to default namespaced parameter if it is specified explicitly") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      ParameterName(ExplicitParameter("param", CTString)(InputPosition.NONE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )

    val initialParams = VirtualValues.map(databaseNameFields.keys, databaseNameFields.values)
    val convertedParams = databaseNameFields.nameConverter(
      null,
      initialParams.updatedWith("param", Values.stringValue(s"$DEFAULT_NAMESPACE.a"))
    )
    convertedParams.get("__internal_name") shouldBe Values.stringValue("a")
    convertedParams.get("__internal_name_namespace") shouldBe Values.stringValue(DEFAULT_NAMESPACE)
    convertedParams.get("__internal_name_displayName") shouldBe Values.stringValue("a")
    convertedParams.get("__internal_name_quotedDisplayName") shouldBe Values.stringValue("a")
  }

  test("databaseNameFields should fail convert parameter with incorrect type") {
    val databaseNameFields = AdministrationCommandRuntime.getDatabaseNameFields(
      "name",
      ParameterName(ExplicitParameter("param", CTInteger)(InputPosition.NONE))(InputPosition.NONE)
    )
    databaseNameFields.keys shouldBe Array(
      "__internal_name",
      "__internal_name_namespace",
      "__internal_name_displayName",
      "__internal_name_quotedDisplayName"
    )

    val e = the[ParameterWrongTypeException] thrownBy databaseNameFields.nameConverter(
      null,
      VirtualValues.map(Array("param"), Array(Values.intValue(42)))
    )

    e should have message "Expected parameter $param to have type String but was Int(42)"
    e should be(
      gqlStatus(
        GqlStatusInfoCodes.STATUS_42N51,
        "error: syntax error or access rule violation - invalid parameter. Invalid parameter $`param`."
      ).withCause(
        gqlStatus(
          GqlStatusInfoCodes.STATUS_22G03,
          "error: data exception - invalid value type"
        ).withCause(
          GqlStatusInfoCodes.STATUS_22N27,
          "error: data exception - invalid entity type. Invalid input '42' for $`param`. Expected to be STRING."
        )
      )
    )
  }

  test("ensureUniqueParamName should leave a name that does not collide untouched") {
    AdministrationCommandRuntime.ensureUniqueParamName(
      "__internal_password_hashed",
      Array("__internal_username", "__internal_uuid")
    ) shouldBe "__internal_password_hashed"
  }

  test("ensureUniqueParamName should append an underscore per colliding name") {
    AdministrationCommandRuntime.ensureUniqueParamName("key", Array("key")) shouldBe "key_"
    AdministrationCommandRuntime.ensureUniqueParamName("key", Array("key", "key_")) shouldBe "key__"
  }

  test("ensureUniqueParamName should resolve collisions regardless of the order given") {
    AdministrationCommandRuntime.ensureUniqueParamName("key", Array("key_", "key")) shouldBe "key__"
  }

  test("ensureUniqueParamName should ignore duplicate collisions") {
    AdministrationCommandRuntime.ensureUniqueParamName("key", Array("key", "key")) shouldBe "key_"
  }

}
