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
package org.neo4j.cypher

import org.neo4j.configuration.GraphDatabaseSettings.CypherVersion
import org.neo4j.configuration.GraphDatabaseSettings.default_language
import org.neo4j.exceptions.Neo4jException
import org.neo4j.gqlstatus.GqlStatusInfoCodes
import org.neo4j.graphdb.config.Setting

class CommunitySecretsAdministrationCommandAcceptanceTest extends CommunityAdministrationCommandAcceptanceTestBase {

  override def databaseConfig(): Map[Setting[?], Object] =
    super.databaseConfig() ++ Map(default_language -> CypherVersion.Cypher25)

  test("should not support CREATE SECRET in community") {
    val exception = the[Neo4jException] thrownBy {
      execute("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'ref'")
    }

    exception.getMessage should include(
      "The `CREATE SECRET` clause is not available in this implementation of Cypher due to lack of support for secret manager."
    )
    exception.gqlStatusObject().gqlStatus() should be(GqlStatusInfoCodes.STATUS_51N26.getStatusString)
    exception.gqlStatusObject().statusDescription() should be(
      "error: system configuration or operation exception - not supported in this version. The `CREATE SECRET` clause is not available. This implementation of Cypher does not support secret manager."
    )
  }

  test("should not support CREATE OR REPLACE SECRET in community") {
    val exception = the[Neo4jException] thrownBy {
      execute("CREATE OR REPLACE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'ref'")
    }

    exception.getMessage should include(
      "The `CREATE OR REPLACE SECRET` clause is not available in this implementation of Cypher due to lack of support for secret manager."
    )
    exception.gqlStatusObject().gqlStatus() should be(GqlStatusInfoCodes.STATUS_51N26.getStatusString)
    exception.gqlStatusObject().statusDescription() should be(
      "error: system configuration or operation exception - not supported in this version. The `CREATE OR REPLACE SECRET` clause is not available. This implementation of Cypher does not support secret manager."
    )
  }

  test("should not support DROP SECRET in community") {
    val exception = the[Neo4jException] thrownBy {
      execute("DROP SECRET foo")
    }

    exception.getMessage should include(
      "The `DROP SECRET` clause is not available in this implementation of Cypher due to lack of support for secret manager."
    )
    exception.gqlStatusObject().gqlStatus() should be(GqlStatusInfoCodes.STATUS_51N26.getStatusString)
    exception.gqlStatusObject().statusDescription() should be(
      "error: system configuration or operation exception - not supported in this version. The `DROP SECRET` clause is not available. This implementation of Cypher does not support secret manager."
    )
  }
}
