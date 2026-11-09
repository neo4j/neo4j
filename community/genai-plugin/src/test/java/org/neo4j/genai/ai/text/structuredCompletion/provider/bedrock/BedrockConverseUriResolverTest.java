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
package org.neo4j.genai.ai.text.structuredCompletion.provider.bedrock;

import java.net.URI;
import org.neo4j.genai.util.AbstractBedrockUriResolverTest;

class BedrockConverseUriResolverTest extends AbstractBedrockUriResolverTest {

    @Override
    protected URI resolve(String region) {
        var parameters = new BedrockConverse.Parameters();
        parameters.region = region;
        return new BedrockConverse.DefaultBaseUriResolver().apply(parameters);
    }
}
