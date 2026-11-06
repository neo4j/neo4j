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
package org.neo4j.internal.blockformat;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.BlockTokenLengthValidator.GQL_COMPLIANT_TOKEN_MAX_LIMIT;
import static org.neo4j.internal.blockformat.BlockTokenLengthValidator.validateLength;
import static org.neo4j.kernel.KernelVersion.VERSION_BLOCKFORMAT_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_PARTITIONED_BLOCK_TOKENS;
import static org.neo4j.token.api.TokenType.LABEL;

import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.exceptions.schema.TokenLengthLimitExceededException;
import org.neo4j.io.pagecache.PageCache;

class BlockTokenLengthValidatorTest {
    @Test
    void shouldNotAllowTokensExceedingOnePageBeforeUpgrade() {
        String largeToken = "a".repeat(PageCache.PAGE_SIZE + 1);
        assertThatThrownBy(() -> validateLength(largeToken, LABEL, VERSION_BLOCKFORMAT_INTRODUCED))
                .isInstanceOf(TokenLengthLimitExceededException.class);
        assertThatCode(() -> validateLength(largeToken, LABEL, VERSION_PARTITIONED_BLOCK_TOKENS))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldBeGQLLengthCompliant() {
        String largeToken = "a".repeat(GQL_COMPLIANT_TOKEN_MAX_LIMIT);
        assertThatCode(() -> validateLength(largeToken, LABEL, VERSION_PARTITIONED_BLOCK_TOKENS))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> validateLength(largeToken + "a", LABEL, VERSION_PARTITIONED_BLOCK_TOKENS))
                .isInstanceOf(TokenLengthLimitExceededException.class);
    }

    @Test
    void shouldCount4BCharactersCorrectly() {
        String fourByteCharacter = "\uD83C\uDF83".repeat(GQL_COMPLIANT_TOKEN_MAX_LIMIT);
        assertThatCode(() -> validateLength(fourByteCharacter, LABEL, VERSION_PARTITIONED_BLOCK_TOKENS))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> validateLength(fourByteCharacter + "a", LABEL, VERSION_PARTITIONED_BLOCK_TOKENS))
                .isInstanceOf(TokenLengthLimitExceededException.class);
    }
}
