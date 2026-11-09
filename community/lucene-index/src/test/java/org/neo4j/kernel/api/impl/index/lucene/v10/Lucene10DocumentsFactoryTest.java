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
package org.neo4j.kernel.api.impl.index.lucene.v10;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocument;
import org.neo4j.kernel.api.impl.index.lucene.LuceneDocumentsFactory;
import org.neo4j.kernel.api.impl.schema.vector.Neo4jVectorSimilarityFunction;
import org.neo4j.kernel.api.impl.schema.vector.VectorDocumentStructure;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class Lucene10DocumentsFactoryTest {
    private static final Neo4jVectorSimilarityFunction SIMILARITY_FUNCTION = Neo4jVectorSimilarityFunction.EUCLIDEAN;

    private final VectorDocumentStructure documentStructure = mock(VectorDocumentStructure.class);

    {
        when(documentStructure.vectorValueKeyFor(anyInt())).thenReturn("vector");
    }

    @Test
    void exceptionShouldBeThrownWhenValueIsNull() {
        String methodName = "addIndexableFields";
        assertThatThrownBy(() -> Lucene10DocumentsFactory.addIndexableFields(null, -1, null, null))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid input for '" + methodName + "': the value parameter is null");
    }

    @Test
    void shouldCreateSingleDocumentForVectorRegardlessOfVersion() {
        LuceneDocumentsFactory documentsFactory = Lucene10DocumentsFactory.singleVector();

        LuceneDocument document = documentsFactory.createVectorDocument(
                documentStructure, 1L, SIMILARITY_FUNCTION, new Value[] {Values.float32Vector(1f, 2f, 3f)});

        assertThat(document).isInstanceOf(Lucene10Document.class);
    }

    @Test
    void shouldCreateDocumentBlockForListOfVectors() {
        LuceneDocumentsFactory documentsFactory = Lucene10DocumentsFactory.listOfVectors();

        LuceneDocument document =
                documentsFactory.createVectorDocument(documentStructure, 1L, SIMILARITY_FUNCTION, new Value[] {
                    Values.vectorArray(Values.float32Vector(1f, 2f, 3f), Values.float32Vector(4f, 5f, 6f))
                });

        assertThat(document).isInstanceOf(Lucene10DocumentBlock.class);
        assertThat(((Lucene10DocumentBlock) document).children).hasSize(2);
    }

    @Test
    void shouldCreateDocumentBlockForSingleVector() {
        LuceneDocumentsFactory documentsFactory = Lucene10DocumentsFactory.listOfVectors();

        LuceneDocument document = documentsFactory.createVectorDocument(
                documentStructure, 1L, SIMILARITY_FUNCTION, new Value[] {Values.float32Vector(1f, 2f, 3f)});

        assertThat(document).isInstanceOf(Lucene10DocumentBlock.class);
        assertThat(((Lucene10DocumentBlock) document).children).hasSize(1);
    }

    @Test
    void shouldNotCreateDocumentBlockForListOfOnlyInvalidVectors() {
        LuceneDocumentsFactory documentsFactory = Lucene10DocumentsFactory.listOfVectors();

        // zero vectors have no valid l2-norm
        LuceneDocument document = documentsFactory.createVectorDocument(
                documentStructure, 1L, Neo4jVectorSimilarityFunction.L2_NORM_COSINE, new Value[] {
                    Values.vectorArray(Values.float32Vector(0f, 0f, 0f), Values.float32Vector(0f, 0f, 0f))
                });

        assertThat(document).isNull();
    }
}
