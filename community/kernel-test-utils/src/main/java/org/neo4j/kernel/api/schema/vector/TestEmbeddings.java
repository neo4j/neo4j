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
package org.neo4j.kernel.api.schema.vector;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.neo4j.util.Preconditions;

public enum TestEmbeddings {
    INSTANCE;

    private final float[][] embeddings;

    TestEmbeddings() {
        try {
            embeddings = load("vector-test-embedding-kaggle-netflix-shows.txt");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public int dimensions() {
        return dimensionsFor(0);
    }

    public int dimensionsFor(int i) {
        return embeddings[i].length;
    }

    public float[] get(int i) {
        return embeddings[i];
    }

    public int count() {
        return embeddings.length;
    }

    private static float[][] load(String resource) throws IOException {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(
                Preconditions.requireNonNull(TestEmbeddings.class.getResourceAsStream(resource), "Resource not found"),
                StandardCharsets.UTF_8))) {
            String s = in.readLine();
            List<float[]> embeddings = new ArrayList<>();
            while (s != null) {
                String[] tokens = s.split(",");
                float[] embedding = new float[tokens.length];
                for (int i = 0; i < embedding.length; i++) {
                    embedding[i] = Float.parseFloat(tokens[i].trim());
                }
                embeddings.add(embedding);
                s = in.readLine();
            }
            return embeddings.toArray(new float[embeddings.size()][]);
        }
    }
}
