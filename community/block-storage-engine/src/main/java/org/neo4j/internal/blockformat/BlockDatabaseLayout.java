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

import static org.neo4j.internal.blockformat.BlockDatabaseFile.SEGMENTS_METADATA;

import java.nio.file.Path;
import java.util.Optional;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.graphdb.Vector;
import org.neo4j.io.fs.FileUtils;
import org.neo4j.io.layout.CommonDatabaseStores;
import org.neo4j.io.layout.DatabaseFile;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.layout.PlainDatabaseLayout;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;

public class BlockDatabaseLayout extends PlainDatabaseLayout {

    protected BlockDatabaseLayout(Neo4jLayout neo4jLayout, String databaseName) {
        super(neo4jLayout, databaseName);
    }

    public static BlockDatabaseLayout of(Neo4jLayout neo4jLayout, String databaseName) {
        return new BlockDatabaseLayout(neo4jLayout, databaseName);
    }

    public static BlockDatabaseLayout of(Config config) {
        return of(Neo4jLayout.of(config), config.get(GraphDatabaseSettings.initial_default_database));
    }

    public static BlockDatabaseLayout ofFlat(Path databaseDirectory) {
        Path canonical = FileUtils.getCanonicalFile(databaseDirectory);
        Path home = canonical.getParent();
        String dbName = canonical.getFileName().toString();
        return of(Neo4jLayout.ofFlat(home), dbName);
    }

    public static BlockDatabaseLayout cast(DatabaseLayout layout) {
        if (layout instanceof BlockDatabaseLayout) {
            return (BlockDatabaseLayout) layout;
        }
        throw new IllegalArgumentException(
                layout.toString() + " does not describe a block storage database, it's of type " + layout.getClass());
    }

    public static BlockDatabaseLayout convert(DatabaseLayout layout) {
        return layout instanceof BlockDatabaseLayout
                ? (BlockDatabaseLayout) layout
                : of(layout.getNeo4jLayout(), layout.getDatabaseName());
    }

    @Override
    public Path pathForExistsMarker() {
        return toPath(BlockDatabaseFile.EXISTS_MARKER).baseSegment();
    }

    @Override
    public Path segmentsMetadata() {
        return toPath(SEGMENTS_METADATA).baseSegment();
    }

    @Override
    public StoreFile pathForStore(CommonDatabaseStores store) {
        return switch (store) {
            case NODE -> sharedX1Store();
            case COUNTS -> countStore();
            case LABEL_TOKENS -> labelTokenStore();
            case RELATIONSHIP_TYPE_TOKENS -> relationshipTypeTokenStore();
            case PROPERTY_KEY_TOKENS -> propertyKeyTokenStore();
            case SCHEMAS -> schemaStore();
            case INDEX_STATISTICS -> indexStatisticsStore();
            case METADATA -> metadataStore();
        };
    }

    @Override
    public StoreFile metadataStore() {
        return toPath(BlockDatabaseFile.METADATA_STORE);
    }

    @Override
    public StoreFile indexStatisticsStore() {
        return toPath(BlockDatabaseFile.INDEX_STATISTICS_STORE);
    }

    public StoreFile sharedX1Store() {
        return toPath(BlockDatabaseFile.SHARED_X1_STORE);
    }

    public StoreFile dynamicNodeStore() {
        return toPath(BlockDatabaseFile.DYNAMIC_NODE_STORE);
    }

    public StoreFile dynamicRelationshipStore() {
        return toPath(BlockDatabaseFile.DYNAMIC_RELATIONSHIP_STORE);
    }

    public StoreFile bigPropertyStore() {
        return toPath(BlockDatabaseFile.BIG_PROPERTY_STORE);
    }

    public StoreFile denseRelationshipsStore() {
        return toPath(BlockDatabaseFile.DENSE_RELATIONSHIP_STORE);
    }

    public StoreFile relationshipDegreeStore() {
        return toPath(BlockDatabaseFile.RELATIONSHIP_DEGREE_STORE);
    }

    public StoreFile relationshipIdMapStore() {
        return toPath(BlockDatabaseFile.RELATIONSHIP_ID_MAP_STORE);
    }

    public StoreFile countStore() {
        return toPath(BlockDatabaseFile.COUNTS_STORE);
    }

    public StoreFile propertyKeyTokenStore() {
        return toPath(BlockDatabaseFile.PROPERTY_KEY_TOKEN_STORE);
    }

    public StoreFile relationshipTypeTokenStore() {
        return toPath(BlockDatabaseFile.RELATIONSHIP_TYPE_TOKEN_STORE);
    }

    public StoreFile labelTokenStore() {
        return toPath(BlockDatabaseFile.LABEL_TOKEN_STORE);
    }

    public StoreFile schemaStore() {
        return toPath(BlockDatabaseFile.SCHEMA_STORE);
    }

    public StoreFile hugeEntityStore() {
        return toPath(BlockDatabaseFile.HUGE_ENTITY_STORE);
    }

    public StoreFile vectorStoresStore() {
        return toPath(BlockDatabaseFile.VECTORS_STORES_STORE);
    }

    public StoreFile ontologyStore() {
        return toPath(BlockDatabaseFile.ONTOLOGY_STORE);
    }

    public StoreFile vectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        return toPath(vectorFile(coordinateType, dimensions));
    }

    public VectorFile vectorFile(Vector.CoordinateType coordinateType, int dimensions) {
        return new VectorFile(coordinateType, dimensions);
    }

    protected StoreFile toPath(DatabaseFile databaseFile) {
        return file(databaseFile);
    }

    @Override
    public StoreFile file(DatabaseFile file) {
        if (file.isVector()) {
            return new StoreFile(vectorStoresDirectory().resolve(file.getName()));
        }
        return super.file(file);
    }

    @Override
    public Optional<StoreFile> idFile(DatabaseFile file) {
        if (!file.hasIdFile()) {
            return Optional.empty();
        }
        if (file.isVector()) {
            return Optional.of(new StoreFile(vectorStoresDirectory().resolve(idFileName(file.getName()))));
        }
        return super.idFile(file);
    }

    protected String fileName(BlockDatabaseFile databaseFile) {
        return databaseFile.getName();
    }

    @Override
    protected boolean isRecoverableStore(DatabaseFile file) {
        assert file instanceof BlockDatabaseFile;
        return BlockDatabaseFile.RECOVERABLE_STORE_FILES.contains(file);
    }
}
