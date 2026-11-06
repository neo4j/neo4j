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
package org.neo4j.kernel.database;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.neo4j.configuration.helpers.RemoteUri;
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModel;

/**
 *  Concrete implementations of this class represent different kinds of Database reference.
 *
 * - {@link Internal} references point to databases which are present in this DBMS.
 * - {@link External} references point to databases which are not present in this DBMS.
 *
 * A database may have multiple references, each with a different alias.
 * The reference whose {@link #alias()} corresponds to the database's original name is known as the primary reference.
 */
public abstract class DatabaseReferenceImpl implements DatabaseReference {
    private static final Comparator<DatabaseReference> referenceComparator =
            Comparator.comparing(a -> a.alias().name(), String::compareToIgnoreCase);
    private static final Comparator<DatabaseReference> nullSafeReferenceComparator =
            Comparator.nullsLast(referenceComparator);
    private static final NormalizedDatabaseName defaultNamespace =
            new NormalizedDatabaseName(TopologyGraphDbmsModel.DEFAULT_NAMESPACE);

    @Override
    public int compareTo(DatabaseReference that) {
        return nullSafeReferenceComparator.compare(this, that);
    }

    @Override
    public String toPrettyString() {
        var namespace = namespace().map(ns -> ns.name() + ".").orElse("");
        var name = alias().name();
        return namespace + name;
    }

    @Override
    public NormalizedDatabaseName fullName() {
        var namespace = namespace().map(ns -> ns.name() + ".").orElse("");
        var name = alias().name();
        return new NormalizedDatabaseName(namespace + name);
    }

    @Override
    public boolean isComposite() {
        return false;
    }

    /**
     * External references point to databases which are not stored within this DBMS.
     */
    public static final class External extends DatabaseReferenceImpl {
        private final NormalizedDatabaseName targetAlias;
        private final NormalizedDatabaseName alias;
        private final NormalizedDatabaseName namespace;
        private final RemoteUri externalUri;
        private final UUID uuid;
        private final boolean forwardOidcCredentials;

        /**
         * Creates an external database reference with no namespace (default namespace)
         */
        public External(
                NormalizedDatabaseName targetAlias,
                NormalizedDatabaseName alias,
                RemoteUri externalUri,
                UUID uuid,
                boolean forwardOidcCredentials) {
            this(targetAlias, alias, null, externalUri, uuid, forwardOidcCredentials);
        }

        /**
         * Creates an external database reference
         */
        public External(
                NormalizedDatabaseName targetAlias,
                NormalizedDatabaseName alias,
                NormalizedDatabaseName namespace,
                RemoteUri externalUri,
                UUID uuid,
                boolean forwardOidcCredentials) {
            this.targetAlias = targetAlias;
            this.alias = alias;
            this.namespace = Objects.equals(namespace, defaultNamespace) ? null : namespace;
            this.externalUri = externalUri;
            this.uuid = uuid;
            this.forwardOidcCredentials = forwardOidcCredentials;
        }

        @Override
        public NormalizedDatabaseName alias() {
            return alias;
        }

        @Override
        public Optional<NormalizedDatabaseName> namespace() {
            return Optional.ofNullable(namespace);
        }

        @Override
        public boolean isPrimary() {
            return false;
        }

        public RemoteUri externalUri() {
            return externalUri;
        }

        public NormalizedDatabaseName targetAlias() {
            return targetAlias;
        }

        public boolean forwardOidcCredentials() {
            return forwardOidcCredentials;
        }

        @Override
        public UUID id() {
            return uuid;
        }

        @Override
        public NamedDatabaseId namedDatabaseId() {
            return DatabaseIdFactory.from(name(), uuid);
        }

        @Override
        public NormalizedCatalogEntry catalogEntry() {
            if (namespace != null) {
                return new NormalizedCatalogEntry(namespace.name(), alias.name());
            }
            return new NormalizedCatalogEntry(alias.name());
        }

        @Override
        public String owningDatabaseName() {
            return fullName().name();
        }

        @Override
        public boolean isShard() {
            return false;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            External external = (External) o;
            return Objects.equals(targetAlias, external.targetAlias)
                    && Objects.equals(alias, external.alias)
                    && Objects.equals(namespace, external.namespace)
                    && Objects.equals(externalUri, external.externalUri)
                    && Objects.equals(uuid, external.uuid)
                    && Objects.equals(forwardOidcCredentials, external.forwardOidcCredentials);
        }

        @Override
        public int hashCode() {
            return Objects.hash(targetAlias, alias, namespace, externalUri, uuid, forwardOidcCredentials);
        }

        @Override
        public String toString() {
            return "External{"
                    + "alias=" + alias
                    + ", namespace=" + namespace
                    + ", remoteUri=" + externalUri
                    + ", remoteName=" + targetAlias
                    + ", uuid=" + uuid
                    + ", forwardOidcCredentials=" + forwardOidcCredentials
                    + '}';
        }
    }

    /**
     * Local references point to databases which are stored within this DBMS.
     *
     * Note, however, that a local reference may point to databases not stored on this physical instance.
     */
    public static sealed class Internal extends DatabaseReferenceImpl {
        protected final NormalizedDatabaseName alias;
        protected final NormalizedDatabaseName namespace;
        protected final NamedDatabaseId namedDatabaseId;
        protected final boolean primary;

        /**
         * Creates an internal database reference with no namespace (default namespace)
         */
        public Internal(NormalizedDatabaseName alias, NamedDatabaseId namedDatabaseId, boolean primary) {
            this(alias, null, namedDatabaseId, primary);
        }

        /**
         * Creates an internal database reference
         */
        public Internal(
                NormalizedDatabaseName alias,
                NormalizedDatabaseName namespace,
                NamedDatabaseId namedDatabaseId,
                boolean primary) {
            this.alias = alias;
            this.namespace = Objects.equals(namespace, defaultNamespace) ? null : namespace;
            this.namedDatabaseId = namedDatabaseId;
            this.primary = primary;
        }

        public NamedDatabaseId databaseId() {
            return namedDatabaseId;
        }

        @Override
        public NormalizedDatabaseName alias() {
            return alias;
        }

        @Override
        public Optional<NormalizedDatabaseName> namespace() {
            return Optional.ofNullable(namespace);
        }

        @Override
        public boolean isPrimary() {
            return primary;
        }

        @Override
        public UUID id() {
            return namedDatabaseId.databaseId().uuid();
        }

        @Override
        public NamedDatabaseId namedDatabaseId() {
            return namedDatabaseId;
        }

        @Override
        public NormalizedCatalogEntry catalogEntry() {
            if (namespace != null) {
                return new NormalizedCatalogEntry(namespace.name(), alias.name());
            }
            return new NormalizedCatalogEntry(alias.name());
        }

        @Override
        public String owningDatabaseName() {
            return namedDatabaseId.name();
        }

        @Override
        public boolean isShard() {
            return false;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Internal internal = (Internal) o;
            return primary == internal.primary
                    && Objects.equals(alias, internal.alias)
                    && Objects.equals(namespace, internal.namespace)
                    && Objects.equals(namedDatabaseId, internal.namedDatabaseId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(alias, namespace, namedDatabaseId, primary);
        }

        @Override
        public String toString() {
            return "Internal{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + '}';
        }

        public PropertyShard asShard(String ownerDatabase, int index) {
            return new PropertyShard(alias, namedDatabaseId, primary, ownerDatabase, index);
        }

        public DatabaseReferenceImpl.Mirror asMirror() {
            return new Mirror(alias, namedDatabaseId, primary);
        }

        public DatabaseReferenceImpl.LogService asLogServiceNode() {
            return new LogService(alias, namedDatabaseId, primary);
        }

        public DatabaseReferenceImpl.GraphEngine asGraphEngine() {
            return new GraphEngine(alias, namespace, namedDatabaseId, primary);
        }
    }

    public static final class Composite extends DatabaseReferenceImpl.Internal {
        private final List<DatabaseReference> constituents;

        /**
         * Creates a composite database reference
         */
        public Composite(
                NormalizedDatabaseName alias, NamedDatabaseId namedDatabaseId, Set<DatabaseReference> constituents) {
            super(alias, namedDatabaseId, true);
            this.constituents = constituents.stream().sorted().toList();
        }

        @Override
        public Optional<NormalizedDatabaseName> namespace() {
            return Optional.empty();
        }

        public List<DatabaseReference> constituents() {
            return constituents;
        }

        public Optional<DatabaseReference> getConstituentByName(String databaseName) {
            for (DatabaseReference constituent : constituents) {
                if (constituent.fullName().equals(new NormalizedDatabaseName(databaseName))) {
                    return Optional.of(constituent);
                }
            }
            return Optional.empty();
        }

        public Optional<DatabaseReference> getConstituentById(UUID databaseId) {
            for (DatabaseReference constituent : constituents) {
                if (constituent.id().equals(databaseId)) {
                    return Optional.of(constituent);
                }
            }
            return Optional.empty();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            if (!super.equals(o)) return false;
            Composite composite = (Composite) o;
            return Objects.equals(constituents, composite.constituents);
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), constituents);
        }

        @Override
        public String toString() {
            return "Composite{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + ", constituents="
                    + constituents + '}';
        }

        @Override
        public boolean isComposite() {
            return true;
        }
    }

    public static final class GraphEngine extends DatabaseReferenceImpl.Internal {

        public GraphEngine(
                NormalizedDatabaseName alias,
                NormalizedDatabaseName namespace,
                NamedDatabaseId namedDatabaseId,
                boolean primary) {
            super(alias, namespace, namedDatabaseId, primary);
        }

        @Override
        public String toString() {
            return "GraphEngine{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + "}'";
        }

        @Override
        public boolean isGraphEngine() {
            return true;
        }
    }

    public static final class VirtualSPD extends DatabaseReferenceImpl.Internal {

        private final DatabaseReference graphShard;

        public VirtualSPD(
                NormalizedDatabaseName alias,
                NamedDatabaseId namedDatabaseId,
                DatabaseReference graphShard,
                boolean primary) {
            super(alias, namedDatabaseId, primary);
            this.graphShard = graphShard;
        }

        public VirtualSPD(
                NormalizedDatabaseName alias,
                NormalizedDatabaseName namespace,
                NamedDatabaseId namedDatabaseId,
                DatabaseReference graphShard,
                boolean primary) {
            super(alias, namespace, namedDatabaseId, primary);
            this.graphShard = graphShard;
        }

        public static String spdName(String shardDatabaseName) {
            return shardDatabaseName.substring(0, shardDatabaseName.lastIndexOf('-'));
        }

        public GraphShard graphShard() {
            return (GraphShard) graphShard;
        }

        @Override
        public NamedDatabaseId databaseId() {
            return graphShard.namedDatabaseId();
        }

        @Override
        public UUID id() {
            return graphShard.id();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            if (!super.equals(o)) return false;
            VirtualSPD spd = (VirtualSPD) o;
            return Objects.equals(graphShard, spd.graphShard());
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), graphShard);
        }

        @Override
        public String toString() {
            return "SPD{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + ", graphShard="
                    + graphShard + '}';
        }
    }

    public static final class GraphShard extends DatabaseReferenceImpl.Internal {
        public static String GRAPH_SHARD_NAME_POSTFIX = "-g000";

        public static String graphShardName(String databaseName) {
            return databaseName + GRAPH_SHARD_NAME_POSTFIX;
        }

        public static String virtualDatabaseName(String graphShardName) {
            return graphShardName.endsWith(GRAPH_SHARD_NAME_POSTFIX)
                    ? graphShardName.substring(0, graphShardName.length() - GRAPH_SHARD_NAME_POSTFIX.length())
                    : graphShardName;
        }

        private static final Pattern graphShardPattern = Pattern.compile("(.)+(-g)([0-9]{3})");

        public static boolean isGraphShardName(String databaseName) {
            return graphShardPattern.matcher(databaseName).matches();
        }

        private final String owningDatabaseName;
        private final Map<Integer, PropertyShard> propertyShards;

        /**
         * Creates a sharded property database reference
         */
        public GraphShard(
                NormalizedDatabaseName alias,
                NamedDatabaseId namedDatabaseId,
                String owningDatabaseName,
                Map<Integer, PropertyShard> propertyShards) {
            super(alias, namedDatabaseId, true);
            this.propertyShards = propertyShards;
            this.owningDatabaseName = owningDatabaseName;
        }

        /**
         * Creates a sharded property database reference in given namespace
         */
        public GraphShard(
                NormalizedDatabaseName alias,
                NormalizedDatabaseName namespace,
                NamedDatabaseId namedDatabaseId,
                String owningDatabaseName,
                Map<Integer, PropertyShard> propertyShards,
                boolean isPrimary) {
            super(alias, namespace, namedDatabaseId, isPrimary);
            this.propertyShards = propertyShards;
            this.owningDatabaseName = owningDatabaseName;
        }

        public Map<Integer, PropertyShard> propertyShards() {
            return propertyShards;
        }

        @Override
        public String owningDatabaseName() {
            return owningDatabaseName;
        }

        @Override
        public boolean isShard() {
            return true;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            if (!super.equals(o)) return false;
            GraphShard spd = (GraphShard) o;
            return Objects.equals(propertyShards, spd.propertyShards())
                    && owningDatabaseName.equals(spd.owningDatabaseName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), propertyShards);
        }

        @Override
        public String toString() {
            return "GraphShard{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + ", propertyShards="
                    + propertyShards + '}';
        }
    }

    public static final class PropertyShard extends DatabaseReferenceImpl.Internal {

        public static int MAX_NUMBER_OF_SHARDS = 1000;
        private final String spdName;
        private final int index;

        public PropertyShard(NormalizedDatabaseName alias, NamedDatabaseId namedDatabaseId, String spdName, int index) {
            super(alias, namedDatabaseId, true);
            this.spdName = spdName;
            this.index = index;
        }

        public PropertyShard(
                NormalizedDatabaseName alias,
                NamedDatabaseId namedDatabaseId,
                boolean primary,
                String owningDatabaseName,
                int index) {
            super(alias, namedDatabaseId, primary);
            this.spdName = owningDatabaseName;
            this.index = index;
        }

        private static final Pattern propertyShardPattern = Pattern.compile("(.)+(-p)([0-9]{3})");

        public static String propertyShardName(String databaseName, int index) {
            return String.format("%s-p%03d", databaseName, index);
        }

        public static boolean isPropertyShardName(String databaseName) {
            return propertyShardPattern.matcher(databaseName).matches();
        }

        public static boolean isPropertyShard(String propertyShardName, String databaseName) {
            var pattern = Pattern.compile("(%s-p)([0-9]{3})".formatted(databaseName));
            return pattern.matcher(propertyShardName).matches();
        }

        public static int propertyShardIndex(String databaseName) {
            var matcher = propertyShardPattern.matcher(databaseName);
            return matcher.matches() ? Integer.parseInt(matcher.group(3)) : -1;
        }

        @Override
        public boolean isShard() {
            return true;
        }

        @Override
        public String owningDatabaseName() {
            return spdName;
        }

        public int index() {
            return index;
        }

        @Override
        public boolean equals(Object o) {
            if (o instanceof PropertyShard other) {
                return alias.equals(other.alias)
                        && Objects.equals(namespace, other.namespace)
                        && namedDatabaseId.equals(other.namedDatabaseId)
                        && primary == other.primary
                        && spdName.equals(other.spdName);
            }
            return false;
        }

        @Override
        public String toString() {
            return "PropertyShard{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + ", owningDatabaseName="
                    + spdName + ", index="
                    + index + '}';
        }
    }

    public static final class Mirror extends DatabaseReferenceImpl.Internal {
        public Mirror(NormalizedDatabaseName alias, NamedDatabaseId namedDatabaseId, boolean primary) {
            super(alias, namedDatabaseId, primary);
        }

        @Override
        public String toString() {
            return "Mirror{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + '}';
        }
    }

    public static final class LogService extends DatabaseReferenceImpl.Internal {
        public LogService(NormalizedDatabaseName alias, NamedDatabaseId namedDatabaseId, boolean primary) {
            super(alias, namedDatabaseId, primary);
        }

        public boolean isAccessible() {
            return false;
        }

        @Override
        public String toString() {
            return "LogServiceNode{" + "alias="
                    + alias + ", namespace="
                    + namespace + ", namedDatabaseId="
                    + namedDatabaseId + ", primary="
                    + primary + '}';
        }
    }
}
