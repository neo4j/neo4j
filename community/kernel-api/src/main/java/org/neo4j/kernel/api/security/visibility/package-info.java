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
/**
 * Entity visibility filter SPI.
 *
 * <p>An entity visibility filter is a plugin that the kernel consults for every node and relationship a filtered
 * caller could reach. It can only hide more than RBAC and PBAC already hide: the kernel computes
 * {@code rbacAndPbac && filter}. The kernel enforces the answer in every read path (scans, seeks, traversals,
 * counts) and in every runtime.
 *
 * <p>The SPI has two tiers:
 * <ol>
 *   <li>The <b>general contract</b>, {@link org.neo4j.kernel.api.security.visibility.BoundFilter#accept}: the
 *       plugin sees one node or relationship, with its labels or type and every property it has, and may apply
 *       any logic to them.</li>
 *   <li>The optional <b>performance contract</b>,
 *       {@link org.neo4j.kernel.api.security.visibility.EntityVisibilityFilter#declaredInputs}: the plugin
 *       declares the properties its decision depends on. The kernel then keeps a visibility class per node,
 *       asks the plugin once per class and transaction
 *       ({@link org.neo4j.kernel.api.security.visibility.BoundFilter#acceptClass}), decides in index cursors from
 *       the node id before loading the node, and answers filtered counts from counts kept per class.</li>
 * </ol>
 *
 * <p>A filter is bound to a database with the procedure {@code db.visibility.bind(name, config)}, naming an
 * {@link org.neo4j.kernel.api.security.visibility.EntityVisibilityFilterFactory} found on the class path, with the
 * binding's settings. {@code db.visibility.show()} lists the binding and {@code db.visibility.unbind()} removes it.
 * The setting {@code db.security.visibility_filter} gives an initial binding with no settings.
 */
package org.neo4j.kernel.api.security.visibility;
