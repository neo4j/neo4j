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

import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.util.Objects;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.storageengine.api.enrichment.Enrichment;
import org.neo4j.storageengine.api.enrichment.EnrichmentCommand;
import org.neo4j.string.Mask;

public final class BlockEnrichmentCommand extends BlockCommand implements EnrichmentCommand {
    final Enrichment enrichment;

    public BlockEnrichmentCommand(BlockCommandSerialization serialization, Enrichment enrichment) {
        super(serialization);
        this.enrichment = requireNonNull(enrichment);
    }

    @Override
    public void serialize(WritableChannel channel) throws IOException {
        serialization.writeEnrichmentCommand(channel, this);
    }

    @Override
    public Enrichment enrichment() {
        return enrichment;
    }

    @Override
    public boolean accept(Dispatcher applier) throws IOException {
        applier.handle(this);
        return false;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        }
        if (obj == null || obj.getClass() != this.getClass()) {
            return false;
        }
        final var that = (BlockEnrichmentCommand) obj;
        return Objects.equals(enrichment.metadata(), that.enrichment.metadata());
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(enrichment.metadata());
    }

    @Override
    public String toString(Mask mask) {
        return "BlockEnrichmentCommand[" + enrichment.metadata().toString(mask) + ']';
    }
}
