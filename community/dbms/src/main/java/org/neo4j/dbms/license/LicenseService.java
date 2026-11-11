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
package org.neo4j.dbms.license;

import java.time.Instant;
import java.util.Objects;
import org.neo4j.graphdb.Transaction;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;

public interface LicenseService extends Lifecycle {

    // TODO(license): Document interface after design has settled.
    sealed interface Result {
        Result OK = new Ok();

        record Ok() implements Result {}

        record Failed(String reason) implements Result {}
    }

    Result addToken(Transaction tx, String jwt);

    sealed interface Standing {
        String LICENSE_EXPIRED =
                "The license for this Enterprise Edition of Neo4j expired %d day(s) ago. Please contact Neo4j to arrange a renewal to continue using the product.";
        String LICENSE_ABOUT_TO_EXPIRE =
                "The license for this Enterprise Edition of Neo4j will expire in %d day(s). Please contact Neo4j to arrange a renewal.";
        String LICENSE_MISSING =
                "This is an Enterprise Edition of Neo4j which requires a license key for usage. Please see docs and contact Neo4j for details on how to obtain a key.";
        String LICENSE_NOT_YET_VALID = "The license for this Enterprise Edition of Neo4j will be valid in %d day(s).";

        Standing GOOD = new Good();
        Standing NO_LICENSE = new Message(LICENSE_MISSING, false);

        static Standing expired(long numDaysAgo) {
            return new Message(LICENSE_EXPIRED.formatted(numDaysAgo), false);
        }

        static Standing aboutToExpire(long inNumDays) {
            return new Message(LICENSE_ABOUT_TO_EXPIRE.formatted(inNumDays), true);
        }

        static Standing notYetValid(long inNumDays) {
            return new Message(LICENSE_NOT_YET_VALID.formatted(inNumDays), true);
        }

        record Good() implements Standing {}

        record Message(String message, boolean dismissable) implements Standing {}
    }

    Standing getCurrentStanding(Transaction tx);

    sealed interface Status {
        Status NO_LICENSE = new NoLicense();

        record License(
                LicenseType type,
                LicenseState state,
                String identifier,
                String issuedFor,
                Instant notBefore,
                Instant expires)
                implements Status {
            public License {
                Objects.requireNonNull(type);
                Objects.requireNonNull(state);
                Objects.requireNonNull(identifier);
                Objects.requireNonNull(issuedFor);
                Objects.requireNonNull(notBefore);
                Objects.requireNonNull(expires);
            }
        }

        record NoLicense() implements Status {}
    }

    Status getCurrentStatus(Transaction tx);

    static LicenseService disabled(String reason) {
        return new DisabledLicenseService(reason);
    }

    final class DisabledLicenseService extends LifecycleAdapter implements LicenseService {
        private final Result.Failed permanentFailure;

        private DisabledLicenseService(String reason) {
            permanentFailure = new Result.Failed(reason);
        }

        @Override
        public Result addToken(Transaction tx, String jwt) {
            return permanentFailure;
        }

        @Override
        public Standing getCurrentStanding(Transaction tx) {
            return Standing.GOOD;
        }

        @Override
        public Status getCurrentStatus(Transaction tx) {
            return Status.NO_LICENSE;
        }
    }
}
