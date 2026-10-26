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

import static org.assertj.core.api.Assertions.assertThat;

import java.time.ZoneOffset;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.neo4j.dbms.license.LicenseService.Result;
import org.neo4j.dbms.license.LicenseService.Standing;
import org.neo4j.dbms.systemgraph.SystemDatabaseProvider;
import org.neo4j.test.TestDatabaseManagementServiceBuilder;
import org.neo4j.test.extension.ExtensionCallback;
import org.neo4j.test.extension.ImpermanentDbmsExtension;
import org.neo4j.test.extension.Inject;
import org.neo4j.time.Clocks;
import org.neo4j.time.FakeClock;
import org.neo4j.values.storable.DateTimeValue;

@ImpermanentDbmsExtension(configurationCallback = "configure")
public class CommunityLicenseServiceIT {
    @Inject
    LicenseService licenseService;

    @Inject
    SystemDatabaseProvider systemDatabaseProvider;

    static final DateTimeValue CREATED_AT = DateTimeValue.datetime(2026, 10, 20, 0, 0, 0, 0, ZoneOffset.UTC);
    static final DateTimeValue AFTER_GRACE_PERIOD = DateTimeValue.datetime(2026, 10, 27, 0, 0, 0, 0, ZoneOffset.UTC);
    FakeClock fakeClock = Clocks.fakeClock(CREATED_AT);

    @ExtensionCallback
    void configure(TestDatabaseManagementServiceBuilder builder) {
        builder.setClock(fakeClock);
    }

    @Test
    void addLicenseFails() {
        try (var tx = systemDatabaseProvider.database().beginTx()) {
            var result = licenseService.addToken(tx, "jwt");
            if (result instanceof Result.Failed(String reason)) {
                assertThat(reason).isEqualTo("not supported in community");
            } else {
                Assertions.fail("expected failure, but was %s".formatted(result));
            }
        }
    }

    @Test
    void currentStandingIsGood() {
        try (var tx = systemDatabaseProvider.database().beginTx()) {
            assertThat(licenseService.getCurrentStanding(tx)).isInstanceOf(Standing.Good.class);
        }
        fakeClock.set(AFTER_GRACE_PERIOD);
        try (var tx = systemDatabaseProvider.database().beginTx()) {
            assertThat(licenseService.getCurrentStanding(tx)).isInstanceOf(Standing.Good.class);
        }
    }
}
