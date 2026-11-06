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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.storageengine.api.StoreVersionCheck;
import org.neo4j.storageengine.api.StoreVersionIdentifier;

class LayoutVersionCheckTest {
    private static final BlockLayoutVersion layoutBeta1 = new BlockLayoutVersion.UnknownVersion(-1);
    private static final BlockLayoutVersion layoutReal1 = new BlockLayoutVersion.UnknownVersion(-1) {
        @Override
        public int majorVersion() {
            return 1;
        }
    };
    private static final BlockLayoutVersion layoutReal2 = new BlockLayoutVersion.UnknownVersion(-1) {
        @Override
        public int majorVersion() {
            return 2;
        }
    };

    private static final BlockStoreVersion BETA1_1 =
            new BlockStoreVersion(layoutBeta1, BlockFormatVersion.V1.versionByte, true, "");
    private static final BlockStoreVersion BETA1_2 = new BlockStoreVersion(layoutBeta1, (byte) 2, true, "");
    private static final BlockStoreVersion REAL1_1 =
            new BlockStoreVersion(layoutReal1, BlockFormatVersion.V1.versionByte, false, "");
    private static final BlockStoreVersion REAL1_4 = new BlockStoreVersion(layoutReal1, (byte) 4, false, "");
    private static final BlockStoreVersion REAL2_1 =
            new BlockStoreVersion(layoutReal2, BlockFormatVersion.V1.versionByte, false, "");

    @Test
    void notSupportedIfOnlyForMigration() {
        StoreVersionCheck.UpgradeCheckResult checkResult = new TestLayoutVersionCheck(
                        new BlockStoreVersions(BETA1_1, BETA1_2, REAL1_1, REAL1_4, REAL2_1), BETA1_1)
                .getAndCheckUpgradeTargetVersion(CursorContext.NULL_CONTEXT);
        assertThat(checkResult.outcome()).isEqualTo(StoreVersionCheck.UpgradeOutcome.UNSUPPORTED_TARGET_VERSION);
    }

    @Test
    void noOpIfLatestMinorAlready() {
        BlockStoreVersions supportedVersions = new BlockStoreVersions(BETA1_1, BETA1_2, REAL1_1, REAL1_4, REAL2_1);
        StoreVersionCheck.UpgradeCheckResult checkResult = new TestLayoutVersionCheck(supportedVersions, REAL2_1)
                .getAndCheckUpgradeTargetVersion(CursorContext.NULL_CONTEXT);
        assertThat(checkResult.outcome()).isEqualTo(StoreVersionCheck.UpgradeOutcome.NO_OP);

        checkResult = new TestLayoutVersionCheck(supportedVersions, REAL1_4)
                .getAndCheckUpgradeTargetVersion(CursorContext.NULL_CONTEXT);
        assertThat(checkResult.outcome()).isEqualTo(StoreVersionCheck.UpgradeOutcome.NO_OP);
    }

    @Test
    void upgradePossibleIfNonMigrationNewerMinorExist() {
        BlockStoreVersions supportedVersions = new BlockStoreVersions(BETA1_1, BETA1_2, REAL1_1, REAL1_4, REAL2_1);
        StoreVersionCheck.UpgradeCheckResult checkResult = new TestLayoutVersionCheck(supportedVersions, REAL1_1)
                .getAndCheckUpgradeTargetVersion(CursorContext.NULL_CONTEXT);
        assertThat(checkResult.outcome()).isEqualTo(StoreVersionCheck.UpgradeOutcome.UPGRADE_POSSIBLE);
        assertThat(checkResult.versionToUpgradeTo()).isEqualTo(svi(REAL1_4));
    }

    static class TestLayoutVersionCheck extends LayoutVersionCheck {

        private final BlockStoreVersion currentVersion;

        TestLayoutVersionCheck(BlockStoreVersions supportedVersions, BlockStoreVersion currentVersion) {
            super(null, null, null, null, supportedVersions, CursorContextFactory.NULL_CONTEXT_FACTORY);
            this.currentVersion = currentVersion;
        }

        @Override
        protected StoreVersionIdentifier readVersion() {
            return svi(currentVersion);
        }
    }

    private static StoreVersionIdentifier svi(BlockStoreVersion version) {
        return new StoreVersionIdentifier(
                BlockStorageEngineFactory.NAME, version.formatName(), version.majorVersion(), version.minorVersion());
    }
}
