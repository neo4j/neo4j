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
package org.neo4j.kernel.impl.api.security;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.internal.kernel.api.security.StaticAccessMode;
import org.neo4j.internal.kernel.api.security.TestAccessMode;

class WrappedAccessModeTest {
    private static final int PROPERTY_KEY = 0;

    private static TestAccessMode readOnlyOriginal() {
        return new TestAccessMode(true, true, false, false, false);
    }

    @Test
    void overriddenModeShouldReportIntrospectionOfTheOverridingMode() {
        var overridden = new OverriddenAccessMode(readOnlyOriginal(), StaticAccessMode.ACCESS);

        assertThat(overridden.grantedTraverseAllLabelsButMaybeDeniedSome()).isFalse();
        assertThat(overridden.grantedTraverseAllTypesButMaybeDeniedSome()).isFalse();
        assertThat(overridden.deniedTraverseAllLabels()).isTrue();
        assertThat(overridden.deniedTraverseAllTypes()).isTrue();
        assertThat(overridden.grantedLabelsToTraverse().toArray()).isEmpty();
        assertThat(overridden.grantedTypesToTraverse().toArray()).isEmpty();
        assertThat(overridden.grantedLabelsToTraversePBAC()).isEmpty();
        assertThat(overridden.deniedLabelsToTraversePBAC()).isEmpty();
        assertThat(overridden.allowsReadPropertyAllLabels(PROPERTY_KEY)).isFalse();
        assertThat(overridden.allowsReadPropertyAllRelTypes(PROPERTY_KEY)).isFalse();
    }

    @Test
    void overriddenModeShouldReportIntrospectionOfFullOverridingMode() {
        var overridden =
                new OverriddenAccessMode(new TestAccessMode(false, false, false, false, false), StaticAccessMode.FULL);

        assertThat(overridden.grantedTraverseAllLabelsButMaybeDeniedSome()).isTrue();
        assertThat(overridden.grantedTraverseAllTypesButMaybeDeniedSome()).isTrue();
        assertThat(overridden.deniedTraverseAllLabels()).isFalse();
        assertThat(overridden.deniedTraverseAllTypes()).isFalse();
        assertThat(overridden.allowsReadPropertyAllLabels(PROPERTY_KEY)).isTrue();
        assertThat(overridden.allowsReadPropertyAllRelTypes(PROPERTY_KEY)).isTrue();
    }

    @Test
    void restrictedModeShouldCombineIntrospectionOfOriginalAndRestrictingMode() {
        var restricted = new RestrictedAccessMode(readOnlyOriginal(), StaticAccessMode.READ);

        assertThat(restricted.grantedTraverseAllLabelsButMaybeDeniedSome()).isTrue();
        assertThat(restricted.grantedTraverseAllTypesButMaybeDeniedSome()).isTrue();
        assertThat(restricted.deniedTraverseAllLabels()).isFalse();
        assertThat(restricted.allowsReadPropertyAllLabels(PROPERTY_KEY)).isTrue();
        assertThat(restricted.allowsReadPropertyAllRelTypes(PROPERTY_KEY)).isTrue();
    }

    @Test
    void restrictedModeShouldNotGrantWhatTheRestrictingModeDoesNotGrant() {
        var restricted = new RestrictedAccessMode(readOnlyOriginal(), StaticAccessMode.WRITE_ONLY);

        assertThat(restricted.grantedTraverseAllLabelsButMaybeDeniedSome()).isFalse();
        assertThat(restricted.grantedTraverseAllTypesButMaybeDeniedSome()).isFalse();
        assertThat(restricted.deniedTraverseAllLabels()).isTrue();
        assertThat(restricted.deniedTraverseAllTypes()).isTrue();
        assertThat(restricted.grantedLabelsToTraverse().toArray()).isEmpty();
        assertThat(restricted.grantedLabelsToTraversePBAC()).isEmpty();
        assertThat(restricted.allowsReadPropertyAllLabels(PROPERTY_KEY)).isFalse();
        assertThat(restricted.allowsReadPropertyAllRelTypes(PROPERTY_KEY)).isFalse();
    }
}
