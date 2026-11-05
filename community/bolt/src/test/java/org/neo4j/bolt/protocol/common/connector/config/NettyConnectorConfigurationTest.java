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
package org.neo4j.bolt.protocol.common.connector.config;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.netty.handler.ssl.SslContext;
import javax.net.ssl.SSLException;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.ssl.SslPolicy;
import org.neo4j.ssl.config.ScopedSslPolicyProvider;

public class NettyConnectorConfigurationTest {

    @Test
    void shouldReloadSslContextOnUpdate() throws SSLException {
        var sslPolicyProvider = mock(ScopedSslPolicyProvider.class);
        var sslPolicy = mock(SslPolicy.class);
        var sslContext = mock(SslContext.class);
        when(sslPolicyProvider.getPolicy()).thenReturn(sslPolicy);
        when(sslPolicy.nettyServerContext()).thenReturn(sslContext);

        var config = SocketConnectorConfiguration.factory()
                .sslPolicyProvider(sslPolicyProvider)
                .fromConfig(Config.defaults())
                .build();

        assertThat(config).isNotNull();
        var oldSslContext = config.sslContext();
        assertThat(oldSslContext).isEqualTo(sslContext);

        var newPolicy = mock(SslPolicy.class);
        var newContext = mock(SslContext.class);
        when(sslPolicyProvider.getPolicy()).thenReturn(newPolicy);
        when(newPolicy.nettyServerContext()).thenReturn(newContext);

        assertThat(config.sslContext()).isEqualTo(newContext);
    }

    @Test
    void shouldReturnSameSslContext() throws SSLException {
        var sslPolicyProvider = mock(ScopedSslPolicyProvider.class);
        var sslPolicy = mock(SslPolicy.class);
        var sslContext = mock(SslContext.class);
        when(sslPolicyProvider.getPolicy()).thenReturn(sslPolicy);
        when(sslPolicy.nettyServerContext()).thenReturn(sslContext);

        var config = SocketConnectorConfiguration.factory()
                .sslPolicyProvider(sslPolicyProvider)
                .fromConfig(Config.defaults())
                .build();

        var currentContext = config.sslContext();
        assertThat(currentContext).isNotNull();
        verify(sslPolicy).nettyServerContext();

        assertThat(config.sslContext()).isEqualTo(currentContext);
        verifyNoMoreInteractions(sslPolicy);
    }
}
