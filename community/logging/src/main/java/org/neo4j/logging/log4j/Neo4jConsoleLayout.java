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
package org.neo4j.logging.log4j;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Node;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginConfiguration;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.layout.AbstractStringLayout;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.layout.template.json.JsonTemplateLayout;
import org.neo4j.logging.FormattedLogFormat;
import org.neo4j.logging.LogTimeZone;

/**
 * Layout for the console appender. {@code PLAIN} writes plain text. {@code JSON} writes one
 * JSON object per log event.
 */
@Plugin(name = "Neo4jConsoleLayout", category = Node.CATEGORY, elementType = Layout.ELEMENT_TYPE, printObject = true)
public final class Neo4jConsoleLayout extends AbstractStringLayout {

    private final Layout<String> delegate;

    private Neo4jConsoleLayout(Layout<String> delegate, Configuration configuration) {
        super(configuration, StandardCharsets.UTF_8, null, null);
        this.delegate = delegate;
    }

    @PluginFactory
    public static Neo4jConsoleLayout createLayout(
            @PluginAttribute(value = "format", defaultString = "PLAIN") String format,
            @PluginConfiguration Configuration configuration) {
        FormattedLogFormat logFormat = FormattedLogFormat.valueOf(format.toUpperCase(Locale.ROOT));
        Layout<String> delegate =
                switch (logFormat) {
                    case PLAIN ->
                        PatternLayout.newBuilder()
                                .setConfiguration(configuration)
                                .setPattern(LogConfig.getFormatPattern(false, LogTimeZone.UTC))
                                .build();
                    case JSON ->
                        JsonTemplateLayout.newBuilder()
                                .setConfiguration(configuration)
                                .setEventTemplateUri(LogConfig.STRUCTURED_LOG_JSON_TEMPLATE_WITH_MESSAGE)
                                .build();
                };
        return new Neo4jConsoleLayout(delegate, configuration);
    }

    @Override
    public String toSerializable(LogEvent event) {
        return delegate.toSerializable(event);
    }

    @Override
    public byte[] getHeader() {
        return delegate.getHeader();
    }

    @Override
    public byte[] getFooter() {
        return delegate.getFooter();
    }

    @Override
    public String getContentType() {
        return delegate.getContentType();
    }
}
