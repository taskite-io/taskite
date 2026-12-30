/*
 * Copyright (c) 2026 lzgabel and Taskite contributors
 *
 * Licensed under the Taskite Community License, Version 1.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at:
 *
 *     https://github.com/taskite-io/taskite/blob/main/LICENSE
 *
 * The Software is source-available for non-commercial use and limited evaluation
 * use. Other commercial use requires a separate written license. The Software is
 * provided "AS IS", without warranties or conditions of any kind.
 */
package io.taskite.exporter.elasticsearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.taskite.protocol.record.ValueType;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.EnumMap;
import java.util.Map;

/** Fixed resource mappings, loaded during configure without external I/O. */
final class TemplateReader {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final Map<ValueType, JsonNode> templates = new EnumMap<>(ValueType.class);
  private final JsonNode component;

  TemplateReader(ElasticsearchIndexSettings settings, RecordIndexRouter router) {
    component = load("taskite-record-template.json", router.namespace());
    ((ObjectNode) component).put("version", settings.schemaVersion);
    for (final var type : ValueType.values()) {
      if (!settings.acceptValue(type)) {
        continue;
      }
      final var template = load(router.resource(type), router.namespace());
      ((ObjectNode) template).put("version", settings.schemaVersion);
      final var body = (ObjectNode) template.get("template");
      if (settings.numberOfShards != null || settings.numberOfReplicas != null) {
        final var indexSettings = body.putObject("settings");
        if (settings.numberOfShards != null) {
          indexSettings.put("number_of_shards", settings.numberOfShards);
        }
        if (settings.numberOfReplicas != null) {
          indexSettings.put("number_of_replicas", settings.numberOfReplicas);
        }
      }
      if (settings.retention.enabled) {
        body.withObject("/settings").put("index.lifecycle.name", settings.retention.policyName);
      }
      templates.put(type, template);
    }
  }

  JsonNode component() {
    return component;
  }

  JsonNode template(ValueType type) {
    return templates.get(type);
  }

  private JsonNode load(String resource, String prefix) {
    try (final var input = TemplateReader.class.getResourceAsStream("/" + resource)) {
      if (input == null) {
        throw new IOException("Missing ES template resource: " + resource);
      }
      return JSON.readTree(
          new String(input.readAllBytes(), StandardCharsets.UTF_8).replace("{{prefix}}", prefix));
    } catch (IOException error) {
      throw new IllegalStateException("Cannot load ES template " + resource, error);
    }
  }
}
