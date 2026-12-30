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

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.taskite.protocol.record.ValueType;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ElasticsearchSchemaManagerTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void policyMustBeAcknowledgedBeforeSchemaOrDataAndSuccessIsCached() throws Exception {
    try (var sink = new Sink()) {
      final var settings = sink.settings();
      settings.index.retention.enabled = true;
      settings.index.retention.policyName = "owned-history";
      settings.index.retention.applyToExistingIndices = true;
      final var router = new RecordIndexRouter(settings.index.prefix, settings.index.schemaVersion);
      final var schema = new ElasticsearchSchemaManager(settings.index, router);
      try (var client = new ElasticsearchClient(settings)) {
        sink.acknowledge.set(false);
        assertThrows(ElasticsearchFailure.class, () -> schema.install(client));
        assertFalse(schema.ready());
        assertEquals(List.of("/_ilm/policy/owned-history"), sink.paths);
        sink.acknowledge.set(true);
        schema.install(client);
        assertTrue(schema.ready());
        final int requests = sink.paths.size();
        schema.install(client);
        assertEquals(requests, sink.paths.size());
        assertEquals(
            List.of(
                "/_ilm/policy/owned-history",
                "/_ilm/policy/owned-history",
                "/_component_template/schema-v3",
                "/_index_template/schema-v3-job",
                "/schema-v3-job-*/_settings"),
            sink.paths);
        assertEquals("30d", sink.bodies.get(1).at("/policy/phases/delete/min_age").asText());
        assertEquals(
            "owned-history",
            sink.bodies.get(3).at("/template/settings/index.lifecycle.name").asText());
        assertEquals("owned-history", sink.bodies.get(4).at("/index/lifecycle.name").asText());
        assertEquals(
            Set.of("allow_no_indices=true", "ignore_unavailable=true"),
            Set.of(sink.query.split("&")));
      }
    }
  }

  @Test
  void externalPolicyIsReferencedWithoutManagingIt() throws Exception {
    try (var sink = new Sink()) {
      final var settings = sink.settings();
      settings.index.retention.enabled = true;
      settings.index.retention.managePolicy = false;
      settings.index.retention.policyName = "external";
      final var schema =
          new ElasticsearchSchemaManager(
              settings.index,
              new RecordIndexRouter(settings.index.prefix, settings.index.schemaVersion));
      try (var client = new ElasticsearchClient(settings)) {
        schema.install(client);
        assertEquals(
            List.of("/_component_template/schema-v3", "/_index_template/schema-v3-job"),
            sink.paths);
        assertEquals(
            "external",
            sink.bodies.getLast().at("/template/settings/index.lifecycle.name").asText());
      }
    }
  }

  @Test
  void disablingOwnedRetentionIsExplicitScopedAndNeverDeletesPolicy() throws Exception {
    try (var sink = new Sink()) {
      final var settings = sink.settings();
      settings.index.retention.applyToExistingIndices = true;
      final var schema =
          new ElasticsearchSchemaManager(
              settings.index,
              new RecordIndexRouter(settings.index.prefix, settings.index.schemaVersion));
      try (var client = new ElasticsearchClient(settings)) {
        schema.install(client);
        assertEquals("/schema-v3-job-*/_settings", sink.paths.getLast());
        assertTrue(sink.bodies.getLast().at("/index/lifecycle.name").isNull());
        assertTrue(sink.methods.stream().allMatch("PUT"::equals));
        assertTrue(sink.paths.stream().noneMatch(p -> p.startsWith("/_ilm")));
      }
    }
  }

  @Test
  void schemaNamespaceMatchesTemplateResourcesAndRedistributeFields() {
    final var settings = new ElasticsearchIndexSettings();
    settings.records.commandDistribution = true;
    final var router = new RecordIndexRouter("history", 4);
    settings.schemaVersion = 4;
    final var templates = new TemplateReader(settings, router);
    final var template = templates.template(ValueType.COMMAND_DISTRIBUTION);
    assertEquals(4, templates.component().path("version").asInt());
    assertEquals(4, template.path("version").asInt());
    assertEquals(
        "history-v4-command_distribution-*", template.path("index_patterns").get(0).asText());
    assertEquals("history-v4", template.path("composed_of").get(0).asText());
    assertEquals(
        "long",
        template
            .at("/template/mappings/properties/value/properties/expectedGeneration/type")
            .asText());
    assertEquals(
        "epoch_millis",
        template
            .at("/template/mappings/properties/value/properties/requestedAtEpochMillis/format")
            .asText());
  }

  private static final class Sink implements AutoCloseable {
    final HttpServer server;
    final List<String> paths = new ArrayList<>();
    final List<String> methods = new ArrayList<>();
    final List<JsonNode> bodies = new ArrayList<>();
    final AtomicBoolean acknowledge = new AtomicBoolean(true);
    String query;

    Sink() throws Exception {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/",
          exchange -> {
            paths.add(exchange.getRequestURI().getPath());
            methods.add(exchange.getRequestMethod());
            query = exchange.getRequestURI().getQuery();
            bodies.add(JSON.readTree(exchange.getRequestBody()));
            final byte[] body =
                ("{\"acknowledged\":" + acknowledge.get() + "}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          });
      server.start();
    }

    ElasticsearchExporterConfiguration settings() {
      final var settings = new ElasticsearchExporterConfiguration();
      settings.url = "http://127.0.0.1:" + server.getAddress().getPort();
      settings.index.prefix = "schema";
      settings.index.schemaVersion = 3;
      settings.index.records.job = true;
      return settings;
    }

    public void close() {
      server.stop(0);
    }
  }
}
