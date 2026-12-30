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

import com.sun.net.httpserver.HttpServer;
import io.taskite.exporter.elasticsearch.ElasticsearchFailure.Reason;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ElasticsearchClientTest {
  @Test
  void multipleClientsUseOneIoWorkerEachAndReleaseWorkersOnClose() throws Exception {
    final Set<Thread> before = Thread.getAllStackTraces().keySet();
    final var clients = new ArrayList<ElasticsearchClient>();
    Set<Thread> workers = Set.of();
    try (var sink =
        new Sink(200, "{\"errors\":false,\"items\":[{\"index\":{\"status\":201}}]}", 0)) {
      try {
        for (int i = 0; i < 3; i++) {
          final var client = new ElasticsearchClient(sink.settings());
          clients.add(client);
          client.flush(batch());
        }
        workers =
            Thread.getAllStackTraces().keySet().stream()
                .filter(
                    t ->
                        !before.contains(t)
                            && Arrays.stream(t.getStackTrace())
                                .anyMatch(
                                    frame ->
                                        frame
                                            .getClassName()
                                            .equals(
                                                "org.apache.http.impl.nio.reactor.AbstractMultiworkerIOReactor$Worker")))
                .collect(Collectors.toSet());
        assertEquals(3, workers.size());
      } finally {
        for (final var client : clients) {
          client.close();
        }
      }
    }
    for (final var worker : workers) {
      worker.join(3000);
      assertFalse(worker.isAlive(), worker.getName());
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "https://reader:top secret@localhost:9200",
        "https://reader:secret@localhost:9200",
        "http://localhost:99999",
        "http://localhost:0",
        "http://localhost/%zz"
      })
  void invalidEndpointDoesNotExposeOriginalInputOrCause(String url) {
    final var settings = new ElasticsearchExporterConfiguration();
    settings.url = url;
    final var error = assertThrows(IllegalArgumentException.class, settings::validate);
    assertFalse(error.toString().contains(url));
    assertFalse(error.toString().contains("secret"));
    assertNull(error.getCause());
  }

  @Test
  void rejectsDurationOverflowAndSubMillisecondTimers() {
    final var settings = new ElasticsearchExporterConfiguration();
    settings.requestTimeout = Duration.ofSeconds(Long.MAX_VALUE);
    assertThrows(IllegalArgumentException.class, settings::validate);
    settings.requestTimeout = Duration.ofSeconds(1);
    settings.flushInterval = Duration.ofNanos(1);
    assertThrows(IllegalArgumentException.class, settings::validate);
    settings.flushInterval = Duration.ofSeconds(1);
    settings.retryMaxDelay = Duration.ofMillis(1);
    assertThrows(IllegalArgumentException.class, settings::validate);
  }

  @Test
  void limitsResponseBytesWithoutAcknowledging() throws Exception {
    try (var sink = new Sink(200, "{\"padding\":\"" + "x".repeat(4096) + "\"}", 0)) {
      final var settings = sink.settings();
      settings.responseBytes = 1024;
      try (var client = new ElasticsearchClient(settings)) {
        assertThrows(ElasticsearchFailure.class, () -> client.flush(batch()));
      }
    }
  }

  @Test
  void mappingReasonIsClassifiedButBusinessValuesAreNotDisclosed() throws Exception {
    try (var sink =
            new Sink(
                200,
                "{\"errors\":true,\"items\":[{\"index\":{\"status\":400,\"error\":{\"type\":\"strict_dynamic_mapping_exception\",\"reason\":\"customer-secret\"}}}]}",
                0);
        var client = new ElasticsearchClient(sink.settings())) {
      final var error = assertThrows(ElasticsearchFailure.class, () -> client.flush(batch()));
      assertEquals(Reason.MAPPING, error.reason());
      assertFalse(error.toString().contains("customer-secret"));
      assertNull(error.getCause());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {200, 204})
  void rejectsEmptySuccessfulHttpResponses(int status) throws Exception {
    try (var sink = new Sink(status, "", 0);
        var client = new ElasticsearchClient(sink.settings())) {
      assertEquals(
          Reason.RESPONSE,
          assertThrows(ElasticsearchFailure.class, () -> client.flush(batch())).reason());
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{}",
        "{\"errors\":false}",
        "{\"errors\":false,\"items\":[]}",
        "{\"errors\":false,\"items\":[{},{}]}",
        "{\"errors\":false,\"items\":[{}]}",
        "{\"errors\":false,\"items\":[{\"index\":{\"status\":\"201\"}}]}",
        "{\"errors\":false,\"items\":[{\"index\":{\"status\":201,\"error\":null}}]}",
        "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}}]}",
        "{\"errors\":\"false\",\"items\":[{\"index\":{\"status\":201}}]}",
        "null",
        "not JSON"
      })
  void rejectsMalformedAcknowledgements(String response) throws Exception {
    try (var sink = new Sink(200, response, 0);
        var client = new ElasticsearchClient(sink.settings())) {
      assertEquals(
          Reason.RESPONSE,
          assertThrows(ElasticsearchFailure.class, () -> client.flush(batch())).reason());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {400, 401, 403, 429, 500, 503})
  void classifiesHttpFailuresWithoutConfirming(int status) throws Exception {
    try (var sink = new Sink(status, "{\"error\":{\"reason\":\"failed\"}}", 0);
        var client = new ElasticsearchClient(sink.settings())) {
      final var error = assertThrows(ElasticsearchFailure.class, () -> client.flush(batch()));
      assertEquals(ElasticsearchFailure.status(status), error.reason());
      assertTrue(error.getMessage().contains("HTTP " + status));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {400, 401, 403, 429, 500, 503})
  void classifiesItemFailuresEvenWhenErrorsFlagIsFalse(int status) throws Exception {
    try (var sink =
            new Sink(
                200,
                "{\"errors\":false,\"items\":[{\"index\":{\"status\":"
                    + status
                    + ",\"error\":{\"reason\":\"failed\"}}}]}",
                0);
        var client = new ElasticsearchClient(sink.settings())) {
      assertEquals(
          ElasticsearchFailure.status(status),
          assertThrows(ElasticsearchFailure.class, () -> client.flush(batch())).reason());
    }
  }

  @Test
  void supportsEndpointPathAndBasicAuthenticationWithOfficialClient() throws Exception {
    try (var sink =
        new Sink(200, "{\"errors\":false,\"items\":[{\"index\":{\"status\":201}}]}", 0)) {
      final var settings = sink.settings();
      settings.url += "/es/";
      settings.username = "reader";
      settings.password = "password";
      try (var client = new ElasticsearchClient(settings)) {
        client.flush(batch());
        assertEquals("/es/_bulk", sink.path.get());
        assertEquals("Basic cmVhZGVyOnBhc3N3b3Jk", sink.authorization.get());
        assertArrayEquals(batch().body(), sink.body.get());
      }
    }
  }

  @Test
  void timeoutsAreBoundedAndDistinctFromIoFailures() throws Exception {
    try (var sink = new Sink(200, "{}", 1500)) {
      final var settings = sink.settings();
      settings.requestTimeout = Duration.ofMillis(50);
      try (var client = new ElasticsearchClient(settings)) {
        assertEquals(
            Reason.TIMEOUT,
            assertThrows(ElasticsearchFailure.class, () -> client.flush(batch())).reason());
      }
    }
  }

  @Test
  void disconnectedServerIsAnIoFailure() throws Exception {
    try (var sink = new Sink(200, "{}", 0)) {
      final var settings = sink.settings();
      sink.server.stop(0);
      try (var client = new ElasticsearchClient(settings)) {
        assertEquals(
            Reason.IO,
            assertThrows(ElasticsearchFailure.class, () -> client.flush(batch())).reason());
      }
    }
  }

  @Test
  void mixedItemFailuresHaveStablePriorityAndBoundedDiagnostics() throws Exception {
    final String response =
        "{\"errors\":true,\"items\":[{\"index\":{\"status\":400,\"error\":{\"reason\":\""
            + "x".repeat(3000)
            + "\"}}},{\"index\":{\"status\":429}},{\"index\":{\"status\":401}}]}";
    try (var sink = new Sink(200, response, 0);
        var client = new ElasticsearchClient(sink.settings())) {
      final var batch = batch();
      batch.add(2, "{}\n{}\n".getBytes(StandardCharsets.UTF_8));
      batch.add(3, "{}\n{}\n".getBytes(StandardCharsets.UTF_8));
      final var error = assertThrows(ElasticsearchFailure.class, () -> client.flush(batch));
      assertEquals(Reason.AUTHENTICATION, error.reason());
      assertTrue(error.getMessage().contains("OTHER=1"));
      assertTrue(error.getMessage().contains("THROTTLED=1"));
      assertTrue(error.getMessage().length() < 800);
    }
  }

  private static BulkIndexRequest batch() {
    final var batch = new BulkIndexRequest();
    batch.add(
        1,
        "{\"index\":{\"_index\":\"test\",\"_id\":\"1\"}}\n{}\n".getBytes(StandardCharsets.UTF_8));
    return batch;
  }

  private static final class Sink implements AutoCloseable {
    final HttpServer server;
    final AtomicReference<String> path = new AtomicReference<>();
    final AtomicReference<String> authorization = new AtomicReference<>();
    final AtomicReference<byte[]> body = new AtomicReference<>();

    Sink(int status, String response, long delay) throws Exception {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/",
          exchange -> {
            path.set(exchange.getRequestURI().getPath());
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            body.set(exchange.getRequestBody().readAllBytes());
            if (delay > 0) {
              try {
                Thread.sleep(delay);
              } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
              }
            }
            try {
              final byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
              exchange.sendResponseHeaders(status, status == 204 ? -1 : bytes.length);
              if (status != 204) {
                exchange.getResponseBody().write(bytes);
              }
            } finally {
              exchange.close();
            }
          });
      server.start();
    }

    ElasticsearchExporterConfiguration settings() {
      final var settings = new ElasticsearchExporterConfiguration();
      settings.url = "http://127.0.0.1:" + server.getAddress().getPort();
      return settings;
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
