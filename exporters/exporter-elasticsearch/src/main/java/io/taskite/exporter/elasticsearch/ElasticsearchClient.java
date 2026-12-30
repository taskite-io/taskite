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
import io.taskite.exporter.elasticsearch.ElasticsearchFailure.Reason;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.EnumMap;
import java.util.Map;
import org.apache.http.HttpHost;
import org.apache.http.conn.ConnectTimeoutException;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.message.BasicHeader;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.HttpAsyncResponseConsumerFactory;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;

/** Official pooled REST transport with strict whole-batch acknowledgement. */
final class ElasticsearchClient implements AutoCloseable {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final RestClient client;
  private final HttpAsyncResponseConsumerFactory responseConsumer;

  ElasticsearchClient(ElasticsearchExporterConfiguration settings) {
    settings.validate();
    final URI uri = settings.endpoint();
    responseConsumer =
        new HttpAsyncResponseConsumerFactory.HeapBufferedResponseConsumerFactory(
            settings.responseBytes);
    final int timeout = (int) settings.requestTimeout.toMillis();
    final var builder =
        RestClient.builder(new HttpHost(uri.getHost(), uri.getPort(), uri.getScheme()))
            .setHttpClientConfigCallback(
                http ->
                    http.setDefaultIOReactorConfig(
                        IOReactorConfig.custom().setIoThreadCount(1).build()))
            .setRequestConfigCallback(
                request ->
                    request
                        .setConnectTimeout(timeout)
                        .setSocketTimeout(timeout)
                        .setConnectionRequestTimeout(timeout));
    if (uri.getPath() != null && !uri.getPath().isBlank() && !uri.getPath().equals("/")) {
      builder.setPathPrefix(uri.getPath().replaceAll("/+$", ""));
    }
    if (!settings.username.isEmpty()) {
      builder.setDefaultHeaders(
          new BasicHeader[] {
            new BasicHeader(
                "Authorization",
                "Basic "
                    + Base64.getEncoder()
                        .encodeToString(
                            (settings.username + ":" + settings.password)
                                .getBytes(StandardCharsets.UTF_8)))
          });
    }
    client = builder.build();
  }

  void putTemplate(String path, JsonNode template) {
    final var response = request("PUT", path, template.toString().getBytes(StandardCharsets.UTF_8));
    if (!response.path("acknowledged").isBoolean()
        || !response.path("acknowledged").booleanValue()) {
      throw new ElasticsearchFailure(Reason.RESPONSE, "ES did not acknowledge resource " + path);
    }
  }

  void updateIndexSettings(String pattern, JsonNode settings) {
    putTemplate(
        "/" + pattern + "/_settings?allow_no_indices=true&ignore_unavailable=true", settings);
  }

  void flush(BulkIndexRequest batch) {
    final var response = request("POST", "/_bulk", batch.body());
    final var items = response.get("items");
    if (!response.path("errors").isBoolean()
        || items == null
        || !items.isArray()
        || items.size() != batch.size()) {
      throw new ElasticsearchFailure(
          Reason.RESPONSE,
          "ES Bulk response shape mismatch: expectedItems="
              + batch.size()
              + ", actualItems="
              + (items != null && items.isArray() ? items.size() : -1));
    }
    final Map<Reason, Integer> failures = new EnumMap<>(Reason.class);
    String sample = "";
    int ordinal = 0;
    for (final var item : items) {
      final var result = item.get("index");
      Reason reason = null;
      if (item.size() != 1
          || result == null
          || !result.path("status").isIntegralNumber()
          || !result.path("status").canConvertToInt()) {
        reason = Reason.RESPONSE;
      } else {
        final int status = result.path("status").intValue();
        if (status < 200 || status >= 300) {
          reason = ElasticsearchFailure.status(status, result.path("error").path("type").asText());
        } else if (result.has("error")) {
          reason = Reason.RESPONSE;
        }
      }
      if (reason != null) {
        failures.merge(reason, 1, Integer::sum);
        if (sample.isEmpty()) {
          sample = "ordinal=" + ordinal + ", category=" + reason.tag();
        }
      }
      ordinal++;
    }
    if (!failures.isEmpty()) {
      throw new ElasticsearchFailure(
          failures.keySet().iterator().next(),
          "ES Bulk item failures=" + failures + ", sample=" + sample);
    }
    if (response.path("errors").booleanValue()) {
      throw new ElasticsearchFailure(Reason.RESPONSE, "ES Bulk errors=true without failed items");
    }
  }

  private JsonNode request(String method, String path, byte[] body) {
    final int query = path.indexOf('?');
    final Request request = new Request(method, query < 0 ? path : path.substring(0, query));
    if (query >= 0) {
      for (String parameter : path.substring(query + 1).split("&")) {
        final String[] pair = parameter.split("=", 2);
        request.addParameter(pair[0], pair[1]);
      }
    }
    request.setOptions(
        request.getOptions().toBuilder().setHttpAsyncResponseConsumerFactory(responseConsumer));
    request.setEntity(
        new ByteArrayEntity(
            body,
            ContentType.create(
                path.equals("/_bulk") ? "application/x-ndjson" : "application/json")));
    try {
      final var response = client.performRequest(request);
      if (response.getEntity() == null) {
        throw new ElasticsearchFailure(
            Reason.RESPONSE, "ES " + path + " returned an empty response");
      }
      final byte[] content = EntityUtils.toByteArray(response.getEntity());
      try {
        final var parsed = JSON.readTree(content);
        if (parsed == null || !parsed.isObject()) {
          throw new ElasticsearchFailure(
              Reason.RESPONSE, "ES " + path + " returned no JSON object");
        }
        return parsed;
      } catch (IOException error) {
        throw new ElasticsearchFailure(Reason.RESPONSE, "ES " + path + " returned invalid JSON");
      }
    } catch (ResponseException error) {
      final int status = error.getResponse().getStatusLine().getStatusCode();
      String type = "";
      try {
        final var bodyError =
            JSON.readTree(EntityUtils.toByteArray(error.getResponse().getEntity()));
        if (bodyError != null) {
          type = bodyError.path("error").path("type").asText();
        }
      } catch (IOException ignored) {
        // Classification and HTTP status remain available when the response body cannot be read.
      }
      throw new ElasticsearchFailure(
          ElasticsearchFailure.status(status, type), "ES " + path + " returned HTTP " + status);
    } catch (IOException error) {
      Throwable cause = error;
      while (cause.getCause() != null
          && !(cause instanceof SocketTimeoutException)
          && !(cause instanceof ConnectTimeoutException)) {
        cause = cause.getCause();
      }
      throw new ElasticsearchFailure(
          cause instanceof SocketTimeoutException || cause instanceof ConnectTimeoutException
              ? Reason.TIMEOUT
              : Reason.IO,
          "ES request failed for " + path);
    }
  }

  @Override
  public void close() throws IOException {
    client.close();
  }
}
