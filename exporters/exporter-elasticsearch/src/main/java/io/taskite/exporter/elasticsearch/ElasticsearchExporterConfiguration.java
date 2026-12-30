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

import java.net.URI;
import java.time.Duration;

public final class ElasticsearchExporterConfiguration {
  public String url = "http://localhost:9200";
  public ElasticsearchIndexSettings index = new ElasticsearchIndexSettings();
  public int bulkSize = 1000;
  public int bulkBytes = 5 * 1024 * 1024;
  public int responseBytes = 16 * 1024 * 1024;
  public Duration flushInterval = Duration.ofSeconds(1);
  public Duration requestTimeout = Duration.ofSeconds(10);
  public Duration retryDelay = Duration.ofSeconds(1);
  public Duration retryMaxDelay = Duration.ofSeconds(30);
  public Duration blockedRetryDelay = Duration.ofSeconds(30);
  public String username = "";
  public String password = "";

  void validate() {
    endpoint();
    if (index == null) {
      throw new IllegalArgumentException("ES index settings must not be null");
    }
    index.validate();
    if (bulkSize < 1
        || bulkBytes < 1
        || responseBytes < 1
        || username == null
        || password == null) {
      throw new IllegalArgumentException("Invalid ES Bulk or authentication settings");
    }
    durationMillis(requestTimeout, "request-timeout");
    durationMillis(flushInterval, "flush-interval");
    final long initial = durationMillis(retryDelay, "retry-delay");
    final long maximum = durationMillis(retryMaxDelay, "retry-max-delay");
    durationMillis(blockedRetryDelay, "blocked-retry-delay");
    if (maximum < initial) {
      throw new IllegalArgumentException("ES retry-max-delay must be at least retry-delay");
    }
  }

  URI endpoint() {
    final URI uri;
    try {
      uri = URI.create(url);
    } catch (IllegalArgumentException | NullPointerException error) {
      // URI syntax errors embed the complete input, including any accidentally supplied secret.
      throw new IllegalArgumentException("Invalid ES url syntax");
    }
    if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
        || uri.getHost() == null
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || uri.getUserInfo() != null
        || uri.getPort() == 0
        || uri.getPort() > 65535) {
      throw new IllegalArgumentException(
          "ES url must be an HTTP(S) endpoint without credentials or query");
    }
    return uri;
  }

  private static long durationMillis(Duration duration, String field) {
    try {
      final long millis = duration == null ? 0 : duration.toMillis();
      if (millis >= 1 && millis <= Integer.MAX_VALUE) {
        return millis;
      }
    } catch (ArithmeticException ignored) {
      // Normalize overflow into a field-level configuration error.
    }
    throw new IllegalArgumentException("ES " + field + " must be between 1ms and 2147483647ms");
  }
}
