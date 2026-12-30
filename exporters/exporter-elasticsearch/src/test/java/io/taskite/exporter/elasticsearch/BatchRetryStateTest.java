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

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class BatchRetryStateTest {
  @Test
  void allCallersShareTheDeadlineAndSuccessResetsBackoff() {
    final var clock = new AtomicLong();
    final var settings = new ElasticsearchExporterConfiguration();
    final var retry = new BatchRetryState(settings, clock::get);
    retry.failed(new ElasticsearchFailure(ElasticsearchFailure.Reason.THROTTLED, "throttled"));
    for (int i = 0; i < 100; i++) {
      assertThrows(ElasticsearchFailure.class, retry::beforeAttempt);
    }
    assertTrue(retry.nextDelay().compareTo(Duration.ofMillis(500)) >= 0);
    assertTrue(retry.nextDelay().compareTo(Duration.ofSeconds(1)) <= 0);
    clock.addAndGet(retry.nextDelay().toNanos());
    assertDoesNotThrow(retry::beforeAttempt);
    retry.succeeded();
    assertEquals(settings.flushInterval, retry.nextDelay());
    retry.failed(new ElasticsearchFailure(ElasticsearchFailure.Reason.AUTHENTICATION, "denied"));
    assertEquals(settings.blockedRetryDelay, retry.nextDelay());
  }

  @Test
  void repeatedFailuresStayBoundedEvenWithLargestAllowedDelays() {
    final var settings = new ElasticsearchExporterConfiguration();
    settings.retryDelay = Duration.ofMillis(Integer.MAX_VALUE);
    settings.retryMaxDelay = settings.retryDelay;
    final var clock = new AtomicLong();
    final var retry = new BatchRetryState(settings, clock::get);
    for (int i = 0; i < 60; i++) {
      retry.failed(new ElasticsearchFailure(ElasticsearchFailure.Reason.IO, "unreachable"));
      assertTrue(retry.nextDelay().isPositive());
      assertTrue(retry.nextDelay().compareTo(settings.retryMaxDelay) <= 0);
      clock.addAndGet(retry.nextDelay().toNanos());
    }
  }
}
