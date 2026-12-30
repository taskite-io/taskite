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

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;

/** One network retry budget shared by schema, timer flush and delivery-triggered flush. */
final class BatchRetryState {
  private final ElasticsearchExporterConfiguration settings;
  private final LongSupplier clock;
  private long deadline;
  private int attempts;
  private ElasticsearchFailure.Reason reason;

  BatchRetryState(ElasticsearchExporterConfiguration settings, LongSupplier clock) {
    this.settings = settings;
    this.clock = clock;
  }

  void beforeAttempt() {
    if (!ready()) {
      throw new ElasticsearchFailure(reason, "ES exporter is waiting for its retry deadline");
    }
  }

  boolean ready() {
    return attempts == 0 || clock.getAsLong() - deadline >= 0;
  }

  void failed(RuntimeException error) {
    reason =
        error instanceof ElasticsearchFailure failure
            ? failure.reason()
            : ElasticsearchFailure.Reason.OTHER;
    attempts = Math.min(attempts + 1, 31);
    final long delay;
    if (reason == ElasticsearchFailure.Reason.AUTHENTICATION
        || reason == ElasticsearchFailure.Reason.MAPPING) {
      delay = settings.blockedRetryDelay.toNanos();
    } else {
      final long maximum = settings.retryMaxDelay.toNanos();
      final long initial = settings.retryDelay.toNanos();
      final long multiplier = 1L << Math.min(attempts - 1, 20);
      final long cap = initial >= maximum / multiplier ? maximum : initial * multiplier;
      // Equal jitter prevents a zero-delay retry loop while spreading recovering partitions.
      delay = cap / 2 + ThreadLocalRandom.current().nextLong(Math.max(1, cap - cap / 2));
    }
    deadline = clock.getAsLong() + delay;
  }

  void succeeded() {
    attempts = 0;
    reason = null;
  }

  Duration nextDelay() {
    if (ready()) {
      return settings.flushInterval;
    }
    return Duration.ofNanos(Math.max(1, deadline - clock.getAsLong()));
  }
}
