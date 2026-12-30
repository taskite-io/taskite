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

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Per-open metrics. Registry ownership stays with the host. */
final class ElasticsearchMetrics implements AutoCloseable {
  private static final String PREFIX = "taskite_elasticsearch_exporter_";
  private final MeterRegistry registry;
  private final List<Meter> meters = new ArrayList<>();
  private final Map<ElasticsearchFailure.Reason, Counter> failed =
      new EnumMap<>(ElasticsearchFailure.Reason.class);
  private final Timer successDuration;
  private final Timer failureDuration;
  private final DistributionSummary bulkSize;
  private final Counter records;
  private final Counter bytes;
  private volatile double lastSuccess;

  ElasticsearchMetrics(MeterRegistry registry, Tags tags, Supplier<BulkIndexRequest> batch) {
    this.registry = registry;
    successDuration = duration(registry, tags, "success");
    failureDuration = duration(registry, tags, "failure");
    bulkSize = DistributionSummary.builder(PREFIX + "bulk_size").tags(tags).register(registry);
    records = Counter.builder(PREFIX + "exported_records").tags(tags).register(registry);
    bytes = Counter.builder(PREFIX + "exported_bytes").tags(tags).register(registry);
    meters.add(bulkSize);
    meters.add(records);
    meters.add(bytes);
    for (final var reason : ElasticsearchFailure.Reason.values()) {
      final var counter =
          Counter.builder(PREFIX + "failed_flush")
              .tags(tags)
              .tag("reason", reason.tag())
              .register(registry);
      failed.put(reason, counter);
      meters.add(counter);
    }
    meters.add(
        Gauge.builder(PREFIX + "buffer_records", batch, b -> b.get().size())
            .tags(tags)
            .strongReference(true)
            .register(registry));
    meters.add(
        Gauge.builder(PREFIX + "buffer_bytes", batch, b -> b.get().bytes())
            .tags(tags)
            .strongReference(true)
            .register(registry));
    meters.add(
        Gauge.builder(PREFIX + "last_successful_flush_timestamp_seconds", this, m -> m.lastSuccess)
            .tags(tags)
            .register(registry));
  }

  private Timer duration(MeterRegistry registry, Tags tags, String result) {
    final var timer =
        Timer.builder(PREFIX + "flush_duration")
            .tags(tags)
            .tag("result", result)
            .serviceLevelObjectives(
                Duration.ofMillis(1),
                Duration.ofMillis(5),
                Duration.ofMillis(10),
                Duration.ofMillis(25),
                Duration.ofMillis(50),
                Duration.ofMillis(100),
                Duration.ofMillis(250),
                Duration.ofMillis(500),
                Duration.ofSeconds(1),
                Duration.ofMillis(2500),
                Duration.ofSeconds(5),
                Duration.ofSeconds(10),
                Duration.ofSeconds(30))
            .register(registry);
    meters.add(timer);
    return timer;
  }

  void attempt(int size) {
    bulkSize.record(size);
  }

  void failed(long started, ElasticsearchFailure.Reason reason) {
    failureDuration.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    failed.get(reason).increment();
  }

  void succeeded(long started, BulkIndexRequest batch) {
    successDuration.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    records.increment(batch.size());
    bytes.increment(batch.bytes());
    lastSuccess = registry.config().clock().wallTime() / 1000.0;
  }

  @Override
  public void close() {
    meters.forEach(registry::remove);
    meters.clear();
  }
}
