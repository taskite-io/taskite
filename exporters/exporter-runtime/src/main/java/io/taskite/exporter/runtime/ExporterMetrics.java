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
package io.taskite.exporter.runtime;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.taskite.state.exporter.ExporterState;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** Gauges report durable confirmations, including IDs whose plugin failed to initialize. */
public final class ExporterMetrics implements AutoCloseable {
  private final MeterRegistry registry;
  private final List<Meter> meters = new ArrayList<>();
  private final String cluster;
  private final String partition;
  private final Tags commonTags;
  private final Map<String, DeliveryState> delivery = new HashMap<>();

  public ExporterMetrics(
      MeterRegistry registry,
      String cluster,
      long clusterKey,
      int partitionId,
      Set<String> ids,
      ExporterState positions,
      LongSupplier committed,
      Path dataDirectory) {
    this(
        registry,
        cluster,
        clusterKey,
        partitionId,
        ids,
        positions,
        committed,
        dataDirectory,
        Tags.empty());
  }

  public ExporterMetrics(
      MeterRegistry registry,
      String cluster,
      long clusterKey,
      int partitionId,
      Set<String> ids,
      ExporterState positions,
      LongSupplier committed,
      Path dataDirectory,
      Tags commonTags) {
    this.commonTags = commonTags;
    this.registry = registry;
    this.cluster = cluster;
    partition = Integer.toString(partitionId);
    final LongSupplier minimum =
        () ->
            ids.stream()
                .mapToLong(id -> positions.getPosition(clusterKey, partitionId, id).getPosition())
                .min()
                .orElse(-1);
    for (String id : ids) {
      final var state = new DeliveryState();
      state.acknowledged.set(positions.getPosition(clusterKey, partitionId, id).getPosition());
      delivery.put(id, state);
      meters.add(
          Gauge.builder(
                  "taskite_exporter_last_acknowledged_position", state, s -> s.acknowledged.get())
              .tags(tags(id))
              .register(registry));
      meters.add(
          Gauge.builder("taskite_exporter_active", state, s -> s.active.getAsBoolean() ? 1 : 0)
              .tags(tags(id))
              .register(registry));
      for (String stage : List.of("configure", "open", "export")) {
        final var counter =
            Counter.builder("taskite_exporter_delivery_retries")
                .tags(tags(id))
                .tag("stage", stage)
                .register(registry);
        state.retries.put(stage, counter);
        meters.add(counter);
      }
      meters.add(
          Gauge.builder(
                  "taskite_exporter_position",
                  positions,
                  s -> s.getPosition(clusterKey, partitionId, id).getPosition())
              .tags("cluster", cluster, "partition", partition, "exporter", id)
              .tags(commonTags)
              .strongReference(true)
              .register(registry));
    }
    gauge("taskite_exporter_min_position", minimum);
    gauge("taskite_exporter_committed_position", committed);
    gauge(
        "taskite_exporter_lag",
        () -> Math.max(0, committed.getAsLong() - Math.max(0, minimum.getAsLong())));
    gauge(
        "taskite_exporter_usable_disk_bytes",
        () -> {
          try {
            return Files.getFileStore(dataDirectory).getUsableSpace();
          } catch (Exception ignored) {
            return -1;
          }
        });
  }

  private void gauge(String name, LongSupplier value) {
    meters.add(
        Gauge.builder(name, value, LongSupplier::getAsLong)
            .tags("cluster", cluster, "partition", partition)
            .tags(commonTags)
            .strongReference(true)
            .register(registry));
  }

  MeterRegistry registry() {
    return registry;
  }

  Tags tags(String id) {
    return Tags.of("cluster", cluster, "partition", partition, "exporter", id).and(commonTags);
  }

  void active(String id, BooleanSupplier active) {
    delivery.get(id).active = active;
  }

  void acknowledged(String id, long position) {
    delivery.get(id).acknowledged.set(position);
  }

  void retry(String id, String stage) {
    final var state = delivery.get(id);
    if (state != null && state.retries.containsKey(stage)) {
      state.retries.get(stage).increment();
    }
  }

  private static final class DeliveryState {
    final AtomicLong acknowledged = new AtomicLong(-1);
    final Map<String, Counter> retries = new HashMap<>();
    volatile BooleanSupplier active = () -> false;
  }

  @Override
  public void close() {
    meters.forEach(registry::remove);
    meters.clear();
    delivery.clear();
  }
}
