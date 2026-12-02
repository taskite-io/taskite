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
package io.taskite.placementdriver.broker.topology;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.taskite.topology.TopologyUpdate;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Records low-cardinality metrics for PD's local topology stream publisher. */
public final class TopologyStreamMetrics {
  private static final TopologyStreamMetrics NOOP = new TopologyStreamMetrics();

  private final MeterRegistry registry;
  private final String nodeId;
  private final Map<String, AtomicInteger> subscriptions = new ConcurrentHashMap<>();
  private final Map<String, Counter> updates = new ConcurrentHashMap<>();

  private TopologyStreamMetrics() {
    registry = null;
    nodeId = "";
  }

  public TopologyStreamMetrics(final MeterRegistry registry, final String nodeId) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
  }

  public static TopologyStreamMetrics noop() {
    return NOOP;
  }

  public void onSubscribed(final String clusterId) {
    if (registry == null) {
      return;
    }
    subscriptions
        .computeIfAbsent(
            clusterId,
            id -> {
              final AtomicInteger value = new AtomicInteger();
              Gauge.builder("taskite_pd_topology_stream_subscriptions", value, AtomicInteger::get)
                  .tag("pd_node", nodeId)
                  .tag("cluster", id)
                  .register(registry);
              return value;
            })
        .incrementAndGet();
  }

  public void onUnsubscribed(final String clusterId) {
    final AtomicInteger value = subscriptions.get(clusterId);
    if (value != null) {
      value.updateAndGet(current -> Math.max(0, current - 1));
    }
  }

  public void onUpdate(final TopologyUpdate update) {
    if (registry == null) {
      return;
    }
    final String key = update.clusterId() + '\u0000' + update.kind().name();
    updates
        .computeIfAbsent(
            key,
            ignored ->
                Counter.builder("taskite_pd_topology_stream_updates")
                    .tag("pd_node", nodeId)
                    .tag("cluster", update.clusterId())
                    .tag("kind", update.kind().name().toLowerCase())
                    .register(registry))
        .increment();
  }
}
