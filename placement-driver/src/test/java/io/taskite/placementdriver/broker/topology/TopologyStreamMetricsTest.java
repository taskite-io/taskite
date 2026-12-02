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

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.taskite.topology.TopologyUpdate;
import org.junit.jupiter.api.Test;

final class TopologyStreamMetricsTest {
  @Test
  void recordsSubscriptionsAndUpdatesWithPdAndClusterLabels() {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    final TopologyStreamMetrics metrics = new TopologyStreamMetrics(registry, "meta-0");

    metrics.onSubscribed("demo");
    metrics.onUpdate(TopologyUpdate.unavailable("demo", 1, 7, ""));

    assertEquals(
        1,
        registry
            .get("taskite_pd_topology_stream_subscriptions")
            .tags("pd_node", "meta-0", "cluster", "demo")
            .gauge()
            .value());
    assertEquals(
        1,
        registry
            .get("taskite_pd_topology_stream_updates")
            .tags("pd_node", "meta-0", "cluster", "demo", "kind", "unavailable")
            .counter()
            .count());
  }
}
