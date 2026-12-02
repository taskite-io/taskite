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
package io.taskite.gateway;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.taskite.gateway.routing.GatewayTopologyCache;
import io.taskite.topology.ClusterTopology;
import io.taskite.topology.TopologyUpdate;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class GatewayTopologyCacheTest {
  @Test
  void acceptsOnlyMonotonicUpdatesForTheCurrentClusterKey() {
    final GatewayTopologyCache cache = new GatewayTopologyCache();

    assertTrue(cache.apply(TopologyUpdate.snapshot(topology(7, 10, "a"))));
    assertFalse(cache.apply(TopologyUpdate.snapshot(topology(7, 9, "older"))));
    assertFalse(cache.apply(TopologyUpdate.snapshot(topology(7, 10, "a"))));
    assertTrue(cache.apply(TopologyUpdate.snapshot(topology(8, 1, "new-key"))));
  }

  @Test
  void rejectsConflictingContentAtTheSameAppliedPosition() {
    final GatewayTopologyCache cache = new GatewayTopologyCache();
    cache.apply(TopologyUpdate.snapshot(topology(7, 10, "a")));

    assertThrows(
        IllegalStateException.class,
        () -> cache.apply(TopologyUpdate.snapshot(topology(7, 10, "b"))));
  }

  private static ClusterTopology topology(
      final long clusterKey, final long appliedPosition, final String digest) {
    return new ClusterTopology(
        "demo", clusterKey, appliedPosition, digest, 1, 1, List.of(), Map.of(), Instant.EPOCH);
  }
}
