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
package io.taskite.gateway.routing;

import io.taskite.topology.ClusterTopology;
import io.taskite.topology.TopologyUpdate;
import io.taskite.topology.TopologyUpdateKind;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/** Concurrent per-cluster read model used by request routing and topology actors. */
public final class GatewayTopologyCache {
  private final Map<String, ClusterTopology> topologies = new ConcurrentHashMap<>();
  private final Map<String, TopologyWatermark> watermarks = new ConcurrentHashMap<>();

  public boolean update(final ClusterTopology newTopology) {
    final ClusterTopology topology = Objects.requireNonNull(newTopology, "newTopology");
    return update(topology.clusterId(), topology);
  }

  public synchronized boolean update(final String clusterId, final ClusterTopology newTopology) {
    return apply(TopologyUpdate.snapshot(newTopology), clusterId);
  }

  public synchronized boolean apply(final TopologyUpdate update) {
    return apply(update, update.clusterId());
  }

  private boolean apply(final TopologyUpdate update, final String clusterId) {
    final String expectedClusterId = requireClusterId(clusterId);
    final TopologyUpdate currentUpdate = Objects.requireNonNull(update, "update");
    if (!expectedClusterId.equals(currentUpdate.clusterId())) {
      throw new IllegalArgumentException(
          "placement-driver returned topology for cluster `"
              + currentUpdate.clusterId()
              + "` while `"
              + expectedClusterId
              + "` was requested");
    }
    final TopologyWatermark current = watermarks.get(expectedClusterId);
    if (current != null) {
      if (currentUpdate.clusterKey() < current.clusterKey()) {
        return false;
      }
      if (current.clusterKey() == currentUpdate.clusterKey()) {
        if (current.appliedPosition() > currentUpdate.appliedPosition()) {
          return false;
        }
        if (current.appliedPosition() == currentUpdate.appliedPosition()) {
          if (!current.digest().equals(currentUpdate.digest())) {
            throw new IllegalStateException(
                "placement-driver returned conflicting topology content at applied position "
                    + currentUpdate.appliedPosition()
                    + " for cluster `"
                    + expectedClusterId
                    + "`");
          }
          return false;
        }
      }
    }
    watermarks.put(
        expectedClusterId,
        new TopologyWatermark(
            currentUpdate.clusterKey(), currentUpdate.appliedPosition(), currentUpdate.digest()));
    if (currentUpdate.kind() == TopologyUpdateKind.SNAPSHOT) {
      topologies.put(expectedClusterId, currentUpdate.topology());
    } else if (currentUpdate.kind() != TopologyUpdateKind.HEARTBEAT) {
      topologies.remove(expectedClusterId);
    }
    return true;
  }

  public Optional<ClusterTopology> find(final String clusterId) {
    return Optional.ofNullable(topologies.get(requireClusterId(clusterId)));
  }

  public boolean contains(final String clusterId) {
    return topologies.containsKey(requireClusterId(clusterId));
  }

  public Set<String> knownClusterIds() {
    return Collections.unmodifiableSet(new LinkedHashSet<>(new TreeSet<>(topologies.keySet())));
  }

  public ClusterTopology current(final String clusterId) {
    final String requiredClusterId = requireClusterId(clusterId);
    final ClusterTopology current = topologies.get(requiredClusterId);
    if (current == null) {
      throw new IllegalStateException(
          "topology cache is not initialized for cluster `" + requiredClusterId + "`");
    }
    return current;
  }

  private static String requireClusterId(final String clusterId) {
    if (clusterId == null || clusterId.isBlank()) {
      throw new IllegalArgumentException("clusterId must be present");
    }
    return clusterId;
  }

  private record TopologyWatermark(long clusterKey, long appliedPosition, String digest) {}
}
