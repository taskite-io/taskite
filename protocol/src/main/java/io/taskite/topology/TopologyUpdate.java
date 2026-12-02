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
package io.taskite.topology;

import io.taskite.protocol.Protocol;
import java.util.Objects;

/** An immutable, revisioned PD topology update. */
public record TopologyUpdate(
    TopologyUpdateKind kind,
    String clusterId,
    long clusterKey,
    long appliedPosition,
    String digest,
    ClusterTopology topology) {
  public TopologyUpdate {
    Objects.requireNonNull(kind, "kind");
    if (clusterId == null || clusterId.isBlank()) {
      throw new IllegalArgumentException("clusterId must be present");
    }
    Protocol.validateClusterKey(clusterKey);
    if (clusterKey == Protocol.PLACEMENT_DRIVER_CLUSTER_KEY) {
      throw new IllegalArgumentException("clusterKey 0 is reserved for placement-driver");
    }
    if (appliedPosition <= 0) {
      throw new IllegalArgumentException("appliedPosition must be positive");
    }
    digest = Objects.requireNonNull(digest, "digest");
    if (kind == TopologyUpdateKind.SNAPSHOT) {
      topology = Objects.requireNonNull(topology, "topology");
      if (digest.isBlank()) {
        throw new IllegalArgumentException("snapshot digest must be present");
      }
      if (!clusterId.equals(topology.clusterId())
          || clusterKey != topology.clusterKey()
          || appliedPosition != topology.version()
          || !digest.equals(topology.digest())) {
        throw new IllegalArgumentException("topology metadata must match update metadata");
      }
    } else if (topology != null) {
      throw new IllegalArgumentException("only SNAPSHOT updates may include topology");
    }
  }

  public static TopologyUpdate snapshot(final ClusterTopology topology) {
    Objects.requireNonNull(topology, "topology");
    return new TopologyUpdate(
        TopologyUpdateKind.SNAPSHOT,
        topology.clusterId(),
        topology.clusterKey(),
        topology.version(),
        topology.digest(),
        topology);
  }

  public static TopologyUpdate heartbeat(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    return new TopologyUpdate(
        TopologyUpdateKind.HEARTBEAT, clusterId, clusterKey, appliedPosition, digest, null);
  }

  public static TopologyUpdate unavailable(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    return new TopologyUpdate(
        TopologyUpdateKind.UNAVAILABLE, clusterId, clusterKey, appliedPosition, digest, null);
  }

  public static TopologyUpdate deleted(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    return new TopologyUpdate(
        TopologyUpdateKind.DELETED, clusterId, clusterKey, appliedPosition, digest, null);
  }
}
