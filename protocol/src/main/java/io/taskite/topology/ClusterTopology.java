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
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public record ClusterTopology(
    String clusterId,
    long clusterKey,
    long version,
    String digest,
    int partitionSize,
    int replicationFactor,
    List<Partition> partitions,
    Map<String, BrokerEndpoint> brokers,
    Instant updatedAt) {
  public ClusterTopology {
    if (clusterId == null || clusterId.isBlank()) {
      throw new IllegalArgumentException("clusterId must be present");
    }
    Protocol.validateClusterKey(clusterKey);
    if (clusterKey == Protocol.PLACEMENT_DRIVER_CLUSTER_KEY) {
      throw new IllegalArgumentException("clusterKey 0 is reserved for placement-driver");
    }
    if (version < 0) {
      throw new IllegalArgumentException("version must not be negative");
    }
    digest = Objects.requireNonNull(digest, "digest");
    updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
    partitions = List.copyOf(partitions);
    brokers = Map.copyOf(brokers);
  }

  public ClusterTopology withMetadata(
      final long clusterKey, final long appliedPosition, final String digest) {
    return new ClusterTopology(
        clusterId,
        clusterKey,
        appliedPosition,
        digest,
        partitionSize,
        replicationFactor,
        partitions,
        brokers,
        updatedAt);
  }

  public Optional<Partition> partition(int partitionId) {
    return partitions.stream()
        .filter(partition -> partition.partitionId() == partitionId)
        .findFirst();
  }

  public Optional<BrokerEndpoint> leaderEndpoint(int partitionId) {
    return partition(partitionId).map(Partition::leaderId).map(brokers::get);
  }
}
