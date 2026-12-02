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
package io.taskite.placementdriver.client.mapper;

import io.taskite.placementdriver.client.response.ClusterConfig;
import io.taskite.placementdriver.protocol.BrokerTopology;
import io.taskite.placementdriver.protocol.BrokerTopologyUpdate;
import io.taskite.placementdriver.protocol.GetClusterConfigResponse;
import io.taskite.protocol.Protocol;
import io.taskite.topology.BrokerEndpoint;
import io.taskite.topology.ClusterTopology;
import io.taskite.topology.Partition;
import io.taskite.topology.PartitionStatus;
import io.taskite.topology.TopologyUpdate;
import io.taskite.topology.TopologyUpdateKind;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class PlacementDriverResponseMapper {
  private static final String MISSING_CLUSTER_KEY =
      "PD returned configuration for cluster '%s' without clusterKey";
  private static final String RESERVED_CLUSTER_KEY =
      "PD returned configuration for Broker cluster '%s' with reserved clusterKey 0";
  private static final String MISSING_TOPOLOGY_METADATA =
      "PD returned topology for cluster '%s' without complete revision metadata";
  private static final String TOPOLOGY_METADATA_MISMATCH =
      "PD returned topology update with inconsistent snapshot metadata for cluster '%s'";

  private PlacementDriverResponseMapper() {}

  public static ClusterConfig toClusterConfig(final GetClusterConfigResponse response) {
    if (!response.hasClusterKey()) {
      throw new IllegalArgumentException(MISSING_CLUSTER_KEY.formatted(response.getClusterId()));
    }
    Protocol.validateClusterKey(response.getClusterKey());
    if (response.getClusterKey() == Protocol.PLACEMENT_DRIVER_CLUSTER_KEY) {
      throw new IllegalArgumentException(RESERVED_CLUSTER_KEY.formatted(response.getClusterId()));
    }
    return new ClusterConfig(
        response.getClusterId(),
        response.getClusterKey(),
        response.getClusterSize(),
        response.getPartitionSize(),
        response.getReplicationFactor(),
        response.getRemovedBrokersList());
  }

  public static ClusterTopology toClusterTopology(final BrokerTopology response) {
    requireTopologyMetadata(
        response.getClusterId(),
        response.getClusterKey(),
        response.getAppliedPosition(),
        response.getDigest());
    final Map<String, BrokerEndpoint> brokers = new LinkedHashMap<>();
    response
        .getBrokersList()
        .forEach(
            broker ->
                brokers.put(
                    broker.getBrokerId(),
                    new BrokerEndpoint(
                        broker.getBrokerId(),
                        broker.getHost(),
                        broker.getPort(),
                        broker.getRaftPort())));
    final List<Partition> partitions = new ArrayList<>();
    response
        .getPartitionsList()
        .forEach(
            partition ->
                partitions.add(
                    new Partition(
                        partition.getPartitionId(),
                        new Partition.Leadership(partition.getLeaderId(), partition.getTerm()),
                        new Partition.Membership(
                            partition.getReplicasList(),
                            partition.getLearnersList(),
                            partition.getPrioritiesMap(),
                            partition.getRecoveryEpoch()),
                        status(partition.getStatus()),
                        partition.getServiceReady())));
    return new ClusterTopology(
        response.getClusterId(),
        response.getClusterKey(),
        response.getAppliedPosition(),
        response.getDigest(),
        response.getPartitionSize(),
        response.getReplicationFactor(),
        partitions,
        brokers,
        Instant.ofEpochMilli(response.getUpdatedAtEpochMillis()));
  }

  public static TopologyUpdate toTopologyUpdate(final BrokerTopologyUpdate response) {
    final TopologyUpdateKind kind =
        switch (response.getKind()) {
          case BROKER_TOPOLOGY_SNAPSHOT -> TopologyUpdateKind.SNAPSHOT;
          case BROKER_TOPOLOGY_HEARTBEAT -> TopologyUpdateKind.HEARTBEAT;
          case BROKER_TOPOLOGY_UNAVAILABLE -> TopologyUpdateKind.UNAVAILABLE;
          case BROKER_TOPOLOGY_DELETED -> TopologyUpdateKind.DELETED;
          case BROKER_TOPOLOGY_UPDATE_KIND_UNSPECIFIED, UNRECOGNIZED ->
              throw new IllegalArgumentException("Broker topology update kind must be present");
        };
    if (kind == TopologyUpdateKind.SNAPSHOT) {
      final ClusterTopology snapshot = toClusterTopology(response.getTopology());
      if (!response.getClusterId().equals(snapshot.clusterId())
          || response.getClusterKey() != snapshot.clusterKey()
          || response.getAppliedPosition() != snapshot.version()
          || !response.getDigest().equals(snapshot.digest())) {
        throw new IllegalArgumentException(
            TOPOLOGY_METADATA_MISMATCH.formatted(response.getClusterId()));
      }
      return TopologyUpdate.snapshot(snapshot);
    }
    return switch (kind) {
      case HEARTBEAT ->
          TopologyUpdate.heartbeat(
              response.getClusterId(),
              response.getClusterKey(),
              response.getAppliedPosition(),
              response.getDigest());
      case UNAVAILABLE ->
          TopologyUpdate.unavailable(
              response.getClusterId(),
              response.getClusterKey(),
              response.getAppliedPosition(),
              response.getDigest());
      case DELETED ->
          TopologyUpdate.deleted(
              response.getClusterId(),
              response.getClusterKey(),
              response.getAppliedPosition(),
              response.getDigest());
      case SNAPSHOT -> throw new IllegalStateException("snapshot was handled above");
    };
  }

  private static PartitionStatus status(final String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("PD returned topology partition without status");
    }
    return PartitionStatus.valueOf(value);
  }

  private static void requireTopologyMetadata(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    if (clusterId == null
        || clusterId.isBlank()
        || clusterKey == Protocol.PLACEMENT_DRIVER_CLUSTER_KEY
        || appliedPosition <= 0
        || digest == null
        || digest.isBlank()) {
      throw new IllegalArgumentException(MISSING_TOPOLOGY_METADATA.formatted(clusterId));
    }
    Protocol.validateClusterKey(clusterKey);
  }
}
