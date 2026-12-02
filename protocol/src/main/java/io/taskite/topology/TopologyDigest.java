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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.Map;

/** Produces a stable digest for the routing-relevant content of one topology snapshot. */
public final class TopologyDigest {
  private TopologyDigest() {}

  public static String calculate(final ClusterTopology topology) {
    final StringBuilder canonical =
        new StringBuilder()
            .append(topology.clusterId())
            .append('|')
            .append(topology.clusterKey())
            .append('|')
            .append(topology.partitionSize())
            .append('|')
            .append(topology.replicationFactor())
            .append('|');
    topology.brokers().entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry ->
                canonical
                    .append(entry.getKey())
                    .append('@')
                    .append(entry.getValue().host())
                    .append(':')
                    .append(entry.getValue().port())
                    .append(':')
                    .append(entry.getValue().raftPort())
                    .append('|'));
    topology.partitions().stream()
        .sorted(Comparator.comparingInt(Partition::partitionId))
        .forEach(
            partition -> {
              canonical
                  .append(partition.partitionId())
                  .append(':')
                  .append(partition.leaderId())
                  .append(':')
                  .append(partition.term())
                  .append(':')
                  .append(partition.status())
                  .append(':')
                  .append(partition.serviceReady())
                  .append(':')
                  .append(partition.recoveryEpoch())
                  .append(':')
                  .append(partition.replicas().stream().sorted().toList())
                  .append(':')
                  .append(partition.learners().stream().sorted().toList())
                  .append(':');
              partition.priorities().entrySet().stream()
                  .sorted(Map.Entry.comparingByKey())
                  .forEach(
                      entry ->
                          canonical
                              .append(entry.getKey())
                              .append('=')
                              .append(entry.getValue())
                              .append(','));
              canonical.append('|');
            });
    return sha256(canonical.toString());
  }

  private static String sha256(final String value) {
    final byte[] digest;
    try {
      digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
    } catch (final NoSuchAlgorithmException error) {
      throw new IllegalStateException("SHA-256 is unavailable", error);
    }
    final StringBuilder encoded = new StringBuilder(digest.length * 2);
    for (final byte valueByte : digest) {
      encoded.append(Character.forDigit((valueByte >>> 4) & 0xF, 16));
      encoded.append(Character.forDigit(valueByte & 0xF, 16));
    }
    return encoded.toString();
  }
}
