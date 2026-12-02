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
package io.taskite.placementdriver.client.topology;

import io.taskite.placementdriver.client.Endpoint;
import io.taskite.placementdriver.protocol.PlacementDriverTopology;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Selects a stable, distributed order of PD endpoints for one topology stream. */
public final class TopologyEndpointSelector {
  private final List<Endpoint> bootstrapEndpoints;
  private final String instanceId = UUID.randomUUID().toString();

  public TopologyEndpointSelector(final List<Endpoint> bootstrapEndpoints) {
    this.bootstrapEndpoints = List.copyOf(bootstrapEndpoints);
  }

  public List<Endpoint> select(
      final String clusterId, final PlacementDriverTopology placementDriverTopology) {
    Objects.requireNonNull(clusterId, "clusterId");
    final List<Endpoint> candidates = new ArrayList<>();
    if (placementDriverTopology != null) {
      placementDriverTopology
          .getMembersList()
          .forEach(
              member -> {
                if (member.getEndpoint().isBlank()
                    && (member.getHost().isBlank() || member.getGrpcPort() <= 0)) {
                  return;
                }
                final String endpoint =
                    member.getEndpoint().isBlank()
                        ? member.getHost() + ":" + member.getGrpcPort()
                        : member.getEndpoint();
                try {
                  final Endpoint parsed = Endpoint.parse(endpoint);
                  if (!candidates.contains(parsed)) {
                    candidates.add(parsed);
                  }
                } catch (final IllegalArgumentException ignored) {
                  // Static bootstrap endpoints remain available for malformed member
                  // advertisements.
                }
              });
    }
    for (final Endpoint endpoint : bootstrapEndpoints) {
      if (!candidates.contains(endpoint)) {
        candidates.add(endpoint);
      }
    }
    candidates.sort(
        (left, right) ->
            Long.compareUnsigned(
                rendezvousScore(clusterId, right), rendezvousScore(clusterId, left)));
    return List.copyOf(candidates);
  }

  private long rendezvousScore(final String clusterId, final Endpoint endpoint) {
    final String value =
        instanceId + '\u0000' + clusterId + '\u0000' + endpoint.host() + ':' + endpoint.port();
    long hash = 0xcbf29ce484222325L;
    for (int index = 0; index < value.length(); index++) {
      hash ^= value.charAt(index);
      hash *= 0x100000001b3L;
    }
    return hash;
  }
}
