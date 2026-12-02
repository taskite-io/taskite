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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class TopologyUpdateTest {
  @Test
  void rejectsReservedClusterKeyAndNonpositiveAppliedPosition() {
    assertThrows(
        IllegalArgumentException.class, () -> TopologyUpdate.heartbeat("demo", 0, 1, "topology-1"));
    assertThrows(
        IllegalArgumentException.class, () -> TopologyUpdate.heartbeat("demo", 1, 0, "topology-1"));
  }

  @Test
  void rejectsIncompleteOrInconsistentSnapshotMetadata() {
    final ClusterTopology topology = topology();

    assertDoesNotThrow(() -> TopologyUpdate.snapshot(topology));
    assertThrows(
        IllegalArgumentException.class,
        () -> new TopologyUpdate(TopologyUpdateKind.SNAPSHOT, "demo", 1, 1, "", topology));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TopologyUpdate(TopologyUpdateKind.SNAPSHOT, "demo", 1, 2, "topology-1", topology));
  }

  private static ClusterTopology topology() {
    return new ClusterTopology(
        "demo", 1, 1, "topology-1", 1, 1, List.of(), Map.of(), Instant.EPOCH);
  }
}
