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

import io.taskite.topology.ClusterTopology;
import io.taskite.topology.TopologyUpdate;

public interface BrokerTopologyWatchListener {
  default void onBrokerTopologyUpdate(final TopologyUpdate update) {
    switch (update.kind()) {
      case SNAPSHOT -> onBrokerTopology(update.topology());
      case UNAVAILABLE, DELETED -> onBrokerTopologyUnavailable(update.clusterId());
      case HEARTBEAT -> onBrokerTopologyHeartbeat(update);
    }
  }

  default void onBrokerTopology(final ClusterTopology topology) {}

  default void onBrokerTopologyUnavailable(final String clusterId) {}

  default void onBrokerTopologyHeartbeat(final TopologyUpdate update) {}
}
