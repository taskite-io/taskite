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
package io.taskite.broker.topology;

import io.taskite.broker.BrokerConfig;
import io.taskite.broker.common.PlacementDriverErrorClassifier;
import io.taskite.broker.runtime.BrokerRuntime;
import io.taskite.placementdriver.client.Client;
import io.taskite.placementdriver.client.TopologyChangeListener;
import io.taskite.scheduler.ConcurrencyControl;
import io.taskite.scheduler.ScheduledTimer;
import io.taskite.topology.ClusterTopology;
import io.taskite.topology.TopologyUpdate;
import io.taskite.topology.TopologyUpdateKind;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Maintains the Broker's committed placement-driver topology view and watch lifecycle. */
public final class BrokerTopologyActor implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(BrokerTopologyActor.class);
  private static final Duration TOPOLOGY_WATCH_RETRY_DELAY = Duration.ofSeconds(1);

  private final BrokerConfig config;
  private final BrokerRuntime runtime;
  private final ConcurrencyControl concurrencyControl;
  private final Client client;
  private final Runnable registrationLost;
  private final Runnable topologyObserved;
  private final Runnable localBrokerRemoved;
  private ScheduledTimer refreshTimer;
  private ScheduledTimer watchRetryTimer;
  private ScheduledTimer heartbeatTimer;
  private AutoCloseable topologyWatch;
  private ClusterTopology latestTopology;
  private boolean removalCheckInFlight;
  private long lastTopologySignalNanos;
  private volatile boolean closed;

  public BrokerTopologyActor(
      final BrokerConfig config, final Context context, final Callbacks callbacks) {
    this.config = Objects.requireNonNull(config, "config");
    runtime = Objects.requireNonNull(context.runtime(), "runtime");
    concurrencyControl = Objects.requireNonNull(context.concurrencyControl(), "concurrencyControl");
    client = Objects.requireNonNull(context.client(), "client");
    registrationLost = Objects.requireNonNull(callbacks.registrationLost(), "registrationLost");
    topologyObserved = Objects.requireNonNull(callbacks.topologyObserved(), "topologyObserved");
    localBrokerRemoved =
        Objects.requireNonNull(callbacks.localBrokerRemoved(), "localBrokerRemoved");
  }

  public record Context(
      BrokerRuntime runtime, ConcurrencyControl concurrencyControl, Client client) {}

  public record Callbacks(
      Runnable registrationLost, Runnable topologyObserved, Runnable localBrokerRemoved) {}

  public void start() {
    scheduleTopologyRefresh();
  }

  public void onBrokerRegistered() {
    startTopologyWatch();
    refreshTopology();
    lastTopologySignalNanos = System.nanoTime();
    scheduleTopologyHeartbeatCheck();
  }

  private void refreshTopology() {
    if (closed) {
      return;
    }
    try {
      client
          .topology(config.clusterId())
          .whenComplete(
              (topology, error) ->
                  concurrencyControl.run(
                      () -> {
                        if (closed) {
                          return;
                        }
                        if (error != null) {
                          LOG.warn(
                              "broker {} failed to refresh topology from placement-driver",
                              config.brokerId(),
                              error);
                          if (requiresRegistration(error)) {
                            registrationLost.run();
                            return;
                          }
                          scheduleTopologyRefresh();
                          return;
                        }
                        observeTopology(topology);
                        scheduleTopologyRefresh();
                      }));
    } catch (final RuntimeException error) {
      LOG.warn(
          "broker {} failed to refresh topology from placement-driver synchronously",
          config.brokerId(),
          error);
      concurrencyControl.run(this::scheduleTopologyRefresh);
    }
  }

  private void startTopologyWatch() {
    if (topologyWatch != null || closed) {
      return;
    }
    topologyWatch =
        client.watchBrokerTopology(
            config.clusterId(),
            new TopologyChangeListener() {
              @Override
              public void onTopologyUpdate(final TopologyUpdate update) {
                concurrencyControl.run(
                    () -> {
                      if (!closed) {
                        lastTopologySignalNanos = System.nanoTime();
                        observeTopologyUpdate(update, "stream");
                      }
                    });
              }

              @Override
              public long appliedPosition() {
                return latestTopology == null ? 0 : latestTopology.version();
              }

              @Override
              public void onTopologyWatchFailed(final Throwable error) {
                if (!closed) {
                  LOG.warn("broker {} topology watch disconnected", config.brokerId(), error);
                  concurrencyControl.run(
                      () -> {
                        closeTopologyWatch();
                        scheduleTopologyWatchRetry();
                      });
                }
              }
            });
  }

  private void observeTopology(final ClusterTopology topology) {
    observeTopologyUpdate(TopologyUpdate.snapshot(topology), "reconciliation");
  }

  private void observeTopologyUpdate(final TopologyUpdate update, final String source) {
    if (update.kind() == TopologyUpdateKind.HEARTBEAT) {
      return;
    }
    if (update.kind() != TopologyUpdateKind.SNAPSHOT) {
      return;
    }
    final ClusterTopology topology = update.topology();
    if (topology.clusterKey() != runtime.clusterKey()) {
      LOG.warn(
          "broker {} ignored topology for unexpected cluster key {}",
          config.brokerId(),
          topology.clusterKey());
      return;
    }
    if (latestTopology != null) {
      if (topology.clusterKey() < latestTopology.clusterKey()) {
        return;
      }
      if (latestTopology.clusterKey() == topology.clusterKey()) {
        if (topology.version() < latestTopology.version()) {
          return;
        }
        if (topology.version() == latestTopology.version()) {
          if (!latestTopology.digest().equals(topology.digest())) {
            LOG.error(
                "broker {} received conflicting topology content at applied position {}",
                config.brokerId(),
                topology.version());
          }
          return;
        }
      }
    }
    final ClusterTopology previousTopology = latestTopology;
    latestTopology = topology;
    runtime.updateTopology(topology);
    LOG.debug(
        "broker {} accepted topology update: clusterId={}, clusterKey={}, appliedPosition={}, "
            + "digest={}, source={}",
        config.brokerId(),
        topology.clusterId(),
        topology.clusterKey(),
        topology.version(),
        topology.digest(),
        source);
    if (isLocalRemovalCandidate(topology)) {
      confirmLocalRemoval();
    } else if (localPartitionAssignmentChanged(previousTopology, topology)) {
      topologyObserved.run();
    }
  }

  private boolean localPartitionAssignmentChanged(
      final ClusterTopology previous, final ClusterTopology current) {
    return previous == null
        || !localPartitionAssignments(previous).equals(localPartitionAssignments(current));
  }

  private List<LocalPartitionAssignment> localPartitionAssignments(final ClusterTopology topology) {
    return topology.partitions().stream()
        .filter(
            partition ->
                partition.voters().contains(config.brokerId())
                    || partition.learners().contains(config.brokerId()))
        .map(
            partition ->
                new LocalPartitionAssignment(
                    partition.partitionId(),
                    partition.voters().stream().sorted().toList(),
                    partition.learners().stream().sorted().toList(),
                    Map.copyOf(new TreeMap<>(partition.priorities())),
                    partition.recoveryEpoch()))
        .sorted(Comparator.comparingInt(LocalPartitionAssignment::partitionId))
        .toList();
  }

  private boolean isLocalRemovalCandidate(final ClusterTopology topology) {
    if (topology.brokers().containsKey(config.brokerId())) {
      return false;
    }
    return topology.partitions().stream()
        .noneMatch(
            partition ->
                partition.voters().contains(config.brokerId())
                    || partition.learners().contains(config.brokerId()));
  }

  private void confirmLocalRemoval() {
    if (closed || removalCheckInFlight) {
      return;
    }
    removalCheckInFlight = true;
    try {
      client
          .clusterConfig(config.clusterId())
          .whenComplete(
              (clusterConfig, error) ->
                  concurrencyControl.run(
                      () -> {
                        removalCheckInFlight = false;
                        if (closed) {
                          return;
                        }
                        if (error != null) {
                          LOG.debug(
                              "broker {} failed to confirm removal from placement-driver",
                              config.brokerId(),
                              error);
                          return;
                        }
                        if (clusterConfig.removedBrokers().contains(config.brokerId())
                            && latestTopology != null
                            && isLocalRemovalCandidate(latestTopology)) {
                          stopAfterLocalRemoval();
                        }
                      }));
    } catch (final RuntimeException error) {
      removalCheckInFlight = false;
      LOG.debug(
          "broker {} failed to confirm removal from placement-driver synchronously",
          config.brokerId(),
          error);
    }
  }

  private void stopAfterLocalRemoval() {
    close();
    LOG.info("stop removed broker {} after committed membership removal", config.brokerId());
    try {
      localBrokerRemoved.run();
    } catch (final RuntimeException error) {
      LOG.error("failed to stop removed broker {}", config.brokerId(), error);
    }
  }

  private void scheduleTopologyRefresh() {
    if (closed) {
      return;
    }
    if (refreshTimer != null) {
      refreshTimer.cancel();
    }
    refreshTimer =
        concurrencyControl.schedule(topologyReconciliationDelay(), this::refreshTopology);
  }

  private void scheduleTopologyWatchRetry() {
    if (closed) {
      return;
    }
    if (watchRetryTimer != null) {
      watchRetryTimer.cancel();
    }
    watchRetryTimer =
        concurrencyControl.schedule(TOPOLOGY_WATCH_RETRY_DELAY, this::startTopologyWatch);
  }

  private void scheduleTopologyHeartbeatCheck() {
    if (closed) {
      return;
    }
    if (heartbeatTimer != null) {
      heartbeatTimer.cancel();
    }
    heartbeatTimer =
        concurrencyControl.schedule(
            config.registration().topologyHeartbeatGrace(),
            () -> {
              if (closed) {
                return;
              }
              final long elapsedNanos = System.nanoTime() - lastTopologySignalNanos;
              if (elapsedNanos >= config.registration().topologyHeartbeatGrace().toNanos()) {
                LOG.warn(
                    "broker {} topology watch heartbeat timed out; reconnecting",
                    config.brokerId());
                closeTopologyWatch();
                startTopologyWatch();
                refreshTopology();
              }
              scheduleTopologyHeartbeatCheck();
            });
  }

  private Duration topologyReconciliationDelay() {
    final Duration interval = config.registration().topologyReconciliationInterval();
    final double jitter = config.registration().topologyReconciliationJitter();
    if (jitter == 0) {
      return interval;
    }
    final double factor = ThreadLocalRandom.current().nextDouble(1 - jitter, 1 + jitter);
    return Duration.ofMillis(Math.max(1, Math.round(interval.toMillis() * factor)));
  }

  private static boolean requiresRegistration(final Throwable error) {
    final String message = PlacementDriverErrorClassifier.unwrap(error).getMessage();
    return message != null
        && (message.contains("NO_BROKER_REGISTERED") || message.contains("NO_ONLINE_BROKER"));
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    if (refreshTimer != null) {
      refreshTimer.cancel();
    }
    if (watchRetryTimer != null) {
      watchRetryTimer.cancel();
    }
    if (heartbeatTimer != null) {
      heartbeatTimer.cancel();
    }
    closeTopologyWatch();
  }

  private void closeTopologyWatch() {
    if (topologyWatch == null) {
      return;
    }
    try {
      topologyWatch.close();
    } catch (final Exception error) {
      LOG.warn("broker {} failed to close topology watch", config.brokerId(), error);
    } finally {
      topologyWatch = null;
    }
  }

  private record LocalPartitionAssignment(
      int partitionId,
      List<String> voters,
      List<String> learners,
      Map<String, Integer> priorities,
      long recoveryEpoch) {}
}
