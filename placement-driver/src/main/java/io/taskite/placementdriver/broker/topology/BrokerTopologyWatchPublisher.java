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
import io.taskite.topology.TopologyUpdateKind;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class BrokerTopologyWatchPublisher implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(BrokerTopologyWatchPublisher.class);
  private static final long PUBLICATION_LOG_INTERVAL_NANOS = Duration.ofSeconds(5).toNanos();

  private final Map<String, CopyOnWriteArrayList<BrokerTopologyWatchListener>> listeners =
      new ConcurrentHashMap<>();
  private final Map<String, TopologyUpdate> latestUpdates = new ConcurrentHashMap<>();
  private final Map<String, PublicationLog> publicationLogs = new ConcurrentHashMap<>();
  private final Consumer<Runnable> dispatcher;
  private final TopologyStreamMetrics metrics;

  public BrokerTopologyWatchPublisher() {
    this(Runnable::run, TopologyStreamMetrics.noop());
  }

  public BrokerTopologyWatchPublisher(final Consumer<Runnable> dispatcher) {
    this(dispatcher, TopologyStreamMetrics.noop());
  }

  public BrokerTopologyWatchPublisher(
      final Consumer<Runnable> dispatcher, final TopologyStreamMetrics metrics) {
    this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
  }

  public AutoCloseable subscribeToBrokerTopology(
      final String clusterId, final BrokerTopologyWatchListener listener) {
    listeners.computeIfAbsent(clusterId, ignored -> new CopyOnWriteArrayList<>()).add(listener);
    metrics.onSubscribed(clusterId);
    final TopologyUpdate update = latestUpdates.get(clusterId);
    if (update != null) {
      listener.onBrokerTopologyUpdate(update);
    }
    return () -> {
      removeListener(clusterId, listener);
      metrics.onUnsubscribed(clusterId);
    };
  }

  public void publishBrokerTopology(final ClusterTopology topology) {
    publishTopologyUpdate(TopologyUpdate.snapshot(topology));
  }

  public void publishTopologyUnavailable(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    publishTopologyUpdate(
        TopologyUpdate.unavailable(clusterId, clusterKey, appliedPosition, digest));
  }

  public void publishTopologyHeartbeat(final String clusterId) {
    final TopologyUpdate update = latestUpdates.get(clusterId);
    if (update == null || update.kind() == TopologyUpdateKind.DELETED) {
      return;
    }
    publishToSubscribers(
        TopologyUpdate.heartbeat(
            update.clusterId(), update.clusterKey(), update.appliedPosition(), update.digest()));
  }

  public void publishTopologyHeartbeats() {
    latestUpdates.keySet().forEach(this::publishTopologyHeartbeat);
  }

  public void publishTopologyDeleted(
      final String clusterId,
      final long clusterKey,
      final long appliedPosition,
      final String digest) {
    publishTopologyUpdate(TopologyUpdate.deleted(clusterId, clusterKey, appliedPosition, digest));
  }

  private void publishTopologyUpdate(final TopologyUpdate update) {
    final TopologyUpdate existing = latestUpdates.get(update.clusterId());
    if (sameRevisionAndContent(existing, update)) {
      return;
    }
    if (existing != null
        && existing.clusterKey() == update.clusterKey()
        && update.appliedPosition() < existing.appliedPosition()) {
      return;
    }
    if (existing != null
        && existing.kind() == TopologyUpdateKind.SNAPSHOT
        && update.kind() == TopologyUpdateKind.SNAPSHOT
        && existing.clusterKey() == update.clusterKey()
        && existing.digest().equals(update.digest())) {
      latestUpdates.put(update.clusterId(), update);
      return;
    }
    latestUpdates.put(update.clusterId(), update);
    metrics.onUpdate(update);
    if (LOG.isDebugEnabled()) {
      logPublishedUpdate(update);
    }
    publishToSubscribers(update);
  }

  private void logPublishedUpdate(final TopologyUpdate update) {
    final PublicationSummary summary =
        publicationLogs
            .computeIfAbsent(update.clusterId(), ignored -> new PublicationLog())
            .record(update, subscriptionCount(update.clusterId()), System.nanoTime());
    if (summary != null) {
      LOG.debug(
          "published topology stream updates: clusterId={}, clusterKey={}, latestAppliedPosition={}, "
              + "latestDigest={}, snapshots={}, unavailable={}, deleted={}, subscriptions={}",
          summary.clusterId(),
          summary.clusterKey(),
          summary.appliedPosition(),
          summary.digest(),
          summary.snapshots(),
          summary.unavailable(),
          summary.deleted(),
          summary.subscriptions());
    }
  }

  private void publishToSubscribers(final TopologyUpdate update) {
    final CopyOnWriteArrayList<BrokerTopologyWatchListener> subscribers =
        listeners.get(update.clusterId());
    if (subscribers == null || subscribers.isEmpty()) {
      return;
    }
    final List<BrokerTopologyWatchListener> recipients = List.copyOf(subscribers);
    dispatcher.accept(
        () -> {
          for (final BrokerTopologyWatchListener listener : recipients) {
            listener.onBrokerTopologyUpdate(update);
          }
        });
  }

  @Override
  public void close() {
    listeners.forEach(
        (clusterId, subscribers) -> {
          for (int index = 0; index < subscribers.size(); index++) {
            metrics.onUnsubscribed(clusterId);
          }
        });
    listeners.clear();
    latestUpdates.clear();
    publicationLogs.clear();
  }

  private void removeListener(final String clusterId, final BrokerTopologyWatchListener listener) {
    final CopyOnWriteArrayList<BrokerTopologyWatchListener> subscribers = listeners.get(clusterId);
    if (subscribers != null) {
      subscribers.remove(listener);
      if (subscribers.isEmpty()) {
        listeners.remove(clusterId, subscribers);
      }
    }
  }

  private int subscriptionCount(final String clusterId) {
    final CopyOnWriteArrayList<BrokerTopologyWatchListener> subscribers = listeners.get(clusterId);
    return subscribers == null ? 0 : subscribers.size();
  }

  private static boolean sameRevisionAndContent(
      final TopologyUpdate existing, final TopologyUpdate incoming) {
    return existing != null
        && existing.kind() == incoming.kind()
        && existing.clusterKey() == incoming.clusterKey()
        && existing.appliedPosition() == incoming.appliedPosition()
        && existing.digest().equals(incoming.digest());
  }

  private static final class PublicationLog {
    private long lastLoggedNanos;
    private int snapshots;
    private int unavailable;
    private int deleted;

    synchronized PublicationSummary record(
        final TopologyUpdate update, final int subscriptions, final long nowNanos) {
      switch (update.kind()) {
        case SNAPSHOT -> snapshots++;
        case UNAVAILABLE -> unavailable++;
        case DELETED -> deleted++;
        case HEARTBEAT -> {
          return null;
        }
      }
      if (lastLoggedNanos != 0 && nowNanos - lastLoggedNanos < PUBLICATION_LOG_INTERVAL_NANOS) {
        return null;
      }
      lastLoggedNanos = nowNanos;
      final PublicationSummary summary =
          new PublicationSummary(
              update.clusterId(),
              update.clusterKey(),
              update.appliedPosition(),
              update.digest(),
              snapshots,
              unavailable,
              deleted,
              subscriptions);
      snapshots = 0;
      unavailable = 0;
      deleted = 0;
      return summary;
    }
  }

  private record PublicationSummary(
      String clusterId,
      long clusterKey,
      long appliedPosition,
      String digest,
      int snapshots,
      int unavailable,
      int deleted,
      int subscriptions) {}
}
