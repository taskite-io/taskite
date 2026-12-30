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
package io.taskite.exporter.runtime;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.taskite.cluster.raft.RaftRole;
import io.taskite.cluster.raft.jraft.JRaftPartition;
import io.taskite.scheduler.future.ActorFuture;
import io.taskite.scheduler.future.CompletableActorFuture;
import io.taskite.snapshot.PartitionStorageSnapshotBackend;
import io.taskite.snapshot.SnapshotLifecycleListener;
import io.taskite.snapshot.SnapshotLoadLifecycle;
import io.taskite.snapshot.SnapshotStateBackend;
import io.taskite.state.PartitionStorage;
import io.taskite.state.exporter.DbMutableExporterState;
import io.taskite.state.processing.StateStoreProcessingStore;
import io.taskite.streamplatform.api.record.TypedEventRegistry;
import io.taskite.streamplatform.logstream.LogStream;
import io.taskite.streamplatform.runtime.PartitionRuntimeExtension;
import io.taskite.streamplatform.runtime.StreamPartitionConfig;
import io.taskite.streamplatform.runtime.transition.PartitionRole;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionContext;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionStep;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;

public final class ExporterPartitionRuntime implements PartitionRuntimeExtension {
  private static final Duration RETRY_DELAY = Duration.ofMillis(250);
  private final long clusterKey;
  private final int partitionId;
  private final Map<String, ExporterConfiguration> exporters;
  private final ExporterRepository repository;
  private final MeterRegistry registry;
  private final String clusterId;
  private final TypedEventRegistry events;
  private final Tags commonTags;
  private final AtomicReference<LogStream> log = new AtomicReference<>();
  private ExporterSnapshotBackend snapshots;
  private ExporterDirector director;
  private ExporterPhase phase = ExporterPhase.EXPORTING;

  public ExporterPartitionRuntime(
      long clusterKey,
      String clusterId,
      int partitionId,
      Map<String, ExporterConfiguration> exporters,
      ExporterRepository repository,
      MeterRegistry registry,
      TypedEventRegistry events) {
    this(clusterKey, clusterId, partitionId, exporters, repository, registry, events, Tags.empty());
  }

  public ExporterPartitionRuntime(
      long clusterKey,
      String clusterId,
      int partitionId,
      Map<String, ExporterConfiguration> exporters,
      ExporterRepository repository,
      MeterRegistry registry,
      TypedEventRegistry events,
      Tags commonTags) {
    this.commonTags = commonTags;
    this.events = events;
    this.clusterKey = clusterKey;
    this.partitionId = partitionId;
    this.exporters = ExporterConfiguration.immutableMap(exporters);
    this.repository = repository;
    this.registry = registry;
    this.clusterId = clusterId;
  }

  @Override
  public SnapshotStateBackend snapshotBackend(
      PartitionStorage storage,
      SnapshotLifecycleListener listener,
      SnapshotLoadLifecycle lifecycle) {
    if (exporters.isEmpty()) {
      return new PartitionStorageSnapshotBackend(storage, listener, lifecycle);
    }
    snapshots =
        new ExporterSnapshotBackend(
            storage, listener, lifecycle, clusterKey, partitionId, exporters.keySet(), log);
    return snapshots;
  }

  public synchronized void pauseExporting() {
    phase = ExporterPhase.PAUSED;
    if (director != null) {
      director.pauseExporting();
    }
  }

  public synchronized Set<String> bootstrapRequiredIds() {
    return director == null ? Set.of() : director.bootstrapRequiredIds();
  }

  public synchronized void softPauseExporting() {
    phase = ExporterPhase.SOFT_PAUSED;
    if (director != null) {
      director.softPauseExporting();
    }
  }

  public synchronized void resumeExporting() {
    phase = ExporterPhase.EXPORTING;
    if (director != null) {
      director.resumeExporting();
    }
  }

  private synchronized ExporterDirector bindDirector(ExporterDirector next) {
    director = next;
    switch (phase) {
      case PAUSED -> next.pauseExporting();
      case SOFT_PAUSED -> next.softPauseExporting();
      case EXPORTING -> {}
      case CLOSED -> next.invalidate();
    }
    return next;
  }

  private synchronized void releaseDirector() {
    director = null;
    phase = ExporterPhase.CLOSED;
  }

  @Override
  public PartitionTransitionStep createStep(
      StreamPartitionConfig partitionConfig,
      PartitionStorage storage,
      LogStream stream,
      JRaftPartition raft) {
    log.set(stream);
    if (exporters.isEmpty()) {
      return new PartitionTransitionStep() {
        public ActorFuture<Void> prepareTransition(
            PartitionTransitionContext context, long term, PartitionRole role) {
          return CompletableActorFuture.completed(null);
        }

        public ActorFuture<Void> transitionTo(
            PartitionTransitionContext context, long term, PartitionRole role) {
          if (role != PartitionRole.INACTIVE) {
            final var store = new StateStoreProcessingStore(storage);
            final var transaction = store.getCurrentTransaction();
            try {
              new DbMutableExporterState(store).reconcile(clusterKey, partitionId, Set.of());
              transaction.commit();
            } catch (Exception error) {
              try {
                transaction.rollback();
              } catch (Exception rollback) {
                error.addSuppressed(rollback);
              }
              throw new IllegalStateException(
                  "Cannot remove exporter state from partition " + partitionId, error);
            }
          }
          return CompletableActorFuture.completed(null);
        }

        public String getName() {
          return "EmptyExporters";
        }
      };
    }
    final var executor =
        new ScheduledThreadPoolExecutor(
            1,
            task -> {
              final Thread thread = new Thread(task, "exporter-" + partitionId);
              thread.setDaemon(true);
              return thread;
            });
    executor.setRemoveOnCancelPolicy(true);
    executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    final var metrics =
        exporters.isEmpty()
            ? null
            : new ExporterMetrics(
                registry,
                clusterId,
                clusterKey,
                partitionId,
                exporters.keySet(),
                storage.getExporterState(),
                raft::committedPosition,
                partitionConfig.dataDirectory(),
                commonTags);
    return new ExporterDirectorPartitionTransitionStep(
        repository,
        executor,
        (role, context) -> {
          final long term = raft.term();
          return bindDirector(
              new ExporterDirector(
                  clusterKey,
                  partitionId,
                  storage,
                  stream,
                  executor,
                  RETRY_DELAY,
                  () ->
                      raft.term() == term
                          && (role == PartitionRole.LEADER
                              ? raft.role() == RaftRole.LEADER
                              : raft.role() != RaftRole.LEADER),
                  () ->
                      context.getStreamProcessor() != null
                          && context.getStreamProcessor().isRecovered(),
                  raft::committedPosition,
                  raft::appliedPosition,
                  snapshots,
                  role == PartitionRole.LEADER,
                  events,
                  metrics));
        },
        () -> {
          releaseDirector();
          if (metrics != null) {
            metrics.close();
          }
          if (snapshots != null) {
            snapshots.close();
          }
        });
  }
}
