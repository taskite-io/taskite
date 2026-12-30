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

import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;
import io.taskite.state.PartitionStorage;
import io.taskite.state.exporter.DbMutableExporterState;
import io.taskite.state.processing.StateStoreProcessingStore;
import io.taskite.streamplatform.api.record.TypedEventRegistry;
import io.taskite.streamplatform.logstream.LogRecordAwaiter;
import io.taskite.streamplatform.logstream.LogStream;
import io.taskite.streamplatform.logstream.LogStreamReader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A shared reader and a serial container cursor, isolated from business actors and Raft threads.
 */
public final class ExporterDirector {
  private static final Logger LOG = LoggerFactory.getLogger(ExporterDirector.class);
  private final TypedEventRegistry events;
  private final ExporterMetrics metrics;
  private final long clusterKey;
  private final int partitionId;
  private final PartitionStorage storage;
  private final LogStream log;
  private final ScheduledThreadPoolExecutor executor;
  private final Duration retryDelay;
  private final BooleanSupplier validRole;
  private final BooleanSupplier recovered;
  private final LongSupplier committedPosition;
  private final LongSupplier appliedPosition;
  private final ExporterSnapshotBackend snapshots;
  private final boolean active;
  private final List<ExporterContainer> containers = new ArrayList<>();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final AtomicBoolean wakeup = new AtomicBoolean();
  private final LogRecordAwaiter listener = this::wake;
  private LogStreamReader reader;
  private final RecordDeliveryCursor cursor = new RecordDeliveryCursor();
  private volatile Set<String> bootstrapRequiredIds = Set.of();
  private long scannedPosition;
  private boolean started;
  private volatile boolean retrying;
  private long nextStartupLog;
  private long nextDeliveryLog;
  private volatile ExporterPhase phase = ExporterPhase.EXPORTING;

  public ExporterDirector(
      long clusterKey,
      int partitionId,
      PartitionStorage storage,
      LogStream log,
      ScheduledThreadPoolExecutor executor,
      Duration retryDelay,
      BooleanSupplier validRole,
      BooleanSupplier recovered,
      LongSupplier committedPosition,
      LongSupplier appliedPosition,
      ExporterSnapshotBackend snapshots,
      boolean active,
      TypedEventRegistry events,
      ExporterMetrics metrics) {
    this.metrics = metrics;
    this.events = events;
    this.clusterKey = clusterKey;
    this.partitionId = partitionId;
    this.storage = storage;
    this.log = log;
    this.executor = executor;
    this.retryDelay = retryDelay;
    this.validRole = validRole;
    this.recovered = recovered;
    this.snapshots = snapshots;
    this.active = active;
    this.committedPosition = committedPosition;
    this.appliedPosition = appliedPosition;
  }

  public void start(Map<String, ExporterDescriptor> descriptors) {
    executor.execute(() -> initialize(descriptors));
  }

  private boolean valid() {
    return !closed.get() && validRole.getAsBoolean();
  }

  private void initialize(Map<String, ExporterDescriptor> descriptors) {
    if (!valid()) {
      cleanup();
      return;
    }
    if (!recovered.getAsBoolean()) {
      executor.schedule(
          () -> initialize(descriptors), retryDelay.toMillis(), TimeUnit.MILLISECONDS);
      return;
    }
    String id = "";
    String phase = "reader";
    try {
      if (active) {
        reader = log.newLogStreamReader();
      }
      phase = "construct";
      for (final var descriptor : descriptors.values()) {
        id = descriptor.getId();
        containers.add(
            new ExporterContainer(
                descriptor,
                clusterKey,
                partitionId,
                storage.getExporterState(),
                log,
                executor,
                () -> active && valid(),
                () -> this.phase == ExporterPhase.EXPORTING,
                () -> this.phase == ExporterPhase.SOFT_PAUSED,
                appliedPosition,
                metrics));
        if (!valid()) {
          cleanup();
          return;
        }
      }
      phase = "configure";
      for (final var container : containers) {
        id = container.descriptor.getId();
        container.configure();
        if (!valid()) {
          cleanup();
          return;
        }
      }
      // Descriptor success, rather than the set of successfully constructed containers, authorizes
      // removal.
      final var store = new StateStoreProcessingStore(storage);
      final var transaction = store.getCurrentTransaction();
      try {
        new DbMutableExporterState(store).reconcile(clusterKey, partitionId, descriptors.keySet());
        transaction.commit();
      } catch (Throwable error) {
        transaction.rollback();
        throw error;
      }
      if (active) {
        log.registerRecordAvailableListener(listener);
      }
      for (final var container : containers) {
        container.initPosition();
        if (active
            && reader.snapshotPosition() > Math.max(0, container.persisted)
            && (snapshots == null
                || !snapshots.covers(
                    container.descriptor.getId(),
                    container.persisted,
                    reader.snapshotPosition()))) {
          container.needsBootstrap = true;
          final Long start = container.descriptor.startPosition(partitionId);
          if (container.persisted == -1
              && start != null
              && snapshots != null
              && start == reader.snapshotPosition()
              && start == snapshots.verifiedPosition()) {
            LOG.warn(
                "Exporter explicitly starts after historical coverage boundary: partition={}, exporter={}, coverageStart={}",
                partitionId,
                container.descriptor.getId(),
                start);
            container.beginBootstrap(start);
          } else {
            LOG.error(
                "Exporter NEEDS_BOOTSTRAP: partition={}, exporter={}, persisted={}, snapshot={}, configuredStart={}",
                partitionId,
                container.descriptor.getId(),
                container.persisted,
                reader.snapshotPosition(),
                start);
          }
        }
      }
      finishStartup(descriptors);
    } catch (Throwable error) {
      if (metrics != null && valid()) {
        metrics.retry(id, phase.equals("open") ? "open" : "configure");
      }
      if (System.nanoTime() >= nextStartupLog) {
        nextStartupLog = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        LOG.error(
            "Exporter startup failed: partition={}, exporter={}, phase={}",
            partitionId,
            id,
            phase,
            error);
      }
      cleanup();
      if (valid()) {
        executor.schedule(
            () -> initialize(descriptors), retryDelay.toMillis(), TimeUnit.MILLISECONDS);
      }
    }
  }

  public Set<String> bootstrapRequiredIds() {
    return bootstrapRequiredIds;
  }

  private void finishStartup(Map<String, ExporterDescriptor> descriptors) {
    if (!valid()) {
      cleanup();
      return;
    }
    String id = "";
    try {
      boolean ready = true;
      for (final var container : containers) {
        id = container.descriptor.getId();
        ready &= container.finishBootstrap();
      }
      if (!ready) {
        executor.schedule(
            () -> finishStartup(descriptors), retryDelay.toMillis(), TimeUnit.MILLISECONDS);
        return;
      }
      bootstrapRequiredIds =
          containers.stream()
              .filter(c -> c.needsBootstrap)
              .map(c -> c.descriptor.getId())
              .collect(Collectors.toUnmodifiableSet());
      if (active) {
        for (final var container : containers) {
          id = container.descriptor.getId();
          if (!container.needsBootstrap) {
            container.open();
          }
          if (!valid()) {
            cleanup();
            return;
          }
        }
        final long minimum =
            containers.stream()
                .filter(c -> !c.needsBootstrap)
                .mapToLong(c -> c.persisted)
                .min()
                .orElse(reader.snapshotPosition());
        final long start = Math.max(Math.max(0, minimum), reader.snapshotPosition());
        reader.seekToNextEvent(start);
        scannedPosition = start;
      }
      started = true;
      if (active) {
        wake();
        pollPositions();
      }
    } catch (Throwable error) {
      if (metrics != null && valid()) {
        metrics.retry(id, "open");
      }
      if (System.nanoTime() >= nextStartupLog) {
        nextStartupLog = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        LOG.error("Exporter open failed: partition={}", partitionId, error);
      }
      cleanup();
      if (valid()) {
        executor.schedule(
            () -> initialize(descriptors), retryDelay.toMillis(), TimeUnit.MILLISECONDS);
      }
    }
  }

  public void pauseExporting() {
    phase = ExporterPhase.PAUSED;
  }

  public void softPauseExporting() {
    phase = ExporterPhase.SOFT_PAUSED;
    wake();
  }

  public void resumeExporting() {
    phase = ExporterPhase.EXPORTING;
    wake();
  }

  public ExporterPhase getPhase() {
    return closed.get() ? ExporterPhase.CLOSED : phase;
  }

  public void invalidate() {
    if (closed.compareAndSet(false, true)) {
      log.removeRecordAvailableListener(listener);
      executor.execute(this::cleanup);
    }
  }

  private void wake() {
    if (valid() && active && wakeup.compareAndSet(false, true)) {
      executor.execute(
          () -> {
            wakeup.set(false);
            readNextEvent();
          });
    }
  }

  private void readNextEvent() {
    if (!started || !valid() || phase == ExporterPhase.PAUSED || retrying) {
      return;
    }
    String deliveryStage = "read";
    try {
      for (int count = 0; count < 64 && valid() && phase != ExporterPhase.PAUSED; count++) {
        if (cursor.pending == null) {
          if (!reader.hasNext()) {
            // The commit signal can precede journal reader visibility. Preserve that signal.
            if (scannedPosition < committedPosition.getAsLong()) {
              retrying = true;
              executor.schedule(
                  () -> {
                    retrying = false;
                    readNextEvent();
                  },
                  retryDelay.toMillis(),
                  TimeUnit.MILLISECONDS);
            }
            return;
          }
          cursor.pending = reader.next();
        }
        if (cursor.metadata == null) {
          deliveryStage = "decode";
          cursor.readMetadata();
          if (cursor.pending.getPosition() != scannedPosition + 1
              && (snapshots == null
                  || !containers.stream()
                      .filter(c -> !c.needsBootstrap)
                      .allMatch(
                          c ->
                              snapshots.covers(
                                  c.descriptor.getId(),
                                  c.persisted,
                                  cursor.pending.getPosition() - 1)))) {
            invalidate();
            throw new IllegalStateException("Unverified exporter log gap after " + scannedPosition);
          }
          scannedPosition = cursor.pending.getPosition();
          // Exclude internal confirmations before either delivery or skipped-position advancement.
          if (cursor.metadata.getValueType() == ValueType.EXPORTER_POSITION) {
            cursor.clear();
            continue;
          }
          cursor.containerIndex = 0;
          cursor.record = null;
        }
        while (cursor.containerIndex < containers.size() && valid()) {
          final var container = containers.get(cursor.containerIndex);
          final long position = cursor.pending.getPosition();
          if (!container.needsBootstrap && position > container.persisted) {
            if (isApplicationRecord(cursor.metadata) && container.accepts(cursor.metadata)) {
              deliveryStage = "decode";
              final var record = cursor.decode(partitionId, events);
              deliveryStage = "export";
              container.deliver(record);
            } else {
              container.skipped(position);
            }
          }
          cursor.containerIndex++;
        }
        if (cursor.containerIndex < containers.size()) {
          return;
        }
        cursor.clear();
        deliveryStage = "read";
      }
      wake();
    } catch (Throwable error) {
      final String id =
          cursor.containerIndex < containers.size()
              ? containers.get(cursor.containerIndex).descriptor.getId()
              : "reader";
      if (metrics != null && valid()) {
        metrics.retry(id, "export");
      }
      if (System.nanoTime() >= nextDeliveryLog) {
        nextDeliveryLog = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        LOG.warn(
            "Exporter delivery failed: partition={}, exporter={}, position={}, stage={}; retrying same container",
            partitionId,
            id,
            cursor.pending == null ? -1 : cursor.pending.getPosition(),
            deliveryStage,
            error);
      }
      retrying = true;
      executor.schedule(
          () -> {
            retrying = false;
            readNextEvent();
          },
          retryDelay.toMillis(),
          TimeUnit.MILLISECONDS);
    }
  }

  private boolean isApplicationRecord(RecordMetadata metadata) {
    if (metadata.getRecordType() != RecordType.EVENT
        && metadata.getRecordType() != RecordType.COMMAND
        && metadata.getRecordType() != RecordType.COMMAND_REJECTION) {
      return false;
    }
    return metadata.getValueType() != ValueType.EXPORTER_POSITION
        && events.isRegistered(metadata.getValueType());
  }

  private void pollPositions() {
    if (!valid() || !started) {
      return;
    }
    for (final var container : containers) {
      try {
        container.persistPosition();
      } catch (Throwable error) {
        LOG.warn(
            "Exporter position failed: partition={}, exporter={}",
            partitionId,
            container.descriptor.getId(),
            error);
      }
    }
    executor.schedule(this::pollPositions, retryDelay.toMillis(), TimeUnit.MILLISECONDS);
  }

  private void cleanup() {
    started = false;
    log.removeRecordAvailableListener(listener);
    for (final var container : containers) {
      container.close();
    }
    if (reader != null) {
      reader.close();
      reader = null;
    }
    containers.clear();
    cursor.clear();
    retrying = false;
  }
}
