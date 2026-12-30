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

import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.Exporter;
import io.taskite.protocol.Protocol;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.broker.ExporterPositionIntent;
import io.taskite.scheduler.ScheduledTimer;
import io.taskite.scheduler.future.ActorFuture;
import io.taskite.state.exporter.ExporterState;
import io.taskite.streamplatform.logstream.LogAppendEntry;
import io.taskite.streamplatform.logstream.LogStream;
import io.taskite.streamplatform.record.TypedRecordImpl;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class ExporterContainer implements Controller {
  private static final Logger LOG = LoggerFactory.getLogger(ExporterContainer.class);
  final ExporterDescriptor descriptor;
  long persisted = -1;
  boolean needsBootstrap;
  private final Exporter exporter;
  private final ExporterDescriptor.PluginContext context;
  private final Set<ScheduledTimer> timers = ConcurrentHashMap.newKeySet();
  private volatile boolean opened;
  private volatile boolean openSucceeded;
  private volatile boolean disposed;
  private long delivered = -1;
  private long acknowledged = -1;
  private long skipped = -1;
  private long candidate = -1;
  private boolean metadataPresent;
  private byte[] candidateMetadata = new byte[0];
  private long metadataVersion;
  private long submittedMetadataVersion;
  private ActorFuture<Long> append;
  private long submittedPosition = -1;
  private long commandPosition = -1;
  private final long clusterKey;
  private final int partitionId;
  private final ExporterState state;
  private final LogStream log;
  private final ScheduledThreadPoolExecutor executor;
  private final BooleanSupplier validRole;
  private final BooleanSupplier exporting;
  private final BooleanSupplier softPaused;
  private final LongSupplier appliedPosition;
  private final ExporterMetrics metrics;
  private boolean initializing;

  ExporterContainer(
      final ExporterDescriptor descriptor,
      final long clusterKey,
      final int partitionId,
      final ExporterState state,
      final LogStream log,
      final ScheduledThreadPoolExecutor executor,
      final BooleanSupplier validRole,
      final BooleanSupplier exporting,
      final BooleanSupplier softPaused,
      final LongSupplier appliedPosition,
      final ExporterMetrics metrics)
      throws Exception {
    this.clusterKey = clusterKey;
    this.partitionId = partitionId;
    this.state = state;
    this.log = log;
    this.executor = executor;
    this.validRole = validRole;
    this.exporting = exporting;
    this.softPaused = softPaused;
    this.appliedPosition = appliedPosition;
    this.metrics = metrics;
    this.descriptor = descriptor;
    exporter = descriptor.newInstance();
    context =
        metrics == null
            ? descriptor.context(clusterKey, partitionId)
            : descriptor.context(
                clusterKey, partitionId, metrics.registry(), metrics.tags(descriptor.getId()));
    if (metrics != null) {
      metrics.active(
          descriptor.getId(), () -> valid() && openSucceeded && exporting.getAsBoolean());
    }
  }

  private boolean valid() {
    return !disposed && opened && validRole.getAsBoolean();
  }

  void configure() throws Exception {
    descriptor.invoke(
        () -> {
          exporter.configure(context);
          return null;
        });
  }

  void initPosition() {
    final var stored = stored();
    persisted = stored.getPosition();
    delivered = persisted;
    acknowledged = persisted;
    if (metrics != null) {
      metrics.acknowledged(descriptor.getId(), acknowledged);
    }
    candidate = persisted;
  }

  void beginBootstrap(final long position) {
    initializing = true;
    candidate = position;
  }

  boolean finishBootstrap() {
    if (!initializing) {
      return true;
    }
    persistPosition();
    if (persisted < candidate) {
      return false;
    }
    initializing = false;
    needsBootstrap = false;
    initPosition();
    return true;
  }

  void open() throws Exception {
    opened = true;
    descriptor.invoke(
        () -> {
          exporter.open(this);
          return null;
        });
    openSucceeded = true;
  }

  boolean accepts(final RecordMetadata metadata) {
    return context.filter().acceptType(metadata.getRecordType())
        && context.filter().acceptValue(metadata.getValueType());
  }

  void deliver(final TypedRecordImpl record) throws Exception {
    if (!valid()) {
      return;
    }
    delivered = Math.max(delivered, record.getPosition());
    descriptor.invoke(
        () -> {
          exporter.export(record);
          return null;
        });
  }

  void skipped(final long position) {
    skipped = Math.max(skipped, position);
    if (acknowledged >= delivered) {
      candidate = Math.max(candidate, skipped);
    }
  }

  @Override
  public void updateLastExportedRecordPosition(final long position) {
    confirm(position, null);
  }

  @Override
  public void updateLastExportedRecordPosition(final long position, final byte[] metadata) {
    confirm(position, metadata.clone());
  }

  @Override
  public long getLastExportedRecordPosition() {
    return stored().getPosition();
  }

  @Override
  public ScheduledTimer scheduleCancellableTask(final Duration delay, final Runnable task) {
    if (!valid()) {
      return () -> {};
    }
    final var timer = new ContainerTimer();
    timers.add(timer);
    final var future =
        executor.schedule(
            () -> {
              timers.remove(timer);
              if (!valid()) {
                return;
              }
              try {
                descriptor.invoke(
                    () -> {
                      task.run();
                      return null;
                    });
              } catch (final Throwable error) {
                LOG.warn(
                    "Exporter timer failed: partition={}, exporter={}",
                    partitionId,
                    descriptor.getId(),
                    error);
              }
            },
            delay.toNanos(),
            TimeUnit.NANOSECONDS);
    timer.attach(future);
    return timer;
  }

  @Override
  public Optional<byte[]> readMetadata() {
    final var stored = stored();
    return stored.isMetadataPresent() ? Optional.of(stored.getMetadata()) : Optional.empty();
  }

  private void confirm(final long position, final byte[] metadata) {
    if (!valid()) {
      return;
    }
    executor.execute(
        () -> {
          if (!valid()) {
            return;
          }
          if (position > delivered || position < acknowledged) {
            LOG.warn(
                "Invalid exporter confirmation: partition={}, exporter={}, position={}, delivered={}",
                partitionId,
                descriptor.getId(),
                position,
                delivered);
            return;
          }
          if (position <= acknowledged) {
            return;
          }
          acknowledged = position;
          if (metrics != null) {
            metrics.acknowledged(descriptor.getId(), acknowledged);
          }
          candidate = Math.max(candidate, position);
          if (acknowledged >= delivered) {
            candidate = Math.max(candidate, skipped);
          }
          if (metadata != null) {
            candidateMetadata = metadata;
            metadataPresent = true;
            metadataVersion++;
          }
        });
  }

  private ExporterPositionRecord stored() {
    return state.getPosition(clusterKey, partitionId, descriptor.getId());
  }

  void persistPosition() {
    final long current = stored().getPosition();
    persisted = current;
    if (append != null) {
      if (current >= submittedPosition) {
        append = null;
        if (metadataVersion == submittedMetadataVersion) {
          metadataPresent = false;
        }
      } else if (append.isDone()) {
        try {
          commandPosition = append.join();
        } catch (final Throwable error) {
          append = null;
          throw error;
        }
        // A committed command with an unknown apply result remains the sole outstanding command.
        if (appliedPosition.getAsLong() < commandPosition) {
          return;
        }
        append = null;
      } else {
        return;
      }
    }
    if (softPaused.getAsBoolean()
        || candidate <= current
        || disposed
        || !validRole.getAsBoolean()
        || (!opened && !initializing)) {
      return;
    }
    final var update =
        new ExporterPositionRecord()
            .setClusterKey(clusterKey)
            .setPartitionId(partitionId)
            .setExporterId(descriptor.getId())
            .setExpectedPosition(current)
            .setPosition(candidate)
            .setMetadataPresent(metadataPresent)
            .setMetadata(candidateMetadata);
    submittedPosition = candidate;
    commandPosition = -1;
    submittedMetadataVersion = metadataVersion;
    append =
        log.append(
            LogAppendEntry.of(
                Protocol.encodeKey(clusterKey, partitionId, 0),
                new RecordMetadata()
                    .recordType(RecordType.COMMAND)
                    .valueType(ValueType.EXPORTER_POSITION)
                    .intent(ExporterPositionIntent.UPDATE),
                update),
            -1);
  }

  void close() {
    if (disposed) {
      return;
    }
    disposed = true;
    timers.forEach(ScheduledTimer::cancel);
    timers.clear();
    if (opened) {
      try {
        descriptor.invoke(
            () -> {
              exporter.close();
              return null;
            });
      } catch (final Throwable error) {
        LOG.warn(
            "Exporter close failed: partition={}, exporter={}",
            partitionId,
            descriptor.getId(),
            error);
      }
    }
  }

  private final class ContainerTimer implements ScheduledTimer {
    private ScheduledFuture<?> future;
    private boolean cancelled;

    synchronized void attach(final ScheduledFuture<?> scheduled) {
      future = scheduled;
      if (cancelled) {
        future.cancel(false);
      }
    }

    @Override
    public synchronized void cancel() {
      cancelled = true;
      if (future != null) {
        future.cancel(false);
      }
      timers.remove(this);
    }
  }
}
