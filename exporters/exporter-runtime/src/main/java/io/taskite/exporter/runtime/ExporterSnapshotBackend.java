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
import io.taskite.protocol.record.ValueType;
import io.taskite.scheduler.future.ActorFuture;
import io.taskite.snapshot.PartitionStorageSnapshotBackend;
import io.taskite.snapshot.SnapshotLifecycleListener;
import io.taskite.snapshot.SnapshotLoadLifecycle;
import io.taskite.snapshot.SnapshotNotReadyException;
import io.taskite.snapshot.SnapshotStateBackend;
import io.taskite.state.PartitionStorage;
import io.taskite.streamplatform.logstream.LogStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Records H and C from a separate continuous log scan, then verifies the same RocksDB checkpoint.
 */
public final class ExporterSnapshotBackend implements SnapshotStateBackend, AutoCloseable {
  static final String MANIFEST = "taskite-exporter-boundary";
  private final PartitionStorageSnapshotBackend delegate;
  private final PartitionStorage storage;
  private final long clusterKey;
  private final int partitionId;
  private final Set<String> required;
  private final AtomicReference<LogStream> log;
  private volatile long snapshotC;
  private volatile long snapshotH;
  private volatile Set<String> verifiedIds = Set.of();
  private final ExecutorService preparations =
      Executors.newSingleThreadExecutor(
          task -> {
            final var thread = new Thread(task, "exporter-snapshot");
            thread.setDaemon(true);
            return thread;
          });

  public ExporterSnapshotBackend(
      PartitionStorage storage,
      SnapshotLifecycleListener listener,
      SnapshotLoadLifecycle lifecycle,
      long clusterKey,
      int partitionId,
      Set<String> required,
      AtomicReference<LogStream> log) {
    this.storage = storage;
    delegate = new PartitionStorageSnapshotBackend(storage, listener, lifecycle);
    this.clusterKey = clusterKey;
    this.partitionId = partitionId;
    this.required = Set.copyOf(required);
    this.log = log;
  }

  @Override
  public void save(Path path) {
    delegate.save(path);
  }

  @Override
  public void executeSnapshotPreparation(Runnable task) {
    preparations.execute(task);
  }

  @Override
  public void close() {
    preparations.shutdown();
  }

  @Override
  public void prepareSnapshot(Path path, long c) {
    long h = snapshotH;
    long covered = snapshotC;
    final var stream = log.get();
    if (stream == null) {
      throw new SnapshotNotReadyException("Exporter snapshot log is not ready");
    }
    try (final var reader = stream.newLogStreamReader()) {
      if (reader.snapshotPosition() > covered) {
        throw new IllegalStateException("Unverified exporter snapshot gap");
      }
      reader.seekToNextEvent(covered);
      final var metadata = new RecordMetadata();
      while (covered < c && reader.hasNext()) {
        final var event = reader.next();
        if (event.getPosition() != covered + 1 || event.getPosition() > c) {
          throw new IllegalStateException(
              "Exporter snapshot scan is not a continuous prefix at " + covered);
        }
        covered = event.getPosition();
        event.readMetadata(metadata);
        if (metadata.getValueType() != ValueType.EXPORTER_POSITION) {
          h = covered;
        }
      }
    }
    if (covered != c) {
      throw new SnapshotNotReadyException("Exporter snapshot scan has not covered " + c);
    }
    validateCheckpoint(path, c, h, required);
    try {
      Files.writeString(
          path.resolve(MANIFEST),
          "v2\n"
              + clusterKey
              + "\n"
              + partitionId
              + "\n"
              + c
              + "\n"
              + h
              + "\n"
              + required.stream()
                  .sorted()
                  .map(
                      id -> Base64.getEncoder().encodeToString(id.getBytes(StandardCharsets.UTF_8)))
                  .collect(Collectors.joining("\n"))
              + "\n");
    } catch (IOException e) {
      throw new IllegalStateException("Cannot write exporter snapshot proof", e);
    }
  }

  @Override
  public void validateSnapshot(Path path, long c) {
    if (!Files.exists(path.resolve(MANIFEST))) {
      // Native snapshots prove business state only; no exporter may borrow this boundary.
      delegate.validateSnapshot(path, c);
      return;
    }
    final var boundary = boundary(path);
    if (boundary.c() != c) {
      throw new IllegalStateException("Exporter snapshot application boundary mismatch");
    }
    validateCheckpoint(path, c, boundary.h(), boundary.ids());
  }

  private void validateCheckpoint(Path path, long c, long h, Set<String> ids) {
    try (final var checkpoint = storage.openCheckpoint(path)) {
      for (String id : ids) {
        final var position = checkpoint.getExporterState().getPosition(clusterKey, partitionId, id);
        if (position.getClusterKey() != clusterKey
            || position.getPartitionId() != partitionId
            || !position.getExporterId().equals(id)
            || position.getPosition() > c) {
          throw new IllegalStateException(
              "Exporter " + id + " has inconsistent checkpoint identity or position");
        }
        if (h > 0 && position.getPosition() < h) {
          throw new SnapshotNotReadyException(
              "Exporter " + id + " is behind snapshot H=" + h + ": " + position.getPosition());
        }
      }
    } catch (SnapshotNotReadyException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("Exporter checkpoint validation failed", e);
    }
  }

  public long verifiedPosition() {
    return snapshotC;
  }

  public boolean covers(String id, long persisted, long boundary) {
    return persisted >= boundary
        || (snapshotC >= boundary && verifiedIds.contains(id) && persisted >= snapshotH);
  }

  private record Boundary(long c, long h, Set<String> ids) {}

  private Boundary boundary(Path path) {
    try {
      final var lines = Files.readAllLines(path.resolve(MANIFEST));
      final boolean legacy = lines.size() == 4;
      final int offset = legacy ? 0 : 1;
      if ((!legacy && (lines.size() < 5 || !lines.getFirst().equals("v2")))
          || Long.parseLong(lines.get(offset)) != clusterKey
          || Integer.parseInt(lines.get(offset + 1)) != partitionId) {
        throw new IllegalStateException("Invalid exporter snapshot identity or version");
      }
      final long c = Long.parseLong(lines.get(offset + 2));
      final long h = Long.parseLong(lines.get(offset + 3));
      if (h < 0 || h > c) {
        throw new IllegalStateException("Invalid exporter snapshot boundary");
      }
      final Set<String> ids;
      if (legacy) {
        try (final var checkpoint = storage.openCheckpoint(path)) {
          ids = checkpoint.getExporterState().getExporterIds(clusterKey, partitionId);
        }
      } else {
        ids = new HashSet<>();
        for (final var encoded : lines.subList(5, lines.size())) {
          if (!encoded.isEmpty()) {
            final String id =
                new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
            if (id.isBlank() || !ids.add(id)) {
              throw new IllegalStateException("Invalid exporter snapshot ID");
            }
          }
        }
      }
      return new Boundary(c, h, Set.copyOf(ids));
    } catch (Exception e) {
      throw new IllegalStateException("Cannot read exporter snapshot proof", e);
    }
  }

  @Override
  public void load(Path path) {
    delegate.load(path);
  }

  @Override
  public ActorFuture<Void> beforeLoad() {
    return delegate.beforeLoad();
  }

  @Override
  public ActorFuture<Void> afterLoad() {
    return delegate.afterLoad();
  }

  @Override
  public void onSaveCompleted(Path path, long index, long term) {
    installBoundary(boundary(path));
    delegate.onSaveCompleted(path, index, term);
  }

  private void installBoundary(Boundary boundary) {
    verifiedIds = boundary.ids();
    snapshotH = boundary.h();
    snapshotC = boundary.c();
  }

  @Override
  public void onLoadCompleted(Path path, long index, long term) {
    installBoundary(boundary(path));
    delegate.onLoadCompleted(path, index, term);
  }

  @Override
  public void onLoadCompleted(Path path, long index, long term, long applicationPosition) {
    installBoundary(
        Files.exists(path.resolve(MANIFEST))
            ? boundary(path)
            : new Boundary(applicationPosition, applicationPosition, Set.of()));
    delegate.onLoadCompleted(path, index, term, applicationPosition);
  }
}
