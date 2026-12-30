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
package io.taskite.streamplatform.test;

import io.taskite.cluster.raft.jraft.JRaftPartition;
import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.UnifiedRecordValue;
import io.taskite.snapshot.SnapshotLifecycleListener;
import io.taskite.snapshot.SnapshotLoadLifecycle;
import io.taskite.snapshot.SnapshotStateBackend;
import io.taskite.state.PartitionStorage;
import io.taskite.streamplatform.logstream.LogAppendEntry;
import io.taskite.streamplatform.logstream.LogStream;
import io.taskite.streamplatform.logstream.LoggedEvent;
import io.taskite.streamplatform.runtime.PartitionRuntimeExtension;
import io.taskite.streamplatform.runtime.StreamPartitionConfig;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionStep;
import java.util.concurrent.TimeUnit;

/**
 * Runs the supplied extension on a real partition and appends committed input for integration
 * tests.
 */
public final class PartitionRuntimeFixture implements PartitionRuntimeExtension {
  private final PartitionRuntimeExtension delegate;
  private volatile PartitionStorage storage;
  private volatile SnapshotStateBackend backend;
  private volatile PartitionTransitionStep step;
  private volatile LogStream log;

  public PartitionRuntimeFixture(PartitionRuntimeExtension delegate) {
    this.delegate = delegate;
  }

  @Override
  public SnapshotStateBackend snapshotBackend(
      PartitionStorage storage,
      SnapshotLifecycleListener listener,
      SnapshotLoadLifecycle lifecycle) {
    this.storage = storage;
    backend = delegate.snapshotBackend(storage, listener, lifecycle);
    return backend;
  }

  @Override
  public PartitionTransitionStep createStep(
      StreamPartitionConfig config,
      PartitionStorage storage,
      LogStream stream,
      JRaftPartition raft) {
    log = stream;
    step = delegate.createStep(config, storage, stream, raft);
    return step;
  }

  public long append(long key, RecordMetadata metadata, UnifiedRecordValue value) {
    return log.append(LogAppendEntry.of(key, metadata, value), -1).join(5, TimeUnit.SECONDS);
  }

  public static LoggedEvent committedEvent(
      long key, RecordMetadata metadata, UnifiedRecordValue value, long position) {
    return LoggedEvent.of(LogAppendEntry.of(key, metadata, value), position, 0, 0);
  }

  public PartitionStorage storage() {
    return storage;
  }

  public SnapshotStateBackend backend() {
    return backend;
  }

  public PartitionTransitionStep step() {
    return step;
  }
}
