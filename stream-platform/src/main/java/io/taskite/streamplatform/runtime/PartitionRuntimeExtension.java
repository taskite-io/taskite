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
package io.taskite.streamplatform.runtime;

import io.taskite.cluster.raft.jraft.JRaftPartition;
import io.taskite.snapshot.PartitionStorageSnapshotBackend;
import io.taskite.snapshot.SnapshotLifecycleListener;
import io.taskite.snapshot.SnapshotLoadLifecycle;
import io.taskite.snapshot.SnapshotStateBackend;
import io.taskite.state.PartitionStorage;
import io.taskite.streamplatform.logstream.LogStream;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionStep;

/** Optional domain service. Its transition futures must not depend on external plugin I/O. */
public interface PartitionRuntimeExtension {
  PartitionTransitionStep createStep(
      StreamPartitionConfig config, PartitionStorage storage, LogStream log, JRaftPartition raft);

  default SnapshotStateBackend snapshotBackend(
      PartitionStorage storage,
      SnapshotLifecycleListener listener,
      SnapshotLoadLifecycle lifecycle) {
    return new PartitionStorageSnapshotBackend(storage, listener, lifecycle);
  }
}
