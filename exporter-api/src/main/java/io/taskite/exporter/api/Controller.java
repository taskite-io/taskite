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
package io.taskite.exporter.api;

import io.taskite.scheduler.ScheduledTimer;
import java.time.Duration;
import java.util.Optional;

public interface Controller {
  /**
   * Cumulatively confirms every matching record through {@code position}. Call only after the
   * external sink durably accepts the whole prefix. Confirmation is replicated asynchronously; a
   * successful call does not imply that it survived a role change. Records may be redelivered. This
   * is a delivery checkpoint, not a search-refresh or query-consistency watermark.
   */
  void updateLastExportedRecordPosition(long position);

  /** Copies metadata at invocation and persists it atomically with a strictly newer position. */
  void updateLastExportedRecordPosition(long position, byte[] metadata);

  /** Returns the applied, replicated checkpoint, which may lag an in-memory confirmation. */
  long getLastExportedRecordPosition();

  /**
   * Runs serially with export calls while this role instance is valid. Timers are cancelled on
   * disposal; asynchronous work and late confirmations must tolerate role invalidation. A timer
   * failure does not acknowledge a record or automatically retry the task.
   */
  ScheduledTimer scheduleCancellableTask(Duration delay, Runnable task);

  Optional<byte[]> readMetadata();
}
