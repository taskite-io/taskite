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

import io.taskite.protocol.record.Record;

/** A partition-local, serially invoked application event sink. Retained records must be copied. */
public interface Exporter {
  /**
   * Validate and select records without opening long-lived resources; also called on probe
   * instances.
   */
  default void configure(Context context) throws Exception {}

  /** Allocate partition-local resources. The runtime calls close even when open fails partway. */
  default void open(Controller controller) {}

  /**
   * Accept a record for at-least-once delivery. A normal return need not mean externally persisted:
   * only Controller confirmation advances the checkpoint. A failure retries the same record. Async
   * sinks must retain failures and frozen retry data until the full prefix succeeds.
   */
  void export(Record<?> record);

  /**
   * Release resources. Late acknowledgements during close are ignored and replayed after recovery.
   */
  default void close() {}
}
