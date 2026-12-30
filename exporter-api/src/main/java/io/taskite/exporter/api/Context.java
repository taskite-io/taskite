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

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import org.slf4j.Logger;

public interface Context {
  Logger getLogger();

  Configuration getConfiguration();

  /** -1 during validation; otherwise the real partition identity. */
  int getPartitionId();

  /** Immutable cluster generation used in external document identities. */
  long getClusterKey();

  /** Validation contexts use a no-op registry; plugins register meters only in open. */
  default MeterRegistry getMeterRegistry() {
    return new CompositeMeterRegistry();
  }

  /** Immutable host tags, including cluster, partition and exporter configuration ID. */
  default Tags getMetricTags() {
    return Tags.empty();
  }

  void setFilter(RecordFilter filter);
}
