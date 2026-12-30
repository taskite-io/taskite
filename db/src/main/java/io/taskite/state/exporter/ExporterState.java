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
package io.taskite.state.exporter;

import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import java.util.Set;

/** Read-only exporter confirmations, scoped by cluster generation and partition. */
public interface ExporterState {
  /** Returns an independent record; an absent exporter has position -1. */
  ExporterPositionRecord getPosition(long clusterKey, int partitionId, String id);

  /** Returns the stored exporter IDs in this generation and partition. */
  Set<String> getExporterIds(long clusterKey, int partitionId);
}
