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

import io.taskite.protocol.Protocol;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.protocol.record.RejectionType;
import io.taskite.protocol.record.TypedRecord;
import io.taskite.protocol.record.intent.broker.ExporterPositionIntent;
import io.taskite.state.exporter.ExporterState;
import io.taskite.streamplatform.api.processor.TypedRecordProcessor;
import io.taskite.streamplatform.api.writer.Writers;

public final class ExporterPositionUpdateProcessor
    implements TypedRecordProcessor<ExporterPositionRecord> {
  private static final String INVALID_UPDATE =
      "Cannot update exporter '%s' in partition %d: expected=%d, current=%d, target=%d, command=%d";
  private final ExporterState state;
  private final Writers writers;
  private final int partitionId;
  private final Long expectedClusterKey;

  public ExporterPositionUpdateProcessor(ExporterState state, Writers writers, int partitionId) {
    this(state, writers, partitionId, null);
  }

  /** A fixed namespace permits PD's reserved key 0 while preserving Broker's positive keys. */
  public ExporterPositionUpdateProcessor(
      ExporterState state, Writers writers, int partitionId, Long expectedClusterKey) {
    this.expectedClusterKey = expectedClusterKey;
    this.state = state;
    this.writers = writers;
    this.partitionId = partitionId;
  }

  @Override
  public void processRecord(TypedRecord<ExporterPositionRecord> command) {
    final var value = command.getValue();
    final long current =
        state.getPosition(value.getClusterKey(), partitionId, value.getExporterId()).getPosition();
    if ((expectedClusterKey == null
            ? value.getClusterKey() <= 0
            : value.getClusterKey() != expectedClusterKey)
        || value.getPartitionId() != partitionId
        || value.getExporterId().isBlank()
        || Protocol.decodeClusterKey(command.getKey()) != value.getClusterKey()
        || Protocol.decodePartitionId(command.getKey()) != partitionId
        || value.getPosition() < 0
        || value.getPosition() >= command.getPosition()) {
      reject(command, current);
      return;
    }
    if (value.getPosition() <= current) {
      return;
    }
    if (value.getExpectedPosition() != current) {
      reject(command, current);
      return;
    }
    writers.state().appendFollowUpEvent(command.getKey(), ExporterPositionIntent.UPDATED, value);
  }

  private void reject(TypedRecord<ExporterPositionRecord> command, long current) {
    final var value = command.getValue();
    writers
        .rejection()
        .appendRejection(
            RejectionType.INVALID_STATE,
            INVALID_UPDATE.formatted(
                value.getExporterId(),
                partitionId,
                value.getExpectedPosition(),
                current,
                value.getPosition(),
                command.getPosition()));
  }
}
