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
package io.taskite.exporter.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.RecordValue;

/** Explicit external envelope; avoids exposing implementation-specific Record getters. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record ExportedRecord(
    long clusterKey,
    int partitionId,
    long position,
    long key,
    long timestamp,
    String intent,
    String valueType,
    String recordType,
    String rejectionType,
    String rejectionReason,
    RecordValue value) {
  static ExportedRecord of(long clusterKey, int partitionId, Record<?> record) {
    final boolean rejected = record.getRecordType() == RecordType.COMMAND_REJECTION;
    return new ExportedRecord(
        clusterKey,
        partitionId,
        record.getPosition(),
        record.getKey(),
        record.getTimestamp(),
        record.getIntent().name(),
        record.getValueType().name(),
        record.getRecordType().name(),
        rejected ? record.getRejectionType().name() : null,
        rejected ? record.getRejectionReason() : null,
        record.getValue());
  }
}
