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
import io.taskite.streamplatform.api.record.TypedEventRegistry;
import io.taskite.streamplatform.logstream.LoggedEvent;
import io.taskite.streamplatform.record.TypedRecordImpl;

/** Keeps the failing raw event and publishes decoded state only after a successful decode. */
final class RecordDeliveryCursor {
  LoggedEvent pending;
  RecordMetadata metadata;
  TypedRecordImpl record;
  int containerIndex;

  void readMetadata() {
    final var decoded = new RecordMetadata();
    pending.readMetadata(decoded);
    metadata = decoded;
  }

  TypedRecordImpl decode(int partitionId, TypedEventRegistry events) {
    if (record == null) {
      final var decoded = new TypedRecordImpl(partitionId);
      decoded.wrap(pending, metadata, events.read(pending, metadata));
      record = decoded;
    }
    return record;
  }

  void clear() {
    pending = null;
    metadata = null;
    record = null;
    containerIndex = 0;
  }
}
