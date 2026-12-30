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

import static org.junit.jupiter.api.Assertions.*;

import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.broker.JobIntent;
import io.taskite.streamplatform.api.record.TypedEventRegistry;
import io.taskite.streamplatform.test.PartitionRuntimeFixture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class RecordDeliveryCursorTest {
  @Test
  void failedDecodeKeepsOriginalEventAndCanRecoverWithoutPartialRecord() {
    final var cursor = cursor();
    final var fail = new AtomicBoolean(true);
    final var registry =
        TypedEventRegistry.builder()
            .register(
                ValueType.JOB,
                () -> {
                  if (fail.getAndSet(false)) {
                    throw new IllegalArgumentException("broken value at 42");
                  }
                  return new JobRecord();
                })
            .build();
    final var original = cursor.pending;
    assertEquals(
        "broken value at 42",
        assertThrows(IllegalArgumentException.class, () -> cursor.decode(1, registry))
            .getMessage());
    assertNull(cursor.record);
    assertSame(original, cursor.pending);
    assertEquals(42, cursor.decode(1, registry).getPosition());
    assertSame(cursor.record, cursor.decode(1, registry));
  }

  @Test
  void permanentFailureKeepsCausePositionAndContainerCursor() {
    final var cursor = cursor();
    cursor.containerIndex = 2;
    final var registry =
        TypedEventRegistry.builder()
            .register(
                ValueType.JOB,
                () -> {
                  throw new IllegalArgumentException("permanent decode failure");
                })
            .build();
    for (int retry = 0; retry < 3; retry++) {
      assertEquals(
          "permanent decode failure",
          assertThrows(IllegalArgumentException.class, () -> cursor.decode(1, registry))
              .getMessage());
      assertEquals(42, cursor.pending.getPosition());
      assertEquals(2, cursor.containerIndex);
      assertNull(cursor.record);
    }
  }

  private static RecordDeliveryCursor cursor() {
    final var cursor = new RecordDeliveryCursor();
    cursor.pending =
        PartitionRuntimeFixture.committedEvent(
            1,
            new RecordMetadata()
                .recordType(RecordType.EVENT)
                .valueType(ValueType.JOB)
                .intent(JobIntent.CREATED),
            new JobRecord(),
            42);
    cursor.readMetadata();
    return cursor;
  }
}
