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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.taskite.protocol.impl.encoding.RecordJsonMapper;
import io.taskite.protocol.record.Record;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Holds immutable NDJSON operations and reuses the exact body across failed attempts. */
final class BulkIndexRequest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final List<byte[]> operations = new ArrayList<>();
  private volatile int bytes;
  private volatile int size;
  private long firstPosition = -1;
  private long lastPosition = -1;
  private byte[] body;

  static byte[] serialize(
      RecordIndexRouter router, long clusterKey, int partitionId, Record<?> record)
      throws IOException {
    final var action =
        JSON.writeValueAsBytes(
            Map.of(
                "index",
                Map.of(
                    "_index",
                    router.index(record),
                    "_id",
                    router.documentId(clusterKey, partitionId, record.getPosition()))));
    final var source = RecordJsonMapper.toBytes(ExportedRecord.of(clusterKey, partitionId, record));
    final byte[] operation =
        new byte[Math.addExact(Math.addExact(action.length, source.length), 2)];
    System.arraycopy(action, 0, operation, 0, action.length);
    operation[action.length] = '\n';
    System.arraycopy(source, 0, operation, action.length + 1, source.length);
    operation[operation.length - 1] = '\n';
    return operation;
  }

  void add(long position, byte[] operation) {
    if (operations.isEmpty()) {
      firstPosition = position;
    }
    operations.add(operation);
    bytes = Math.addExact(bytes, operation.length);
    size++;
    lastPosition = position;
    body = null;
  }

  byte[] body() {
    if (body == null) {
      body = new byte[bytes];
      int offset = 0;
      for (final var operation : operations) {
        System.arraycopy(operation, 0, body, offset, operation.length);
        offset += operation.length;
      }
    }
    return body;
  }

  int size() {
    return size;
  }

  int bytes() {
    return bytes;
  }

  long firstPosition() {
    return firstPosition;
  }

  long lastPosition() {
    return lastPosition;
  }
}
