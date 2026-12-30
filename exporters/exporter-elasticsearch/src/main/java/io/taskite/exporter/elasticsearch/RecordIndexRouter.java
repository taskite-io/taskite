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

import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.ValueType;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/** One explicit schema namespace for data, components, templates, patterns and read aliases. */
final class RecordIndexRouter {
  private static final DateTimeFormatter DATE =
      DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC);
  private final String prefix;

  RecordIndexRouter(String prefix) {
    this(prefix, 1);
  }

  RecordIndexRouter(String prefix, int schemaVersion) {
    this.prefix = prefix + "-v" + schemaVersion;
  }

  String namespace() {
    return prefix;
  }

  String indexPattern(ValueType type) {
    return templateName(type) + "-*";
  }

  String templateName(ValueType type) {
    return prefix + "-" + type.name().toLowerCase(Locale.ROOT);
  }

  String index(Record<?> record) {
    return templateName(record.getValueType())
        + "-"
        + DATE.format(Instant.ofEpochMilli(record.getTimestamp()));
  }

  String resource(ValueType type) {
    return "taskite-record-"
        + type.name().toLowerCase(Locale.ROOT).replace('_', '-')
        + "-template.json";
  }

  String documentId(long clusterKey, int partitionId, long position) {
    return clusterKey + ":" + partitionId + ":" + position;
  }
}
