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

import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;

public final class ElasticsearchIndexSettings {
  public String prefix = "taskite";
  public int schemaVersion = 1;
  public boolean createTemplate = true;
  public ElasticsearchRetentionSettings retention = new ElasticsearchRetentionSettings();
  public Integer numberOfShards;
  public Integer numberOfReplicas;
  public boolean command = false;
  public boolean event = true;
  public boolean rejection = false;

  public ElasticsearchRecordSettings records = new ElasticsearchRecordSettings();

  boolean acceptType(RecordType type) {
    return switch (type) {
      case COMMAND -> command;
      case EVENT -> event;
      case COMMAND_REJECTION -> rejection;
      default -> false;
    };
  }

  boolean acceptValue(ValueType type) {
    return records.acceptValue(type);
  }

  void validate() {
    if (records == null) {
      throw new IllegalArgumentException("ES index.records settings must not be null");
    }
    if (prefix == null || !prefix.matches("[a-z0-9][a-z0-9_-]*")) {
      throw new IllegalArgumentException("Invalid ES index prefix: " + prefix);
    }
    if (schemaVersion < 1 || retention == null) {
      throw new IllegalArgumentException(
          "ES schema-version must be positive and retention must not be null");
    }
    retention.validate();
    if ((!createTemplate && (retention.enabled || retention.applyToExistingIndices))
        || (!retention.enabled && !retention.managePolicy && retention.applyToExistingIndices)) {
      throw new IllegalArgumentException(
          "ES retention changes require schema management and explicit policy ownership");
    }
    final var router = new RecordIndexRouter(prefix, schemaVersion);
    for (final var type : ValueType.values()) {
      if (acceptValue(type) && router.indexPattern(type).length() + 9 > 255) {
        throw new IllegalArgumentException("ES index name exceeds 255 bytes");
      }
    }
    if (numberOfShards != null && numberOfShards < 1) {
      throw new IllegalArgumentException("ES number-of-shards must be at least 1");
    }
    if (numberOfReplicas != null && numberOfReplicas < 0) {
      throw new IllegalArgumentException("ES number-of-replicas must not be negative");
    }
  }
}
