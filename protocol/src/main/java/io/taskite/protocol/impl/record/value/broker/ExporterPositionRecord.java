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
package io.taskite.protocol.impl.record.value.broker;

import io.taskite.db.DbValue;
import io.taskite.protocol.record.UnifiedRecordValue;
import java.util.Objects;

/** Replicated confirmation; metadata replacement is distinct from retaining old metadata. */
public final class ExporterPositionRecord extends UnifiedRecordValue implements DbValue {
  private long clusterKey;
  private int partitionId;
  private String exporterId = "";
  private long expectedPosition = -1;
  private long position = -1;
  private boolean metadataPresent;
  private byte[] metadata = new byte[0];

  public long getClusterKey() {
    return clusterKey;
  }

  public ExporterPositionRecord setClusterKey(long value) {
    clusterKey = value;
    return this;
  }

  public int getPartitionId() {
    return partitionId;
  }

  public ExporterPositionRecord setPartitionId(int value) {
    partitionId = value;
    return this;
  }

  public String getExporterId() {
    return exporterId;
  }

  public ExporterPositionRecord setExporterId(String value) {
    exporterId = Objects.requireNonNull(value);
    return this;
  }

  public long getExpectedPosition() {
    return expectedPosition;
  }

  public ExporterPositionRecord setExpectedPosition(long value) {
    expectedPosition = value;
    return this;
  }

  public long getPosition() {
    return position;
  }

  public ExporterPositionRecord setPosition(long value) {
    position = value;
    return this;
  }

  public boolean isMetadataPresent() {
    return metadataPresent;
  }

  public ExporterPositionRecord setMetadataPresent(boolean value) {
    metadataPresent = value;
    return this;
  }

  public byte[] getMetadata() {
    return metadata.clone();
  }

  public ExporterPositionRecord setMetadata(byte[] value) {
    metadata = Objects.requireNonNull(value).clone();
    return this;
  }

  public ExporterPositionRecord copy() {
    return new ExporterPositionRecord()
        .setClusterKey(clusterKey)
        .setPartitionId(partitionId)
        .setExporterId(exporterId)
        .setExpectedPosition(expectedPosition)
        .setPosition(position)
        .setMetadataPresent(metadataPresent)
        .setMetadata(metadata);
  }
}
