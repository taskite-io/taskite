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

import io.taskite.db.ReadableColumnFamily;
import io.taskite.db.impl.DbCompositeKey;
import io.taskite.db.impl.DbInt;
import io.taskite.db.impl.DbLong;
import io.taskite.db.impl.DbString;
import io.taskite.protocol.ColumnFamilies;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.state.processing.ReadableStateStore;
import java.util.HashSet;
import java.util.Set;

/** Typed exporter reads. Synchronization protects reusable keys during concurrent metrics reads. */
public class DbExporterState implements ExporterState {
  private final DbLong clusterKey = new DbLong();
  private final DbInt partitionIdKey = new DbInt();
  private final DbString exporterIdKey = new DbString();
  private final DbCompositeKey<DbLong, DbInt> partitionKey =
      new DbCompositeKey<>(clusterKey, partitionIdKey);
  // EXPORTER_POSITIONS: [clusterKey, partitionId, exporterId] -> ExporterPositionRecord.
  protected final DbCompositeKey<DbCompositeKey<DbLong, DbInt>, DbString> exporterKey =
      new DbCompositeKey<>(partitionKey, exporterIdKey);
  protected final ReadableColumnFamily<
          DbCompositeKey<DbCompositeKey<DbLong, DbInt>, DbString>, ExporterPositionRecord>
      positionsColumnFamily;

  public DbExporterState(ReadableStateStore store) {
    positionsColumnFamily =
        store.createColumnFamily(
            ColumnFamilies.EXPORTER_POSITIONS, exporterKey, new ExporterPositionRecord());
  }

  @Override
  public synchronized ExporterPositionRecord getPosition(
      long clusterKey, int partitionId, String id) {
    wrapKey(clusterKey, partitionId, id);
    final var position = positionsColumnFamily.get(exporterKey, ExporterPositionRecord::new);
    return position == null
        ? new ExporterPositionRecord()
            .setClusterKey(clusterKey)
            .setPartitionId(partitionId)
            .setExporterId(id)
        : position;
  }

  @Override
  public synchronized Set<String> getExporterIds(long clusterKey, int partitionId) {
    this.clusterKey.wrapLong(clusterKey);
    partitionIdKey.wrapInt(partitionId);
    final var ids = new HashSet<String>();
    positionsColumnFamily.whileEqualPrefix(
        partitionKey, (key, value) -> ids.add(key.second().toString()));
    return Set.copyOf(ids);
  }

  protected void wrapKey(long clusterKey, int partitionId, String id) {
    this.clusterKey.wrapLong(clusterKey);
    partitionIdKey.wrapInt(partitionId);
    exporterIdKey.wrapString(id);
  }
}
