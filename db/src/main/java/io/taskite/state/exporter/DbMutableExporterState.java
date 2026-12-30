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

import io.taskite.db.ColumnFamily;
import io.taskite.db.impl.DbCompositeKey;
import io.taskite.db.impl.DbInt;
import io.taskite.db.impl.DbLong;
import io.taskite.db.impl.DbString;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.state.processing.ProcessingStateStore;
import java.util.Set;

/** Exporter mutations participate in the applier's transaction. */
public final class DbMutableExporterState extends DbExporterState implements MutableExporterState {
  private final ColumnFamily<
          DbCompositeKey<DbCompositeKey<DbLong, DbInt>, DbString>, ExporterPositionRecord>
      mutablePositions;

  public DbMutableExporterState(ProcessingStateStore store) {
    super(store);
    // ProcessingStateStore guarantees a transactional, writable column family.
    mutablePositions =
        (ColumnFamily<
                DbCompositeKey<DbCompositeKey<DbLong, DbInt>, DbString>, ExporterPositionRecord>)
            positionsColumnFamily;
  }

  @Override
  public synchronized void update(ExporterPositionRecord record) {
    final var current =
        getPosition(record.getClusterKey(), record.getPartitionId(), record.getExporterId());
    if (record.getPosition() <= current.getPosition()) {
      return;
    }
    final var next = record.copy();
    if (!next.isMetadataPresent()) {
      next.setMetadata(current.getMetadata()).setMetadataPresent(current.isMetadataPresent());
    }
    wrapKey(next.getClusterKey(), next.getPartitionId(), next.getExporterId());
    mutablePositions.upsert(exporterKey, next);
  }

  @Override
  public synchronized void reconcile(long clusterKey, int partitionId, Set<String> ids) {
    for (final String id : getExporterIds(clusterKey, partitionId)) {
      if (!ids.contains(id)) {
        wrapKey(clusterKey, partitionId, id);
        mutablePositions.deleteIfExists(exporterKey);
      }
    }
  }
}
