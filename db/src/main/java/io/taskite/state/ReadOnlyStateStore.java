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
package io.taskite.state;

import io.taskite.db.DbKey;
import io.taskite.db.DbValue;
import io.taskite.db.ReadableColumnFamily;
import io.taskite.db.impl.rocksdb.ReadOnlyColumnFamily;
import io.taskite.protocol.ColumnFamilies;
import io.taskite.state.exporter.DbExporterState;
import io.taskite.state.exporter.ExporterState;
import io.taskite.state.processing.ReadableStateStore;
import java.nio.file.Path;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/** Owns checkpoint resources, or borrows the live database for committed-only reads. */
public final class ReadOnlyStateStore implements ReadableStateStore, AutoCloseable {
  private final RocksDB db;
  private final Options options;
  private final ExporterState exporterState;

  ReadOnlyStateStore(RocksDB db) {
    this.db = db;
    options = null;
    exporterState = new DbExporterState(this);
  }

  ReadOnlyStateStore(Path checkpoint) {
    options = new Options();
    try {
      db = RocksDB.openReadOnly(options, checkpoint.toString());
    } catch (RocksDBException error) {
      options.close();
      throw new IllegalStateException("Cannot open checkpoint " + checkpoint, error);
    }
    exporterState = new DbExporterState(this);
  }

  public ExporterState getExporterState() {
    return exporterState;
  }

  @Override
  public <K extends DbKey, V extends DbValue> ReadableColumnFamily<K, V> createColumnFamily(
      ColumnFamilies column, K key, V value) {
    return new ReadOnlyColumnFamily<>(db, column, key, value);
  }

  @Override
  public void close() {
    if (options != null) {
      db.close();
      options.close();
    }
  }
}
