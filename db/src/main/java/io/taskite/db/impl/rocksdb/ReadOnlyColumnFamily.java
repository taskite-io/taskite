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
package io.taskite.db.impl.rocksdb;

import io.taskite.db.DbKey;
import io.taskite.db.DbValue;
import io.taskite.db.ReadableColumnFamily;
import io.taskite.protocol.EnumValue;
import java.util.Arrays;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/** Reads committed data using the same key encoding as transactional column families. */
public final class ReadOnlyColumnFamily<K extends DbKey, V extends DbValue>
    implements ReadableColumnFamily<K, V> {
  private final RocksDB db;
  private final K key;
  private final V value;
  private final ColumnFamilyContext context;

  public ReadOnlyColumnFamily(RocksDB db, EnumValue column, K key, V value) {
    this.db = db;
    this.key = key;
    this.value = value;
    context = new ColumnFamilyContext(column.getValue());
  }

  @Override
  public V get(K key, Supplier<V> supplier) {
    context.writeKey(key);
    try {
      final byte[] bytes =
          db.get(Arrays.copyOf(context.getKeyBufferArray(), context.getKeyLength()));
      if (bytes == null) {
        return null;
      }
      final V result = supplier.get();
      result.wrap(new UnsafeBuffer(bytes), 0, bytes.length);
      return result;
    } catch (RocksDBException error) {
      throw new IllegalStateException("Cannot read committed column-family value", error);
    }
  }

  @Override
  public void whileEqualPrefix(DbKey prefixKey, BiConsumer<K, V> visitor) {
    context.writeKey(prefixKey);
    final byte[] prefix = Arrays.copyOf(context.getKeyBufferArray(), context.getKeyLength());
    try (final var iterator = db.newIterator()) {
      for (iterator.seek(prefix); iterator.isValid(); iterator.next()) {
        final byte[] bytes = iterator.key();
        if (bytes.length < prefix.length
            || !Arrays.equals(prefix, 0, prefix.length, bytes, 0, prefix.length)) {
          break;
        }
        context.wrapKeyView(bytes);
        final var keyBuffer = context.getKeyView();
        key.wrap(keyBuffer, 0, keyBuffer.capacity());
        final byte[] valueBytes = iterator.value();
        value.wrap(new UnsafeBuffer(valueBytes), 0, valueBytes.length);
        visitor.accept(key, value);
      }
      iterator.status();
    } catch (RocksDBException error) {
      throw new IllegalStateException("Cannot scan committed column-family values", error);
    }
  }
}
