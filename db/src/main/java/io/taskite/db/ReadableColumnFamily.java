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
package io.taskite.db;

import java.util.function.BiConsumer;
import java.util.function.Supplier;

/** Typed reads shared by transactional state, committed state and checkpoints. */
public interface ReadableColumnFamily<K extends DbKey, V extends DbValue> {
  /** Returns an independent value, or null when the key is absent. */
  V get(K key, Supplier<V> valueSupplier);

  /** Visits matching keys and values; the instances are reused between callbacks. */
  void whileEqualPrefix(DbKey prefix, BiConsumer<K, V> visitor);
}
