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

import io.taskite.exporter.api.RecordFilter;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;

final class ElasticsearchRecordFilter implements RecordFilter {
  private final ElasticsearchIndexSettings index;

  ElasticsearchRecordFilter(ElasticsearchIndexSettings index) {
    this.index = index;
  }

  @Override
  public boolean acceptType(RecordType type) {
    return index.acceptType(type);
  }

  @Override
  public boolean acceptValue(ValueType type) {
    return index.acceptValue(type);
  }
}
