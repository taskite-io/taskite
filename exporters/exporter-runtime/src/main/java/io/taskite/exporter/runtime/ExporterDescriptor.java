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
package io.taskite.exporter.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.taskite.exporter.api.Configuration;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Exporter;
import io.taskite.exporter.api.RecordFilter;
import io.taskite.protocol.record.RecordType;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ExporterDescriptor {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .registerModule(new JavaTimeModule())
          .setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE);
  private final String id;
  private final ExporterConfiguration config;
  private final Class<? extends Exporter> type;

  ExporterDescriptor(String id, ExporterConfiguration config, Class<? extends Exporter> type) {
    this.id = id;
    this.config = config;
    this.type = type;
  }

  public String getId() {
    return id;
  }

  Long startPosition(int partitionId) {
    return config.startPositions().get(partitionId);
  }

  public Exporter newInstance() throws Exception {
    return invoke(() -> type.getDeclaredConstructor().newInstance());
  }

  public <T> T invoke(Callable<T> action) throws Exception {
    final Thread thread = Thread.currentThread();
    final var previous = thread.getContextClassLoader();
    thread.setContextClassLoader(type.getClassLoader());
    try {
      return action.call();
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  public PluginContext context(long clusterKey, int partitionId) {
    return context(clusterKey, partitionId, new CompositeMeterRegistry(), Tags.empty());
  }

  public PluginContext context(
      long clusterKey, int partitionId, MeterRegistry registry, Tags tags) {
    return new PluginContext(clusterKey, partitionId, registry, tags);
  }

  public final class PluginContext implements Context {
    private final long clusterKey;
    private final int partitionId;
    private final MeterRegistry registry;
    private final Tags tags;
    private RecordFilter filter =
        new RecordFilter() {
          @Override
          public boolean acceptType(RecordType type) {
            return type == RecordType.EVENT;
          }
        };

    private PluginContext(long clusterKey, int partitionId, MeterRegistry registry, Tags tags) {
      this.clusterKey = clusterKey;
      this.partitionId = partitionId;
      this.registry = registry;
      this.tags = tags;
    }

    @Override
    public MeterRegistry getMeterRegistry() {
      return registry;
    }

    @Override
    public Tags getMetricTags() {
      return tags;
    }

    @Override
    public Logger getLogger() {
      return LoggerFactory.getLogger(type.getName() + "." + id);
    }

    @Override
    public int getPartitionId() {
      return partitionId;
    }

    @Override
    public long getClusterKey() {
      return clusterKey;
    }

    @Override
    public void setFilter(RecordFilter filter) {
      this.filter = Objects.requireNonNull(filter);
    }

    public RecordFilter filter() {
      return filter;
    }

    @Override
    public Configuration getConfiguration() {
      return new Configuration() {
        @Override
        public String getId() {
          return id;
        }

        @Override
        public Map<String, Object> getArguments() {
          return config.args();
        }

        @Override
        public <T> T instantiate(Class<T> type) {
          return MAPPER.convertValue(config.args(), type);
        }
      };
    }
  }
}
