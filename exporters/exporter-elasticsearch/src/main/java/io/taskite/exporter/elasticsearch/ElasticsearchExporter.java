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

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.Exporter;
import io.taskite.protocol.record.Record;
import io.taskite.scheduler.ScheduledTimer;
import java.io.IOException;
import java.util.function.LongSupplier;
import org.slf4j.Logger;

/** Serial, bounded sink. Only complete successful batches advance the controller. */
public final class ElasticsearchExporter implements Exporter {
  private final LongSupplier clock;
  private volatile BulkIndexRequest batch = new BulkIndexRequest();
  private ElasticsearchExporterConfiguration settings;
  private ElasticsearchSchemaManager schema;
  private BatchRetryState retry;
  private RecordIndexRouter router;
  private ElasticsearchClient client;
  private ElasticsearchMetrics metrics;
  private MeterRegistry registry;
  private Tags metricTags;
  private Controller controller;
  private Logger logger;
  private String exporterId;
  private long clusterKey;
  private int partitionId;
  private long lastBuffered = -1;
  private boolean failedBatch;
  private boolean closed;
  private long nextFailureLog;
  private long failuresSinceLog;
  private ScheduledTimer timer;

  public ElasticsearchExporter() {
    this(System::nanoTime);
  }

  ElasticsearchExporter(LongSupplier clock) {
    this.clock = clock;
  }

  @Override
  public void configure(final Context context) {
    settings = context.getConfiguration().instantiate(ElasticsearchExporterConfiguration.class);
    settings.validate();
    router = new RecordIndexRouter(settings.index.prefix, settings.index.schemaVersion);
    schema = new ElasticsearchSchemaManager(settings.index, router);
    retry = new BatchRetryState(settings, clock);
    logger = context.getLogger();
    exporterId = context.getConfiguration().getId();
    clusterKey = context.getClusterKey();
    partitionId = context.getPartitionId();
    registry = context.getMeterRegistry();
    metricTags = context.getMetricTags();
    context.setFilter(new ElasticsearchRecordFilter(settings.index));
  }

  @Override
  public void open(final Controller controller) {
    this.controller = controller;
    lastBuffered = controller.getLastExportedRecordPosition();
    closed = false;
    try {
      metrics = new ElasticsearchMetrics(registry, metricTags, () -> batch);
      client = new ElasticsearchClient(settings);
      scheduleFlush();
    } catch (final RuntimeException | Error error) {
      closed = true;
      closeResources();
      throw error;
    }
  }

  @Override
  public void export(final Record<?> record) {
    if (!settings.index.acceptType(record.getRecordType())
        || !settings.index.acceptValue(record.getValueType())) {
      return;
    }
    if (closed || client == null) {
      throw new IllegalStateException("ES exporter is not open: " + exporterId);
    }
    installTemplates();
    // A timer failure freezes the batch before any new record or template can be mixed in.
    if (failedBatch) {
      flush();
    }
    if (record.getPosition() > lastBuffered) {
      final byte[] operation;
      try {
        operation = BulkIndexRequest.serialize(router, clusterKey, partitionId, record);
      } catch (final IOException | RuntimeException error) {
        throw new IllegalStateException(
            "Cannot serialize ES record " + record.getPosition(), error);
      }
      if (operation.length > settings.bulkBytes) {
        throw new IllegalStateException(
            "ES record exceeds bulk-bytes: exporter="
                + exporterId
                + ", partition="
                + partitionId
                + ", position="
                + record.getPosition()
                + ", bytes="
                + operation.length
                + ", limit="
                + settings.bulkBytes);
      }
      if ((long) batch.bytes() + operation.length > settings.bulkBytes) {
        flush();
      }
      batch.add(record.getPosition(), operation);
      lastBuffered = record.getPosition();
    }
    if (batch.size() >= settings.bulkSize || batch.bytes() >= settings.bulkBytes) {
      flush();
    }
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    if (timer != null) {
      timer.cancel();
    }
    try {
      if (client != null && retry.ready()) {
        flush();
      }
    } finally {
      closeResources();
    }
  }

  private void installTemplates() {
    if (schema.ready()) {
      return;
    }
    retry.beforeAttempt();
    try {
      schema.install(client);
      retry.succeeded();
    } catch (RuntimeException error) {
      retry.failed(error);
      throw error;
    }
  }

  private void flush() {
    if (batch.size() == 0) {
      return;
    }
    retry.beforeAttempt();
    final long started = System.nanoTime();
    metrics.attempt(batch.size());
    try {
      client.flush(batch);
    } catch (final RuntimeException error) {
      failedBatch = true;
      retry.failed(error);
      final var reason =
          error instanceof final ElasticsearchFailure failure
              ? failure.reason()
              : ElasticsearchFailure.Reason.OTHER;
      metrics.failed(started, reason);
      logFailure(error, reason);
      throw error;
    }
    metrics.succeeded(started, batch);
    retry.succeeded();
    controller.updateLastExportedRecordPosition(batch.lastPosition());
    batch = new BulkIndexRequest();
    failedBatch = false;
    failuresSinceLog = 0;
  }

  private void logFailure(final RuntimeException error, final ElasticsearchFailure.Reason reason) {
    failuresSinceLog++;
    final long now = System.nanoTime();
    if (now >= nextFailureLog) {
      logger.warn(
          "ES flush failed: exporter={}, partition={}, firstPosition={}, lastPosition={}, records={}, bytes={}, failures={}, reason={}, detail={}",
          exporterId,
          partitionId,
          batch.firstPosition(),
          batch.lastPosition(),
          batch.size(),
          batch.bytes(),
          failuresSinceLog,
          reason.tag(),
          ElasticsearchFailure.excerpt(error.getMessage()));
      failuresSinceLog = 0;
      nextFailureLog = now + 30_000_000_000L;
    }
  }

  private void scheduleFlush() {
    if (closed) {
      return;
    }
    timer =
        controller.scheduleCancellableTask(
            retry.nextDelay(),
            () -> {
              try {
                if (!closed) {
                  flush();
                }
              } catch (final RuntimeException ignored) {
                // flush records one failure and emits a bounded, rate-limited diagnostic.
              } finally {
                scheduleFlush();
              }
            });
  }

  private void closeResources() {
    try {
      if (client != null) {
        client.close();
      }
    } catch (final IOException error) {
      logger.warn(
          "Cannot close ES client: exporter={}, partition={}", exporterId, partitionId, error);
    } finally {
      client = null;
      if (metrics != null) {
        metrics.close();
        metrics = null;
      }
    }
  }
}
