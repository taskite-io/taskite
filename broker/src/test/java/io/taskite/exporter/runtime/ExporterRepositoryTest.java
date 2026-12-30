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

import static org.junit.jupiter.api.Assertions.*;

import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.Exporter;
import io.taskite.protocol.record.Record;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ExporterRepositoryTest {
  @Test
  void validatesOnceWithNoPartitionAndCreatesSeparateRuntimeInstances() throws Exception {
    ValidationExporter.configured.set(0);
    var config =
        new ExporterConfiguration(
            ValidationExporter.class.getName(), null, Map.of("amount", 17), Map.of());
    try (var repository = new ExporterRepository(Map.of("a", config))) {
      var descriptor = repository.ready().join().get("a");
      assertEquals(1, ValidationExporter.configured.get());
      assertSame(descriptor, repository.load("a", config));
      assertEquals(1, ValidationExporter.configured.get());
      assertNotSame(descriptor.newInstance(), descriptor.newInstance());
      assertEquals(
          17, descriptor.context(7, 1).getConfiguration().instantiate(Arguments.class).amount);
    }
  }

  @Test
  void invalidRequiredClassFailsTheCompleteRepositoryAndEmptyConfigurationIsReady() {
    try (var repository =
        new ExporterRepository(
            Map.of(
                "bad",
                new ExporterConfiguration(String.class.getName(), null, Map.of(), Map.of())))) {
      assertThrows(Exception.class, () -> repository.ready().join());
    }
    try (var repository = new ExporterRepository(Map.of())) {
      assertTrue(repository.getExporters().isEmpty());
    }
  }

  public static class Arguments {
    public int amount;
  }

  public static class ValidationExporter implements Exporter {
    static final AtomicInteger configured = new AtomicInteger();

    public void configure(Context context) {
      assertEquals(-1, context.getPartitionId());
      assertEquals(0, context.getClusterKey());
      configured.incrementAndGet();
    }

    public void open(Controller controller) {
      fail("validation must not open a plugin");
    }

    public void export(Record<?> record) {
      fail("validation must not export records");
    }
  }
}
