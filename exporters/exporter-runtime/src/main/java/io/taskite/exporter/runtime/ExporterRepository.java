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

import io.taskite.exporter.api.Exporter;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One repository per broker; validation has no controller and runs off business execution. */
public final class ExporterRepository implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ExporterRepository.class);
  private final Map<String, ExporterDescriptor> descriptors = new LinkedHashMap<>();
  private final List<URLClassLoader> loaders = new ArrayList<>();
  private final ExecutorService executor =
      Executors.newSingleThreadExecutor(
          task -> {
            final Thread thread = new Thread(task, "exporter-validation");
            thread.setDaemon(true);
            return thread;
          });
  private final CompletableFuture<Map<String, ExporterDescriptor>> ready;

  public ExporterRepository(Map<String, ExporterConfiguration> configurations) {
    if (configurations.isEmpty()) {
      ready = CompletableFuture.completedFuture(Map.of());
      return;
    }
    ready =
        CompletableFuture.supplyAsync(
            () -> {
              for (final var entry : configurations.entrySet()) {
                try {
                  load(entry.getKey(), entry.getValue());
                } catch (Exception e) {
                  LOG.error("Exporter {} failed during validation", entry.getKey(), e);
                  throw new IllegalStateException(
                      "Exporter " + entry.getKey() + " failed during validation", e);
                }
              }
              return Collections.unmodifiableMap(new LinkedHashMap<>(descriptors));
            },
            executor);
  }

  public synchronized ExporterDescriptor load(String id, ExporterConfiguration config)
      throws Exception {
    if (descriptors.containsKey(id)) {
      return descriptors.get(id);
    }
    ClassLoader loader = Exporter.class.getClassLoader();
    if (config.jarPath() != null) {
      final var external = new URLClassLoader(new URL[] {config.jarPath().toUri().toURL()}, loader);
      loaders.add(external);
      loader = external;
    }
    final var type = Class.forName(config.className(), true, loader).asSubclass(Exporter.class);
    final var descriptor = new ExporterDescriptor(id, config, type);
    validate(descriptor);
    descriptors.put(id, descriptor);
    return descriptor;
  }

  public void validate(ExporterDescriptor descriptor) throws Exception {
    final var instance = descriptor.newInstance();
    descriptor.invoke(
        () -> {
          instance.configure(descriptor.context(0, -1));
          return null;
        });
  }

  public CompletableFuture<Map<String, ExporterDescriptor>> ready() {
    return ready;
  }

  public Map<String, ExporterDescriptor> getExporters() {
    return ready.join();
  }

  @Override
  public void close() {
    executor.shutdownNow();
    // Do not wait for a plugin configure which does not return.
    if (ready.isDone()) {
      synchronized (this) {
        for (var loader : loaders) {
          try {
            loader.close();
          } catch (Exception ignored) {
          }
        }
      }
    }
  }
}
