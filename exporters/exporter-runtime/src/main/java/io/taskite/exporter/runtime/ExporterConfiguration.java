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

import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public record ExporterConfiguration(
    String className, Path jarPath, Map<String, Object> args, Map<Integer, Long> startPositions) {
  public ExporterConfiguration {
    if (className == null || className.isBlank()) {
      throw new IllegalArgumentException("exporter class-name is required");
    }
    args = args == null ? Map.of() : Map.copyOf(args);
    startPositions = startPositions == null ? Map.of() : Map.copyOf(startPositions);
    startPositions.forEach(
        (partition, position) -> {
          if (partition < 0 || position < 0) {
            throw new IllegalArgumentException(
                "Exporter start-positions require nonnegative partition and position");
          }
        });
    jarPath =
        jarPath == null || jarPath.toString().isBlank()
            ? null
            : jarPath.toAbsolutePath().normalize();
  }

  public static Map<String, ExporterConfiguration> immutableMap(
      Map<String, ExporterConfiguration> exporters) {
    if (exporters == null || exporters.isEmpty()) {
      return Map.of();
    }
    exporters.forEach(
        (id, config) -> {
          if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Exporter id cannot be blank");
          }
          Objects.requireNonNull(config, "Exporter configuration for " + id);
        });
    return Collections.unmodifiableMap(new LinkedHashMap<>(exporters));
  }
}
