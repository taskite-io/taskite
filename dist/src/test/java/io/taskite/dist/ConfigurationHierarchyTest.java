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
package io.taskite.dist;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.taskite.dist.broker.BrokerApplication;
import io.taskite.dist.broker.BrokerConfiguration;
import io.taskite.dist.broker.BrokerSpringLifecycle;
import io.taskite.engine.Engine;
import io.taskite.exporter.runtime.ExporterRepository;
import io.taskite.placementdriver.PlacementDriverConfiguration;
import io.taskite.placementdriver.processing.PlacementDriverProcessors;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;

final class ConfigurationHierarchyTest {
  @Test
  void catalogCoversEveryPublicModelFieldAndMatchesTemplates() throws Exception {
    final var catalog = TaskiteEnvironmentPostProcessor.catalog();
    final Set<String> fields = new HashSet<>();
    collect("taskite.broker", BrokerConfiguration.class, fields);
    collect("taskite.pd", PlacementDriverConfiguration.class, fields);
    collect("taskite.gateway", GatewayConfiguration.class, fields);
    assertEquals(
        fields,
        catalog.keySet().stream()
            .filter(path -> !path.startsWith("taskite.console."))
            .collect(Collectors.toSet()));
    final var loader = new YamlPropertySourceLoader();
    for (final String component : List.of("broker", "gateway", "placement-driver")) {
      final var source =
          loader
              .load(
                  component,
                  new FileSystemResource("src/main/config/" + component + ".yaml.template"))
              .getFirst();
      final var packaged =
          loader
              .load(
                  "defaults",
                  new FileSystemResource(
                      component.equals("broker")
                          ? "src/main/resources/application-broker.yaml"
                          : "src/main/resources/application.yaml"))
              .getFirst();
      final String prefix =
          "taskite." + (component.equals("placement-driver") ? "pd" : component) + ".";
      for (final String path : catalog.keySet()) {
        if (path.startsWith(prefix)) {
          assertEquals(packaged.getProperty(path), source.getProperty(path), path);
        }
      }
    }
  }

  @Test
  void everyEnvironmentNameOverridesAnExternalValue() {
    final var catalog = TaskiteEnvironmentPostProcessor.catalog();
    final Map<String, Object> values = new LinkedHashMap<>();
    final Map<String, Object> external = new LinkedHashMap<>();
    catalog.forEach(
        (path, variable) -> {
          values.put(variable, "env-" + path);
          external.put(path, "file-" + path);
        });
    final var environment = environment(values);
    environment.setActiveProfiles("broker", "placement-driver", "gateway");
    environment.getPropertySources().addLast(new MapPropertySource("external", external));
    new TaskiteEnvironmentPostProcessor().postProcessEnvironment(environment, null);
    catalog.forEach(
        (path, variable) ->
            assertEquals(values.get(variable), environment.getProperty(path), path));
  }

  @ParameterizedTest
  @ValueSource(strings = {"placement-driver", "gateway"})
  void nonBrokerProfilesDoNotScanBindOrLoadBrokerExporters(final String profile) {
    final var environment =
        environment(
            Map.of(
                "TASKITE_BROKER_PROCESSING_MAX_BATCH_BYTES", "invalid-broker-value",
                "TASKITE_BROKER_BACKPRESSURE_FIXED_LIMIT", "invalid-broker-value"));
    final var application = new SpringApplication(NonBrokerBindings.class);
    application.setEnvironment(environment);
    application.setWebApplicationType(WebApplicationType.NONE);
    try (var context =
        application.run(
            "--spring.profiles.active=" + profile,
            "--spring.main.banner-mode=off",
            "--taskite.broker.exporters.invalid.class-name=missing.Exporter")) {
      assertFalse(
          TaskiteEnvironmentPostProcessor.catalog(context.getEnvironment()).keySet().stream()
              .anyMatch(path -> path.startsWith("taskite.broker.")));
      final var mapped =
          assertInstanceOf(
              MapPropertySource.class,
              context
                  .getEnvironment()
                  .getPropertySources()
                  .get(TaskiteEnvironmentPostProcessor.SOURCE_NAME));
      assertFalse(
          mapped.getSource().keySet().stream()
              .anyMatch(path -> path.startsWith("taskite.broker.")));
      assertTrue(context.getBeansOfType(BrokerConfiguration.class).isEmpty());
      assertTrue(context.getBeansOfType(BrokerSpringLifecycle.class).isEmpty());
      assertTrue(context.getBeansOfType(ExporterRepository.class).isEmpty());
      assertEquals(1, context.getBeansOfType(GatewayConfiguration.class).size());
      assertEquals(1, context.getBeansOfType(PlacementDriverConfiguration.class).size());
    }
  }

  @Test
  void pdOwnExportersBindAndLoadWithIndependentRecordSelection() throws Exception {
    final var application = new SpringApplication(NonBrokerBindings.class);
    application.setWebApplicationType(WebApplicationType.NONE);
    application.setEnvironment(environment(Map.of()));
    try (var context =
        application.run(
            "--spring.profiles.active=placement-driver",
            "--spring.main.banner-mode=off",
            "--taskite.broker.exporters.invalid.class-name=missing.Exporter",
            "--taskite.pd.exporters.search.class-name=io.taskite.exporter.elasticsearch.ElasticsearchExporter",
            "--taskite.pd.exporters.search.start-positions[1]=789",
            "--taskite.pd.exporters.search.args.index.prefix=taskite-pd",
            "--taskite.pd.exporters.search.args.index.records.topology=true",
            "--taskite.pd.exporters.search.args.index.records.broker-registration=true")) {
      final var exporters = context.getBean(PlacementDriverConfiguration.class).exporters();
      assertEquals(List.of("search", "elasticsearch"), List.copyOf(exporters.keySet()));
      assertEquals(Map.of(1, 789L), exporters.get("search").startPositions());
      assertTrue(context.getBeansOfType(BrokerConfiguration.class).isEmpty());
      assertFalse(
          TaskiteEnvironmentPostProcessor.catalog(context.getEnvironment()).keySet().stream()
              .anyMatch(path -> path.startsWith("taskite.pd.exporters")));
      try (var repository = new ExporterRepository(exporters)) {
        final var descriptors = repository.ready().join();
        final var bundled = descriptors.get("elasticsearch");
        final Map<?, ?> index =
            assertInstanceOf(Map.class, exporters.get("elasticsearch").args().get("index"));
        assertEquals("taskite-pd-record", index.get("prefix"));
        final var bundledContext = bundled.context(0, 1);
        final var bundledPlugin = bundled.newInstance();
        try {
          bundled.invoke(
              () -> {
                bundledPlugin.configure(bundledContext);
                return null;
              });
          assertFalse(bundledContext.filter().acceptType(RecordType.COMMAND));
          assertTrue(bundledContext.filter().acceptType(RecordType.EVENT));
          assertFalse(bundledContext.filter().acceptType(RecordType.COMMAND_REJECTION));
          final var enabled =
              Set.of(
                  ValueType.TOPOLOGY,
                  ValueType.BROKER_REGISTRATION,
                  ValueType.WORKER_REGISTRATION,
                  ValueType.COMMAND_DISTRIBUTION,
                  ValueType.JOB_SUBSCRIPTION,
                  ValueType.JOB_SUBSCRIPTION_DELETION,
                  ValueType.TIMER,
                  ValueType.JOB_YIELD,
                  ValueType.PARTITION_CHANGE,
                  ValueType.MEMBER_CHANGE,
                  ValueType.JOB_SUBSCRIPTION_MIRROR);
          final var records = assertInstanceOf(Map.class, index.get("records"));
          assertEquals(
              enabled.stream()
                  .map(type -> type.name().toLowerCase(Locale.ROOT).replace('_', '-'))
                  .collect(Collectors.toSet()),
              records.keySet());
          final var registry = PlacementDriverProcessors.createEventRegistry();
          for (final var type : ValueType.values()) {
            assertEquals(
                enabled.contains(type), bundledContext.filter().acceptValue(type), type.name());
            if (enabled.contains(type)) {
              assertTrue(registry.isRegistered(type), type.name());
            }
          }
        } finally {
          bundledPlugin.close();
        }
        final var descriptor = descriptors.get("search");
        final var pluginContext = descriptor.context(1, 1);
        final var plugin = descriptor.newInstance();
        try {
          descriptor.invoke(
              () -> {
                plugin.configure(pluginContext);
                return null;
              });
          assertTrue(pluginContext.filter().acceptValue(ValueType.TOPOLOGY));
          assertTrue(pluginContext.filter().acceptValue(ValueType.BROKER_REGISTRATION));
          assertFalse(pluginContext.filter().acceptValue(ValueType.EXPORTER_POSITION));
        } finally {
          plugin.close();
        }
      }
    }
  }

  @Test
  void packagedBrokerExportersBindAsDynamicSiblingConfiguration() {
    final var application = new SpringApplication(Bindings.class);
    application.setWebApplicationType(WebApplicationType.NONE);
    application.setEnvironment(environment(Map.of()));
    try (var context =
        application.run(
            "--spring.profiles.active=broker",
            "--spring.main.banner-mode=off",
            "--taskite.broker.cluster.cluster-id=exporter-test",
            "--taskite.broker.registration.placement-drivers=127.0.0.1:26501")) {
      final var exporters = context.getBean(BrokerConfiguration.class).toBrokerConfig().exporters();
      assertEquals(List.of("elasticsearch"), List.copyOf(exporters.keySet()));
      final var index =
          assertInstanceOf(Map.class, exporters.get("elasticsearch").args().get("index"));
      final var records = assertInstanceOf(Map.class, index.get("records"));
      assertEquals(9, records.size());
      assertEquals(
          true, records.get("job-batch"), "Broker must retain successful ActivateJob batches");
      final var registry = Engine.eventRegistry();
      for (final var name : records.keySet()) {
        assertTrue(
            registry.isRegistered(
                ValueType.valueOf(name.toString().toUpperCase(Locale.ROOT).replace('-', '_'))),
            name.toString());
      }
      assertFalse(
          context
              .getEnvironment()
              .containsProperty("taskite.broker.backpressure.exporters.elasticsearch.class-name"));
      final var catalog = TaskiteEnvironmentPostProcessor.catalog(context.getEnvironment());
      assertTrue(catalog.containsKey("taskite.broker.backpressure.fixed.limit"));
      assertFalse(
          catalog.keySet().stream().anyMatch(path -> path.startsWith("taskite.broker.exporters")));
      try (var repository = new ExporterRepository(exporters)) {
        assertEquals(List.of("elasticsearch"), List.copyOf(repository.ready().join().keySet()));
      }
    }
  }

  @Test
  void realProfilesExternalYamlEnvironmentAndCliBindTogether(@TempDir final Path directory)
      throws Exception {
    final var file = directory.resolve("application.yaml");
    Files.writeString(
        file,
        """
        taskite:
          broker:
            cluster:
              cluster-id: external
            storage:
              snapshot:
                interval: 4m
            exporters:
              search:
                class-name: io.taskite.exporter.elasticsearch.ElasticsearchExporter
                start-positions:
                  1: 123
                  2: 456
                args:
                  url: http://localhost:9200
                  bulk-size: 12
                  index:
                    prefix: audit
                    number-of-shards: 3
                    number-of-replicas: 0
                    command: true
                    event: false
                    rejection: true
                    records:
                      job: false
                      job-batch: true
              archive:
                class-name: example.ArchiveExporter
                jar-path: lib/archive-exporter.jar
                args:
                  directory: archive
          pd:
            node-id: external-pd
            broker:
              client:
                request-timeout: 8s
              migration:
                max-concurrent-partitions: 2
                max-incoming-learners-per-broker: 2
                max-affected-per-broker: 2
          gateway:
            placement-driver:
              request-timeout: 12s
            broker:
              request-timeout: 14s
            threads:
              management: 9
            interceptors:
              - id: external
                class-name: external.Class
                jar-path: external.jar
        """);
    final var environment =
        environment(
            Map.ofEntries(
                Map.entry("TASKITE_BROKER_CLUSTER_CLUSTER_ID", "env"),
                Map.entry("TASKITE_BROKER_REGISTRATION_PLACEMENT_DRIVERS", "127.0.0.1:26501"),
                Map.entry("TASKITE_BROKER_STORAGE_SNAPSHOT_INTERVAL", "6m"),
                Map.entry("TASKITE_PD_NODE_ID", "env-pd"),
                Map.entry("TASKITE_PD_BROKER_CLIENT_REQUEST_TIMEOUT", "16s"),
                Map.entry("TASKITE_PD_BROKER_CLIENT_MAX_RETRIES", "4"),
                Map.entry("TASKITE_PD_BROKER_MIGRATION_MAX_CONCURRENT_PARTITIONS", "4"),
                Map.entry("TASKITE_PD_BROKER_MIGRATION_MAX_INCOMING_LEARNERS_PER_BROKER", "3"),
                Map.entry("TASKITE_PD_BROKER_MIGRATION_MAX_AFFECTED_PER_BROKER", "5"),
                Map.entry("TASKITE_GATEWAY_PLACEMENT_DRIVER_REQUEST_TIMEOUT", "18s"),
                Map.entry("TASKITE_GATEWAY_BROKER_REQUEST_TIMEOUT", "20s"),
                Map.entry("TASKITE_GATEWAY_THREADS_MANAGEMENT", "11"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_0_ID", "env"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_0_CLASS_NAME", "env.Class"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_0_JAR_PATH", "env.jar"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_1_ID", "second"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_1_CLASS_NAME", "env.Second"),
                Map.entry("TASKITE_GATEWAY_INTERCEPTORS_1_JAR_PATH", "second.jar")));
    final var application = new SpringApplication(Bindings.class);
    application.setWebApplicationType(WebApplicationType.NONE);
    application.setEnvironment(environment);
    try (final var context =
        application.run(
            "--spring.profiles.active=broker,placement-driver",
            "--spring.config.additional-location=" + file.toUri(),
            "--spring.main.banner-mode=off",
            "--taskite.broker.cluster.cluster-id=cli",
            "--taskite.pd.broker.migration.max-concurrent-partitions=6",
            "--taskite.gateway.broker.request-timeout=22s")) {
      final var broker = context.getBean(BrokerConfiguration.class).toBrokerConfig();
      final var pd = context.getBean(PlacementDriverConfiguration.class);
      final var gateway = context.getBean(GatewayConfiguration.class).toGatewayConfig();
      pd.validate();
      assertEquals("cli", broker.clusterId());
      assertEquals(Duration.ofMinutes(6), broker.snapshot().interval());
      assertEquals(
          List.of("search", "archive", "elasticsearch"), List.copyOf(broker.exporters().keySet()));
      final var search = broker.exporters().get("search");
      assertEquals("io.taskite.exporter.elasticsearch.ElasticsearchExporter", search.className());
      assertNull(search.jarPath());
      assertEquals(Map.of(1, 123L, 2, 456L), search.startPositions());
      assertEquals("http://localhost:9200", search.args().get("url"));
      assertEquals("12", search.args().get("bulk-size").toString());
      final Map<?, ?> index = assertInstanceOf(Map.class, search.args().get("index"));
      assertEquals("audit", index.get("prefix"));
      assertEquals("3", index.get("number-of-shards").toString());
      assertEquals("0", index.get("number-of-replicas").toString());
      try (var repository = new ExporterRepository(Map.of("search", search))) {
        final var descriptor = repository.ready().join().get("search");
        final var pluginContext = descriptor.context(7, 1);
        descriptor.newInstance().configure(pluginContext);
        assertTrue(pluginContext.filter().acceptType(RecordType.COMMAND));
        assertFalse(pluginContext.filter().acceptType(RecordType.EVENT));
        assertTrue(pluginContext.filter().acceptType(RecordType.COMMAND_REJECTION));
        assertFalse(pluginContext.filter().acceptValue(ValueType.JOB));
        assertTrue(pluginContext.filter().acceptValue(ValueType.JOB_BATCH));
        assertFalse(pluginContext.filter().acceptValue(ValueType.EXPORTER_POSITION));
      }
      final var archive = broker.exporters().get("archive");
      assertEquals(
          Path.of("lib/archive-exporter.jar").toAbsolutePath().normalize(), archive.jarPath());
      assertEquals("archive", archive.args().get("directory"));
      assertEquals("env-pd", pd.nodeId());
      assertEquals(Path.of("data/meta-cluster/env-pd"), pd.storage().dataDir());
      assertEquals(Duration.ofSeconds(16), pd.broker().client().requestTimeout());
      assertEquals(4, pd.broker().client().maxRetries());
      assertEquals(6, pd.broker().migration().maxConcurrentPartitions());
      assertEquals(3, pd.broker().migration().maxIncomingLearnersPerBroker());
      assertEquals(5, pd.broker().migration().maxAffectedPerBroker());
      assertEquals(Duration.ofSeconds(18), gateway.placementDriver().requestTimeout());
      assertEquals(Duration.ofSeconds(22), gateway.broker().requestTimeout());
      assertEquals(11, gateway.threads().management());
      assertEquals("env.Class", gateway.multiTenancy().interceptors().getFirst().className());
      assertEquals("env.jar", gateway.multiTenancy().interceptors().getFirst().jarPath());
      assertEquals(2, gateway.multiTenancy().interceptors().size());
      assertEquals("env.Second", gateway.multiTenancy().interceptors().get(1).className());
      assertTrue(context.getEnvironment().getProperty("taskite.console.enabled", Boolean.class));
      assertFalse(gateway.multiTenancy().enabled());
    }
  }

  private static StandardEnvironment environment(final Map<String, Object> values) {
    final var environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .replace(
            StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
            new SystemEnvironmentPropertySource(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, values));
    return environment;
  }

  private static void collect(final String path, final Type type, final Set<String> paths) {
    if (type instanceof ParameterizedType list) {
      // Exporter IDs and arguments form a dynamic plugin map, outside the fixed ENV catalog.
      if (list.getRawType() == Map.class) {
        return;
      }
      if (path.endsWith(".bootstrap-peers")) {
        paths.add(path);
      } else {
        collect(path + "[0]", list.getActualTypeArguments()[0], paths);
      }
      return;
    }
    final Class<?> model = (Class<?>) type;
    if (!model.getPackageName().startsWith("io.taskite") || model.isEnum()) {
      paths.add(path);
      return;
    }
    for (final var field : model.getDeclaredFields()) {
      if (!Modifier.isStatic(field.getModifiers())) {
        collect(
            path
                + "."
                + field.getName().replaceAll("([a-z0-9])([A-Z])", "$1-$2").toLowerCase(Locale.ROOT),
            field.getGenericType(),
            paths);
      }
    }
  }

  @Configuration(proxyBeanMethods = false)
  @Import({BrokerApplication.class, BrokerSpringLifecycle.class})
  @EnableConfigurationProperties({GatewayConfiguration.class, PlacementDriverConfiguration.class})
  static class NonBrokerBindings {}

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties({
    BrokerConfiguration.class,
    GatewayConfiguration.class,
    PlacementDriverConfiguration.class
  })
  static class Bindings {}
}
