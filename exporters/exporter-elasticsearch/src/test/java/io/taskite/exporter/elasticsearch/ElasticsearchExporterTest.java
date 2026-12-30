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

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.taskite.exporter.api.Configuration;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.RecordFilter;
import io.taskite.protocol.impl.record.value.broker.IncidentRecord;
import io.taskite.protocol.impl.record.value.broker.JobBatchRecord;
import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.impl.record.value.broker.JobYieldRecord;
import io.taskite.protocol.impl.record.value.broker.VariableDocumentRecord;
import io.taskite.protocol.impl.record.value.broker.VariableRecord;
import io.taskite.protocol.impl.record.value.common.TimerSubscriptionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionListRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionQueryRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRequestRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionDeletionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.member.MemberChangeRecord;
import io.taskite.protocol.impl.record.value.placementdriver.member.MemberChangeRecord.MemberChangeScope;
import io.taskite.protocol.impl.record.value.placementdriver.mirror.JobSubscriptionMirrorQueryRecord;
import io.taskite.protocol.impl.record.value.placementdriver.mirror.JobSubscriptionMirrorRecord;
import io.taskite.protocol.impl.record.value.placementdriver.partitionchange.PartitionChangeRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.BrokerRegistrationRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.BrokerTopologyCoordinationRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.ClusterConfigRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.MemberTopologyRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.TopologyQueryRecord;
import io.taskite.protocol.impl.record.value.placementdriver.worker.WorkerRegistrationRecord;
import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.RecordValue;
import io.taskite.protocol.record.RejectionType;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.Intent;
import io.taskite.protocol.record.intent.broker.JobIntent;
import io.taskite.protocol.record.intent.placementdriver.MemberChangeIntent;
import io.taskite.protocol.record.intent.placementdriver.TopologyIntent;
import io.taskite.scheduler.ScheduledTimer;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class ElasticsearchExporterTest {
  private final AtomicLong clock = new AtomicLong();

  static Set<ValueType> supportedTypes() {
    final var types = new HashSet<>(APPLICATION_VALUES);
    types.addAll(PD_VALUES);
    return Set.copyOf(types);
  }

  private static final ObjectMapper JSON =
      new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE);
  private static final List<ValueType> APPLICATION_VALUES =
      List.of(
          ValueType.COMMAND_DISTRIBUTION,
          ValueType.JOB_SUBSCRIPTION,
          ValueType.JOB_SUBSCRIPTION_DELETION,
          ValueType.JOB,
          ValueType.JOB_BATCH,
          ValueType.JOB_YIELD,
          ValueType.INCIDENT,
          ValueType.VARIABLE,
          ValueType.VARIABLE_DOCUMENT,
          ValueType.TIMER);
  private static final List<ValueType> PD_VALUES =
      List.of(
          ValueType.TOPOLOGY,
          ValueType.BROKER_REGISTRATION,
          ValueType.WORKER_REGISTRATION,
          ValueType.JOB_SUBSCRIPTION,
          ValueType.JOB_SUBSCRIPTION_DELETION,
          ValueType.PARTITION_CHANGE,
          ValueType.MEMBER_CHANGE,
          ValueType.JOB_SUBSCRIPTION_MIRROR);

  @Test
  void partialBulkFailureRetainsTheExactBatchAndRetryDoesNotDuplicateTheRecord() throws Exception {
    var requests = new ArrayList<String>();
    var count = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/_bulk",
        exchange -> {
          requests.add(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          String result =
              count.getAndIncrement() == 0
                  ? "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}},{\"index\":{\"status\":400}}]}"
                  : "{\"errors\":false,\"items\":[{\"index\":{\"status\":201}},{\"index\":{\"status\":200}}]}";
          byte[] bytes = result.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    var controller = new TestController();
    var settings = new ElasticsearchExporterConfiguration();
    settings.url = "http://127.0.0.1:" + server.getAddress().getPort();
    settings.index.createTemplate = false;
    settings.bulkSize = 2;
    settings.index.records.job = true;
    var exporter = new ElasticsearchExporter(clock::get);
    try {
      exporter.configure(context(settings));
      assertEquals(0, count.get());
      exporter.open(controller);
      exporter.export(record(1));
      assertEquals(-1, controller.position);
      assertThrows(IllegalStateException.class, () -> exporter.export(record(2)));
      assertEquals(-1, controller.position);
      assertThrows(ElasticsearchFailure.class, () -> exporter.export(record(2)));
      assertEquals(1, count.get());
      clock.addAndGet(Duration.ofMinutes(1).toNanos());
      exporter.export(record(2));
      assertEquals(2, controller.position);
      assertEquals(requests.get(0), requests.get(1));
      assertEquals(4, requests.get(1).lines().count());
      assertTrue(requests.get(1).contains("taskite-v1-job-1970-01-01"));
      assertTrue(requests.get(1).contains("7:2:2"));
    } finally {
      exporter.close();
      server.stop(0);
    }
  }

  @Test
  void validatesSettingsWithoutCreatingClientsOrTimers() {
    var settings = new ElasticsearchExporterConfiguration();
    settings.bulkSize = 0;
    var exporter = new ElasticsearchExporter(clock::get);
    assertThrows(IllegalArgumentException.class, () -> exporter.configure(context(settings)));
    settings.bulkSize = 1;
    settings.index.numberOfShards = 0;
    assertThrows(IllegalArgumentException.class, () -> exporter.configure(context(settings)));
    settings.index.numberOfShards = -1;
    assertThrows(IllegalArgumentException.class, () -> exporter.configure(context(settings)));
    settings.index.numberOfShards = 1;
    settings.index.numberOfReplicas = -1;
    assertThrows(IllegalArgumentException.class, () -> exporter.configure(context(settings)));
    settings.index.numberOfReplicas = 0;
    assertDoesNotThrow(() -> exporter.configure(context(settings)));
    settings.index = null;
    assertThrows(IllegalArgumentException.class, () -> exporter.configure(context(settings)));
  }

  @Test
  void lowTrafficFlushUsesCancellableTimerAndRejectsHttp200WithMalformedItems() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var fail = new AtomicInteger(1);
    server.createContext(
        "/_bulk",
        exchange -> {
          exchange.getRequestBody().readAllBytes();
          byte[] bytes =
              (fail.getAndDecrement() > 0
                      ? "{\"errors\":false,\"items\":[]}"
                      : "{\"errors\":false,\"items\":[{\"index\":{\"status\":201}}]}")
                  .getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    var settings = new ElasticsearchExporterConfiguration();
    settings.url = "http://127.0.0.1:" + server.getAddress().getPort();
    settings.index.createTemplate = false;
    var controller = new TestController();
    settings.index.records.job = true;
    var exporter = new ElasticsearchExporter(clock::get);
    try {
      exporter.configure(context(settings));
      exporter.open(controller);
      exporter.export(record(5));
      controller.task.run();
      assertEquals(-1, controller.position);
      controller.task.run();
      assertEquals(5, controller.position);
    } finally {
      exporter.close();
      server.stop(0);
    }
    assertTrue(controller.cancelled);
  }

  @Test
  void templateAppliesConfiguredShardsAndReplicasBeforeTheFirstBulk() throws Exception {
    try (var sink = new HttpSink()) {
      var settings =
          JSON.convertValue(
              Map.of(
                  "url", sink.url(),
                  "bulk-size", 1,
                  "index",
                      Map.of(
                          "prefix", "audit", "number-of-shards", "3", "number-of-replicas", "0")),
              ElasticsearchExporterConfiguration.class);
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.of(ValueType.JOB, ValueType.VARIABLE)),
              ElasticsearchRecordSettings.class);
      var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(new TestController());
        assertTrue(sink.paths.isEmpty());
        exporter.export(record(1));
        exporter.export(record(2));
        assertEquals(1, sink.components.size());
        assertEquals(2, sink.templates.size());
        var template = sink.templates.getFirst();
        assertEquals("audit-v1-job-*", template.path("index_patterns").get(0).asText());
        assertEquals("audit-v1", template.path("composed_of").get(0).asText());
        assertEquals(3, template.at("/template/settings/number_of_shards").asInt());
        assertEquals(0, template.at("/template/settings/number_of_replicas").asInt(-1));
        assertEquals(
            "keyword",
            template.at("/template/mappings/properties/value/properties/jobType/type").asText());
        assertEquals(
            "long",
            sink.components
                .getFirst()
                .at("/template/mappings/properties/clusterKey/type")
                .asText());
        assertEquals(
            List.of(
                "/_component_template/audit-v1",
                "/_index_template/audit-v1-job",
                "/_index_template/audit-v1-variable",
                "/_bulk",
                "/_bulk"),
            sink.paths);
        assertEquals(
            List.of(
                "application/json",
                "application/json",
                "application/json",
                "application/x-ndjson",
                "application/x-ndjson"),
            sink.contentTypes);
        assertTrue(sink.bulks.getFirst().contains("audit-v1-job-1970-01-01"));
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void unspecifiedShardsAndReplicasLeaveElasticsearchDefaultsUntouched() throws Exception {
    try (var sink = new HttpSink()) {
      var settings = new ElasticsearchExporterConfiguration();
      settings.url = sink.url();
      settings.bulkSize = 1;
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.of(ValueType.JOB)), ElasticsearchRecordSettings.class);
      var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(new TestController());
        exporter.export(record(1));
        assertFalse(sink.templates.getFirst().path("template").has("settings"));
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void pdRecordsUseExplicitSelectionAndMappingsForEveryNativeValueShape() throws Exception {
    final var query =
        new CommandDistributionQueryRecord()
            .setTargets(List.of(new CommandDistributionQueryRecord.Target().setClusterId("demo")));
    final var values =
        List.of(
            Map.entry(ValueType.TOPOLOGY, new ClusterConfigRecord()),
            Map.entry(ValueType.TOPOLOGY, new MemberTopologyRecord()),
            Map.entry(ValueType.TOPOLOGY, new TopologyQueryRecord()),
            Map.entry(ValueType.TOPOLOGY, new BrokerTopologyCoordinationRecord()),
            Map.entry(ValueType.BROKER_REGISTRATION, new BrokerRegistrationRecord()),
            Map.entry(ValueType.WORKER_REGISTRATION, new WorkerRegistrationRecord()),
            Map.entry(ValueType.JOB_SUBSCRIPTION, new JobSubscriptionRecord()),
            Map.entry(ValueType.JOB_SUBSCRIPTION_DELETION, new JobSubscriptionDeletionRecord()),
            Map.entry(ValueType.JOB_SUBSCRIPTION_MIRROR, new JobSubscriptionMirrorRecord()),
            Map.entry(
                ValueType.JOB_SUBSCRIPTION_MIRROR,
                new JobSubscriptionMirrorQueryRecord()
                    .setMirrors(List.of(new JobSubscriptionMirrorRecord()))),
            Map.entry(ValueType.PARTITION_CHANGE, new PartitionChangeRecord()),
            Map.entry(ValueType.MEMBER_CHANGE, new MemberChangeRecord()),
            Map.entry(ValueType.COMMAND_DISTRIBUTION, query),
            Map.entry(
                ValueType.COMMAND_DISTRIBUTION,
                new CommandDistributionListRecord().setSubscriptions(List.of(query))),
            Map.entry(
                ValueType.COMMAND_DISTRIBUTION,
                new CommandDistributionRequestRecord<JobSubscriptionRecord>()
                    .setValue(new JobSubscriptionRecord())));
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.index.prefix = "taskite-pd";
      final var selected = values.stream().map(Map.Entry::getKey).collect(Collectors.toSet());
      settings.index.records =
          JSON.convertValue(recordSwitches(selected), ElasticsearchRecordSettings.class);
      final var filter = new AtomicReference<RecordFilter>();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings, filter));
        assertTrue(filter.get().acceptValue(ValueType.TOPOLOGY));
        assertFalse(filter.get().acceptValue(ValueType.JOB));
        assertFalse(filter.get().acceptValue(ValueType.EXPORTER_POSITION));
        exporter.open(new TestController());
        long position = 1;
        for (var entry : values) {
          exporter.export(record(position++, RecordType.EVENT, entry.getKey(), entry.getValue()));
          final var template =
              sink.templates.stream()
                  .filter(
                      t ->
                          t.path("index_patterns")
                              .get(0)
                              .asText()
                              .equals(
                                  "taskite-pd-v1-"
                                      + entry.getKey().name().toLowerCase(Locale.ROOT)
                                      + "-*"))
                  .findFirst()
                  .orElseThrow();
          assertMappedFields(
              source(sink.bulks.getLast()).path("value"),
              template.at("/template/mappings/properties/value"),
              entry.getKey().name());
        }
        assertEquals(values.size(), sink.bulks.size());
        assertEquals(selected.size(), sink.templates.size());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void largeTopologyQueryResponseIsPreservedWithoutIndexingAndDoesNotBlockFollowingMemberChange()
      throws Exception {
    final var response = JSON.createObjectNode();
    final var brokers = response.putArray("brokers");
    for (int index = 0; index < 1000; index++) {
      brokers.addObject().put("brokerId", "broker-" + index).put("host", "127.0.0.1");
    }
    final String encoded = JSON.writeValueAsString(response);
    assertTrue(encoded.getBytes(StandardCharsets.UTF_8).length > 32766);
    final var query = new TopologyQueryRecord().setResponseValue(encoded);
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.bulkSize = 2;
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.of(ValueType.TOPOLOGY, ValueType.MEMBER_CHANGE)),
              ElasticsearchRecordSettings.class);
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(controller);
        final long initialPosition = controller.position;
        exporter.export(
            record(1, RecordType.EVENT, ValueType.TOPOLOGY, query, TopologyIntent.QUERIED));
        assertEquals(initialPosition, controller.position);
        exporter.export(
            record(
                2,
                RecordType.EVENT,
                ValueType.MEMBER_CHANGE,
                new MemberChangeRecord()
                    .setScope(MemberChangeScope.BROKER)
                    .setResourceId("test-cluster")
                    .setChangeId("remove-broker")
                    .setRequestedRemovals(List.of("broker-to-remove")),
                MemberChangeIntent.PLANNED));
        assertEquals(1, sink.bulks.size());
        assertEquals(2, controller.position);
        final var topology = source(sink.bulks.getFirst());
        assertTrue(topology.at("/value/responseValue").isTextual());
        assertEquals(encoded, topology.at("/value/responseValue").asText());
        final var mapping =
            sink.templates.stream()
                .filter(
                    t -> t.path("index_patterns").get(0).asText().equals("taskite-v1-topology-*"))
                .findFirst()
                .orElseThrow()
                .at("/template/mappings/properties/value");
        assertEquals("object", mapping.path("type").asText());
        assertEquals("strict", mapping.path("dynamic").asText());
        assertEquals("object", mapping.at("/properties/responseValue/type").asText());
        assertFalse(mapping.at("/properties/responseValue/enabled").asBoolean(true));
        final var member =
            JSON.readTree(sink.bulks.getFirst().lines().skip(3).findFirst().orElseThrow());
        assertEquals("MEMBER_CHANGE", member.path("valueType").asText());
        assertEquals("PLANNED", member.path("intent").asText());
        assertEquals("BROKER", member.at("/value/scope").asText());
        assertEquals(encoded, query.getResponseValue());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void nestedBooleanSwitchesDisableRecordsAndRejectUnsupportedConfiguration() {
    for (final var configuration :
        List.of(Map.of(), Map.of("index", Map.of("records", Map.of())))) {
      final var defaults =
          JSON.convertValue(configuration, ElasticsearchExporterConfiguration.class);
      final var filter = new AtomicReference<RecordFilter>();
      new ElasticsearchExporter(clock::get).configure(context(defaults, filter));
      for (final var type : ValueType.values()) {
        assertFalse(filter.get().acceptValue(type), type.name());
      }
    }
    final var settings =
        JSON.convertValue(
            Map.of("index", Map.of("records", recordSwitches(Set.of()))),
            ElasticsearchExporterConfiguration.class);
    new ElasticsearchExporter(clock::get).configure(context(settings));
    for (final var type : ValueType.values()) {
      assertFalse(settings.index.acceptValue(type), type.name());
    }
    for (final var unsupported :
        List.of(List.of("JOB"), "JOB", Map.of("exporter-position", true), Map.of("event", true))) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              JSON.convertValue(
                  Map.of("index", Map.of("records", unsupported)),
                  ElasticsearchExporterConfiguration.class));
    }
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JSON.convertValue(
                Map.of("index", Map.of("job", false)), ElasticsearchExporterConfiguration.class));
    settings.index.records = null;
    assertThrows(
        IllegalArgumentException.class,
        () -> new ElasticsearchExporter(clock::get).configure(context(settings)));
  }

  @Test
  void kindSwitchesControlBulkWritesAndPreserveRejectionDiagnostics() throws Exception {
    try (var sink = new HttpSink()) {
      var settings =
          JSON.convertValue(
              Map.of(
                  "url", sink.url(),
                  "bulk-size", 1,
                  "index",
                      Map.of(
                          "create-template",
                          false,
                          "command",
                          true,
                          "event",
                          false,
                          "rejection",
                          true,
                          "records",
                          Map.of("job", true, "job-batch", true))),
              ElasticsearchExporterConfiguration.class);
      var filter = new AtomicReference<RecordFilter>();
      var controller = new TestController();
      var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings, filter));
        assertTrue(filter.get().acceptType(RecordType.COMMAND));
        assertTrue(filter.get().acceptType(RecordType.COMMAND_REJECTION));
        assertFalse(filter.get().acceptType(RecordType.EVENT));
        assertFalse(filter.get().acceptValue(ValueType.EXPORTER_POSITION));
        exporter.open(controller);
        exporter.export(record(1));
        exporter.export(record(2, RecordType.COMMAND, ValueType.JOB));
        exporter.export(record(3, RecordType.COMMAND_REJECTION, ValueType.JOB));
        exporter.export(record(4, RecordType.COMMAND, ValueType.JOB_BATCH));
        exporter.export(record(5, RecordType.COMMAND, ValueType.EXPORTER_POSITION));
        assertEquals(3, sink.bulks.size());
        assertEquals(4, controller.position);
        var command = JSON.readTree(sink.bulks.get(0).lines().skip(1).findFirst().orElseThrow());
        var rejection = JSON.readTree(sink.bulks.get(1).lines().skip(1).findFirst().orElseThrow());
        assertEquals("COMMAND", command.path("recordType").asText());
        assertFalse(command.has("rejectionReason"));
        assertEquals("COMMAND_REJECTION", rejection.path("recordType").asText());
        assertEquals("NOT_FOUND", rejection.path("rejectionType").asText());
        assertEquals("Job 99 was not found", rejection.path("rejectionReason").asText());
        assertTrue(sink.templates.isEmpty());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void everySupportedValueHasAnIndependentNestedSwitchThatControlsActualBulkWrites()
      throws Exception {
    final var values = new ArrayList<>(APPLICATION_VALUES);
    values.addAll(PD_VALUES);
    try (var sink = new HttpSink()) {
      for (var selected : values) {
        var defaults = new ElasticsearchIndexSettings();
        assertFalse(defaults.acceptValue(selected), selected.name());
        var index = new LinkedHashMap<String, Object>();
        index.put("create-template", false);
        index.put(
            "records", Map.of(selected.name().toLowerCase(Locale.ROOT).replace('_', '-'), true));
        var settings =
            JSON.convertValue(
                Map.of("url", sink.url(), "bulk-size", 1, "index", index),
                ElasticsearchExporterConfiguration.class);
        var filter = new AtomicReference<RecordFilter>();
        var controller = new TestController();
        var exporter = new ElasticsearchExporter(clock::get);
        try {
          exporter.configure(context(settings, filter));
          assertFalse(filter.get().acceptType(RecordType.COMMAND));
          assertTrue(filter.get().acceptType(RecordType.EVENT));
          assertFalse(filter.get().acceptType(RecordType.COMMAND_REJECTION));
          exporter.open(controller);
          for (var value : ValueType.values()) {
            assertEquals(value == selected, filter.get().acceptValue(value), value.name());
            exporter.export(record(1, RecordType.EVENT, value));
          }
          assertEquals(1, controller.position);
          var source =
              JSON.readTree(sink.bulks.getLast().lines().skip(1).findFirst().orElseThrow());
          assertEquals(selected.name(), source.path("valueType").asText());
        } finally {
          exporter.close();
        }
      }
      assertEquals(values.size(), sink.bulks.size());
    }
  }

  @Test
  void explicitTemplatesCoverActualFieldsOfAllApplicationRecords() throws Exception {
    var job = new JobRecord().setJobType("payment").setVariablesMap(Map.of("amount", 42));
    var values = new LinkedHashMap<ValueType, RecordValue>();
    values.put(ValueType.JOB, job);
    values.put(
        ValueType.JOB_BATCH,
        new JobBatchRecord().setJobs(List.of(new JobBatchRecord.ActivatedJob(10, job))));
    values.put(ValueType.JOB_SUBSCRIPTION, new JobSubscriptionRecord().setName("billing"));
    values.put(
        ValueType.JOB_SUBSCRIPTION_DELETION,
        new JobSubscriptionDeletionRecord().setSubscriptionKey(42));
    values.put(
        ValueType.JOB_YIELD,
        new JobYieldRecord()
            .setSessions(
                List.of(
                    new JobYieldRecord()
                        .setYieldId(12)
                        .setSessions(List.of(new JobYieldRecord().setYieldId(13))))));
    values.put(ValueType.INCIDENT, new IncidentRecord());
    values.put(ValueType.VARIABLE, new VariableRecord().setValue(Map.of("order", 42)));
    values.put(
        ValueType.VARIABLE_DOCUMENT,
        new VariableDocumentRecord().setVariables(Map.of("order", 42)));
    values.put(
        ValueType.TIMER, new TimerSubscriptionRecord().setName("daily").setExpression("PT1S"));
    values.put(
        ValueType.COMMAND_DISTRIBUTION,
        new CommandDistributionRecord<JobSubscriptionRecord>()
            .setValueType(ValueType.JOB_SUBSCRIPTION)
            .setValue(new JobSubscriptionRecord()));
    assertEquals(APPLICATION_VALUES.size(), values.size());

    try (var sink = new HttpSink()) {
      var settings = sinkSettings(sink);
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.copyOf(APPLICATION_VALUES)), ElasticsearchRecordSettings.class);
      settings.index.rejection = true;
      var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        assertTrue(sink.paths.isEmpty());
        exporter.open(new TestController());
        long position = 1;
        for (var entry : values.entrySet()) {
          exporter.export(
              record(position++, RecordType.COMMAND_REJECTION, entry.getKey(), entry.getValue()));
        }
        exporter.export(
            record(
                position,
                RecordType.EVENT,
                ValueType.COMMAND_DISTRIBUTION,
                new CommandDistributionRecord<JobSubscriptionDeletionRecord>()
                    .setValueType(ValueType.JOB_SUBSCRIPTION_DELETION)
                    .setValue(new JobSubscriptionDeletionRecord())));
        assertEquals(1, sink.components.size());
        assertEquals(APPLICATION_VALUES.size(), sink.templates.size());
        assertEquals(values.size() + 1, sink.bulks.size());
        for (var bulk : sink.bulks) {
          var source = JSON.readTree(bulk.lines().skip(1).findFirst().orElseThrow());
          var type = source.path("valueType").asText().toLowerCase(Locale.ROOT);
          var pattern = "taskite-v1-" + type + "-*";
          var template =
              sink.templates.stream()
                  .filter(
                      candidate -> candidate.path("index_patterns").get(0).asText().equals(pattern))
                  .findFirst()
                  .orElseThrow();
          assertEquals(20, template.path("priority").asInt());
          assertEquals("taskite-v1", template.path("composed_of").get(0).asText());
          assertTrue(template.at("/template/aliases").has("taskite-v1-" + type.replace('_', '-')));
          assertFalse(template.toString().contains("{{prefix}}"));
          assertEquals("strict", template.at("/template/mappings/dynamic").asText());
          var mapping = sink.components.getFirst().at("/template/mappings").deepCopy();
          ((ObjectNode) mapping.get("properties"))
              .setAll((ObjectNode) template.at("/template/mappings/properties"));
          assertMappedFields(source, mapping, source.path("valueType").asText());
        }
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void jobAndBatchVariablesAreSearchableObjectsInsteadOfJsonStrings() throws Exception {
    try (var sink = new HttpSink()) {
      var settings = sinkSettings(sink);
      settings.index.records.jobBatch = true;
      var exporter = new ElasticsearchExporter(clock::get);
      var variables = Map.<String, Object>of("order", Map.of("id", "42"), "amount", 42);
      var job =
          new JobRecord().setJobType("payment").setVariablesMap(variables).setSubscriptionKey(42);
      assertTrue(JSON.readTree(job.toJson()).path("variables").isTextual());
      try {
        exporter.configure(context(settings));
        exporter.open(new TestController());
        exporter.export(record(1, RecordType.EVENT, ValueType.JOB, job));
        exporter.export(
            record(
                2,
                RecordType.EVENT,
                ValueType.JOB_BATCH,
                new JobBatchRecord().setJobs(List.of(new JobBatchRecord.ActivatedJob(10, job)))));
        var exportedJob = source(sink.bulks.get(0)).path("value");
        var batchJob = source(sink.bulks.get(1)).at("/value/jobs/0/record");
        assertEquals(JSON.valueToTree(variables), exportedJob.path("variables"));
        assertEquals(exportedJob, batchJob);
        assertEquals(
            "keyword",
            sink.templates
                .get(0)
                .at("/template/mappings/properties/value/properties/jobType/type")
                .asText());
        assertEquals(
            "flattened",
            sink.templates
                .get(0)
                .at("/template/mappings/properties/value/properties/variables/type")
                .asText());
        assertEquals(
            "long",
            sink.templates
                .get(0)
                .at("/template/mappings/properties/value/properties/subscriptionKey/type")
                .asText());
        assertEquals(
            "nested",
            sink.templates
                .get(1)
                .at("/template/mappings/properties/value/properties/jobs/type")
                .asText());
        assertEquals(
            "flattened",
            sink.templates
                .get(1)
                .at(
                    "/template/mappings/properties/value/properties/jobs/properties/record/properties/variables/type")
                .asText());
      } finally {
        exporter.close();
      }
      assertTrue(JSON.readTree(job.toJson()).path("variables").isTextual());
    }
  }

  @Test
  void variableValuesKeepOneIndexedTypeWhenThePayloadChangesShape() throws Exception {
    try (var sink = new HttpSink()) {
      var exporter = new ElasticsearchExporter(clock::get);
      final var settings = sinkSettings(sink);
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.of(ValueType.VARIABLE)), ElasticsearchRecordSettings.class);
      try {
        exporter.configure(context(settings));
        exporter.open(new TestController());
        var values = List.of(42, true, "quoted \"text\"", List.of(1, 2), Map.of("order", 42));
        for (int index = 0; index < values.size(); index++) {
          var value = new VariableRecord().setName("order").setValue(values.get(index));
          exporter.export(record(index + 1, RecordType.EVENT, ValueType.VARIABLE, value));
          var exportedValue = source(sink.bulks.getLast()).at("/value/value");
          assertTrue(exportedValue.isTextual());
          assertEquals(
              JSON.valueToTree(values.get(index)), JSON.readTree(exportedValue.textValue()));
          assertEquals(
              JSON.valueToTree(values.get(index)), JSON.readTree(value.toJson()).path("value"));
        }
        assertEquals(1, sink.templates.size());
        assertEquals(
            "keyword",
            sink.templates
                .getFirst()
                .at("/template/mappings/properties/value/properties/value/type")
                .asText());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void rejectedTemplatePreservesErrorDetailsAndRetriesBeforeWritingOrAcknowledging()
      throws Exception {
    try (var sink = new HttpSink()) {
      sink.templateFailures = 1;
      var exporter = new ElasticsearchExporter(clock::get);
      var controller = new TestController();
      try {
        exporter.configure(context(sinkSettings(sink)));
        exporter.open(controller);
        var error = assertThrows(IllegalStateException.class, () -> exporter.export(record(1)));
        assertTrue(error.getMessage().contains("HTTP 400"));
        assertFalse(error.getMessage().contains("invalid mapping"));
        assertEquals(-1, controller.position);
        assertTrue(sink.bulks.isEmpty());
        clock.addAndGet(Duration.ofMinutes(1).toNanos());
        exporter.export(record(1));
        assertEquals(1, controller.position);
        assertEquals(1, sink.components.size());
        assertEquals(2, sink.templates.size());
        assertEquals(1, sink.bulks.size());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void unacknowledgedComponentIsNotCachedAsInstalled() throws Exception {
    try (var sink = new HttpSink()) {
      sink.componentAcknowledged = false;
      var exporter = new ElasticsearchExporter(clock::get);
      var controller = new TestController();
      try {
        exporter.configure(context(sinkSettings(sink)));
        exporter.open(controller);
        assertThrows(IllegalStateException.class, () -> exporter.export(record(1)));
        assertEquals(-1, controller.position);
        assertTrue(sink.templates.isEmpty());
        assertTrue(sink.bulks.isEmpty());
        sink.componentAcknowledged = true;
        clock.addAndGet(Duration.ofMinutes(1).toNanos());
        exporter.export(record(1));
        assertEquals(1, controller.position);
        assertEquals(2, sink.components.size());
        assertEquals(1, sink.templates.size());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void unacknowledgedIndexTemplateIsRetriedWithoutReinstallingTheComponent() throws Exception {
    try (var sink = new HttpSink()) {
      sink.templateAcknowledged = false;
      var exporter = new ElasticsearchExporter(clock::get);
      var controller = new TestController();
      try {
        exporter.configure(context(sinkSettings(sink)));
        exporter.open(controller);
        assertThrows(IllegalStateException.class, () -> exporter.export(record(1)));
        assertEquals(-1, controller.position);
        assertTrue(sink.bulks.isEmpty());
        sink.templateAcknowledged = true;
        clock.addAndGet(Duration.ofMinutes(1).toNanos());
        exporter.export(record(1));
        assertEquals(1, controller.position);
        assertEquals(1, sink.components.size());
        assertEquals(2, sink.templates.size());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void periodicFailureFreezesTheOriginalBytesBeforeAcceptingAnotherMutableRecord()
      throws Exception {
    final var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    try (var sink = new HttpSink();
        AutoCloseable cleanup = registry::close) {
      final var settings = sinkSettings(sink);
      settings.bulkSize = 10;
      sink.bulkFailures = 1;
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings, new AtomicReference<>(), registry));
        assertTrue(registry.getMeters().isEmpty(), "configure must not register plugin meters");
        exporter.open(controller);
        final var job = new JobRecord().setVariablesMap(Map.of("version", "before"));
        exporter.export(record(1, RecordType.EVENT, ValueType.JOB, job));
        assertEquals(
            1, registry.get("taskite_elasticsearch_exporter_buffer_records").gauge().value());
        final double bufferedBytes =
            registry.get("taskite_elasticsearch_exporter_buffer_bytes").gauge().value();
        assertTrue(bufferedBytes > 0);
        controller.task.run();
        assertEquals(-1, controller.position);
        job.setVariablesMap(Map.of("version", "after"));
        assertThrows(ElasticsearchFailure.class, () -> exporter.export(record(2)));
        clock.addAndGet(Duration.ofMinutes(1).toNanos());
        exporter.export(record(2));
        assertEquals(sink.bulks.get(0), sink.bulks.get(1));
        assertTrue(sink.bulks.get(1).contains("before"));
        assertFalse(sink.bulks.get(1).contains("after"));
        assertEquals(1, controller.position);
        assertEquals(
            1, registry.get("taskite_elasticsearch_exporter_buffer_records").gauge().value());
        controller.task.run();
        assertEquals(2, controller.position);
        assertEquals(
            0, registry.get("taskite_elasticsearch_exporter_buffer_bytes").gauge().value());
        assertEquals(
            2, registry.get("taskite_elasticsearch_exporter_exported_records").counter().count());
        assertTrue(
            registry.get("taskite_elasticsearch_exporter_exported_bytes").counter().count()
                > bufferedBytes);
        assertEquals(
            1,
            registry
                .get("taskite_elasticsearch_exporter_failed_flush")
                .tag("reason", "mapping")
                .counter()
                .count());
        assertEquals(3, registry.get("taskite_elasticsearch_exporter_bulk_size").summary().count());
        final var lastSuccess =
            registry
                .get("taskite_elasticsearch_exporter_last_successful_flush_timestamp_seconds")
                .gauge()
                .value();
        controller.task.run();
        assertEquals(
            lastSuccess,
            registry
                .get("taskite_elasticsearch_exporter_last_successful_flush_timestamp_seconds")
                .gauge()
                .value());
        final String scrape = registry.scrape();
        assertTrue(scrape.contains("taskite_elasticsearch_exporter_flush_duration_seconds_bucket"));
        assertTrue(scrape.contains("taskite_elasticsearch_exporter_exported_records_total"));
        assertTrue(scrape.contains("taskite_elasticsearch_exporter_failed_flush_total"));
        assertTrue(scrape.contains("result=\"failure\""));
        assertTrue(scrape.contains("broker=\"b1\""));
        assertFalse(scrape.contains("_total_total"));
        assertFalse(scrape.contains("bulk_size_bucket"));
      } finally {
        exporter.close();
      }
      assertTrue(registry.getMeters().isEmpty());
      assertTrue(controller.cancelled);
    }
  }

  @Test
  void bulkBytesIsAHardUtf8RequestLimitAndFlushesBeforeOverflow() throws Exception {
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.bulkSize = 100;
      final var value = new JobRecord().setVariablesMap(Map.of("text", "中文🙂".repeat(100)));
      final var first = record(1, RecordType.EVENT, ValueType.JOB, value);
      final int size =
          BulkIndexRequest.serialize(new RecordIndexRouter(settings.index.prefix), 7, 2, first)
              .length;
      settings.bulkBytes = size + 100;
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(controller);
        exporter.export(first);
        assertTrue(sink.bulks.isEmpty());
        exporter.export(record(2, RecordType.EVENT, ValueType.JOB, value));
        assertEquals(1, controller.position);
        controller.task.run();
        assertEquals(2, controller.position);
        assertEquals(2, sink.bulks.size());
        for (final var bulk : sink.bulks) {
          assertTrue(bulk.getBytes(StandardCharsets.UTF_8).length <= settings.bulkBytes);
          assertEquals(2, bulk.lines().count());
        }
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void oversizedOperationIsRejectedAfterTemplateInitializationAndNeverSkipped() throws Exception {
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.bulkBytes = 10;
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(controller);
        final var error =
            assertThrows(IllegalStateException.class, () -> exporter.export(record(1)));
        assertTrue(error.getMessage().contains("position=1"));
        assertTrue(error.getMessage().contains("bytes="));
        assertEquals(-1, controller.position);
        assertEquals(1, sink.components.size());
        assertEquals(1, sink.templates.size());
        assertTrue(sink.bulks.isEmpty());
        controller.task.run();
        assertEquals(-1, controller.position);
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void closeFailureCancelsTimerAndRemovesMetersEvenWhenHttpRequestFails() throws Exception {
    final var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    try (var sink = new HttpSink();
        AutoCloseable cleanup = registry::close) {
      final var settings = sinkSettings(sink);
      settings.bulkSize = 10;
      sink.bulkFailures = 1;
      sink.failureStatus = 503;
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      exporter.configure(context(settings, new AtomicReference<>(), registry));
      exporter.open(controller);
      exporter.export(record(1));
      assertThrows(ElasticsearchFailure.class, exporter::close);
      assertEquals(-1, controller.position);
      assertTrue(controller.cancelled);
      assertTrue(registry.getMeters().isEmpty());
      assertDoesNotThrow(exporter::close);
    }
  }

  @Test
  void firstAcceptedExportCreatesEveryEnabledTemplateBeforeBufferingWithoutWaitingForOtherTypes()
      throws Exception {
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.bulkSize = 100;
      settings.index.records =
          JSON.convertValue(
              recordSwitches(Set.of(ValueType.JOB, ValueType.INCIDENT, ValueType.VARIABLE)),
              ElasticsearchRecordSettings.class);
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings));
        exporter.open(controller);
        exporter.export(record(0, RecordType.EVENT, ValueType.JOB_SUBSCRIPTION));
        assertTrue(sink.paths.isEmpty(), "excluded records must not create templates");
        exporter.export(record(1));
        assertEquals(1, sink.components.size());
        assertEquals(
            Set.of("taskite-v1-job-*", "taskite-v1-incident-*", "taskite-v1-variable-*"),
            sink.templates.stream()
                .map(t -> t.path("index_patterns").get(0).asText())
                .collect(Collectors.toSet()));
        assertTrue(sink.bulks.isEmpty());
        assertEquals(-1, controller.position);
        exporter.export(record(2));
        assertEquals(3, sink.templates.size());
        assertEquals(1, sink.components.size());
      } finally {
        exporter.close();
      }
    }
  }

  @Test
  void partialTemplateInitializationRetriesOnlyUnconfirmedTypesAndDoesNotBufferTheRecord()
      throws Exception {
    try (var sink = new HttpSink()) {
      final var settings = sinkSettings(sink);
      settings.index.records.variable = true;
      sink.failingTemplate = "taskite-v1-variable";
      sink.templateFailures = 1;
      final var registry = new CompositeMeterRegistry();
      final var controller = new TestController();
      final var exporter = new ElasticsearchExporter(clock::get);
      try {
        exporter.configure(context(settings, new AtomicReference<>(), registry));
        exporter.open(controller);
        assertThrows(ElasticsearchFailure.class, () -> exporter.export(record(1)));
        assertEquals(-1, controller.position);
        assertTrue(sink.bulks.isEmpty());
        controller.task.run();
        assertTrue(sink.bulks.isEmpty(), "failed initialization must leave the buffer empty");
        clock.addAndGet(Duration.ofMinutes(1).toNanos());
        exporter.export(record(1));
        assertEquals(1, controller.position);
        assertEquals(
            List.of(
                "/_component_template/taskite-v1",
                "/_index_template/taskite-v1-job",
                "/_index_template/taskite-v1-variable",
                "/_index_template/taskite-v1-variable",
                "/_bulk"),
            sink.paths);
        exporter.export(record(2));
        assertEquals(3, sink.templates.size());
      } finally {
        exporter.close();
        registry.close();
      }
    }
  }

  private ElasticsearchExporterConfiguration sinkSettings(HttpSink sink) {
    var settings = new ElasticsearchExporterConfiguration();
    settings.url = sink.url();
    settings.bulkSize = 1;
    settings.index.records =
        JSON.convertValue(recordSwitches(Set.of(ValueType.JOB)), ElasticsearchRecordSettings.class);
    return settings;
  }

  private Map<String, Object> recordSwitches(Set<ValueType> selected) {
    final var values = new ArrayList<>(APPLICATION_VALUES);
    values.addAll(PD_VALUES);
    final Map<String, Object> records = new LinkedHashMap<>();
    for (final var value : values) {
      records.put(
          value.name().toLowerCase(Locale.ROOT).replace('_', '-'), selected.contains(value));
    }
    return records;
  }

  private JsonNode source(String bulk) throws IOException {
    return JSON.readTree(bulk.lines().skip(1).findFirst().orElseThrow());
  }

  private void assertMappedFields(JsonNode value, JsonNode mapping, String path) {
    if (!mapping.path("enabled").asBoolean(true)
        || mapping.path("type").asText().equals("flattened")) {
      return;
    }
    if (value.isArray()) {
      for (var item : value) {
        assertMappedFields(item, mapping, path + "[]");
      }
    } else if (value.isObject()) {
      var fields = value.fieldNames();
      while (fields.hasNext()) {
        var field = fields.next();
        var fieldMapping = mapping.path("properties").get(field);
        assertNotNull(fieldMapping, "Missing explicit mapping for " + path + "." + field);
        assertMappedFields(value.get(field), fieldMapping, path + "." + field);
      }
    } else if (!value.isNull()) {
      switch (mapping.path("type").asText()) {
        case "long", "integer", "date" -> assertTrue(value.isIntegralNumber(), path);
        case "boolean" -> assertTrue(value.isBoolean(), path);
        case "keyword", "text" -> assertTrue(value.isTextual(), path);
        default -> fail("Missing field type for " + path);
      }
    }
  }

  private Context context(ElasticsearchExporterConfiguration settings) {
    return context(settings, new AtomicReference<>());
  }

  private Context context(
      ElasticsearchExporterConfiguration settings, AtomicReference<RecordFilter> configuredFilter) {
    return context(settings, configuredFilter, new CompositeMeterRegistry());
  }

  private Context context(
      ElasticsearchExporterConfiguration settings,
      AtomicReference<RecordFilter> configuredFilter,
      MeterRegistry registry) {
    return new Context() {
      public MeterRegistry getMeterRegistry() {
        return registry;
      }

      public Tags getMetricTags() {
        return Tags.of("cluster", "demo", "partition", "2", "exporter", "search", "broker", "b1");
      }

      public Logger getLogger() {
        return LoggerFactory.getLogger("es-test");
      }

      public int getPartitionId() {
        return 2;
      }

      public long getClusterKey() {
        return 7;
      }

      public void setFilter(RecordFilter filter) {
        configuredFilter.set(filter);
      }

      public Configuration getConfiguration() {
        return new Configuration() {
          public String getId() {
            return "search";
          }

          public Map<String, Object> getArguments() {
            return Map.of();
          }

          public <T> T instantiate(Class<T> type) {
            return type.cast(settings);
          }
        };
      }
    };
  }

  private Record<?> record(long position) {
    return record(position, RecordType.EVENT, ValueType.JOB);
  }

  private Record<?> record(long position, RecordType type, ValueType valueType) {
    return record(position, type, valueType, new JobRecord());
  }

  private Record<?> record(long position, RecordType type, ValueType valueType, RecordValue value) {
    return record(position, type, valueType, value, JobIntent.CREATED);
  }

  private Record<?> record(
      long position, RecordType type, ValueType valueType, RecordValue value, Intent intent) {
    return (Record<?>)
        Proxy.newProxyInstance(
            Record.class.getClassLoader(),
            new Class<?>[] {Record.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "getPosition", "getKey" -> position;
                  case "getTimestamp" -> 0L;
                  case "getValueType" -> valueType;
                  case "getRecordType" -> type;
                  case "getRejectionType" -> RejectionType.NOT_FOUND;
                  case "getRejectionReason" -> "Job 99 was not found";
                  case "getIntent" -> intent;
                  case "getValue" -> value;
                  default -> null;
                });
  }

  private static final class HttpSink implements AutoCloseable {
    final List<String> bulks = new ArrayList<>();
    final List<JsonNode> templates = new ArrayList<>();
    final List<JsonNode> components = new ArrayList<>();
    final List<String> paths = new ArrayList<>();
    final List<String> contentTypes = new ArrayList<>();
    volatile int templateFailures;
    volatile String failingTemplate = "";
    volatile boolean componentAcknowledged = true;
    volatile boolean templateAcknowledged = true;
    volatile int bulkFailures;
    volatile int failureStatus = 200;
    final HttpServer server;

    HttpSink() throws Exception {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/_component_template/",
          exchange -> {
            capture(exchange);
            components.add(JSON.readTree(exchange.getRequestBody()));
            respond(
                exchange, 200, JSON.createObjectNode().put("acknowledged", componentAcknowledged));
          });
      server.createContext(
          "/_index_template/",
          exchange -> {
            capture(exchange);
            templates.add(JSON.readTree(exchange.getRequestBody()));
            if (templateFailures > 0
                && (failingTemplate.isEmpty()
                    || exchange.getRequestURI().getPath().endsWith("/" + failingTemplate))) {
              templateFailures--;
              respond(
                  exchange,
                  400,
                  JSON.createObjectNode().putObject("error").put("reason", "invalid mapping"));
            } else {
              respond(
                  exchange, 200, JSON.createObjectNode().put("acknowledged", templateAcknowledged));
            }
          });
      server.createContext(
          "/_bulk",
          exchange -> {
            capture(exchange);
            var body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            bulks.add(body);
            if (bulkFailures-- > 0) {
              var failed =
                  "{\"errors\":true,\"items\":[{\"index\":{\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\",\"reason\":\"bad mapping\"}}}]}";
              var bytes = failed.getBytes(StandardCharsets.UTF_8);
              exchange.sendResponseHeaders(failureStatus, bytes.length);
              exchange.getResponseBody().write(bytes);
              exchange.close();
              return;
            }
            var response = JSON.createObjectNode().put("errors", false);
            var items = response.putArray("items");
            for (int index = 0; index < body.lines().count() / 2; index++) {
              items.addObject().putObject("index").put("status", 201);
            }
            var bytes = JSON.writeValueAsBytes(response);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
          });
      server.start();
    }

    private void capture(HttpExchange exchange) {
      paths.add(exchange.getRequestURI().getPath());
      contentTypes.add(exchange.getRequestHeaders().getFirst("Content-Type"));
    }

    private void respond(HttpExchange exchange, int status, JsonNode response) throws IOException {
      var bytes = JSON.writeValueAsBytes(response);
      exchange.sendResponseHeaders(status, bytes.length);
      exchange.getResponseBody().write(bytes);
      exchange.close();
    }

    String url() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    public void close() {
      server.stop(0);
    }
  }

  private final class TestController implements Controller {
    long position = -1;
    Runnable task;
    boolean cancelled;

    public void updateLastExportedRecordPosition(long value) {
      position = value;
    }

    public void updateLastExportedRecordPosition(long value, byte[] metadata) {
      position = value;
    }

    public long getLastExportedRecordPosition() {
      return position;
    }

    public Optional<byte[]> readMetadata() {
      return Optional.empty();
    }

    public ScheduledTimer scheduleCancellableTask(Duration delay, Runnable task) {
      this.task =
          () -> {
            clock.addAndGet(delay.toNanos());
            task.run();
          };
      return () -> cancelled = true;
    }
  }
}
