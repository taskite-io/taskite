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
import io.taskite.exporter.api.Configuration;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.RecordFilter;
import io.taskite.protocol.impl.record.value.broker.JobBatchRecord;
import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.impl.record.value.broker.VariableRecord;
import io.taskite.protocol.impl.record.value.common.TimerSubscriptionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRedistributeRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionDeletionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.member.MemberChangeRecord;
import io.taskite.protocol.impl.record.value.placementdriver.mirror.JobSubscriptionMirrorRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.BrokerTopologyCoordinationRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.ClusterConfigRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.MemberTopologyRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.TopologyQueryRecord;
import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.RecordValue;
import io.taskite.protocol.record.RejectionType;
import io.taskite.protocol.record.UnifiedRecordValue;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.Intent;
import io.taskite.protocol.record.intent.broker.JobBatchIntent;
import io.taskite.protocol.record.intent.broker.JobIntent;
import io.taskite.protocol.record.intent.broker.VariableIntent;
import io.taskite.protocol.record.intent.common.TimerIntent;
import io.taskite.protocol.record.intent.placementdriver.CommandDistributionIntent;
import io.taskite.protocol.record.intent.placementdriver.JobSubscriptionIntent;
import io.taskite.protocol.record.intent.placementdriver.JobSubscriptionMirrorIntent;
import io.taskite.protocol.record.intent.placementdriver.MemberChangeIntent;
import io.taskite.protocol.record.intent.placementdriver.TopologyIntent;
import io.taskite.protocol.record.value.placementdriver.topology.ClusterConfigurationOutcome;
import io.taskite.protocol.record.value.placementdriver.topology.TopologyUpdateType;
import io.taskite.scheduler.ScheduledTimer;
import io.taskite.topology.MemberRole;
import io.taskite.topology.RegistrationStatus;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Explicit opt-in, isolated prefixes, actual templates, Bulk indexing and query verification. */
@EnabledIfSystemProperty(named = "taskite.es.integration", matches = "true")
class ElasticsearchExporterIntegrationTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void taskiteSubscriptionsTimersAndJobKeysAreIndexedAndSearchable() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.open();
      final var subscription =
          new JobSubscriptionRecord().setClusterId("demo").setName("billing").setJobType("payment");
      fixture.export(1, ValueType.JOB_SUBSCRIPTION, JobSubscriptionIntent.CREATED, subscription);
      fixture.export(
          2,
          ValueType.JOB_SUBSCRIPTION_DELETION,
          JobSubscriptionIntent.DELETED,
          new JobSubscriptionDeletionRecord().setSubscriptionKey(42));
      fixture.export(
          3,
          ValueType.JOB_SUBSCRIPTION_MIRROR,
          JobSubscriptionMirrorIntent.CREATED,
          new JobSubscriptionMirrorRecord()
              .setMirrorKey(43)
              .setSourceClusterId("demo")
              .setTargetClusterId("replica"));
      fixture.export(
          4,
          ValueType.TIMER,
          TimerIntent.CREATED,
          new TimerSubscriptionRecord()
              .setName("nightly")
              .setJobTypes(List.of("payment"))
              .setExpression("PT1H")
              .setTimeZone("Asia/Shanghai")
              .setOccurrence(2));
      fixture.export(5, ValueType.JOB, JobIntent.CREATED, new JobRecord().setSubscriptionKey(42));
      fixture.export(
          6,
          ValueType.VARIABLE,
          VariableIntent.CREATED,
          new VariableRecord().setJobKey(123).setName("amount").setValue(99));
      fixture.export(
          7,
          ValueType.COMMAND_DISTRIBUTION,
          CommandDistributionIntent.ACKNOWLEDGED,
          new CommandDistributionRecord<JobSubscriptionRecord>()
              .setDistributionKey(42)
              .setValueType(ValueType.JOB_SUBSCRIPTION)
              .setValue(subscription));
      fixture.refresh();
      assertEquals(7, fixture.controller.position);
      assertEquals(
          1, fixture.count("job_subscription", "{\"term\":{\"value.name\":\"billing\"}}", 1));
      assertEquals(
          1,
          fixture.count(
              "job_subscription_deletion", "{\"term\":{\"value.subscriptionKey\":42}}", 2));
      assertEquals(
          1,
          fixture.count(
              "job_subscription_mirror", "{\"term\":{\"value.targetClusterId\":\"replica\"}}", 3));
      assertEquals(1, fixture.count("timer", "{\"term\":{\"value.jobTypes\":\"payment\"}}", 4));
      assertEquals(1, fixture.count("job", "{\"term\":{\"value.subscriptionKey\":42}}", 5));
      assertEquals(1, fixture.count("variable", "{\"term\":{\"value.jobKey\":123}}", 6));
      assertEquals(
          1,
          fixture.count(
              "command_distribution", "{\"term\":{\"value.value.name\":\"billing\"}}", 7));
    }
  }

  @Test
  void allTopologyShapesAndFollowingMemberChangeAreIndexedWithOriginalResponse() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.settings.bulkSize = 5;
      fixture.open();
      final String response = "原始非JSON响应".repeat(4000);
      assertTrue(response.getBytes().length > 32766);
      final var query =
          new TopologyQueryRecord()
              .setClusterId("demo")
              .setChangeId("query")
              .setRequestingMemberId("pd1")
              .setRequestingHost("localhost")
              .setRequestingHttpPort(8080)
              .setRequestingGrpcPort(26500)
              .setRequestedAtEpochMillis(1000)
              .setRequestingCommitIndex(100)
              .setRequestingLastApplied(99)
              .setRequestingLastLogIndex(101)
              .setResponseValue(response);
      final var member =
          new MemberTopologyRecord.MemberRecord()
              .setMemberId("pd1")
              .setEndpoint("localhost:26500")
              .setRole(MemberRole.LEADER)
              .setSelf(true)
              .setHost("localhost")
              .setHttpPort(8080)
              .setGrpcPort(26500)
              .setRaftPort(26600)
              .setStatus(RegistrationStatus.ONLINE)
              .setIncarnationId("generation")
              .setEndpointEpoch(3)
              .setCommitIndex(100)
              .setLastApplied(99)
              .setLastLogIndex(101)
              .setReadyForPromotion(true);
      final var topology =
          new MemberTopologyRecord()
              .setUpdateType(TopologyUpdateType.CONFIGURATION)
              .setLocalMemberId("pd1")
              .setLeaderId("pd1")
              .setLeaderEndpoint("localhost:26500")
              .setTerm(7)
              .setConfigurationEpoch(3)
              .setMembers(List.of(member));
      final var coordination =
          new BrokerTopologyCoordinationRecord()
              .setClusterId("demo")
              .setPartitionId(1)
              .setRevision(10)
              .setCursorPartition(2)
              .setCursorCluster("next")
              .setDueAt(1000)
              .setCoordinatedAt(1001)
              .setFinished(true)
              .setObservingSubmit(true)
              .setResources(List.of(new BrokerTopologyCoordinationRecord.Resource("demo", 1)));
      final var config =
          new ClusterConfigRecord()
              .setClusterId("demo")
              .setClusterKey(42)
              .setClusterSize(3)
              .setPartitionSize(2)
              .setReplicationFactor(3)
              .setVoterRoster(List.of("b1", "b2", "b3"))
              .setRemovedBrokers(List.of("b0"))
              .setChangeId("change")
              .setSourceTopologyVersion(9)
              .setSourceClusterSize(1)
              .setSourcePartitionSize(1)
              .setSourceReplicationFactor(1)
              .setSourceVoterRoster(List.of("b1"))
              .setEncodedChangePlans(List.of("{plan}"))
              .setRosterManaged(true)
              .setAdminOperation("configure")
              .setRequestedBrokerAdditions(List.of("b2", "b3"))
              .setRequestedBrokerRemovals(List.of("b0"))
              .setRequestedBrokerCount(3)
              .setRequestedPartitionCount(2)
              .setRequestedReplicationFactor(3)
              .setRequestedPartitionId(1)
              .setConfirmation("confirmed")
              .setFencingProof("proof")
              .setSurvivorBrokerId("b1")
              .setRequestedAtEpochMillis(1000)
              .setOutcome(ClusterConfigurationOutcome.CHANGE_PLANNED);
      fixture.export(1, ValueType.TOPOLOGY, TopologyIntent.QUERIED, query);
      fixture.export(2, ValueType.TOPOLOGY, TopologyIntent.UPDATED, topology);
      fixture.export(3, ValueType.TOPOLOGY, TopologyIntent.COORDINATED, coordination);
      fixture.export(4, ValueType.TOPOLOGY, TopologyIntent.CLUSTER_CONFIGURED, config);
      assertEquals(-1, fixture.controller.position);
      fixture.export(
          5,
          ValueType.MEMBER_CHANGE,
          MemberChangeIntent.PLANNED,
          new MemberChangeRecord()
              .setResourceId("demo")
              .setChangeId("remove")
              .setRequestedRemovals(List.of("b0")));
      assertEquals(5, fixture.controller.position);
      fixture.refresh();
      final var source = fixture.get("/" + fixture.prefix + "-v1-topology-*/_search?size=10");
      assertEquals(4, source.at("/hits/total/value").asInt());
      assertEquals(
          response, fixture.document("topology", 1).at("/_source/value/responseValue").textValue());
      assertEquals(1, fixture.count("topology", "{\"term\":{\"value.clusterId\":\"demo\"}}", 1));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.members.memberId\":\"pd1\"}}", 2));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.members.role\":\"LEADER\"}}", 2));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.members.status\":\"ONLINE\"}}", 2));
      assertEquals(1, fixture.count("topology", "{\"range\":{\"value.term\":{\"gte\":7}}}", 2));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.resources.clusterId\":\"demo\"}}", 3));
      assertEquals(1, fixture.count("topology", "{\"term\":{\"value.finished\":true}}", 3));
      assertEquals(
          1, fixture.count("topology", "{\"range\":{\"value.revision\":{\"gte\":10}}}", 3));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.outcome\":\"CHANGE_PLANNED\"}}", 4));
      assertEquals(
          1, fixture.count("topology", "{\"term\":{\"value.requestedBrokerCount\":3}}", 4));
      assertEquals(1, fixture.count("topology", "{\"term\":{\"value.voterRoster\":\"b3\"}}", 4));
      assertEquals(
          0, fixture.count("topology", "{\"exists\":{\"field\":\"value.responseValue\"}}", 1));
      assertEquals(
          1,
          fixture.get("/" + fixture.prefix + "-v1-member_change-*/_count").path("count").asInt());
      fixture.settings.bulkSize = 1;
      for (final var raw : List.of("", "not JSON", "{broken")) {
        fixture.export(
            ++fixture.nextPosition,
            ValueType.TOPOLOGY,
            TopologyIntent.QUERIED,
            new TopologyQueryRecord().setResponseValue(raw));
      }
      fixture.refresh();
      assertEquals(8, fixture.controller.position);
      assertEquals(
          7, fixture.get("/" + fixture.prefix + "-v1-topology-*/_count").path("count").asInt());
    }
  }

  @Test
  void jobVariablesRemainSearchableAndNestedActivationKeepsElementAssociation() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.open();
      final String longText = "中文🙂".repeat(6000);
      final String longKey = "key".repeat(1000);
      final var first =
          new JobRecord()
              .setVariablesMap(
                  Map.of("order", Map.of("id", "42"), "longText", longText, longKey, "retained"));
      final var second = new JobRecord().setVariablesMap(Map.of("order", Map.of("id", "99")));
      fixture.export(1, ValueType.JOB, JobIntent.CREATED, first);
      fixture.export(
          2,
          ValueType.JOB_BATCH,
          JobBatchIntent.ACTIVATED,
          new JobBatchRecord()
              .setJobs(
                  List.of(
                      new JobBatchRecord.ActivatedJob(11, first),
                      new JobBatchRecord.ActivatedJob(22, second))));
      int position = 3;
      for (final Object value : new Object[] {42, "abc", Map.of("id", 42), null}) {
        fixture.export(
            position++,
            ValueType.VARIABLE,
            VariableIntent.CREATED,
            new VariableRecord().setName("order").setValue(value));
      }
      fixture.refresh();
      assertEquals(1, fixture.count("job", "{\"term\":{\"value.variables.order.id\":\"42\"}}", 1));
      assertEquals(
          longText, fixture.document("job", 1).at("/_source/value/variables/longText").textValue());
      assertEquals(
          "retained",
          fixture.document("job", 1).at("/_source/value/variables").get(longKey).textValue());
      assertEquals(
          1,
          fixture.count("job", "{\"term\":{\"value.variables." + longKey + "\":\"retained\"}}", 1));
      assertEquals(
          0, fixture.count("job", "{\"exists\":{\"field\":\"value.variables.longText\"}}", 1));
      assertEquals(1, fixture.nestedCount(11, "42"));
      assertEquals(0, fixture.nestedCount(11, "99"));
      assertEquals("null", fixture.document("variable", 6).at("/_source/value/value").textValue());
      assertEquals(6, fixture.controller.position);
    }
  }

  @Test
  void everyFixedTemplateCanBeInstalledAndSimulatedOnRealElasticsearch() throws Exception {
    try (var fixture = new Fixture();
        var client = new ElasticsearchClient(fixture.settings)) {
      final var router = new RecordIndexRouter(fixture.prefix);
      final var templates = new TemplateReader(fixture.settings.index, router);
      client.putTemplate("/_component_template/" + router.namespace(), templates.component());
      final var installed = EnumSet.noneOf(ValueType.class);
      for (final var type : ValueType.values()) {
        if (fixture.settings.index.acceptValue(type)) {
          client.putTemplate(
              "/_index_template/" + router.templateName(type), templates.template(type));
          final var simulation =
              fixture.request(
                  "POST", "/_index_template/_simulate/" + router.templateName(type), null);
          assertTrue(simulation.at("/template/mappings/properties/value").isObject(), type.name());
          installed.add(type);
        }
      }
      assertEquals(ElasticsearchExporterTest.supportedTypes(), installed);
    }
  }

  @Test
  void realRedistributeCommandAndEmptyRejectionUseTheFixedMapping() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.settings.index.command = true;
      fixture.settings.index.rejection = true;
      fixture.open();
      fixture.export(
          1,
          ValueType.COMMAND_DISTRIBUTION,
          CommandDistributionIntent.REDISTRIBUTE,
          new CommandDistributionRedistributeRecord()
              .setDistributionKey(42)
              .setExpectedGeneration(7)
              .setRequestedAtEpochMillis(1000),
          RecordType.COMMAND);
      fixture.refresh();
      final var source = fixture.document("command_distribution", 1).path("_source");
      assertEquals(7, source.at("/value/expectedGeneration").asLong());
      assertEquals(1000, source.at("/value/requestedAtEpochMillis").asLong());
      assertEquals(1, fixture.controller.position);
      fixture.export(
          2,
          ValueType.COMMAND_DISTRIBUTION,
          CommandDistributionIntent.REDISTRIBUTE,
          new EmptyValue(),
          RecordType.COMMAND_REJECTION);
      fixture.refresh();
      assertTrue(fixture.document("command_distribution", 2).at("/_source/value").isEmpty());
      assertEquals(2, fixture.controller.position);
    }
  }

  private static final class EmptyValue extends UnifiedRecordValue {}

  private static final class Fixture implements AutoCloseable {
    final String prefix = "taskite-validation-" + Long.toUnsignedString(System.nanoTime(), 16);
    final String url = System.getProperty("taskite.es.url", "http://localhost:9200");
    final HttpClient http = HttpClient.newHttpClient();
    final ElasticsearchExporterConfiguration settings = new ElasticsearchExporterConfiguration();
    final TestController controller = new TestController();
    final ElasticsearchExporter exporter = new ElasticsearchExporter();
    long nextPosition = 5;
    boolean opened;

    Fixture() throws Exception {
      assertEquals("8.19.10", get("/").at("/version/number").asText());
      settings.url = url;
      settings.index.prefix = prefix;
      settings.index.numberOfReplicas = 0;
      settings.bulkSize = 1;
      for (final var field : ElasticsearchRecordSettings.class.getFields()) {
        field.setBoolean(settings.index.records, true);
      }
    }

    void open() {
      exporter.configure(
          new Context() {
            public Logger getLogger() {
              return LoggerFactory.getLogger("es-integration");
            }

            public int getPartitionId() {
              return 2;
            }

            public long getClusterKey() {
              return 7;
            }

            public void setFilter(RecordFilter filter) {}

            public Configuration getConfiguration() {
              return new Configuration() {
                public String getId() {
                  return "integration";
                }

                public Map<String, Object> getArguments() {
                  return Map.of();
                }

                public <T> T instantiate(Class<T> type) {
                  return type.cast(settings);
                }
              };
            }
          });
      exporter.open(controller);
      opened = true;
    }

    void export(long position, ValueType type, Intent intent, RecordValue value) {
      export(position, type, intent, value, RecordType.EVENT);
    }

    void export(long position, ValueType type, Intent intent, RecordValue value, RecordType kind) {
      final var record =
          (Record<?>)
              Proxy.newProxyInstance(
                  Record.class.getClassLoader(),
                  new Class<?>[] {Record.class},
                  (proxy, method, args) ->
                      switch (method.getName()) {
                        case "getPosition", "getKey" -> position;
                        case "getTimestamp" -> System.currentTimeMillis();
                        case "getValueType" -> type;
                        case "getRecordType" -> kind;
                        case "getRejectionType" -> RejectionType.INVALID_STATE;
                        case "getRejectionReason" -> "stale generation";
                        case "getIntent" -> intent;
                        case "getValue" -> value;
                        default -> null;
                      });
      exporter.export(record);
    }

    void refresh() throws Exception {
      request("POST", "/" + prefix + "-*/_refresh", null);
    }

    JsonNode document(String type, int position) throws Exception {
      return request(
              "POST",
              "/" + prefix + "-v1-" + type + "-*/_search",
              "{\"query\":{\"term\":{\"position\":" + position + "}}}")
          .at("/hits/hits/0");
    }

    int count(String type, String filter, int position) throws Exception {
      return request(
              "POST",
              "/" + prefix + "-v1-" + type + "-*/_count",
              "{\"query\":{\"bool\":{\"filter\":["
                  + filter
                  + ",{\"term\":{\"position\":"
                  + position
                  + "}}]}}}")
          .path("count")
          .asInt();
    }

    int nestedCount(int key, String order) throws Exception {
      return request(
              "POST",
              "/" + prefix + "-v1-job_batch-*/_count",
              "{\"query\":{\"nested\":{\"path\":\"value.jobs\",\"query\":{\"bool\":{\"filter\":["
                  + "{\"term\":{\"value.jobs.key\":"
                  + key
                  + "}},"
                  + "{\"term\":{\"value.jobs.record.variables.order.id\":\""
                  + order
                  + "\"}}]}}}}}")
          .path("count")
          .asInt();
    }

    JsonNode get(String path) throws Exception {
      return request("GET", path, null);
    }

    JsonNode request(String method, String path, String body) throws Exception {
      final var response =
          http.send(
              HttpRequest.newBuilder(URI.create(url + path))
                  .timeout(Duration.ofSeconds(10))
                  .header("Content-Type", "application/json")
                  .method(
                      method,
                      body == null
                          ? HttpRequest.BodyPublishers.noBody()
                          : HttpRequest.BodyPublishers.ofString(body))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() >= 300
          && !(method.equals("DELETE") && response.statusCode() == 404)) {
        throw new IOException(
            "ES test " + path + ": " + response.statusCode() + " " + response.body());
      }
      return JSON.readTree(response.body());
    }

    @Override
    public void close() throws Exception {
      try {
        if (opened) {
          exporter.close();
        }
      } finally {
        final var indices = get("/_cat/indices/" + prefix + "-*?format=json");
        for (final var index : indices) {
          final String name = index.path("index").asText();
          assertTrue(name.startsWith(prefix + "-"));
          request("DELETE", "/" + name, null);
        }
        for (final var type : ValueType.values()) {
          if (settings.index.acceptValue(type)) {
            request(
                "DELETE",
                "/_index_template/" + new RecordIndexRouter(prefix).templateName(type),
                null);
          }
        }
        request(
            "DELETE", "/_component_template/" + new RecordIndexRouter(prefix).namespace(), null);
        http.close();
      }
    }
  }

  private static final class TestController implements Controller {
    long position = -1;

    public void updateLastExportedRecordPosition(long position) {
      this.position = position;
    }

    public void updateLastExportedRecordPosition(long position, byte[] metadata) {
      this.position = position;
    }

    public long getLastExportedRecordPosition() {
      return position;
    }

    public Optional<byte[]> readMetadata() {
      return Optional.empty();
    }

    public ScheduledTimer scheduleCancellableTask(Duration delay, Runnable task) {
      return () -> {};
    }
  }
}
