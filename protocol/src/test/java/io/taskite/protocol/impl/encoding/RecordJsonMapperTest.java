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
package io.taskite.protocol.impl.encoding;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.taskite.protocol.impl.record.value.broker.JobBatchRecord;
import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.impl.record.value.broker.VariableRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.topology.TopologyQueryRecord;
import io.taskite.protocol.record.UnifiedRecordValue;
import io.taskite.protocol.record.ValueType;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class RecordJsonMapperTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void emptyRejectionPayloadRemainsAnEmptyJsonObject() throws Exception {
    final var exported =
        JSON.readTree(RecordJsonMapper.toBytes(Map.of("value", new UnifiedRecordValue())));
    assertTrue(exported.path("value").isObject());
    assertTrue(exported.path("value").isEmpty());
  }

  @Test
  void subscriptionDistributionRetainsItsBinaryEncodingAndExternalFields() throws Exception {
    final var record =
        new CommandDistributionRecord<JobSubscriptionRecord>()
            .setValueType(ValueType.JOB_SUBSCRIPTION)
            .setValue(new JobSubscriptionRecord().setName("billing").setJobType("payment"))
            .setDistributionKey(42)
            .setGeneration(3);
    final var exported = JSON.readTree(RecordJsonMapper.toBytes(record));
    assertEquals("payment", exported.at("/value/jobType").asText());
    assertEquals(42, exported.path("distributionKey").asLong());
    final var buffer = new UnsafeBuffer(new byte[record.getLength()]);
    record.write(buffer, 0);
    final var restored = new CommandDistributionRecord<JobSubscriptionRecord>();
    restored.wrap(buffer, 0, buffer.capacity());
    assertEquals("billing", restored.getValue().getName());
    assertEquals(3, restored.getGeneration());
  }

  @Test
  void jobViewIsAppliedInsideBatchesWithoutChangingCopiesOrMessagePack() throws Exception {
    final var job =
        new JobRecord().setVariablesMap(Map.of("订单", Map.of("id", 42), "text", "{not JSON}"));
    final String original = job.toJson();
    final var exported = JSON.readTree(RecordJsonMapper.toBytes(job));
    assertEquals(42, exported.at("/variables/订单/id").asInt());
    assertEquals("{not JSON}", exported.at("/variables/text").asText());
    final var batch =
        new JobBatchRecord().setJobs(List.of(new JobBatchRecord.ActivatedJob(17, job)));
    assertEquals(exported, JSON.readTree(RecordJsonMapper.toBytes(batch)).at("/jobs/0/record"));
    assertEquals(original, job.copy().toJson());
    final var buffer = new UnsafeBuffer(new byte[job.getLength()]);
    job.write(buffer, 0);
    final var restored = new JobRecord();
    restored.wrap(buffer, 0, buffer.capacity());
    assertEquals(original, restored.toJson());
    assertTrue(JSON.readTree(original).path("variables").isTextual());
    assertEquals(original, job.toJson());
    assertTrue(
        JSON.readTree(RecordJsonMapper.toBytes(new JobRecord())).path("variables").isObject());
  }

  @Test
  void arbitraryVariableShapesIncludingNullHaveStableJsonText() throws Exception {
    for (final Object value :
        Arrays.asList(null, 1, true, "abc", List.of(1, 2), Map.of("order", 42))) {
      final var variable = new VariableRecord().setName("order").setValue(value);
      final var exported = JSON.readTree(RecordJsonMapper.toBytes(variable)).get("value");
      assertTrue(exported.isTextual());
      assertEquals(JSON.writeValueAsString(value), exported.textValue());
      assertEquals(JSON.valueToTree(value), JSON.readTree(variable.toJson()).get("value"));
    }
  }

  @Test
  void topologyResponseAndOrdinaryStringsAreNeverImplicitlyParsed() throws Exception {
    for (final var value : List.of("", "plain response", "{invalid JSON}", "文".repeat(12000))) {
      final var query = new TopologyQueryRecord().setResponseValue(value);
      assertEquals(
          value, JSON.readTree(RecordJsonMapper.toBytes(query)).path("responseValue").textValue());
      assertEquals(value, query.getResponseValue());
    }
  }
}
