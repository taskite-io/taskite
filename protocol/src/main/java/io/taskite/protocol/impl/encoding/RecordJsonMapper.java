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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.impl.record.value.broker.VariableRecord;
import java.io.IOException;
import java.util.Map;

/** External JSON view. Does not change MessagePack encoding, record copies or replay. */
public final class RecordJsonMapper {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          // Rejections may carry a legitimate empty record payload.
          .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
          .addMixIn(JobRecord.class, JobView.class)
          .addMixIn(VariableRecord.class, VariableView.class);

  private RecordJsonMapper() {}

  public static byte[] toBytes(Object value) throws IOException {
    return MAPPER.writeValueAsBytes(value);
  }

  private abstract static class JobView {
    @JsonIgnore
    public abstract String getVariablesJson();

    @JsonIgnore(false)
    @JsonProperty("variables")
    public abstract Map<String, Object> getVariables();
  }

  private abstract static class VariableView {
    @JsonSerialize(using = JsonTextSerializer.class, nullsUsing = JsonTextSerializer.class)
    public abstract Object getValue();
  }

  /** Stable JSON text for arbitrary values, including strings and null. */
  public static final class JsonTextSerializer extends JsonSerializer<Object> {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public void serialize(Object value, JsonGenerator generator, SerializerProvider provider)
        throws IOException {
      generator.writeString(JSON.writeValueAsString(value));
    }
  }
}
