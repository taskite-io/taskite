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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.taskite.protocol.record.ValueType;
import java.util.EnumSet;

/**
 * Installs only fixed, enabled schemas; a failed acknowledgement never enters the success cache.
 */
final class ElasticsearchSchemaManager {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final ElasticsearchIndexSettings settings;
  private final RecordIndexRouter router;
  private final TemplateReader templates;
  private final EnumSet<ValueType> installed = EnumSet.noneOf(ValueType.class);
  private final EnumSet<ValueType> updated = EnumSet.noneOf(ValueType.class);
  private boolean policyInstalled;
  private boolean componentInstalled;
  private boolean ready;

  ElasticsearchSchemaManager(ElasticsearchIndexSettings settings, RecordIndexRouter router) {
    this.settings = settings;
    this.router = router;
    templates = settings.createTemplate ? new TemplateReader(settings, router) : null;
  }

  void install(ElasticsearchClient client) {
    if (ready || templates == null) {
      return;
    }
    final var retention = settings.retention;
    if (retention.enabled && retention.managePolicy && !policyInstalled) {
      final var policy = JSON.createObjectNode();
      final var delete = policy.putObject("policy").putObject("phases").putObject("delete");
      delete.put("min_age", retention.minimumAge);
      delete.putObject("actions").putObject("delete");
      client.putTemplate("/_ilm/policy/" + retention.policyName, policy);
      policyInstalled = true;
    }
    if (!componentInstalled) {
      client.putTemplate("/_component_template/" + router.namespace(), templates.component());
      componentInstalled = true;
    }
    for (final var type : ValueType.values()) {
      if (!settings.acceptValue(type)) {
        continue;
      }
      if (!installed.contains(type)) {
        client.putTemplate(
            "/_index_template/" + router.templateName(type), templates.template(type));
        installed.add(type);
      }
      if (retention.applyToExistingIndices && !updated.contains(type)) {
        final var body = JSON.createObjectNode();
        final var index = body.putObject("index");
        if (retention.enabled) {
          index.put("lifecycle.name", retention.policyName);
        } else {
          index.putNull("lifecycle.name");
        }
        client.updateIndexSettings(router.indexPattern(type), body);
        updated.add(type);
      }
    }
    ready = true;
  }

  boolean ready() {
    return ready || templates == null;
  }
}
