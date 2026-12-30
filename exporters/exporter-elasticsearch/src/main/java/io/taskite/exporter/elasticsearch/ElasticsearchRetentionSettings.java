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

/** Optional, explicitly owned delete-only ILM policy. Never deletes an existing policy. */
public final class ElasticsearchRetentionSettings {
  public boolean enabled;
  public boolean managePolicy = true;
  public String policyName = "";
  public String minimumAge = "30d";
  public boolean applyToExistingIndices;

  void validate() {
    if (enabled && (policyName == null || !policyName.matches("[a-z0-9][a-z0-9_-]{0,199}"))) {
      throw new IllegalArgumentException("ES retention policy-name must be explicitly configured");
    }
    if (enabled && (minimumAge == null || !minimumAge.matches("[1-9][0-9]{0,8}[dhms]"))) {
      throw new IllegalArgumentException(
          "ES retention minimum-age must be a positive ES time value");
    }
  }
}
