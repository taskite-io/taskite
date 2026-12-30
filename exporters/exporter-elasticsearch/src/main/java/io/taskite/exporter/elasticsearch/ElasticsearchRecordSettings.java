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

import io.taskite.protocol.record.ValueType;

/** Boolean record switches shared by Broker and PD; index.records must explicitly enable types. */
public final class ElasticsearchRecordSettings {
  public boolean commandDistribution = false;
  public boolean job = false;
  public boolean jobBatch = false;
  public boolean jobYield = false;
  public boolean incident = false;
  public boolean variable = false;
  public boolean variableDocument = false;
  public boolean timer = false;
  public boolean topology = false;
  public boolean brokerRegistration = false;
  public boolean workerRegistration = false;
  public boolean partitionChange = false;
  public boolean memberChange = false;

  public boolean jobSubscription = false;
  public boolean jobSubscriptionDeletion = false;
  public boolean jobSubscriptionMirror = false;

  boolean acceptValue(ValueType type) {
    return switch (type) {
      case COMMAND_DISTRIBUTION -> commandDistribution;
      case JOB -> job;
      case JOB_BATCH -> jobBatch;
      case JOB_YIELD -> jobYield;
      case INCIDENT -> incident;
      case VARIABLE -> variable;
      case VARIABLE_DOCUMENT -> variableDocument;
      case TIMER -> timer;
      case TOPOLOGY -> topology;
      case BROKER_REGISTRATION -> brokerRegistration;
      case WORKER_REGISTRATION -> workerRegistration;
      case PARTITION_CHANGE -> partitionChange;
      case MEMBER_CHANGE -> memberChange;
      case JOB_SUBSCRIPTION -> jobSubscription;
      case JOB_SUBSCRIPTION_DELETION -> jobSubscriptionDeletion;
      case JOB_SUBSCRIPTION_MIRROR -> jobSubscriptionMirror;
      default -> false;
    };
  }
}
