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
package io.taskite.placementdriver.broker.cluster;

/** Limits for admitting concurrent online Broker partition migrations. */
public record BrokerMigrationPolicy(
    int maxConcurrentPartitions, int maxIncomingLearnersPerBroker, int maxAffectedPerBroker) {
  public static final BrokerMigrationPolicy DEFAULT = new BrokerMigrationPolicy(1, 1, 1);

  public BrokerMigrationPolicy {
    if (maxConcurrentPartitions <= 0
        || maxIncomingLearnersPerBroker <= 0
        || maxAffectedPerBroker <= 0) {
      throw new IllegalArgumentException("migration budgets must be positive");
    }
  }
}
