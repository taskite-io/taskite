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

import io.taskite.scheduler.future.ActorFuture;
import io.taskite.scheduler.future.CompletableActorFuture;
import io.taskite.streamplatform.runtime.transition.PartitionRole;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionContext;
import io.taskite.streamplatform.runtime.transition.PartitionTransitionStep;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.BiFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Each partition owns one bounded I/O thread across role generations, even for hanging plugins. */
public final class ExporterDirectorPartitionTransitionStep implements PartitionTransitionStep {
  private static final Logger LOG =
      LoggerFactory.getLogger(ExporterDirectorPartitionTransitionStep.class);
  private final ExporterRepository repository;
  private final ScheduledThreadPoolExecutor executor;
  private final BiFunction<PartitionRole, PartitionTransitionContext, ExporterDirector> factory;
  private volatile ExporterDirector director;
  private final Runnable cleanup;

  public ExporterDirectorPartitionTransitionStep(
      ExporterRepository repository,
      ScheduledThreadPoolExecutor executor,
      BiFunction<PartitionRole, PartitionTransitionContext, ExporterDirector> factory,
      Runnable cleanup) {
    this.repository = repository;
    this.executor = executor;
    this.factory = factory;
    this.cleanup = cleanup;
  }

  @Override
  public void onNewRaftRole(PartitionTransitionContext context, PartitionRole role) {
    final var previous = director;
    if (previous != null) {
      previous.invalidate();
    }
  }

  @Override
  public ActorFuture<Void> prepareTransition(
      PartitionTransitionContext context, long term, PartitionRole role) {
    final var previous = director;
    director = null;
    if (previous != null) {
      previous.invalidate();
    }
    return CompletableActorFuture.completed(null);
  }

  @Override
  public ActorFuture<Void> transitionTo(
      PartitionTransitionContext context, long term, PartitionRole role) {
    if (role == PartitionRole.INACTIVE) {
      return CompletableActorFuture.completed(null);
    }
    final var next = factory.apply(role, context);
    director = next;
    repository
        .ready()
        .whenComplete(
            (descriptors, error) -> {
              if (director != next) {
                next.invalidate();
                return;
              }
              if (error != null) {
                LOG.error(
                    "Exporter validation failed for partition {}; business processing remains ready",
                    context.getPartitionId(),
                    error);
                next.invalidate();
              } else {
                next.start(descriptors);
              }
            });
    return CompletableActorFuture.completed(null);
  }

  @Override
  public void close() {
    final var current = director;
    director = null;
    if (current != null) {
      current.invalidate();
    }
    executor.shutdown(); // No join: a plugin must never hold business partition shutdown.
    cleanup.run();
  }

  @Override
  public String getName() {
    return "ExporterDirector";
  }
}
