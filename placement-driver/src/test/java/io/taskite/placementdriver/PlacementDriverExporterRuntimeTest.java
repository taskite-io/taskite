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
package io.taskite.placementdriver;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.taskite.cluster.raft.RaftPeer;
import io.taskite.cluster.raft.RaftRole;
import io.taskite.cluster.raft.jraft.JRaftPartition;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.Exporter;
import io.taskite.exporter.runtime.ExporterConfiguration;
import io.taskite.placementdriver.processing.PlacementDriverProcessorDependencies;
import io.taskite.placementdriver.processing.PlacementDriverProcessors;
import io.taskite.placementdriver.runtime.PlacementDriverRaftRuntime;
import io.taskite.protocol.Protocol;
import io.taskite.protocol.impl.record.value.placementdriver.topology.TopologyQueryRecord;
import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.placementdriver.TopologyIntent;
import io.taskite.protocol.record.value.placementdriver.topology.TopologyQueryRecordValue.QueryType;
import io.taskite.scheduler.ActorScheduler;
import io.taskite.scheduler.ConcurrencyControl;
import io.taskite.state.PartitionStorage;
import io.taskite.streamplatform.logstream.LoggedEvent;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PlacementDriverExporterRuntimeTest {
  @TempDir Path directory;

  @BeforeEach
  void reset() {
    Probe.instances.clear();
    Probe.deliveries.clear();
    Probe.confirm = true;
  }

  @Test
  void pdRuntimeLoadsItsOwnExporterAndRestoresDurablePositionAfterRestart() throws Exception {
    final var config = configuration(directory, "meta-0", port(), exporters("meta-0"));
    long position;
    try (var fixture = new NativeRuntime(config)) {
      fixture.ready();
      fixture.query();
      await(() -> Probe.deliveries.stream().anyMatch(d -> d.json().contains("queryType")));
      position =
          Probe.deliveries.stream()
              .filter(d -> d.json().contains("queryType"))
              .findFirst()
              .orElseThrow()
              .position();
      await(() -> stored(fixture.runtime.raftPartition().storage()) >= position);
      assertTrue(
          Probe.deliveries.stream()
              .anyMatch(d -> d.position() == position && d.json().contains("queryType")),
          Probe.deliveries.toString());
      assertNotNull(
          fixture.metrics.find("taskite_exporter_position").tag("pd_node", "meta-0").gauge());
    }
    Probe.deliveries.clear();
    try (var fixture = new NativeRuntime(config)) {
      fixture.ready();
      assertTrue(Probe.instances.getLast().initialPosition >= position);
      fixture.query();
      await(() -> Probe.deliveries.stream().anyMatch(d -> d.json().contains("queryType")));
      final long next =
          Probe.deliveries.stream()
              .filter(d -> d.json().contains("queryType"))
              .findFirst()
              .orElseThrow()
              .position();
      await(() -> stored(fixture.runtime.raftPartition().storage()) >= next);
      assertTrue(Probe.deliveries.stream().allMatch(d -> d.position() > position));
      assertTrue(Probe.deliveries.stream().allMatch(d -> d.type() == ValueType.TOPOLOGY));
    }
  }

  @Test
  void invalidPdPluginDoesNotBlockNativeBusinessCommands() throws Exception {
    final var config =
        configuration(
            directory,
            "meta-0",
            port(),
            Map.of(
                "broken", new ExporterConfiguration("missing.Exporter", null, Map.of(), Map.of())));
    try (var fixture = new NativeRuntime(config)) {
      fixture.runtime.startupFuture().join(15, TimeUnit.SECONDS);
      await(() -> fixture.runtime.raftPartition().role() == RaftRole.LEADER);
      assertEquals(RecordType.EVENT, fixture.query().metadata().getRecordType());
      assertTrue(Probe.instances.isEmpty());
    }
  }

  @Test
  void pdNativeSnapshotAllowsFirstExporterWithoutInventingHistoricalConfirmation()
      throws Exception {
    final int port = port();
    try (var fixture = new NativeRuntime(configuration(directory, "meta-0", port, Map.of()))) {
      fixture.runtime.startupFuture().join(15, TimeUnit.SECONDS);
      await(() -> fixture.runtime.raftPartition().role() == RaftRole.LEADER);
      fixture.query();
      final var raft = (JRaftPartition) fixture.runtime.raftPartition();
      // Recovery may append a follow-up between checking progress and executing the snapshot.
      // Retry only that transient business-state barrier, not exporter validation failures.
      await(
          () -> {
            try {
              raft.takeSnapshot().join(10, TimeUnit.SECONDS);
              return true;
            } catch (final RuntimeException error) {
              if (!error.toString().contains("business state is behind committed position")) {
                throw error;
              }
              return false;
            }
          });
    }
    try (var fixture =
        new NativeRuntime(configuration(directory, "meta-0", port, exporters("meta-0")))) {
      fixture.runtime.startupFuture().join(15, TimeUnit.SECONDS);
      await(() -> fixture.runtime.raftPartition().role() == RaftRole.LEADER);
      assertEquals(RecordType.EVENT, fixture.query().metadata().getRecordType());
      Thread.sleep(500);
      assertEquals(-1, stored(fixture.runtime.raftPartition().storage()));
      assertTrue(Probe.instances.isEmpty());
      final var raft = (JRaftPartition) fixture.runtime.raftPartition();
      await(() -> raft.appliedPosition() >= raft.committedPosition());
      assertThrows(
          Exception.class,
          () ->
              ((JRaftPartition) fixture.runtime.raftPartition())
                  .takeSnapshot()
                  .join(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void pdFollowerDoesNotExportAndNewLeaderReplaysUnconfirmedNativeRecords() throws Exception {
    Probe.confirm = false;
    final var peers =
        List.of(
            new RaftPeer("a", "127.0.0.1", port(), true),
            new RaftPeer("b", "127.0.0.1", port(), true),
            new RaftPeer("c", "127.0.0.1", port(), true));
    try (var a =
            new NativeRuntime(
                configuration(directory.resolve("a"), "a", peers.get(0).port(), exporters("a")),
                peers);
        var b =
            new NativeRuntime(
                configuration(directory.resolve("b"), "b", peers.get(1).port(), exporters("b")),
                peers);
        var c =
            new NativeRuntime(
                configuration(directory.resolve("c"), "c", peers.get(2).port(), exporters("c")),
                peers)) {
      final var fixtures = List.of(a, b, c);
      for (final var fixture : fixtures) {
        fixture.runtime.startupFuture().join(15, TimeUnit.SECONDS);
      }
      await(
          () ->
              fixtures.stream()
                      .filter(f -> f.runtime.raftPartition().role() == RaftRole.LEADER)
                      .count()
                  == 1);
      final var leader =
          fixtures.stream()
              .filter(f -> f.runtime.raftPartition().role() == RaftRole.LEADER)
              .findFirst()
              .orElseThrow();
      leader.query();
      await(
          () ->
              Probe.instances.stream().anyMatch(p -> p.member.equals(leader.member) && !p.closed));
      await(() -> Probe.deliveries.stream().anyMatch(d -> d.json().contains("queryType")));
      final long event =
          Probe.deliveries.stream()
              .filter(d -> d.json().contains("queryType"))
              .findFirst()
              .orElseThrow()
              .position();
      assertTrue(Probe.deliveries.stream().allMatch(d -> d.member().equals(leader.member)));
      await(
          () ->
              leader
                      .metrics
                      .get("taskite_exporter_active")
                      .tag("pd_node", leader.member)
                      .gauge()
                      .value()
                  == 1);
      for (final var follower : fixtures.stream().filter(f -> f != leader).toList()) {
        assertEquals(
            0,
            follower
                .metrics
                .get("taskite_exporter_active")
                .tag("pd_node", follower.member)
                .gauge()
                .value());
      }
      assertTrue(
          stored(leader.runtime.raftPartition().storage()) < event,
          "filtered commands may advance position, but the unconfirmed query event must remain pending");
      final var successor = fixtures.stream().filter(f -> f != leader).findFirst().orElseThrow();
      Probe.confirm = true;
      leader.runtime.transferLeadership(successor.member).join(10, TimeUnit.SECONDS);
      await(() -> successor.runtime.raftPartition().role() == RaftRole.LEADER);
      await(
          () ->
              Probe.deliveries.stream()
                  .anyMatch(d -> d.member().equals(successor.member) && d.position() == event));
      await(
          () ->
              fixtures.stream()
                  .allMatch(f -> stored(f.runtime.raftPartition().storage()) >= event));
      assertTrue(Probe.deliveries.stream().allMatch(d -> d.type() == ValueType.TOPOLOGY));
      assertEquals(
          0,
          leader
              .metrics
              .get("taskite_exporter_active")
              .tag("pd_node", leader.member)
              .gauge()
              .value());
      await(
          () ->
              successor
                      .metrics
                      .get("taskite_exporter_active")
                      .tag("pd_node", successor.member)
                      .gauge()
                      .value()
                  == 1);
      assertTrue(
          successor
                  .metrics
                  .get("taskite_exporter_last_acknowledged_position")
                  .tag("pd_node", successor.member)
                  .gauge()
                  .value()
              >= event);
    }
  }

  private static LoggedEvent command() {
    return LoggedEvent.ofRecord(
        Protocol.encodeKey(Protocol.PLACEMENT_DRIVER_CLUSTER_KEY, 1, 100),
        new RecordMetadata()
            .recordType(RecordType.COMMAND)
            .valueType(ValueType.TOPOLOGY)
            .intent(TopologyIntent.QUERY)
            .requestId("query-" + System.nanoTime()),
        new TopologyQueryRecord().setQueryType(QueryType.BROKER_CLUSTERS));
  }

  private static long stored(PartitionStorage storage) {
    return storage
        .getExporterState()
        .getPosition(Protocol.PLACEMENT_DRIVER_CLUSTER_KEY, 1, "probe")
        .getPosition();
  }

  private static Map<String, ExporterConfiguration> exporters(String member) {
    return Map.of(
        "probe",
        new ExporterConfiguration(Probe.class.getName(), null, Map.of("member", member), Map.of()));
  }

  private static PlacementDriverConfiguration configuration(
      Path directory, String member, int raftPort, Map<String, ExporterConfiguration> exporters) {
    return new PlacementDriverConfiguration(
        member,
        new PlacementDriverConfiguration.Network("127.0.0.1", 0, raftPort),
        null,
        new PlacementDriverConfiguration.Storage(directory, null),
        50,
        null,
        null,
        null,
        null,
        exporters);
  }

  private static int port() throws Exception {
    try (var socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static void await(BooleanSupplier condition) throws Exception {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    boolean satisfied = condition.getAsBoolean();
    while (!satisfied && System.nanoTime() < deadline) {
      Thread.sleep(20);
      satisfied = condition.getAsBoolean();
    }
    assertTrue(satisfied, "PD exporter condition timed out");
  }

  public static final class Probe implements Exporter {
    static final List<Probe> instances = new CopyOnWriteArrayList<>();
    static final List<Delivery> deliveries = new CopyOnWriteArrayList<>();
    static volatile boolean confirm;
    String member;
    Controller controller;
    long initialPosition;
    volatile boolean closed;

    public void configure(Context context) {
      member = (String) context.getConfiguration().getArguments().get("member");
      assertTrue(context.getPartitionId() == -1 || context.getPartitionId() == 1);
      if (context.getPartitionId() == 1) {
        assertEquals(Protocol.PLACEMENT_DRIVER_CLUSTER_KEY, context.getClusterKey());
      }
    }

    public void open(Controller controller) {
      this.controller = controller;
      initialPosition = controller.getLastExportedRecordPosition();
      instances.add(this);
    }

    public void export(Record<?> record) {
      deliveries.add(
          new Delivery(
              member, record.getPosition(), record.getValueType(), record.getValue().toJson()));
      if (confirm) {
        controller.updateLastExportedRecordPosition(record.getPosition());
      }
    }

    public void close() {
      closed = true;
    }
  }

  private record Delivery(String member, long position, ValueType type, String json) {}

  private static final class NativeRuntime implements AutoCloseable {
    final String member;
    final ActorScheduler scheduler = ActorScheduler.newActorScheduler().build();
    final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    final PlacementDriverRaftRuntime runtime;

    NativeRuntime(PlacementDriverConfiguration config) throws Exception {
      this(config, List.of());
    }

    NativeRuntime(PlacementDriverConfiguration config, List<RaftPeer> peers) throws Exception {
      member = config.nodeId();
      scheduler.start();
      final var concurrency = mock(ConcurrencyControl.class);
      doAnswer(
              call -> {
                call.<Runnable>getArgument(0).run();
                return null;
              })
          .when(concurrency)
          .run(any(Runnable.class));
      runtime =
          new PlacementDriverRaftRuntime(
              new PlacementDriverRaftRuntime.Configuration(
                  config,
                  new PlacementDriverRaftRuntime.Endpoints(0, 0),
                  new PlacementDriverRaftRuntime.Bootstrap(peers, "")),
              new PlacementDriverRaftRuntime.Context(
                  concurrency,
                  scheduler,
                  PlacementDriverProcessors.createEventRegistry(),
                  PlacementDriverProcessorDependencies.create(),
                  metrics));
    }

    void ready() throws Exception {
      runtime.startupFuture().join(15, TimeUnit.SECONDS);
      await(() -> runtime.raftPartition().role() == RaftRole.LEADER);
      await(() -> Probe.instances.stream().anyMatch(p -> !p.closed));
    }

    LoggedEvent query() {
      return runtime
          .commandSubmitter()
          .submitPlacementDriverCommand(command())
          .join(10, TimeUnit.SECONDS);
    }

    public void close() {
      try {
        runtime.close();
      } finally {
        scheduler.stop().join();
        metrics.close();
      }
    }
  }
}
