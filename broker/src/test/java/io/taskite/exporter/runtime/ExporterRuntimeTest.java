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

import static org.junit.jupiter.api.Assertions.*;

import com.alipay.sofa.jraft.error.LogNotFoundException;
import com.alipay.sofa.jraft.util.Endpoint;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.taskite.cluster.raft.RaftPeer;
import io.taskite.cluster.raft.RaftRole;
import io.taskite.cluster.raft.jraft.JRaftPartition;
import io.taskite.cluster.raft.jraft.runtime.JRaftServer;
import io.taskite.engine.Engine;
import io.taskite.exporter.api.Context;
import io.taskite.exporter.api.Controller;
import io.taskite.exporter.api.Exporter;
import io.taskite.exporter.api.RecordFilter;
import io.taskite.protocol.Protocol;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.protocol.impl.record.value.broker.JobRecord;
import io.taskite.protocol.impl.record.value.broker.VariableRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.CommandDistributionRecord;
import io.taskite.protocol.impl.record.value.placementdriver.commanddistribution.JobSubscriptionRecord;
import io.taskite.protocol.record.Record;
import io.taskite.protocol.record.RecordMetadata;
import io.taskite.protocol.record.RecordType;
import io.taskite.protocol.record.RejectionType;
import io.taskite.protocol.record.ValueType;
import io.taskite.protocol.record.intent.broker.ExporterPositionIntent;
import io.taskite.protocol.record.intent.broker.JobIntent;
import io.taskite.protocol.record.intent.broker.VariableIntent;
import io.taskite.protocol.record.intent.placementdriver.CommandDistributionIntent;
import io.taskite.scheduler.ActorScheduler;
import io.taskite.streamplatform.logstream.LoggedEvent;
import io.taskite.streamplatform.runtime.StreamPartition;
import io.taskite.streamplatform.runtime.StreamPartitionConfig;
import io.taskite.streamplatform.runtime.StreamPartitionDependencies;
import io.taskite.streamplatform.runtime.StreamPartitionFactory;
import io.taskite.streamplatform.runtime.transition.PartitionRole;
import io.taskite.streamplatform.test.PartitionRuntimeFixture;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Real JRaft, RocksDB and engine apply paths, with controllable external sinks. */
class ExporterRuntimeTest {
  @TempDir Path directory;

  @BeforeEach
  void reset() {
    ProbeExporter.instances.clear();
    ProbeExporter.calls.clear();
    ProbeExporter.failures.clear();
    ProbeExporter.openFailures.clear();
    ProbeExporter.configureFailures.clear();
    ProbeExporter.block = null;
  }

  @Test
  void twoPartitionsUseSeparateInstancesAndRetryFromTheFailedContainerWithoutSelfTriggering()
      throws Exception {
    try (var first = new Fixture(directory.resolve("p1"), 1, config("a", "b", "c"));
        var second = new Fixture(directory.resolve("p2"), 2, config("a", "b", "c"))) {
      first.awaitReady();
      second.awaitReady();
      ProbeExporter.failures.put("b", new AtomicBoolean(true));
      long position = first.event();
      await(() -> first.position("c") >= position);
      assertEquals(
          List.of("a:1", "b:1", "b:1", "c:1"),
          ProbeExporter.calls.stream().filter(v -> v.endsWith(":1")).toList());
      assertNotSame(probe("a", 1), probe("a", 2));
      assertTrue(
          ProbeExporter.instances.stream()
              .filter(p -> p.partition == -1)
              .allMatch(p -> p.controller == null));
      assertTrue(probe("a", 1).openedAfterConfigure);
      long secondPosition = second.event();
      await(() -> second.position("c") >= secondPosition);
      long stable = first.partition.raftPartition().committedPosition();
      Thread.sleep(150);
      assertEquals(
          stable,
          first.partition.raftPartition().committedPosition(),
          "internal confirmation tail must not write more confirmations");
      assertFalse(ProbeExporter.calls.stream().anyMatch(s -> s.startsWith("internal")));
      assertEquals(
          position,
          first.metrics.get("taskite_exporter_position").tag("exporter", "a").gauge().value());
      assertNotNull(first.metrics.find("taskite_exporter_lag").gauge());
      assertEquals(
          1,
          first
              .metrics
              .get("taskite_exporter_delivery_retries")
              .tags("exporter", "b", "stage", "export")
              .counter()
              .count());
      assertEquals(
          position,
          first
              .metrics
              .get("taskite_exporter_last_acknowledged_position")
              .tag("exporter", "b")
              .gauge()
              .value());
      assertEquals(
          1, first.metrics.get("taskite_exporter_active").tag("exporter", "b").gauge().value());
    }
  }

  @Test
  void snapshotWaitsForDurableConfirmationAndCoversInternalTailWithoutAnotherUpdate()
      throws Exception {
    var configuration = configWithArgs(Map.of("confirm", false), "a");
    try (var fixture = new Fixture(directory.resolve("snapshot"), 1, configuration)) {
      fixture.awaitReady();
      long position = fixture.event();
      await(() -> probe("a", 1).last == position);
      assertThrows(
          Exception.class,
          () ->
              ((JRaftPartition) fixture.partition.raftPartition())
                  .takeSnapshot()
                  .join(5, TimeUnit.SECONDS));
      assertFalse(fixture.partition.faulted());
      probe("a", 1).controller.updateLastExportedRecordPosition(position, new byte[] {4, 5});
      await(() -> fixture.position("a") == position);
      await(fixture.partition::businessReady);
      var saved =
          ((JRaftPartition) fixture.partition.raftPartition())
              .takeSnapshot()
              .join(10, TimeUnit.SECONDS);
      assertFalse(saved.skipped());
      long c = fixture.partition.raftPartition().committedPosition();
      assertTrue(c > position);
      assertEquals(c, ((ExporterSnapshotBackend) fixture.runtime.backend()).verifiedPosition());
      assertArrayEquals(new byte[] {4, 5}, fixture.stored("a").getMetadata());
    }
    try (var restored = new Fixture(directory.resolve("snapshot"), 1, configuration)) {
      restored.awaitReady();
      await(() -> probe("a", 1).controller != null);
      assertEquals(1, restored.position("a"));
      assertArrayEquals(new byte[] {4, 5}, restored.stored("a").getMetadata());
      Thread.sleep(100);
      assertEquals(1, ProbeExporter.calls.stream().filter(v -> v.equals("a:1")).count());
      long position = restored.event();
      assertTrue(position > 1);
      await(() -> probe("a", 1).last == position);
    }
  }

  @Test
  void hardAndSoftPauseKeepBusinessProcessingIndependent() throws Exception {
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      fixture.exporting.pauseExporting();
      long first = fixture.event();
      Thread.sleep(100);
      assertEquals(-1, probe("a", 1).last);
      fixture.businessCommand();
      fixture.exporting.resumeExporting();
      await(() -> fixture.position("a") >= first);
      fixture.exporting.softPauseExporting();
      long second = fixture.event();
      await(() -> probe("a", 1).last == second);
      Thread.sleep(100);
      assertTrue(fixture.position("a") < second);
      assertEquals(
          second,
          fixture
              .metrics
              .get("taskite_exporter_last_acknowledged_position")
              .tag("exporter", "a")
              .gauge()
              .value());
      assertEquals(
          0, fixture.metrics.get("taskite_exporter_active").tag("exporter", "a").gauge().value());
      fixture.businessCommand();
      fixture.exporting.resumeExporting();
      await(() -> fixture.position("a") >= second);
    }
  }

  @Test
  void newIdReplaysRetainedHistoryWithoutBorrowingExistingPosition() throws Exception {
    long event;
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      event = fixture.event();
      await(() -> fixture.position("a") >= event);
    }
    try (var fixture = new Fixture(directory, 1, config("a", "b"))) {
      fixture.awaitReady();
      await(() -> fixture.position("b") >= event);
      assertTrue(probe("b", 1).positions.contains(event));
      assertTrue(fixture.exporting.bootstrapRequiredIds().isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void addingIdRestoresOldSnapshotButRequiresExplicitCoverageBeforeOpeningNewSink(boolean legacy)
      throws Exception {
    long boundary;
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      final long event = fixture.event();
      await(() -> fixture.position("a") >= event);
      ((JRaftPartition) fixture.partition.raftPartition())
          .takeSnapshot()
          .join(10, TimeUnit.SECONDS);
      boundary = ((ExporterSnapshotBackend) fixture.runtime.backend()).verifiedPosition();
    }
    if (legacy) {
      try (final var paths = Files.walk(directory)) {
        for (final var manifest :
            paths
                .filter(
                    path -> path.getFileName().toString().equals(ExporterSnapshotBackend.MANIFEST))
                .toList()) {
          Files.write(manifest, Files.readAllLines(manifest).subList(1, 5));
        }
      }
    }
    try (var fixture = new Fixture(directory, 1, config("a", "b"))) {
      fixture.awaitReady();
      await(() -> fixture.exporting.bootstrapRequiredIds().equals(Set.of("b")));
      final long next = fixture.event();
      await(() -> fixture.position("a") >= next);
      assertEquals(-1, fixture.position("b"));
      assertTrue(ProbeExporter.calls.stream().noneMatch(call -> call.startsWith("b:")));
      fixture.businessCommand();
      assertThrows(
          Exception.class,
          () ->
              ((JRaftPartition) fixture.partition.raftPartition())
                  .takeSnapshot()
                  .join(10, TimeUnit.SECONDS));
      assertFalse(fixture.partition.faulted());
    }
    final var config = new LinkedHashMap<>(config("a", "b"));
    config.put(
        "b",
        new ExporterConfiguration(
            ProbeExporter.class.getName(), null, Map.of(), Map.of(1, boundary)));
    try (var fixture = new Fixture(directory, 1, config)) {
      fixture.awaitReady();
      await(() -> fixture.position("b") >= boundary);
      final long next = fixture.event();
      await(() -> fixture.position("b") >= next);
      assertTrue(fixture.exporting.bootstrapRequiredIds().isEmpty());
      assertTrue(probe("b", 1).positions.stream().allMatch(position -> position > boundary));
      assertFalse(
          ((JRaftPartition) fixture.partition.raftPartition())
              .takeSnapshot()
              .join(10, TimeUnit.SECONDS)
              .skipped());
    }
  }

  @Test
  void removedAndReaddedIdCannotUseNativeSnapshotAsExportProof() throws Exception {
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      final long event = fixture.event();
      await(() -> fixture.position("a") >= event);
    }
    long boundary;
    try (var fixture = new Fixture(directory, 1, Map.of())) {
      fixture.partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(fixture.partition::serviceReady);
      fixture.businessCommand();
      await(() -> fixture.position("a") == -1);
      ((JRaftPartition) fixture.partition.raftPartition())
          .takeSnapshot()
          .join(10, TimeUnit.SECONDS);
      boundary = fixture.partition.raftPartition().committedPosition();
    }
    ProbeExporter.calls.clear();
    try (var fixture = new Fixture(directory, 1, config("a", "b"))) {
      fixture.partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(fixture.partition::serviceReady);
      await(() -> fixture.exporting.bootstrapRequiredIds().equals(Set.of("a", "b")));
      fixture.businessCommand();
      assertEquals(-1, fixture.position("a"));
      assertEquals(-1, fixture.position("b"));
      assertTrue(ProbeExporter.calls.isEmpty());
      assertEquals(
          boundary, ((ExporterSnapshotBackend) fixture.runtime.backend()).verifiedPosition());
    }
  }

  @Test
  void pauseDuringStartupAndSwitchingPauseModesRemainDirectorResponsibilities() throws Exception {
    ProbeExporter.block = new CountDownLatch(1);
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.exporting.pauseExporting();
      fixture.awaitReady();
      fixture.businessCommand();
      final long first = fixture.event();
      assertEquals(-1, probe("a", 1).last);
      fixture.exporting.softPauseExporting();
      ProbeExporter.block.countDown();
      await(() -> probe("a", 1).last == first);
      assertTrue(fixture.position("a") < first);
      fixture.exporting.pauseExporting();
      final long second = fixture.event();
      Thread.sleep(100);
      assertEquals(first, probe("a", 1).last);
      fixture.exporting.softPauseExporting();
      await(() -> probe("a", 1).last == second);
      assertTrue(fixture.position("a") < second);
      fixture.exporting.resumeExporting();
      await(() -> fixture.position("a") >= second);
    } finally {
      ProbeExporter.block.countDown();
    }
  }

  @Test
  void emptyConfigurationUsesNativeSnapshotsAndInvalidPluginsDoNotBlockBusiness() throws Exception {
    final var location = directory.resolve("empty");
    try (var fixture = new Fixture(location, 1, config("a"))) {
      fixture.awaitReady();
      final long position = fixture.event();
      await(() -> fixture.position("a") == position);
    }
    try (var fixture = new Fixture(location, 1, Map.of())) {
      fixture.partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(fixture.partition::serviceReady);
      await(() -> fixture.position("a") == -1);
      assertFalse(fixture.runtime.backend() instanceof ExporterSnapshotBackend);
      fixture.businessCommand();
      await(fixture.partition::businessReady);
      assertFalse(
          ((JRaftPartition) fixture.partition.raftPartition())
              .takeSnapshot()
              .join(10, TimeUnit.SECONDS)
              .skipped());
      assertNull(fixture.metrics.find("taskite_exporter_position").gauge());
    }
    final var invalid =
        Map.of("bad", new ExporterConfiguration(String.class.getName(), null, Map.of(), Map.of()));
    try (var fixture = new Fixture(directory.resolve("invalid"), 1, invalid)) {
      fixture.partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(fixture.partition::serviceReady);
      fixture.businessCommand();
      assertThrows(Exception.class, () -> fixture.repository.ready().join());
      assertEquals(-1, fixture.position("bad"));
      assertFalse(fixture.partition.faulted());
    }
  }

  @Test
  void lateReplicaInstallsVerifiedSnapshotAndReplaysItsTailAfterNativeTruncation()
      throws Exception {
    final var peers = new ArrayList<RaftPeer>();
    for (int index = 0; index < 3; index++) {
      try (var socket = new ServerSocket(0)) {
        peers.add(new RaftPeer("b" + index, "127.0.0.1", socket.getLocalPort(), true, 100 - index));
      }
    }
    final var members = new ArrayList<Fixture>();
    final var configuration = configWithArgs(Map.of("confirm", false), "a");
    try {
      for (int index = 0; index < 2; index++) {
        members.add(
            new Fixture(
                directory.resolve("remote").resolve(peers.get(index).brokerId()),
                1,
                configuration,
                peers.get(index).brokerId(),
                peers));
      }
      await(
          () ->
              members.stream()
                  .anyMatch(
                      m -> m.partition.role() == RaftRole.LEADER && m.partition.serviceReady()));
      final var leader =
          members.stream()
              .filter(m -> m.partition.role() == RaftRole.LEADER)
              .findFirst()
              .orElseThrow();
      leader.awaitReady();
      final long position = leader.event();
      await(() -> activeProbe(1).last == position);
      final var raft = (JRaftPartition) leader.partition.raftPartition();
      final long retainedIndex = raft.node().readCommittedUserLog(1).getIndex();
      assertThrows(Exception.class, () -> raft.takeSnapshot().join(5, TimeUnit.SECONDS));
      assertNotNull(raft.node().readCommittedUserLog(retainedIndex));
      activeProbe(1).controller.updateLastExportedRecordPosition(position, new byte[] {8, 9});
      await(() -> members.stream().allMatch(m -> m.position("a") == position));
      await(leader.partition::businessReady);
      assertFalse(raft.takeSnapshot().join(10, TimeUnit.SECONDS).skipped());
      // Native local snapshots retain one generation of logs for lagging followers.
      final long second = leader.event();
      await(() -> activeProbe(1).last == second);
      activeProbe(1).controller.updateLastExportedRecordPosition(second, new byte[] {8, 9});
      await(() -> members.stream().allMatch(m -> m.position("a") == second));
      await(leader.partition::businessReady);
      assertFalse(raft.takeSnapshot().join(10, TimeUnit.SECONDS).skipped());
      await(
          () -> {
            try {
              raft.node().readCommittedUserLog(retainedIndex);
              return false;
            } catch (LogNotFoundException expected) {
              return true;
            }
          });
      final long boundary = ((ExporterSnapshotBackend) leader.runtime.backend()).verifiedPosition();
      final long tail = leader.event();
      assertTrue(tail > boundary);
      final var late =
          new Fixture(directory.resolve("remote").resolve("b2"), 1, configuration, "b2", peers);
      members.add(late);
      late.partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(
          () -> ((ExporterSnapshotBackend) late.runtime.backend()).verifiedPosition() == boundary);
      await(
          () ->
              late.partition.raftPartition().committedPosition() >= tail
                  && late.partition.businessReady());
      assertEquals(second, late.position("a"));
      assertArrayEquals(new byte[] {8, 9}, late.stored("a").getMetadata());
      assertFalse(late.partition.faulted());
    } finally {
      for (var member : members) {
        member.close();
      }
    }
  }

  @Test
  void secondOpenFailureClosesTheFirstAndDoesNotBlockBusinessReadiness() throws Exception {
    var configuration = new LinkedHashMap<String, ExporterConfiguration>();
    configuration.put("a", entry(Map.of()));
    configuration.put("b", entry(Map.of("fail-open", true)));
    try (var fixture = new Fixture(directory, 1, configuration)) {
      fixture.awaitReady();
      await(() -> probe("a", 1).closed);
      fixture.event();
      fixture.businessCommand();
      Thread.sleep(100);
      assertTrue(ProbeExporter.calls.isEmpty());
      assertEquals(-1, fixture.position("a"));
      assertEquals(-1, fixture.position("b"));
      assertEquals(
          0, fixture.metrics.get("taskite_exporter_active").tag("exporter", "b").gauge().value());
      assertTrue(
          fixture
                  .metrics
                  .get("taskite_exporter_delivery_retries")
                  .tags("exporter", "b", "stage", "open")
                  .counter()
                  .count()
              >= 1);
    }
  }

  @Test
  void retriesConfigureAndOpenWithFreshInstancesAndFencesFailedControllers() throws Exception {
    ProbeExporter.configureFailures.put("a", new AtomicBoolean(true));
    ProbeExporter.openFailures.put("a", new AtomicBoolean(true));
    final var fixture = new Fixture(directory, 1, config("a"));
    try (fixture) {
      fixture.awaitReady();
      long position = fixture.event();
      await(() -> fixture.position("a") >= position);
      assertEquals(
          1,
          fixture
              .metrics
              .get("taskite_exporter_delivery_retries")
              .tags("exporter", "a", "stage", "configure")
              .counter()
              .count());
      assertEquals(
          1,
          fixture
              .metrics
              .get("taskite_exporter_delivery_retries")
              .tags("exporter", "a", "stage", "open")
              .counter()
              .count());
      final var failed =
          ProbeExporter.instances.stream()
              .filter(p -> p.partition == 1 && p.closed && p.controller != null)
              .findFirst()
              .orElseThrow();
      failed.controller.updateLastExportedRecordPosition(position + 1000);
      Thread.sleep(50);
      assertEquals(
          position,
          fixture
              .metrics
              .get("taskite_exporter_last_acknowledged_position")
              .tag("exporter", "a")
              .gauge()
              .value());
      assertEquals(
          1, fixture.metrics.get("taskite_exporter_active").tag("exporter", "a").gauge().value());
      fixture.exporting.pauseExporting();
      assertEquals(
          0, fixture.metrics.get("taskite_exporter_active").tag("exporter", "a").gauge().value());
      fixture.exporting.resumeExporting();
      await(
          () ->
              fixture.metrics.get("taskite_exporter_active").tag("exporter", "a").gauge().value()
                  == 1);
    }
    assertNull(fixture.metrics.find("taskite_exporter_active").gauge());
    assertNull(fixture.metrics.find("taskite_exporter_last_acknowledged_position").gauge());
  }

  @Test
  void lossOfRoleDuringOpenFencesTheLateCallbackAndBusinessStillResponds() throws Exception {
    ProbeExporter.block = new CountDownLatch(1);
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      await(() -> probe("a", 1).controller != null);
      var old = probe("a", 1);
      fixture.runtime.step().onNewRaftRole(null, PartitionRole.FOLLOWER);
      fixture
          .runtime
          .step()
          .prepareTransition(null, fixture.partition.term(), PartitionRole.FOLLOWER)
          .join(5, TimeUnit.SECONDS);
      ProbeExporter.block.countDown();
      await(() -> old.closed);
      fixture.businessCommand();
      old.controller.updateLastExportedRecordPosition(999);
      Thread.sleep(100);
      assertEquals(-1, fixture.position("a"));
    } finally {
      ProbeExporter.block = null;
    }
  }

  @Test
  void staleAndFutureUpdatesAreRejectedAndCoveredRetryCannotOverwriteMetadata() throws Exception {
    try (var fixture = new Fixture(directory, 1, configWithArgs(Map.of("confirm", false), "a"))) {
      fixture.awaitReady();
      long position = fixture.event();
      fixture.update(
          new ExporterPositionRecord()
              .setPosition(position)
              .setExpectedPosition(-1)
              .setMetadataPresent(true)
              .setMetadata(new byte[] {8}));
      await(() -> fixture.position("a") == position);
      long before = fixture.partition.raftPartition().committedPosition();
      fixture.update(
          new ExporterPositionRecord()
              .setPosition(position)
              .setExpectedPosition(-1)
              .setMetadataPresent(true)
              .setMetadata(new byte[] {9}));
      await(() -> fixture.partition.raftPartition().committedPosition() > before);
      await(fixture.partition::businessReady);
      assertArrayEquals(new byte[] {8}, fixture.stored("a").getMetadata());
      fixture.update(
          new ExporterPositionRecord().setPosition(100000).setExpectedPosition(position));
      fixture.update(
          new ExporterPositionRecord().setPosition(position + 1).setExpectedPosition(-1));
      await(fixture.partition::businessReady);
      assertEquals(position, fixture.position("a"));
    }
  }

  @Test
  void filteredRecordsCannotOvertakeAnUnconfirmedMatchingEvent() throws Exception {
    try (var fixture =
        new Fixture(
            directory, 1, configWithArgs(Map.of("confirm", false, "job-only", true), "a"))) {
      fixture.awaitReady();
      long first = fixture.event();
      await(() -> probe("a", 1).last == first);
      long filtered =
          fixture.runtime.append(
              Protocol.encodeKey(7, 1, 20),
              new RecordMetadata()
                  .recordType(RecordType.EVENT)
                  .valueType(ValueType.VARIABLE)
                  .intent(VariableIntent.CREATED),
              new VariableRecord());
      Thread.sleep(100);
      assertEquals(-1, fixture.position("a"));
      var rejected = fixture.businessCommand(JobIntent.COMPLETE);
      assertEquals(RecordType.COMMAND_REJECTION, rejected.metadata().getRecordType());
      long rejectedPosition = fixture.partition.raftPartition().committedPosition();
      Thread.sleep(100);
      assertEquals(-1, fixture.position("a"));
      probe("a", 1).controller.updateLastExportedRecordPosition(first);
      await(() -> fixture.position("a") >= Math.max(filtered, rejectedPosition));
      assertEquals(1, ProbeExporter.calls.size());
    }
  }

  @Test
  void explicitFiltersDeliverCommandsRejectionsAndDistributionWhileDefaultRemainsEvents()
      throws Exception {
    var configuration = new LinkedHashMap<String, ExporterConfiguration>();
    configuration.put("all", entry(Map.of("all-record-kinds", true)));
    configuration.put("events", entry(Map.of()));
    try (var fixture = new Fixture(directory, 1, configuration)) {
      fixture.awaitReady();
      fixture.businessCommand();
      var rejection = fixture.businessCommand(JobIntent.COMPLETE);
      assertEquals(RecordType.COMMAND_REJECTION, rejection.metadata().getRecordType());
      var distributionKey = Protocol.encodeKey(7, 1, 200);
      var distribution =
          fixture
              .partition
              .submit(
                  LoggedEvent.ofRecord(
                      distributionKey,
                      new RecordMetadata()
                          .recordType(RecordType.COMMAND)
                          .valueType(ValueType.COMMAND_DISTRIBUTION)
                          .intent(CommandDistributionIntent.START)
                          .requestId("distribution"),
                      new CommandDistributionRecord<JobSubscriptionRecord>()
                          .setDistributionKey(distributionKey)
                          .setPartitionId(1)
                          .setValueType(ValueType.JOB_SUBSCRIPTION)
                          .setValue(new JobSubscriptionRecord())))
              .join(5, TimeUnit.SECONDS);
      assertNotNull(distribution);
      await(
          () ->
              probe("events", 1).records.stream()
                  .anyMatch(r -> r.valueType() == ValueType.COMMAND_DISTRIBUTION));
      await(() -> fixture.position("all") >= probe("all", 1).last);
      await(() -> fixture.position("events") >= probe("all", 1).last);
      var all = probe("all", 1).records;
      assertEquals(
          3, all.stream().filter(r -> r.type() == RecordType.COMMAND).count(), all.toString());
      assertEquals(
          2, all.stream().filter(r -> r.type() == RecordType.EVENT).count(), all.toString());
      assertEquals(
          2,
          all.stream().filter(r -> r.type() == RecordType.COMMAND_REJECTION).count(),
          all.toString());
      var rejected =
          all.stream()
              .filter(r -> r.type() == RecordType.COMMAND_REJECTION)
              .findFirst()
              .orElseThrow();
      assertEquals(RejectionType.NOT_FOUND, rejected.rejectionType());
      assertFalse(rejected.rejectionReason().isBlank());
      assertEquals("{}", rejected.value());
      assertEquals(
          2, all.stream().filter(r -> r.valueType() == ValueType.COMMAND_DISTRIBUTION).count());
      assertEquals(2, probe("events", 1).records.size());
      assertTrue(probe("events", 1).records.stream().allMatch(r -> r.type() == RecordType.EVENT));
      assertFalse(all.stream().anyMatch(r -> r.valueType() == ValueType.EXPORTER_POSITION));
    }
  }

  @Test
  void subscriptionEventsHaveExportableBrokerRecords() throws Exception {
    try (var fixture = new Fixture(directory, 1, config("a"))) {
      fixture.awaitReady();
      var position =
          fixture.runtime.append(
              Protocol.encodeKey(7, 1, 400),
              new RecordMetadata()
                  .recordType(RecordType.EVENT)
                  .valueType(ValueType.JOB_SUBSCRIPTION)
                  .intent(
                      io.taskite.protocol.record.intent.placementdriver.JobSubscriptionIntent
                          .CREATED),
              new JobSubscriptionRecord().setName("billing").setJobType("payment"));
      await(() -> fixture.position("a") >= position);
      var event =
          probe("a", 1).records.stream()
              .filter(r -> r.valueType() == ValueType.JOB_SUBSCRIPTION)
              .findFirst()
              .orElseThrow();
      assertEquals(RecordType.EVENT, event.type());
      assertTrue(event.value().contains("billing"));
    }
  }

  @Test
  void twoPartitionsReplicateMetadataAndResumeAcrossLeadershipChanges() throws Exception {
    for (int partitionId : List.of(1, 2)) {
      var peers = new ArrayList<RaftPeer>();
      for (int index = 0; index < 3; index++) {
        try (var socket = new ServerSocket(0)) {
          peers.add(
              new RaftPeer("b" + index, "127.0.0.1", socket.getLocalPort(), true, 100 - index));
        }
      }
      var members = new ArrayList<Fixture>();
      try {
        for (var peer : peers) {
          members.add(
              new Fixture(
                  directory.resolve("p" + partitionId).resolve(peer.brokerId()),
                  partitionId,
                  configWithArgs(Map.of("confirm", false), "a"),
                  peer.brokerId(),
                  peers));
        }
        await(
            () ->
                members.stream()
                    .anyMatch(
                        m -> m.partition.role() == RaftRole.LEADER && m.partition.serviceReady()));
        var leader =
            members.stream()
                .filter(m -> m.partition.role() == RaftRole.LEADER)
                .findFirst()
                .orElseThrow();
        leader.awaitReady();
        long first = leader.event();
        await(() -> activeProbe(leader.partitionId).last == first);
        activeProbe(partitionId)
            .controller
            .updateLastExportedRecordPosition(first, new byte[] {6, 7});
        await(() -> members.stream().allMatch(m -> m.position("a") == first));
        for (var member : members) {
          assertArrayEquals(new byte[] {6, 7}, member.stored("a").getMetadata());
        }
        var follower = members.stream().filter(m -> m != leader).findFirst().orElseThrow();
        leader
            .partition
            .transferLeadership(peers.get(members.indexOf(follower)).brokerId())
            .join(5, TimeUnit.SECONDS);
        await(
            () ->
                follower.partition.role() == RaftRole.LEADER && follower.partition.serviceReady());
        await(
            () ->
                ProbeExporter.instances.stream()
                        .filter(
                            p ->
                                p.partition == follower.partitionId
                                    && p.controller != null
                                    && !p.closed)
                        .count()
                    == 1);
        assertEquals(first, activeProbe(partitionId).controller.getLastExportedRecordPosition());
        long unconfirmed = follower.event();
        await(() -> activeProbe(follower.partitionId).last == unconfirmed);
        var previous = activeProbe(partitionId);
        var next =
            members.stream().filter(m -> m != follower && m != leader).findFirst().orElseThrow();
        follower
            .partition
            .transferLeadership(peers.get(members.indexOf(next)).brokerId())
            .join(5, TimeUnit.SECONDS);
        await(() -> next.partition.role() == RaftRole.LEADER && next.partition.serviceReady());
        await(() -> previous.closed);
        await(
            () ->
                ProbeExporter.instances.stream()
                    .anyMatch(
                        p ->
                            p.partition == next.partitionId
                                && p.controller != null
                                && !p.closed
                                && p.last == unconfirmed));
        assertEquals(
            3,
            ProbeExporter.calls.stream().filter(s -> s.equals("a:" + next.partitionId)).count(),
            "confirmed event is not redelivered; externally successful unconfirmed event is redelivered");
        activeProbe(partitionId)
            .controller
            .updateLastExportedRecordPosition(unconfirmed, new byte[] {9});
        await(() -> members.stream().allMatch(m -> m.position("a") == unconfirmed));
      } finally {
        for (var member : members) {
          member.close();
        }
      }
    }
  }

  private static ProbeExporter activeProbe(int partition) {
    return ProbeExporter.instances.stream()
        .filter(p -> p.partition == partition && p.controller != null && !p.closed)
        .reduce((a, b) -> b)
        .orElseThrow();
  }

  private static ProbeExporter probe(String id, int partition) {
    return ProbeExporter.instances.stream()
        .filter(p -> p.id.equals(id) && p.partition == partition)
        .reduce((a, b) -> b)
        .orElseThrow();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertTrue(condition.getAsBoolean(), "condition did not complete");
  }

  private static ExporterConfiguration entry(Map<String, Object> args) {
    return new ExporterConfiguration(ProbeExporter.class.getName(), null, args, Map.of());
  }

  private static Map<String, ExporterConfiguration> config(String... ids) {
    return configWithArgs(Map.of(), ids);
  }

  private static Map<String, ExporterConfiguration> configWithArgs(
      Map<String, Object> args, String... ids) {
    var entries = new LinkedHashMap<String, ExporterConfiguration>();
    for (String id : ids) {
      entries.put(id, entry(args));
    }
    return entries;
  }

  public static class ProbeExporter implements Exporter {
    static final List<ProbeExporter> instances = new CopyOnWriteArrayList<>();
    static final List<String> calls = new CopyOnWriteArrayList<>();
    static final Map<String, AtomicBoolean> failures = new ConcurrentHashMap<>();
    static final Map<String, AtomicBoolean> openFailures = new ConcurrentHashMap<>();
    static final Map<String, AtomicBoolean> configureFailures = new ConcurrentHashMap<>();
    static volatile CountDownLatch block;
    final List<ExportedRecord> records = new CopyOnWriteArrayList<>();
    final List<Long> positions = new CopyOnWriteArrayList<>();
    String id = "";
    int partition = -2;
    volatile Controller controller;
    volatile boolean closed;
    volatile long last = -1;
    boolean confirm;
    boolean failOpen;
    boolean openedAfterConfigure;

    public ProbeExporter() {
      instances.add(this);
    }

    public void configure(Context context) {
      id = context.getConfiguration().getId();
      partition = context.getPartitionId();
      if (partition > 0
          && configureFailures.getOrDefault(id, new AtomicBoolean()).compareAndSet(true, false)) {
        throw new IllegalStateException("temporary configure failure");
      }
      confirm = !Boolean.FALSE.equals(context.getConfiguration().getArguments().get("confirm"));
      failOpen = Boolean.TRUE.equals(context.getConfiguration().getArguments().get("fail-open"));
      if (Boolean.TRUE.equals(context.getConfiguration().getArguments().get("all-record-kinds"))) {
        context.setFilter(new RecordFilter() {});
      }
      if (Boolean.TRUE.equals(context.getConfiguration().getArguments().get("job-only"))) {
        context.setFilter(
            new RecordFilter() {
              public boolean acceptType(RecordType type) {
                return type == RecordType.EVENT;
              }

              public boolean acceptValue(ValueType type) {
                return type == ValueType.JOB;
              }
            });
      }
    }

    public void open(Controller controller) {
      openedAfterConfigure = partition > 0;
      this.controller = controller;
      if (openFailures.getOrDefault(id, new AtomicBoolean()).compareAndSet(true, false)) {
        throw new IllegalStateException("temporary open failure");
      }
      if (failOpen) {
        throw new IllegalStateException("open failed");
      }
      if (block != null) {
        try {
          block.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }

    public void export(Record<?> record) {
      positions.add(record.getPosition());
      records.add(
          new ExportedRecord(
              record.getRecordType(),
              record.getValueType(),
              record.getRejectionType(),
              record.getRejectionReason(),
              record.getValue().toJson()));
      calls.add(
          (record.getValueType() == ValueType.EXPORTER_POSITION ? "internal" : id)
              + ":"
              + partition);
      if (failures.getOrDefault(id, new AtomicBoolean()).compareAndSet(true, false)) {
        throw new IllegalStateException("temporary failure");
      }
      last = record.getPosition();
      if (confirm) {
        controller.updateLastExportedRecordPosition(last);
      }
    }

    public void close() {
      closed = true;
    }
  }

  private record ExportedRecord(
      RecordType type,
      ValueType valueType,
      RejectionType rejectionType,
      String rejectionReason,
      String value) {}

  private static final class Fixture implements AutoCloseable {
    final ActorScheduler scheduler = ActorScheduler.newActorScheduler().build();
    final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    final ExporterRepository repository;
    final ExporterPartitionRuntime exporting;
    final JRaftServer server;
    final StreamPartition partition;
    final int partitionId;
    final PartitionRuntimeFixture runtime;

    Fixture(Path directory, int partitionId, Map<String, ExporterConfiguration> config)
        throws Exception {
      this(directory, partitionId, config, "solo", List.of());
    }

    Fixture(
        Path directory,
        int partitionId,
        Map<String, ExporterConfiguration> config,
        String memberId,
        List<RaftPeer> members)
        throws Exception {
      this.partitionId = partitionId;
      repository = new ExporterRepository(config);
      int port;
      try (var socket = new ServerSocket(0)) {
        port = socket.getLocalPort();
      }
      if (!members.isEmpty()) {
        port =
            members.stream()
                .filter(p -> p.brokerId().equals(memberId))
                .findFirst()
                .orElseThrow()
                .port();
      }
      server = new JRaftServer(new Endpoint("127.0.0.1", port));
      scheduler.start();
      exporting =
          new ExporterPartitionRuntime(
              7, "exporter-test", partitionId, config, repository, metrics, Engine.eventRegistry());
      runtime = new PartitionRuntimeFixture(exporting);
      var dependencies =
          new StreamPartitionDependencies(
                  7,
                  "exporter-test",
                  Engine.eventRegistry(),
                  Engine::createProcessors,
                  // Keep recovery tests free of the unrelated worker-index migration records.
                  (id, storage, keys, writers) ->
                      Engine.createProcessorContext(id, storage, keys, writers, false),
                  null)
              .withRuntimeExtension(runtime);
      var configuration =
          StreamPartitionConfig.builder("exporter-test", partitionId, memberId, directory)
              .peers(
                  members.isEmpty()
                      ? List.of(new RaftPeer("solo", "127.0.0.1", port, true, 100))
                      : members)
              .electionTimeout(Duration.ofSeconds(1))
              .build();
      partition = StreamPartitionFactory.create(configuration, server, scheduler, dependencies);
      server.start();
    }

    void awaitReady() throws Exception {
      partition.startupFuture().join(15, TimeUnit.SECONDS);
      await(() -> partition.role() == RaftRole.LEADER && partition.serviceReady());
      await(
          () ->
              ProbeExporter.instances.stream()
                  .filter(p -> p.partition == partitionId)
                  .anyMatch(p -> p.controller != null));
    }

    long event() {
      return runtime.append(
          Protocol.encodeKey(7, partitionId, 10),
          new RecordMetadata()
              .recordType(RecordType.EVENT)
              .valueType(ValueType.JOB)
              .intent(JobIntent.QUERIED),
          new JobRecord());
    }

    void businessCommand() {
      assertNotNull(businessCommand(JobIntent.QUERY));
    }

    LoggedEvent businessCommand(JobIntent intent) {
      return partition
          .submit(
              LoggedEvent.ofRecord(
                  Protocol.encodeKey(7, partitionId, 100),
                  new RecordMetadata()
                      .recordType(RecordType.COMMAND)
                      .valueType(ValueType.JOB)
                      .intent(intent)
                      .requestId("query-" + System.nanoTime()),
                  new JobRecord()))
          .join(5, TimeUnit.SECONDS);
    }

    long position(String id) {
      return stored(id).getPosition();
    }

    ExporterPositionRecord stored(String id) {
      return runtime.storage().getExporterState().getPosition(7, partitionId, id);
    }

    void update(ExporterPositionRecord value) {
      runtime.append(
          Protocol.encodeKey(7, partitionId, 0),
          new RecordMetadata()
              .recordType(RecordType.COMMAND)
              .valueType(ValueType.EXPORTER_POSITION)
              .intent(ExporterPositionIntent.UPDATE),
          value.setClusterKey(7).setPartitionId(partitionId).setExporterId("a"));
    }

    @Override
    public void close() {
      try {
        partition.close();
      } finally {
        server.close();
        repository.close();
        scheduler.stop().join();
        metrics.close();
      }
    }
  }
}
