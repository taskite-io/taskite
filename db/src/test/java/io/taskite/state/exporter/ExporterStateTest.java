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
package io.taskite.state.exporter;

import static org.junit.jupiter.api.Assertions.*;

import io.taskite.db.impl.DbBytes;
import io.taskite.db.impl.DbCompositeKey;
import io.taskite.db.impl.DbInt;
import io.taskite.db.impl.DbLong;
import io.taskite.db.impl.DbString;
import io.taskite.protocol.ColumnFamilies;
import io.taskite.protocol.impl.record.value.broker.ExporterPositionRecord;
import io.taskite.state.PartitionStorage;
import io.taskite.state.processing.StateStoreProcessingStore;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ExporterStateTest {
  @TempDir Path directory;

  @Test
  void committedViewTracksCommitsWithoutSharingTheApplierTransaction() throws Exception {
    try (var storage = new PartitionStorage(directory)) {
      final var store = new StateStoreProcessingStore(storage);
      final var mutable = new DbMutableExporterState(store);
      final ExporterState committed = storage.getExporterState();
      assertSame(committed, storage.getExporterState());

      final var transaction = store.getCurrentTransaction();
      mutable.update(record(10));
      assertEquals(10, mutable.getPosition(7, 1, "es").getPosition());
      assertEquals(-1, committed.getPosition(7, 1, "es").getPosition());
      assertTrue(committed.getExporterIds(7, 1).isEmpty());
      transaction.commit();

      final var retained = committed.getPosition(7, 1, "es");
      assertEquals(10, retained.getPosition());
      assertEquals(Set.of("es"), committed.getExporterIds(7, 1));
      final var rollback = store.getCurrentTransaction();
      mutable.update(record(20));
      mutable.update(record(30).setExporterId("other"));
      assertEquals(10, committed.getPosition(7, 1, "es").getPosition());
      assertEquals(Set.of("es"), committed.getExporterIds(7, 1));
      rollback.rollback();
      assertEquals(10, committed.getPosition(7, 1, "es").getPosition());
      assertEquals(Set.of("es"), committed.getExporterIds(7, 1));
      mutable.update(record(40));
      assertEquals(40, committed.getPosition(7, 1, "es").getPosition());
      assertEquals(10, retained.getPosition());
    }
  }

  @Test
  void checkpointViewRetainsItsOwnPositionsAndIdsWhileLiveStateChanges() {
    try (var storage = new PartitionStorage(directory.resolve("live"))) {
      final var mutable = new DbMutableExporterState(new StateStoreProcessingStore(storage));
      mutable.update(record(10).setMetadataPresent(true).setMetadata(new byte[] {1, 2}));
      mutable.update(record(20).setPartitionId(2));
      final var path = directory.resolve("checkpoint");
      storage.createCheckpoint(path);
      try (var checkpoint = storage.openCheckpoint(path)) {
        final ExporterState snapshot = checkpoint.getExporterState();
        mutable.reconcile(7, 1, Set.of());
        mutable.update(record(30).setExporterId("new"));
        assertEquals(Set.of("es"), snapshot.getExporterIds(7, 1));
        assertEquals(10, snapshot.getPosition(7, 1, "es").getPosition());
        assertArrayEquals(new byte[] {1, 2}, snapshot.getPosition(7, 1, "es").getMetadata());
        assertEquals(20, snapshot.getPosition(7, 2, "es").getPosition());
        assertEquals(-1, snapshot.getPosition(7, 1, "new").getPosition());
        assertEquals(Set.of("new"), storage.getExporterState().getExporterIds(7, 1));
      }
      // Reopening a closed checkpoint leaves the live store and checkpoint contents intact.
      try (var reopened = storage.openCheckpoint(path)) {
        assertEquals(10, reopened.getExporterState().getPosition(7, 1, "es").getPosition());
      }
      assertEquals(30, storage.getExporterState().getPosition(7, 1, "new").getPosition());
      assertThrows(
          IllegalStateException.class, () -> storage.openCheckpoint(directory.resolve("missing")));
    }
  }

  @Test
  void concurrentReadersDoNotSharePartiallyWrappedKeys() throws Exception {
    try (var storage = new PartitionStorage(directory);
        var executor = Executors.newFixedThreadPool(4)) {
      final var mutable = new DbMutableExporterState(new StateStoreProcessingStore(storage));
      for (int i = 1; i <= 4; i++) {
        mutable.update(record(i).setClusterKey(i).setPartitionId(i).setExporterId("es-" + i));
      }
      final ExporterState committed = storage.getExporterState();
      final var futures = new ArrayList<Future<?>>();
      for (int i = 1; i <= 4; i++) {
        final int scope = i;
        futures.add(
            executor.submit(
                () -> {
                  for (int n = 0; n < 250; n++) {
                    final var position = committed.getPosition(scope, scope, "es-" + scope);
                    assertEquals(scope, position.getClusterKey());
                    assertEquals(scope, position.getPartitionId());
                    assertEquals(scope, position.getPosition());
                    assertEquals("es-" + scope, position.getExporterId());
                    assertEquals(Set.of("es-" + scope), committed.getExporterIds(scope, scope));
                  }
                }));
      }
      for (final var future : futures) {
        future.get();
      }
    }
  }

  @Test
  void confirmationsAndMetadataCommitAtomicallyAndRecoverFromCheckpoint() throws Exception {
    try (var storage = new PartitionStorage(directory.resolve("live"))) {
      var store = new StateStoreProcessingStore(storage);
      var state = new DbMutableExporterState(store);
      assertEquals(-1, state.getPosition(7, 1, "es").getPosition());
      var transaction = store.getCurrentTransaction();
      state.update(record(10).setMetadataPresent(true).setMetadata(new byte[] {1, 2}));
      assertEquals(-1, storage.getExporterState().getPosition(7, 1, "es").getPosition());
      transaction.rollback();
      assertEquals(-1, state.getPosition(7, 1, "es").getPosition());
      transaction = store.getCurrentTransaction();
      state.update(record(10).setMetadataPresent(true).setMetadata(new byte[] {1, 2}));
      transaction.commit();
      state.update(record(11));
      assertArrayEquals(new byte[] {1, 2}, state.getPosition(7, 1, "es").getMetadata());
      state.update(record(10).setMetadataPresent(true).setMetadata(new byte[] {9}));
      assertArrayEquals(new byte[] {1, 2}, state.getPosition(7, 1, "es").getMetadata());
      var checkpoint = directory.resolve("checkpoint");
      storage.createCheckpoint(checkpoint);
      state.update(record(12).setMetadataPresent(true).setMetadata(new byte[0]));
      storage.importFromCheckpoint(checkpoint);
      assertEquals(11, storage.getExporterState().getPosition(7, 1, "es").getPosition());
      assertArrayEquals(
          new byte[] {1, 2}, storage.getExporterState().getPosition(7, 1, "es").getMetadata());
      assertEquals(-1, state.getPosition(8, 1, "es").getPosition());
      assertEquals(-1, state.getPosition(7, 2, "es").getPosition());
    }
  }

  @Test
  void explicitRemovalOnlyReconcilesTheSelectedPartitionAndGeneration() {
    try (var storage = new PartitionStorage(directory)) {
      var state = new DbMutableExporterState(new StateStoreProcessingStore(storage));
      state.update(record(1));
      state.update(record(2).setPartitionId(2));
      state.reconcile(7, 1, Set.of());
      assertEquals(-1, state.getPosition(7, 1, "es").getPosition());
      assertEquals(2, state.getPosition(7, 2, "es").getPosition());
    }
  }

  private ExporterPositionRecord record(long position) {
    return new ExporterPositionRecord()
        .setClusterKey(7)
        .setPartitionId(1)
        .setExporterId("es")
        .setPosition(position);
  }

  @Test
  void typedValuesKeepRecordEncodingUnderCompositeKey() throws Exception {
    try (var storage = new PartitionStorage(directory)) {
      final var store = new StateStoreProcessingStore(storage);
      final var cluster = new DbLong();
      cluster.wrapLong(7);
      final var partition = new DbInt();
      partition.wrapInt(1);
      final var exporterId = new DbString();
      exporterId.wrapString("es");
      final var key = new DbCompositeKey<>(new DbCompositeKey<>(cluster, partition), exporterId);
      final var encodedPositions =
          store.createColumnFamily(ColumnFamilies.EXPORTER_POSITIONS, key, new DbBytes());
      final var original = record(10).setMetadataPresent(true).setMetadata(new byte[] {1, 2});
      final byte[] originalBytes = new byte[original.getLength()];
      original.write(new UnsafeBuffer(originalBytes), 0);
      final var value = new DbBytes();
      value.wrapBytes(originalBytes);
      encodedPositions.upsert(key, value);
      store.getCurrentTransaction().commit();

      final var state = new DbMutableExporterState(store);
      assertEquals(10, state.getPosition(7, 1, "es").getPosition());
      assertArrayEquals(original.getMetadata(), state.getPosition(7, 1, "es").getMetadata());
      final var update = record(11);
      state.update(update);
      store.getCurrentTransaction().commit();

      final var expected = record(11).setMetadataPresent(true).setMetadata(original.getMetadata());
      final byte[] expectedBytes = new byte[expected.getLength()];
      expected.write(new UnsafeBuffer(expectedBytes), 0);
      assertArrayEquals(expectedBytes, encodedPositions.get(key).getBytes());
      assertEquals(11, storage.getExporterState().getPosition(7, 1, "es").getPosition());
      assertEquals(Set.of("es"), storage.getExporterState().getExporterIds(7, 1));
      assertFalse(update.isMetadataPresent());
      assertArrayEquals(new byte[0], update.getMetadata());
    }
  }

  @Test
  void returnedRecordsRemainIndependentAcrossReadsUpdatesAndReconciliation() {
    try (var storage = new PartitionStorage(directory)) {
      final var state = new DbMutableExporterState(new StateStoreProcessingStore(storage));
      state.update(record(10).setMetadataPresent(true).setMetadata(new byte[] {1}));
      final var retained = state.getPosition(7, 1, "es");
      state.update(record(20).setExporterId("other"));
      state.update(record(30).setClusterKey(8));
      assertEquals(20, state.getPosition(7, 1, "other").getPosition());
      state.update(record(11).setMetadataPresent(true).setMetadata(new byte[0]));
      state.reconcile(7, 1, Set.of("es"));

      assertEquals(10, retained.getPosition());
      assertArrayEquals(new byte[] {1}, retained.getMetadata());
      assertEquals(11, state.getPosition(7, 1, "es").getPosition());
      assertArrayEquals(new byte[0], state.getPosition(7, 1, "es").getMetadata());
      assertEquals(-1, state.getPosition(7, 1, "other").getPosition());
      assertEquals(30, state.getPosition(8, 1, "es").getPosition());
    }
  }

  @Test
  void prefixScansIsolatePartitionsAndGenerationsRegardlessOfExporterIdLength() throws Exception {
    try (var storage = new PartitionStorage(directory)) {
      final var store = new StateStoreProcessingStore(storage);
      final var state = new DbMutableExporterState(store);
      state.update(record(1).setExporterId("a"));
      state.update(record(2).setExporterId("long:exporter"));
      state.update(record(3).setPartitionId(10));
      state.update(record(4).setClusterKey(8));
      state.update(record(5).setClusterKey(0));
      store.getCurrentTransaction().commit();

      assertEquals(Set.of("a", "long:exporter"), storage.getExporterState().getExporterIds(7, 1));
      assertEquals(Set.of("es"), storage.getExporterState().getExporterIds(7, 10));
      assertEquals(Set.of("es"), storage.getExporterState().getExporterIds(8, 1));
      assertEquals(Set.of("es"), storage.getExporterState().getExporterIds(0, 1));
      assertTrue(storage.getExporterState().getExporterIds(7, 2).isEmpty());
      state.reconcile(7, 1, Set.of("long:exporter"));
      store.getCurrentTransaction().commit();

      assertEquals(Set.of("long:exporter"), storage.getExporterState().getExporterIds(7, 1));
      assertEquals(-1, storage.getExporterState().getPosition(7, 1, "a").getPosition());
      assertEquals(2, storage.getExporterState().getPosition(7, 1, "long:exporter").getPosition());
      assertEquals(3, state.getPosition(7, 10, "es").getPosition());
      assertEquals(4, state.getPosition(8, 1, "es").getPosition());
      assertEquals(5, state.getPosition(0, 1, "es").getPosition());
    }
  }
}
