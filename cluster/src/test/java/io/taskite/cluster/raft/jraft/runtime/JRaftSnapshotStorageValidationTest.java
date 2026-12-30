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
package io.taskite.cluster.raft.jraft.runtime;

import static org.junit.jupiter.api.Assertions.*;

import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.util.Endpoint;
import io.taskite.snapshot.SnapshotStateBackend;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JRaftSnapshotStorageValidationTest {
  @TempDir Path directory;

  @Test
  void downloadedCheckpointMustValidateBeforeItsDirectoryCanBePublished() throws Exception {
    var attempts = new AtomicInteger();
    var options = new NodeOptions();
    options.setSnapshotUri(directory.resolve("snapshots").toString());
    options.setSnapshotTempUri(directory.resolve("pending").toString());
    var backend =
        new SnapshotStateBackend() {
          public void save(Path path) {}

          public void load(Path path) {}

          public void validateSnapshot(Path path, long position) {
            attempts.incrementAndGet();
            throw new IllegalStateException("lagging exporter");
          }
        };
    var storage = new JRaftSnapshotStorage(options, new Endpoint("127.0.0.1", 20001), backend);
    assertTrue(storage.init(null));
    try {
      var writer = storage.create(true);
      assertTrue(
          writer.saveMeta(
              SnapshotMeta.newBuilder().setLastIncludedIndex(10).setLastIncludedTerm(1).build()));
      Files.createDirectories(Path.of(writer.getPath()).resolve("rocksdb"));
      Files.writeString(Path.of(writer.getPath()).resolve("application-position"), "102");
      assertThrows(Exception.class, writer::close);
      assertEquals(1, attempts.get());
      assertEquals(0, storage.getLastSnapshotIndex());
      assertNull(storage.open());
    } finally {
      storage.shutdown();
    }
  }

  @Test
  void validatedDownloadedCheckpointUsesNativeSnapshotPublication() throws Exception {
    var options = new NodeOptions();
    options.setSnapshotUri(directory.resolve("snapshots").toString());
    options.setSnapshotTempUri(directory.resolve("pending").toString());
    var backend =
        new SnapshotStateBackend() {
          public void save(Path path) {}

          public void load(Path path) {}

          public void validateSnapshot(Path path, long position) {
            assertEquals(102, position);
            assertTrue(Files.isDirectory(path));
          }
        };
    var storage = new JRaftSnapshotStorage(options, new Endpoint("127.0.0.1", 20002), backend);
    assertTrue(storage.init(null));
    try {
      var writer = storage.create(true);
      assertTrue(
          writer.saveMeta(
              SnapshotMeta.newBuilder().setLastIncludedIndex(10).setLastIncludedTerm(1).build()));
      Files.createDirectories(Path.of(writer.getPath()).resolve("rocksdb"));
      Files.writeString(Path.of(writer.getPath()).resolve("application-position"), "102");
      writer.close();
      assertEquals(10, storage.getLastSnapshotIndex());
      var reader = storage.open();
      assertNotNull(reader);
      reader.close();
    } finally {
      storage.shutdown();
    }
  }
}
