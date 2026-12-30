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

import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.SnapshotCopierOptions;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotCopier;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import com.alipay.sofa.jraft.storage.snapshot.local.LocalSnapshotStorage;
import com.alipay.sofa.jraft.storage.snapshot.local.LocalSnapshotWriter;
import com.alipay.sofa.jraft.util.Endpoint;
import com.google.protobuf.Message;
import io.taskite.snapshot.SnapshotStateBackend;
import io.taskite.util.HostPort;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

/**
 * Advertises the physical file server and adapts its URI through public snapshot/client APIs.
 * JRaft's built-in copier splits host:port on every colon and cannot parse IPv6. Its parser
 * receives an opaque alias here; a dedicated file client dials the exact physical endpoint from the
 * URI.
 */
public final class JRaftSnapshotStorage extends LocalSnapshotStorage {
  private final NodeOptions options;
  private final JRaftSnapshotFileClient files;
  private final SnapshotStateBackend backend;
  private boolean fileClientStarted;

  public JRaftSnapshotStorage(final NodeOptions options, final Endpoint endpoint) {
    this(options, endpoint, null);
  }

  public JRaftSnapshotStorage(
      final NodeOptions options, final Endpoint endpoint, SnapshotStateBackend backend) {
    super(options.getSnapshotUri(), options.getSnapshotTempUri(), options.getRaftOptions());
    this.options = options;
    this.backend = backend;
    files = new JRaftSnapshotFileClient(options);
    setServerAddr(endpoint);
  }

  @Override
  public SnapshotWriter create(boolean fromEmpty) {
    final var writer = (LocalSnapshotWriter) super.create(fromEmpty);
    return writer == null || backend == null ? writer : new ValidatingWriter(writer);
  }

  /**
   * LocalSnapshotCopier requires a LocalSnapshotWriter; validate before its close publishes the
   * directory.
   */
  private final class ValidatingWriter extends LocalSnapshotWriter {
    private final LocalSnapshotWriter delegate;

    private ValidatingWriter(LocalSnapshotWriter delegate) {
      super(delegate.getPath(), JRaftSnapshotStorage.this, options.getRaftOptions());
      this.delegate = delegate;
    }

    @Override
    public boolean init(Void ignored) {
      return true;
    }

    @Override
    public long getSnapshotIndex() {
      return delegate.getSnapshotIndex();
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }

    @Override
    public SnapshotMeta getCurrentMeta() {
      // JRaft sets this package-private field on the returned writer before calling the FSM.
      return super.getCurrentMeta() == null ? delegate.getCurrentMeta() : super.getCurrentMeta();
    }

    @Override
    public boolean saveMeta(SnapshotMeta meta) {
      return delegate.saveMeta(meta);
    }

    @Override
    public boolean sync() throws IOException {
      return delegate.sync();
    }

    @Override
    public boolean addFile(String name, Message metadata) {
      return delegate.addFile(name, metadata);
    }

    @Override
    public boolean removeFile(String name) {
      return delegate.removeFile(name);
    }

    @Override
    public String getPath() {
      return delegate.getPath();
    }

    @Override
    public Set<String> listFiles() {
      return delegate.listFiles();
    }

    @Override
    public Message getFileMeta(String name) {
      return delegate.getFileMeta(name);
    }

    @Override
    public void close() throws IOException {
      close(false);
    }

    @Override
    public void close(boolean keepDataOnError) throws IOException {
      IOException failure = null;
      if (isOk() && delegate.isOk()) {
        try {
          final var root = Path.of(getPath());
          final var position = root.resolve("application-position");
          backend.validateSnapshot(
              root.resolve(JRaftStateMachine.CHECKPOINT_DIR),
              Files.exists(position) ? Long.parseLong(Files.readString(position).trim()) : 0);
        } catch (Exception error) {
          setError(RaftError.EIO, "Invalid application snapshot: %s", error.getMessage());
          failure = new IOException("Snapshot rejected before directory publication", error);
        }
      }
      if (!isOk()) {
        delegate.setError(getCode(), "%s", getErrorMsg());
      }
      delegate.close(keepDataOnError);
      if (failure != null) {
        throw failure;
      }
    }
  }

  @Override
  public synchronized SnapshotCopier startToCopyFrom(
      final String uri, final SnapshotCopierOptions source) {
    if (uri == null || !uri.startsWith("remote://")) {
      throw new IllegalArgumentException("Invalid remote snapshot URI: " + uri);
    }
    final int slash = uri.indexOf('/', "remote://".length());
    if (slash < 0) {
      throw new IllegalArgumentException("Snapshot URI lacks reader ID: " + uri);
    }
    final var address = HostPort.parse(uri.substring("remote://".length(), slash));
    final var alias = files.register(address);
    if (!fileClientStarted) {
      if (!JRaftLogicalRpcFactory.withoutGroup(() -> files.init(options))) {
        throw new IllegalStateException("Failed to initialize snapshot file client");
      }
      fileClientStarted = true;
    }
    final var copy =
        new SnapshotCopierOptions(
            source.getGroupId(),
            files,
            source.getTimerManager(),
            source.getRaftOptions(),
            source.getNodeOptions());
    return super.startToCopyFrom("remote://" + alias + uri.substring(slash), copy);
  }

  @Override
  public synchronized void shutdown() {
    super.shutdown();
    if (fileClientStarted) {
      files.shutdown();
      fileClientStarted = false;
    }
    files.clearDestinations();
  }
}
