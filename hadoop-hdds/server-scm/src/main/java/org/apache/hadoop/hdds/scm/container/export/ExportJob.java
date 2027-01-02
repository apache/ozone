/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.scm.container.export;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.util.Time;

/**
 * In-memory state for a container ID export job.
 */
public final class ExportJob {

  private final Id id;
  private final ExportScope scope;
  private final String jobStartTime = ExportFileManager.formatJobStartTime(Instant.now());
  private final ContainerID startContainerId;
  private final ExportSizing sizing;
  private final String requestId;
  /** The .tar.gz file name, set at job creation and changed once if the job is cancelled, which makes it partial. */
  private volatile String fileName;

  private final CompletableFuture<Long> idsWrittenFuture = new CompletableFuture<>();
  private final long startMs = Time.monotonicNow();
  /** Set just before the future completes, so the elapsed time stops changing once the job is done. */
  private volatile long endMs = -1;
  private volatile long idsWritten;
  private volatile boolean cancelRequested;
  private volatile boolean cancelled;
  private volatile boolean archiving;
  private volatile long cancelRequestedMs = -1;
  private volatile long scanStoppedMs = -1;

  /**
   * Unique job identifier.
   */
  public static final class Id {
    private final String value;

    private Id(String value) {
      this.value = Objects.requireNonNull(value, "value == null");
    }

    public static Id newId() {
      return new Id(UUID.randomUUID().toString());
    }

    public static Id of(String value) {
      return new Id(value);
    }

    @Override
    public String toString() {
      return value;
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof Id)) {
        return false;
      }
      return value.equals(((Id) obj).value);
    }

    @Override
    public int hashCode() {
      return value.hashCode();
    }
  }

  /**
   * Immutable snapshot of export progress.
   */
  public final class Status {
    private final Long idsWritten;
    private final Throwable exception;
    private final long elapsedMs;

    private Status() {
      if (!idsWrittenFuture.isDone()) {
        this.idsWritten = null;
        this.exception = null;
      } else {
        long rows = -1;
        Throwable cause = null;
        try {
          rows = idsWrittenFuture.join();
        } catch (CompletionException e) {
          cause = e.getCause();
        }
        this.idsWritten = rows;
        this.exception = cause;
      }
      this.elapsedMs = ExportJob.this.getElapsedMs();
    }

    public ExportJob.Id getId() {
      return id;
    }

    public boolean isDone() {
      return idsWritten != null || exception != null;
    }

    public long getIdsWritten() {
      if (!isDone()) {
        throw new IllegalStateException("Export is not done");
      }
      if (exception != null) {
        throw new IllegalStateException("Export failed", exception);
      }
      return idsWritten;
    }

    public Throwable getException() {
      return exception;
    }

    public long getElapsedMs() {
      return elapsedMs;
    }
  }

  ExportJob(ExportScope scope, ContainerID startContainerId, ExportSizing sizing, String requestId) {
    this.id = Id.newId();
    this.scope = scope;
    this.startContainerId = startContainerId != null ? startContainerId : ContainerID.valueOf(0);
    this.fileName = ExportFileManager.archiveFileName(scope, jobStartTime, id);
    this.sizing = sizing;
    this.requestId = requestId;
  }

  public Id getId() {
    return id;
  }

  LifeCycleState getLifeCycleState() {
    return scope.getLifeCycleState();
  }

  SimplifiedContainerHealthStateForReporting getHealthState() {
    return scope.getHealthState();
  }

  String getFileName() {
    return fileName;
  }

  ContainerID getStartContainerId() {
    return startContainerId;
  }

  long getMaxRows() {
    return sizing.getMaxRows();
  }

  int getBatchSize() {
    return sizing.getBatchSize();
  }

  int getPartSize() {
    return sizing.getPartSize();
  }

  String getRequestId() {
    return requestId;
  }

  String describeOptions() {
    return "scope=" + scope + ", start=" + startContainerId.getProtobuf().getId() + ", maxRows=" + getMaxRows()
        + ", batchSize=" + getBatchSize() + ", partSize=" + getPartSize();
  }

  /** @return whether this job was submitted with these options, after the defaults are applied. */
  boolean hasSameOptions(ExportScope otherScope, ContainerID otherStart, ExportSizing otherSizing) {
    return getLifeCycleState() == otherScope.getLifeCycleState()
        && getHealthState() == otherScope.getHealthState()
        && startContainerId.equals(otherStart != null ? otherStart : ContainerID.valueOf(0))
        && getMaxRows() == otherSizing.getMaxRows()
        && getBatchSize() == otherSizing.getBatchSize()
        && getPartSize() == otherSizing.getPartSize();
  }

  long getIdsWritten() {
    return idsWritten;
  }

  void setIdsWritten(long written) {
    this.idsWritten = written;
  }

  /** Asks the worker to stop listing containers at its next check; what was written so far is archived. */
  void requestCancel() {
    if (cancelRequestedMs < 0) {
      cancelRequestedMs = Time.monotonicNow();
    }
    cancelRequested = true;
  }

  /** @return the time between the cancel request and the scan stopping, or -1 if the scan was not stopped. */
  long getCancelToScanStopMs() {
    return cancelled ? scanStoppedMs - cancelRequestedMs : -1;
  }

  boolean isCancelRequested() {
    return cancelRequested;
  }

  /**
   * Asked before each chunk of the container scan, while more containers remain to be looked at. If a cancel was
   * requested, the scan stops there and the export is partial: the archive may still hold every matching ID if none
   * of the containers left matched.
   */
  boolean stopScanOnCancel() {
    if (cancelRequested) {
      if (scanStoppedMs < 0) {
        scanStoppedMs = Time.monotonicNow();
      }
      fileName = ExportFileManager.archiveFileName(scope, jobStartTime, id, true);
      cancelled = true;
    }
    return cancelRequested;
  }

  /** Set by the worker once the scan is complete, after which a cancel request no longer has an effect. */
  void markArchiving() {
    archiving = true;
  }

  boolean isArchiving() {
    return archiving;
  }

  boolean isCancelled() {
    return cancelled;
  }

  void complete(long totalIdsWritten) {
    endMs = Time.monotonicNow();
    idsWrittenFuture.complete(totalIdsWritten);
  }

  void fail(Throwable cause) {
    endMs = Time.monotonicNow();
    idsWrittenFuture.completeExceptionally(cause);
  }

  long getElapsedMs() {
    final long end = endMs;
    return (end >= 0 ? end : Time.monotonicNow()) - startMs;
  }

  Status getStatus() {
    return new Status();
  }

  String partFileName(int partNumber) {
    return String.format("container-ids_%s_%s_part%03d.txt", scope, jobStartTime, partNumber);
  }

  void writeMetadataHeader(OutputStream out, int partNumber, ContainerID partStartContainerId) throws IOException {
    final BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8));
    writer.write("# jobId=" + id);
    writer.newLine();
    writer.write("# jobStartTime=" + jobStartTime);
    writer.newLine();
    writer.write("# scope=" + scope);
    writer.newLine();
    writer.write("# partStartContainerId=" + partStartContainerId);
    writer.newLine();
    writer.write("# part=" + partNumber);
    writer.newLine();
    writer.write("# format=container-id-per-line");
    writer.newLine();
    writer.newLine();
    writer.flush();
  }
  
  @Override
  public String toString() {
    return "ExportJob-" + id;
  }
}
