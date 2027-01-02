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

import static org.apache.hadoop.hdds.scm.container.export.ExportLimits.DEFAULT_BATCH_SIZE;
import static org.apache.hadoop.hdds.scm.container.export.ExportLimits.DEFAULT_PART_SIZE;
import static org.apache.hadoop.hdds.scm.container.export.ExportLimits.MAX_PARTS;
import static org.apache.hadoop.hdds.scm.container.export.ExportLimits.MAX_SCANNED_PER_LOCK;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.NonRetriableException;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages asynchronous container ID export jobs on the SCM leader.
 *
 * <p>Health filters read
 * {@link org.apache.hadoop.hdds.scm.container.ContainerInfo#getSimplifiedHealthStateForReporting()}
 * as last written by Replication Manager; they are not recomputed during export and may be stale
 * if RM has not yet evaluated a container.
 *
 * <p>Job status is kept in memory only. On SCM restart or leader failover, in-flight jobs are lost
 * and the operator must re-submit on the new leader. {@link ExportFileManager} owns on-disk layout,
 * locking, part files, and completed archives; this class tracks {@link ExportJob} state and
 * schedules work.
 *
 * <p>Retention: only the {@code maxRetained} most recently finished jobs stay queryable through
 * {@link #getContainerExportStatus}, and only the {@code maxRetained} newest completed archives stay on disk. Older
 * ones are dropped when a job finishes and when the manager starts, so an unknown job id can also mean an
 * evicted one.
 */
public class ContainerExportManager {

  private static final Logger LOG = LoggerFactory.getLogger(ContainerExportManager.class);

  private static final long SHUTDOWN_TIMEOUT_MS = 5_000;
  //TODO: make ozone.scm.container.export.max.terminal.jobs configurable.
  private static final int DEFAULT_MAX_RETAINED = 10;

  private final Map<ExportJob.Id, ExportJob> jobMap = new ConcurrentHashMap<>();
  private final Map<String, ExportJob> jobsByRequestId = new ConcurrentHashMap<>();
  private final AtomicReference<ExportJob> runningJob = new AtomicReference<>();
  private final ExecutorService workerPool;
  private final ContainerManager containerManager;
  private final ExportFileManager fileManager;
  private final BooleanSupplier isLeaderReady;
  private final ExportSizing defaultSizing;
  private final int maxRetained;
  private final int maxParts;
  private int scanChunkSize = MAX_SCANNED_PER_LOCK;
  // Both deque are only touched by the single worker thread, and by start() before any job is submitted.
  private final Deque<ExportJob.Id> finishedJobIds = new ArrayDeque<>();
  private final Deque<String> completedArchiveNames = new ArrayDeque<>();
  private final ContainerExportMetrics metrics;

  public ContainerExportManager(String scmId, ContainerManager containerManager, BooleanSupplier isLeaderReady,
      OzoneConfiguration conf) {
    this(scmId, containerManager, isLeaderReady,
        new ExportFileManager(ExportFileManager.resolveExportDirectory(conf)),
        new ExportSizing(0, 0, 0, DEFAULT_BATCH_SIZE, DEFAULT_PART_SIZE), DEFAULT_MAX_RETAINED, MAX_PARTS);
  }

  ContainerExportManager(String scmId, ContainerManager containerManager, BooleanSupplier isLeaderReady,
      ExportFileManager fileManager, ExportSizing defaultSizing, int maxRetained, int maxParts) {
    // With maxRetained 0, a finished job would be dropped from jobMap at once, so its status could never be read.
    if (maxRetained < 1) {
      throw new IllegalArgumentException("maxRetained must be at least 1 but is " + maxRetained);
    }
    if (maxParts < 1) {
      throw new IllegalArgumentException("maxParts must be at least 1 but is " + maxParts);
    }
    this.maxParts = maxParts;
    this.defaultSizing = Objects.requireNonNull(defaultSizing, "defaultSizing == null");
    this.containerManager = Objects.requireNonNull(containerManager, "containerManager == null");
    this.isLeaderReady = Objects.requireNonNull(isLeaderReady, "isLeaderReady == null");
    this.fileManager = Objects.requireNonNull(fileManager, "fileManager == null");
    this.workerPool = newWorkerPool(scmId);
    this.maxRetained = maxRetained;
    this.metrics = ContainerExportMetrics.create(scmId);
  }

  private ExecutorService newWorkerPool(String scmId) {
    return new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), r -> {
      Thread t = new Thread(r, scmId + "-ContainerExportWorker");
      t.setDaemon(true);
      return t;
    }) {
      @Override
      protected void terminated() {
        onWorkerTerminated();
      }
    };
  }

  /**
   * Initializes the export directory. Must be called once before submitting jobs.
   */
  public void start() throws IOException {
    fileManager.start();
    completedArchiveNames.clear();
    completedArchiveNames.addAll(fileManager.listCompletedArchiveNames());
    trimCompletedArchives();
    LOG.info("ContainerExportManager started (dir={}, partSize={}, batchSize={}, maxRetained={})",
        fileManager.getExportDirectory(), defaultSizing.getPartSize(), defaultSizing.getBatchSize(), maxRetained);
  }

  /**
   * Submit a container ID export job on the SCM leader.
   *
   * @param maxRows upper bound on exported container IDs; {@code 0} means no limit
   * @param requestBatchSize container IDs per listing query; {@code 0} means the manager default
   * @param requestPartSize container IDs per part file; {@code 0} means the manager default
   * @param requestId id the client keeps across retries of one submit; if a job was already started for it, that job
   *                  is returned and nothing new is started, provided the other arguments are the same.
   * @return the submitted job, or the job already started for {@code requestId}
   * @throws IllegalArgumentException if a size is negative or above its {@link ExportLimits} maximum
   * @throws NonRetriableException if {@code requestId} was used with other arguments, or the export directory's
   *         volume has less than {@link ExportLimits#MIN_FREE_SPACE_BYTES} free
   * @throws SCMException with {@link SCMException.ResultCodes#SCM_NOT_LEADER} if this SCM is not the ready leader
   * @throws IOException if another export is already running or the export worker is shut down
   */
  public synchronized ExportJob submitJob(ContainerID start, LifeCycleState lifeCycleState,
      SimplifiedContainerHealthStateForReporting healthState, long maxRows, int requestBatchSize, int requestPartSize, 
      String requestId) throws IOException {
    final ExportSizing sizing = new ExportSizing(maxRows, requestBatchSize, requestPartSize,
        defaultSizing.getBatchSize(), defaultSizing.getPartSize());

    if (!isLeaderReady.getAsBoolean()) {
      throw new SCMException("Container ID export can only be submitted on the SCM leader",
          SCMException.ResultCodes.SCM_NOT_LEADER);
    }

    final ExportScope scope = ExportScope.of(lifeCycleState, healthState);
    final String key = requestId == null || requestId.isEmpty() ? null : requestId;
    if (key != null) {
      final ExportJob existing = jobsByRequestId.get(key);
      if (existing != null) {
        if (!existing.hasSameOptions(scope, start, sizing)) {
          throw new NonRetriableException("Request id " + key + " was already used for " + existing.getId()
              + " with different options (" + existing.describeOptions() + "). Use a new request id for this export.");
        }
        LOG.info("Returning {} for the repeated submit with request id {}", existing, key);
        return existing;
      }
    }

    final String lowFreeSpace = fileManager.lowFreeSpaceMessage(0);
    if (lowFreeSpace != null) {
      throw new NonRetriableException(lowFreeSpace);
    }
    final ExportJob job = new ExportJob(scope, start, sizing, key);
    if (!runningJob.compareAndSet(null, job)) {
      // The running job may finish right after the failed compareAndSet, so the slot can already be empty here.
      final ExportJob running = runningJob.get();
      throw new NonRetriableException("Another container ID export is already running"
          + (running != null ? ": " + running.getId() : ""));
    }

    jobMap.put(job.getId(), job);
    if (key != null) {
      jobsByRequestId.put(key, job);
    }
    try {
      workerPool.submit(() -> executeExport(job));
    } catch (RejectedExecutionException e) {
      forget(job);
      runningJob.compareAndSet(job, null);
      throw new IOException("Container ID export worker is shut down", e);
    }
    LOG.info("Submitted container ID export job {} (scope={}, start={}, maxRows={}, batchSize={}, partSize={})",
        job, scope, start, job.getMaxRows(), job.getBatchSize(), job.getPartSize());
    metrics.incrExportJobsSubmitted();
    return job;
  }

  /**
   * Returns the status of a job as sent to clients.
   *
   * @return the status, or {@code null} if the job is unknown, for example because it was evicted or SCM restarted
   */
  public GetContainerIdExportStatusResponseProto getContainerExportStatus(String jobId) {
    final ExportJob job = jobMap.get(ExportJob.Id.of(jobId));
    if (job == null) {
      return null;
    }
    final ExportJob.Status status = job.getStatus();
    final GetContainerIdExportStatusResponseProto.Builder builder = GetContainerIdExportStatusResponseProto
        .newBuilder()
        .setJobId(jobId)
        .setMaxRows(job.getMaxRows())
        .setBatchSize(job.getBatchSize())
        .setPartSize(job.getPartSize())
        .setElapsedMs(status.getElapsedMs())
        .setStartContainerID(job.getStartContainerId().getProtobuf());
    if (job.getLifeCycleState() != null) {
      builder.setLifecycleState(job.getLifeCycleState());
    }
    if (job.getHealthState() != null) {
      builder.setHealthState(job.getHealthState().name());
    }
    if (!status.isDone()) {
      return builder.setState(GetContainerIdExportStatusResponseProto.ExecutionState.RUNNING)
          .setIdsWritten(job.getIdsWritten()).setArchiving(job.isArchiving()).build();
    }
    final Throwable failure = status.getException();
    if (failure != null) {
      return builder.setState(GetContainerIdExportStatusResponseProto.ExecutionState.FAILED)
          .setIdsWritten(job.getIdsWritten())
          .setErrorMessage(failure.getMessage() != null ? failure.getMessage() : failure.toString()).build();
    }
    builder.setState(job.isCancelled() ? GetContainerIdExportStatusResponseProto.ExecutionState.CANCELLED
            : GetContainerIdExportStatusResponseProto.ExecutionState.SUCCEEDED)
        .setIdsWritten(status.getIdsWritten());
    if (status.getIdsWritten() > 0) {
      builder.setTarPath(fileManager.getArchivePath(job.getFileName()));
    }
    return builder.build();
  }
  
  /**
   * Asks a job to stop. The worker stops the scan at the end of the chunk it is looking at, and archives the container
   * IDs written so far, and the job then reports CANCELLED with the archive's path, if any ID was written. A job whose
   * scan is already complete, or that is already archiving, is left as it is.
   *
   * @return the job's status at the time of the call, which is still RUNNING while the worker is stopping and
   * reports {@code archiving} if the cancel has no effect, or {@code null} if the job is unknown
   */
  public GetContainerIdExportStatusResponseProto cancelContainerExport(String jobId) {
    final ExportJob job = jobMap.get(ExportJob.Id.of(jobId));
    if (job == null) {
      return null;
    }
    if (!job.getStatus().isDone() && !job.isArchiving()) {
      job.requestCancel();
      LOG.info("Cancel requested for {}", job);
    }
    return getContainerExportStatus(jobId);
  }

  /** @return the status of the job that is running now, or {@code null} if none is. */
  public GetContainerIdExportStatusResponseProto getRunningContainerExportStatus() {
    final ExportJob job = runningJob.get();
    return job == null ? null : getContainerExportStatus(job.getId().toString());
  }

  void setScanChunkSize(int scanChunkSize) {
    this.scanChunkSize = scanChunkSize;
  }

  ContainerExportMetrics getMetrics() {
    return metrics;
  }

  public void shutdown() {
    LOG.info("Shutting down ContainerExportManager");
    workerPool.shutdownNow();
    try {
      if (!workerPool.awaitTermination(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
        LOG.warn("Export worker did not stop within {} ms; the container export directory lock is "
            + "released once it stops", SHUTDOWN_TIMEOUT_MS);
      }
    } catch (InterruptedException e) {
      LOG.warn("Interrupted waiting for export worker shutdown; the container export directory lock is "
          + "released once it stops");
      Thread.currentThread().interrupt();
    } finally {
      metrics.unRegister();
    }
  }

  /**
   * Runs once the worker has stopped, so the export directory is no longer in use: the lock is kept
   * until then so that a new manager cannot start and delete files the worker is still writing.
   */
  private void onWorkerTerminated() {
    // A job accepted but drained from the executor queue by shutdownNow() never ran; fail it.
    final ExportJob notStarted = runningJob.getAndSet(null);
    if (notStarted != null) {
      metrics.incrExportJobsFailed();
      notStarted.fail(new InterruptedException("Export cancelled: SCM shutting down"));
    }
    try {
      fileManager.unlock();
    } catch (IOException e) {
      LOG.warn("Failed to unlock container export directory", e);
    }
  }

  private void executeExport(ExportJob job) {
    Long idsWritten = null;
    Throwable failure = new IllegalStateException(job + " terminated unexpectedly");
    try {
      fileManager.createJobDirectory(job.getId());

      idsWritten = writeContainerIDs(job);
      if (idsWritten == null) {
        failure = new InterruptedException("Export cancelled");
        LOG.info("Export {} was cancelled", job);
      } else {
        job.markArchiving();
        if (job.isCancelled()) {
          LOG.info("{} was cancelled: the scan stopped {} ms after the cancel request", job,
              job.getCancelToScanStopMs());
        }
        if (idsWritten > 0) {
          final long archiveStartMs = Time.monotonicNow();
          fileManager.writeArchive(job, isLeaderReady);
          LOG.info("{} {}: {} ids, archive={}, archiving took {} ms", job,
              job.isCancelled() ? "cancelled" : "completed", idsWritten, job.getFileName(),
              Time.monotonicNow() - archiveStartMs);
        } else {
          LOG.info("{} {} with {} matching containers", job, job.isCancelled() ? "cancelled" : "completed",
              idsWritten);
        }
        fileManager.deleteJobDirectory(job.getId());
        failure = null;
      }
    } catch (Exception e) {
      failure = e;
      LOG.error("Export {} failed", job, e);
    } finally {
      if (failure != null) {
        fileManager.cleanupFailedJob(job);
      }
      // Evict before publishing the result, so a client that sees this job done also sees the eviction.
      retain(job, failure == null && idsWritten > 0);
      final boolean cleared = runningJob.compareAndSet(job, null);
      if (failure == null) {
        if (job.isCancelled()) {
          metrics.incrExportJobsCancelled();
        } else {
          metrics.incrExportJobsSucceeded();
          // A job without matching containers writes no archive.
          metrics.recordLastSuccessfulExport(idsWritten,
              idsWritten > 0 ? fileManager.getArchiveLength(job.getFileName()) : 0);
        }
        job.complete(idsWritten);
      } else {
        metrics.incrExportJobsFailed();
        job.fail(failure);
      }
      Preconditions.assertTrue(cleared);
    }
  }

  /** Records a finished job and drops the oldest job records and archives beyond {@code maxRetained}. */
  private void retain(ExportJob job, boolean hasArchive) {
    finishedJobIds.addLast(job.getId());
    while (finishedJobIds.size() > maxRetained) {
      final ExportJob evicted = jobMap.get(finishedJobIds.removeFirst());
      if (evicted != null) {
        forget(evicted);
      }
    }
    if (hasArchive) {
      completedArchiveNames.addLast(job.getFileName());
      trimCompletedArchives();
    }
  }

  private void forget(ExportJob job) {
    jobMap.remove(job.getId());
    if (job.getRequestId() != null) {
      jobsByRequestId.remove(job.getRequestId(), job);
    }
  }

  private void trimCompletedArchives() {
    while (completedArchiveNames.size() > maxRetained) {
      fileManager.deleteArchive(completedArchiveNames.removeFirst());
    }
  }

  private Long writeContainerIDs(ExportJob job) throws IOException {
    final byte[] buffer = new byte[job.getBatchSize() * 12];
    int partNumber = 1;
    long idsWritten = 0;
    ContainerID cursor = job.getStartContainerId();
    List<ContainerID> batch = Collections.emptyList();
    int batchIndex = 0;

    while (cursor != null || batchIndex < batch.size()) {
      if (Thread.interrupted()) {
        return null;
      }
      if (!isLeaderReady.getAsBoolean()) {
        throw new IOException("SCM lost leadership during " + job);
      }

      if (batchIndex >= batch.size()) {
        batch = fetchContainerIds(job, cursor, idsWritten);
        batchIndex = 0;
        if (batch.isEmpty()) {
          break;
        }
        cursor = job.isCancelled() ? null : nextCursor(batch);
      }

      if (partNumber > maxParts) {
        throw new IOException(job + " would need more than " + maxParts + " part files, which is the limit. "
            + "Resubmit with a higher partSize or lower maxRows.");
      }
      final ContainerID partStartContainerId = batch.get(batchIndex);
      fileManager.requireFreeSpace(maxPartBytes(job, idsWritten));
      try (OutputStream out = fileManager.newPartOutputStream(job.getId(), job.partFileName(partNumber))) {
        job.writeMetadataHeader(out, partNumber, partStartContainerId);
        LOG.info("{} created part{}", job, partNumber);

        long idsInCurrentPart = 0;
        int offset = 0;
        while (idsInCurrentPart < job.getPartSize()
            && (batchIndex < batch.size() || cursor != null)) {
          if (batchIndex >= batch.size()) {
            batch = fetchContainerIds(job, cursor, idsWritten);
            batchIndex = 0;
            if (batch.isEmpty()) {
              cursor = null;
              break;
            }
            cursor = job.isCancelled() ? null : nextCursor(batch);
          }

          final ContainerID containerId = batch.get(batchIndex++);
          final byte[] idBytes = (containerId.getProtobuf().getId() + "\n").getBytes(StandardCharsets.UTF_8);
          if (offset + idBytes.length > buffer.length) {
            out.write(buffer, 0, offset);
            offset = 0;
          }
          System.arraycopy(idBytes, 0, buffer, offset, idBytes.length);
          offset += idBytes.length;
          idsWritten++;
          idsInCurrentPart++;
          job.setIdsWritten(idsWritten);
        }

        if (offset > 0) {
          out.write(buffer, 0, offset);
        }
      }
      partNumber++;
    }
    return idsWritten;
  }

  /** The most bytes the next part file can take: its container IDs, each at most 19 digits and a newline. */
  private static long maxPartBytes(ExportJob job, long idsWritten) {
    long ids = job.getPartSize();
    if (job.getMaxRows() > 0) {
      ids = Math.min(ids, job.getMaxRows() - idsWritten);
    }
    return ids * 20;
  }

  private static ContainerID nextCursor(List<ContainerID> batch) {
    return ContainerID.valueOf(batch.get(batch.size() - 1).getProtobuf().getId() + 1);
  }

  private List<ContainerID> fetchContainerIds(ExportJob job, ContainerID cursor, long idsWritten) throws IOException {
    if (!isLeaderReady.getAsBoolean()) {
      throw new IOException("SCM lost leadership during " + job);
    }
    int count = job.getBatchSize();
    if (job.getMaxRows() > 0) {
      final long remaining = job.getMaxRows() - idsWritten;
      if (remaining <= 0) {
        return Collections.emptyList();
      }
      count = (int) Math.min(count, remaining);
    }
    final List<ContainerID> ids = new ArrayList<>(Math.min(count, 1024));
    ContainerID next = cursor;
    while (next != null && ids.size() < count) {
      // Asked only while more IDs are needed, so a job that has all the rows it was asked for is not cancelled.
      if (job.stopScanOnCancel()) {
        break;
      }
      final List<ContainerInfo> chunk = job.getLifeCycleState() == null
          ? containerManager.getContainers(next, scanChunkSize)
          : containerManager.getContainers(next, scanChunkSize, job.getLifeCycleState());
      for (ContainerInfo info : chunk) {
        if (job.getHealthState() == null || info.getSimplifiedHealthStateForReporting() == job.getHealthState()) {
          ids.add(info.containerID());
          if (ids.size() == count) {
            return ids;
          }
        }
      }
      next = chunk.size() < scanChunkSize ? null
          : ContainerID.valueOf(chunk.get(chunk.size() - 1).containerID().getId() + 1);
    }
    return ids;
  }
}
