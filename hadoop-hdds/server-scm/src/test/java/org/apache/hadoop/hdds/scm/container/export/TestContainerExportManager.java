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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import org.apache.commons.compress.archivers.ArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto.ExecutionState;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.NonRetriableException;
import org.apache.hadoop.hdds.utils.Archiver;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link ContainerExportManager}.
 */
public class TestContainerExportManager {

  private static final int TEST_BATCH_SIZE = 2;
  private static final int TEST_PART_SIZE = 3;
  private static final int TEST_MAX_RETAINED = 2;
  private static final String TEST_SCM_ID = "test-scm";

  @TempDir
  private File tempDir;

  private ContainerManager containerManager;
  private ContainerExportManager exportManager;

  @BeforeEach
  public void setup() throws Exception {
    containerManager = mock(ContainerManager.class);
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> true);
  }

  @AfterEach
  public void teardown() {
    if (exportManager != null) {
      exportManager.shutdown();
    }
  }

  @Test
  public void testRejectMissingFilters() {
    assertThrows(IllegalArgumentException.class, () ->
        submit(ContainerID.valueOf(0), null, null));
  }

  @Test
  public void testRejectSubmitWhenNotLeader() throws Exception {
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> false);
    SCMException e = assertThrows(SCMException.class, () ->
        submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING));
    assertEquals(SCMException.ResultCodes.SCM_NOT_LEADER, e.getResult());
  }

  @Test
  public void testRejectSubmitAfterShutdown() {
    exportManager.shutdown();
    IOException e = assertThrows(IOException.class, () ->
        submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING));
    assertTrue(e.getMessage().contains("shut down"));
  }

  @Test
  public void testRejectNonPositiveValues() {
    final ExportSizing sizing = new ExportSizing(0, 0, 0, 1, 1);
    final ExportFileManager fileManager = new ExportFileManager(tempDir.getAbsolutePath());
    // part size and batch size: the default sizing itself is rejected
    assertThrows(IllegalArgumentException.class, () -> new ExportSizing(0, 0, 0, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> new ExportSizing(0, 0, 0, 0, 1));
    // max retained
    assertThrows(IllegalArgumentException.class, () ->
        new ContainerExportManager(TEST_SCM_ID, containerManager, () -> true, fileManager, sizing, 0, 1));
    // max parts
    assertThrows(IllegalArgumentException.class, () ->
        new ContainerExportManager(TEST_SCM_ID, containerManager, () -> true, fileManager, sizing, 1, 0));
  }

  @Test
  public void testGetExportStatusUnknownJobReturnsNull() {
    assertNull(statusOf(ExportJob.Id.newId()));
  }

  @Test
  public void testRejectConcurrentExport() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenAnswer(invocation -> {
          Thread.sleep(60_000);
          return Collections.emptyList();
        });

    ExportJob first = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(first);
    IOException e = assertThrows(NonRetriableException.class, () ->
        submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY));
    assertTrue(e.getMessage().contains("already running"));
  }

  @Test
  public void testRejectSubmitWhileArchivingThenAcceptAfterDone() throws Exception {
    final AtomicBoolean allIdsWritten = new AtomicBoolean();
    final CountDownLatch archivingStarted = new CountDownLatch(1);
    final CountDownLatch releaseArchiving = new CountDownLatch(1);
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> {
      // submitJob also calls this on the caller thread; only hold the worker.
      if (allIdsWritten.get() && Thread.currentThread().getName().endsWith("-ContainerExportWorker")) {
        archivingStarted.countDown();
        try {
          releaseArchiving.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    });

    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenAnswer(invocation -> {
          allIdsWritten.set(true);
          return Collections.emptyList();
        });

    ExportJob first = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertTrue(archivingStarted.await(30, TimeUnit.SECONDS));
    assertFalse(isDone(statusOf(first.getId())));

    IOException e = assertThrows(NonRetriableException.class, () ->
        submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY));
    assertTrue(e.getMessage().contains("already running"));

    releaseArchiving.countDown();
    GetContainerIdExportStatusResponseProto status = waitForDone(first.getId());
    assertFalse(status.hasErrorMessage());
    assertTrue(archiveFile(first).exists());
    assertNotNull(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY));
  }

  @Test
  public void testNullStartDefaultsToZeroCursor() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(null, null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);
    waitForDone(job.getId());

    verify(containerManager).getContainers(eq(ContainerID.valueOf(0)), anyInt());
  }

  @Test
  public void testExportStartsFromRequestedCursor() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(5)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 5, 6));
    when(containerManager.getContainers(eq(ContainerID.valueOf(7)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(ContainerID.valueOf(5), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertFalse(status.hasErrorMessage());
    assertEquals(2, status.getIdsWritten());

    verify(containerManager).getContainers(eq(ContainerID.valueOf(5)), anyInt());
  }

  @Test
  public void testExportWithLifeCycleFilter() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt(), eq(LifeCycleState.OPEN)))
        .thenReturn(infos(null, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt(), eq(LifeCycleState.OPEN)))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(ContainerID.valueOf(0), LifeCycleState.OPEN, null);
    assertNotNull(job);
    waitForDone(job.getId());

    verify(containerManager).getContainers(eq(ContainerID.valueOf(0)), anyInt(), eq(LifeCycleState.OPEN));
  }

  @Test
  public void testZeroMatchesSucceedsWithoutArchive() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertFalse(status.hasErrorMessage());
    assertEquals(0, status.getIdsWritten());
    assertFalse(archiveFile(job).exists());
  }

  @Test
  public void testSinglePartExportCreatesTar() throws Exception {
    exportManager.shutdown();
    exportManager = newExportManager(100, 4, TEST_MAX_RETAINED, () -> true);

    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1, 2, 3, 4));
    when(containerManager.getContainers(eq(ContainerID.valueOf(5)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertFalse(status.hasErrorMessage());
    assertEquals(4, status.getIdsWritten());
    assertTrue(job.getFileName().endsWith(ExportFileManager.EXPORT_ARCHIVE_SUFFIX));
    assertTrue(archiveFile(job).exists());
  }

  @Test
  public void testMultiPartExportCreatesTar() throws Exception {
    // partSize=3, batchSize=2: part 1 ends mid-batch (after 3), part 2 ends exactly where batch (5,6) runs out.
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1, 2));
    when(containerManager.getContainers(eq(ContainerID.valueOf(3)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 3, 4));
    when(containerManager.getContainers(eq(ContainerID.valueOf(5)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 5, 6));
    when(containerManager.getContainers(eq(ContainerID.valueOf(7)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 7));
    when(containerManager.getContainers(eq(ContainerID.valueOf(8)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertFalse(status.hasErrorMessage());
    assertEquals(7, status.getIdsWritten());
    assertTrue(job.getFileName().endsWith(ExportFileManager.EXPORT_ARCHIVE_SUFFIX));
    File archive = archiveFile(job);
    assertTrue(archive.exists());
    assertFalse(Files.exists(tempDir.toPath().resolve(ExportFileManager.exportJobDirName(job.getId()))));

    Path extractDir = Files.createTempDirectory("export-archive");
    try {
      extractGzTar(archive, extractDir);
      List<Path> parts;
      try (Stream<Path> stream = Files.list(extractDir)) {
        parts = stream.sorted().toList();
      }
      assertEquals(3, parts.size());
      assertTrue(parts.get(0).getFileName().toString().endsWith("part001.txt"));
      assertTrue(parts.get(2).getFileName().toString().endsWith("part003.txt"));
      assertTrue(Files.readAllLines(parts.get(1)).contains("# partStartContainerId=#4"));
      assertTrue(Files.readAllLines(parts.get(2)).contains("# partStartContainerId=#7"));

      List<String> exportedIds = new ArrayList<>();
      for (Path part : parts) {
        for (String line : Files.readAllLines(part)) {
          if (!line.isEmpty() && !line.startsWith("#")) {
            exportedIds.add(line);
          }
        }
      }
      assertEquals(Arrays.asList("1", "2", "3", "4", "5", "6", "7"), exportedIds);
    } finally {
      FileUtils.deleteQuietly(extractDir.toFile());
    }
  }

  @Test
  public void testLeadershipLostWhileArchivingLeavesNoArchive() throws Exception {
    ExportFileManager fileManager = new ExportFileManager(tempDir.getAbsolutePath());
    ExportJob job = new ExportJob(ExportScope.of(
        null, SimplifiedContainerHealthStateForReporting.MISSING), ContainerID.valueOf(0), 
        new ExportSizing(0, TEST_BATCH_SIZE, TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_PART_SIZE), null);
    fileManager.createJobDirectory(job.getId());
    try (OutputStream out = fileManager.newPartOutputStream(job.getId(), job.partFileName(1))) {
      job.writeMetadataHeader(out, 1, ContainerID.valueOf(1));
    }

    // Lost before the first part is copied.
    IOException e = assertThrows(IOException.class, () -> fileManager.writeArchive(job, () -> false));
    assertTrue(e.getMessage().contains("lost leadership"));
    assertFalse(archiveFile(job).exists());
    assertFalse(AtomicFileOutputStream.getTemporaryFile(archiveFile(job)).exists());

    // Lost only after the last (here: the only) part is copied; the finished archive is kept.
    final AtomicInteger checks = new AtomicInteger();
    fileManager.writeArchive(job, () -> checks.incrementAndGet() <= 1);
    assertEquals(1, checks.get());
    assertTrue(archiveFile(job).exists());
    assertFalse(AtomicFileOutputStream.getTemporaryFile(archiveFile(job)).exists());
  }

  @Test
  public void testLockReleasedOnlyAfterWorkerStops() throws Exception {
    final CountDownLatch workerBusy = new CountDownLatch(1);
    final CountDownLatch releaseWorker = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          workerBusy.countDown();
          try {
            releaseWorker.await();
          } catch (InterruptedException ignored) {
            // shutdownNow() interrupts; keep running to simulate a worker that is slow to stop.
          }
          releaseWorker.await();
          return Collections.emptyList();
        });

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertTrue(workerBusy.await(30, TimeUnit.SECONDS));

    // Returns after the 5s timeout while the worker is still running.
    exportManager.shutdown();
    ExportFileManager other = new ExportFileManager(tempDir.getAbsolutePath());
    assertThrows(IOException.class, other::start);

    releaseWorker.countDown();
    GenericTestUtils.waitFor(() -> {
      try {
        other.start();
        return true;
      } catch (IOException ex) {
        return false;
      }
    }, 100, 30_000);
    other.unlock();
    assertTrue(isDone(waitForDone(job.getId())));
  }

  @Test
  public void testOldestFinishedJobAndArchiveEvictedOverCap() throws Exception {
    final ExportJob first = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);
    final ExportJob second = exportOneContainer(SimplifiedContainerHealthStateForReporting.EMPTY, 10);
    assertTrue(archiveFile(first).exists());
    assertTrue(archiveFile(second).exists());

    final ExportJob third = exportOneContainer(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED, 20);

    assertNull(statusOf(first.getId()));
    assertFalse(archiveFile(first).exists());
    assertNotNull(statusOf(second.getId()));
    assertTrue(archiveFile(second).exists());
    assertNotNull(statusOf(third.getId()));
    assertTrue(archiveFile(third).exists());
  }

  @Test
  public void testPartialArchiveIsEvictedOldestFirstLikeAnyOther() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    exportManager.setScanChunkSize(1);
    final CountDownLatch scanning = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          scanning.countDown();
          release.await();
          return infos(health, 0);
        });
    final ExportJob cancelled = submit(ContainerID.valueOf(0), null, health);
    assertTrue(scanning.await(30, TimeUnit.SECONDS));
    exportManager.cancelContainerExport(cancelled.getId().toString());
    release.countDown();
    assertEquals(ExecutionState.CANCELLED, waitForDone(cancelled.getId()).getState());
    assertTrue(archiveFile(cancelled).getName().contains("partial"));

    final ExportJob second = exportOneContainer(SimplifiedContainerHealthStateForReporting.EMPTY, 10);
    assertTrue(archiveFile(cancelled).exists());
    final ExportJob third = exportOneContainer(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED, 20);

    assertNull(statusOf(cancelled.getId()));
    assertFalse(archiveFile(cancelled).exists());
    assertTrue(archiveFile(second).exists());
    assertTrue(archiveFile(third).exists());
  }

  @Test
  public void testScanLooksForMatchesChunkByChunkAndStopsAtTheEndOfTheContainers() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    final SimplifiedContainerHealthStateForReporting other = SimplifiedContainerHealthStateForReporting.EMPTY;
    exportManager.setScanChunkSize(2);
    // Two chunks without a match, then a chunk with one, then a chunk that is not full: the end of the containers.
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt(), eq(LifeCycleState.CLOSED)))
        .thenReturn(infos(other, 0, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt(), eq(LifeCycleState.CLOSED)))
        .thenReturn(infos(other, 2, 3));
    when(containerManager.getContainers(eq(ContainerID.valueOf(4)), anyInt(), eq(LifeCycleState.CLOSED)))
        .thenReturn(infos(health, 4, 5));
    when(containerManager.getContainers(eq(ContainerID.valueOf(6)), anyInt(), eq(LifeCycleState.CLOSED)))
        .thenReturn(infos(other, 6));

    final ExportJob job = submit(ContainerID.valueOf(0), LifeCycleState.CLOSED, health);

    assertEquals(ExecutionState.SUCCEEDED, waitForDone(job.getId()).getState());
    assertEquals(Arrays.asList("4", "5"), idsInArchive(archiveFile(job)));
    verify(containerManager, never()).getContainers(eq(ContainerID.valueOf(7)), anyInt(), any());
  }

  @Test
  public void testFailedJobsDoNotEvictArchives() throws Exception {
    final ExportJob archived = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);

    // More failed jobs than the cap: their records are evicted, but they own no archive to push out the first one.
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenThrow(new RuntimeException("listing failed"));
    final List<ExportJob> failed = new ArrayList<>();
    for (int i = 0; i < TEST_MAX_RETAINED + 1; i++) {
      final ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY);
      assertEquals(ExecutionState.FAILED, waitForDone(job.getId()).getState());
      failed.add(job);
    }

    assertNull(statusOf(archived.getId()));
    assertTrue(archiveFile(archived).exists());
    assertNull(statusOf(failed.get(0).getId()));
    assertNotNull(statusOf(failed.get(failed.size() - 1).getId()));
  }

  @Test
  public void testCompletedArchivesTrimmedAndOthersKeptOnRestart() throws Exception {
    final ExportJob first = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);
    final ExportJob second = exportOneContainer(SimplifiedContainerHealthStateForReporting.EMPTY, 10);
    exportManager.shutdown();

    // Two more archives left by earlier runs, plus a file that is not an export archive.
    // The oldest is the archive of a cancelled export, which is trimmed like any other.
    final File oldest = new File(tempDir, ExportFileManager.archiveFileName(
        ExportScope.of(null, SimplifiedContainerHealthStateForReporting.MISSING), "2020-01-01-00-00-00",
        ExportJob.Id.newId(), true));
    final File newest = new File(tempDir, ExportFileManager.archiveFileName(
        ExportScope.of(null, SimplifiedContainerHealthStateForReporting.MISSING), "2099-01-01-00-00-00",
        ExportJob.Id.newId()));
    final List<File> unrelated = Arrays.asList(
        new File(tempDir, "notes.tar.gz"),
        // Same shape as an archive name, but no export prefix.
        new File(tempDir, "backup_of_something_important_job" + ExportJob.Id.newId() + ".tar.gz"),
        // Export prefix, but the part before "_job" is not a timestamp.
        new File(tempDir, "container-ids_health-MISSING_lifecycle-ANY_not-a-timestamp-ab_job"
            + ExportJob.Id.newId() + ".tar.gz"));
    assertTrue(oldest.createNewFile());
    assertTrue(newest.createNewFile());
    for (File file : unrelated) {
      assertTrue(file.createNewFile());
    }

    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> true);

    // Four archives, cap two: the two oldest by job start time are removed, other files are untouched.
    assertFalse(oldest.exists());
    assertTrue(newest.exists());
    assertTrue(unrelated.stream().allMatch(File::exists));
    assertEquals(1, Stream.of(first, second).filter(job -> archiveFile(job).exists()).count());
  }

  @Test
  public void testContainerExportStatusOfSucceededJob() throws Exception {
    final ExportJob job = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertTrue(isDone(status));
    assertEquals(job.getId().toString(), status.getJobId());
    assertEquals(SimplifiedContainerHealthStateForReporting.MISSING.name(), status.getHealthState());
    assertFalse(status.hasLifecycleState());
    assertEquals(1, status.getIdsWritten());
    // The sizing the job runs with, defaults applied.
    assertEquals(0, status.getMaxRows());
    assertEquals(TEST_BATCH_SIZE, status.getBatchSize());
    assertEquals(TEST_PART_SIZE, status.getPartSize());
    assertEquals(archiveFile(job).getAbsolutePath(), status.getTarPath());
    assertFalse(status.hasErrorMessage());
    // Elapsed time stops once the job is done.
    final long elapsed = status.getElapsedMs();
    Thread.sleep(50);
    assertEquals(elapsed, statusOf(job.getId()).getElapsedMs());
  }

  @Test
  public void testContainerExportStatusOfJobWithoutMatchesHasNoTarPath() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt(), eq(LifeCycleState.OPEN)))
        .thenReturn(Collections.emptyList());
    final ExportJob job = submit(ContainerID.valueOf(0), LifeCycleState.OPEN, null);
    waitForDone(job.getId());

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertEquals(LifeCycleState.OPEN, status.getLifecycleState());
    assertFalse(status.hasHealthState());
    assertEquals(0, status.getIdsWritten());
    assertFalse(status.hasTarPath());
  }

  @Test
  public void testContainerExportStatusOfFailedJob() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenThrow(new RuntimeException("container listing failed"));
    final ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    waitForDone(job.getId());

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(isDone(status));
    assertTrue(status.getErrorMessage().contains("container listing failed"));
    assertEquals(0, status.getIdsWritten());
    assertFalse(status.hasTarPath());
  }

  @Test
  public void testContainerExportStatusOfFailedJobCountsTheIdsWrittenBeforeTheFailure() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(health, 0, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenReturn(infos(health, 2));
    when(containerManager.getContainers(eq(ContainerID.valueOf(3)), anyInt()))
        .thenThrow(new RuntimeException("container listing failed"));
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    waitForDone(job.getId());

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertEquals(3, status.getIdsWritten());
    assertFalse(status.hasTarPath());
  }

  @Test
  public void testContainerExportStatusOfFailureWithoutMessageNamesTheException() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenThrow(new IllegalStateException());
    final ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    waitForDone(job.getId());

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("IllegalStateException"), status.getErrorMessage());
  }

  @Test
  public void testRepeatedSubmitWithSameRequestIdReturnsTheSameJob() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());

    final ExportJob first = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    waitForDone(first.getId());
    // The client lost the reply and sends the same request again, after the first export has finished.
    final ExportJob again = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    assertEquals(first.getId(), again.getId());

    // A different request id, or none, is a new export.
    final ExportJob other = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-2");
    assertNotEquals(first.getId(), other.getId());
    waitForDone(other.getId());
    assertNotEquals(other.getId(), submit(ContainerID.valueOf(0), null, 
        SimplifiedContainerHealthStateForReporting.MISSING).getId());
  }

  @Test
  public void testRequestIdUsedWithDifferentOptionsIsRejected() throws Exception {
    final SimplifiedContainerHealthStateForReporting missing = SimplifiedContainerHealthStateForReporting.MISSING;
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());
    final ExportJob first = exportManager.submitJob(ContainerID.valueOf(0), null, missing, 0, 0, 0, "req-1");
    waitForDone(first.getId());

    final ContainerID zero = ContainerID.valueOf(0);
    final NonRetriableException e = assertThrows(NonRetriableException.class, () ->
        exportManager.submitJob(zero, LifeCycleState.CLOSED, missing, 0, 0, 0, "req-1"));
    assertTrue(e.getMessage().contains("req-1") && e.getMessage().contains(first.getId().toString()), e.getMessage());
    assertThrows(NonRetriableException.class, () -> exportManager.submitJob(zero, null,
        SimplifiedContainerHealthStateForReporting.EMPTY, 0, 0, 0, "req-1"));
    assertThrows(NonRetriableException.class, () ->
        exportManager.submitJob(ContainerID.valueOf(5), null, missing, 0, 0, 0, "req-1"));
    assertThrows(NonRetriableException.class, () -> exportManager.submitJob(zero, null, missing, 10, 0, 0, "req-1"));
    assertThrows(NonRetriableException.class, () -> exportManager.submitJob(zero, null, missing, 0, 1, 0, "req-1"));
    assertThrows(NonRetriableException.class, () -> exportManager.submitJob(zero, null, missing, 0, 0, 1, "req-1"));

    // Asking for the defaults explicitly is the same request, and a rejected request changes nothing.
    assertEquals(first.getId(), exportManager.submitJob(
        null, null, missing, 0, TEST_BATCH_SIZE, TEST_PART_SIZE, "req-1").getId());
    assertEquals(1, exportManager.getMetrics().getNumExportJobsSubmitted());
  }

  @Test
  public void testSubmitIsRejectedWhileTheVolumeHasLessThanTheReserveFree() throws Exception {
    final AtomicLong free = new AtomicLong(ExportLimits.MIN_FREE_SPACE_BYTES - 1);
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, free::get);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());

    final NonRetriableException e = assertThrows(NonRetriableException.class, () ->
        submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING));
    assertTrue(e.getMessage().contains("Not enough free space"), e.getMessage());
    assertEquals(0, exportManager.getMetrics().getNumExportJobsSubmitted());

    free.set(ExportLimits.MIN_FREE_SPACE_BYTES);
    waitForDone(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING).getId());
  }

  @Test
  public void testExportFailsWhenTheVolumeFillsUpBeforeAPart() throws Exception {
    final ExportJob job = exportThreeIdsWithSpaceForChecks(2);

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("Not enough free space"), status.getErrorMessage());
    assertEquals(1, status.getIdsWritten());
    assertFalse(archiveFile(job).exists());
  }

  @Test
  public void testExportFailsWhenTheVolumeFillsUpBeforeTheArchive() throws Exception {
    // The checks are: the submit, each of the 3 parts, then the archive.
    final ExportJob job = exportThreeIdsWithSpaceForChecks(4);

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("Not enough free space"), status.getErrorMessage());
    assertEquals(3, status.getIdsWritten());
    assertFalse(archiveFile(job).exists());
  }

  /** Exports 3 container IDs in 3 parts, with room on the volume only for the first {@code checks} checks. */
  private ExportJob exportThreeIdsWithSpaceForChecks(int checks) throws Exception {
    final AtomicInteger checked = new AtomicInteger();
    exportManager.shutdown();
    exportManager = newExportManager(1, TEST_BATCH_SIZE, TEST_MAX_RETAINED, ExportLimits.MAX_PARTS, () -> true,
        () -> checked.incrementAndGet() <= checks ? Long.MAX_VALUE : 0);
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(health, 1, 2));
    when(containerManager.getContainers(eq(ContainerID.valueOf(3)), anyInt()))
        .thenReturn(infos(health, 3));
    when(containerManager.getContainers(eq(ContainerID.valueOf(4)), anyInt()))
        .thenReturn(Collections.emptyList());
    return submit(ContainerID.valueOf(0), null, health);
  }

  @Test
  public void testEmptyRequestIdIsNotAnId() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());

    // The RPC layer hands over "" when a client sent no id. Two such submits must not be mistaken for one request.
    final ExportJob first = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "");
    waitForDone(first.getId());
    final ExportJob second = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "");
    assertNotEquals(first.getId(), second.getId());
    waitForDone(second.getId());
  }

  @Test
  public void testMetricsOfSucceededJobs() throws Exception {
    final ContainerExportMetrics metrics = exportManager.getMetrics();
    final ExportJob first = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);

    assertEquals(1, metrics.getNumExportJobsSubmitted());
    assertEquals(1, metrics.getNumExportJobsSucceeded());
    assertEquals(0, metrics.getNumExportJobsFailed());
    assertEquals(1, metrics.getLastExportRows());
    assertTrue(archiveFile(first).length() > 0);
    assertEquals(archiveFile(first).length(), metrics.getLastExportBytesWritten());

    // A job with no matching containers succeeds without an archive, so it records 0 rows and 0 bytes.
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());
    waitForDone(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY).getId());

    assertEquals(2, metrics.getNumExportJobsSubmitted());
    assertEquals(2, metrics.getNumExportJobsSucceeded());
    assertEquals(0, metrics.getLastExportRows());
    assertEquals(0, metrics.getLastExportBytesWritten());
  }

  @Test
  public void testMetricsOfFailedJobs() throws Exception {
    final ContainerExportMetrics metrics = exportManager.getMetrics();
    exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 1);
    final long rowsOfLastSuccess = metrics.getLastExportRows();
    final long bytesOfLastSuccess = metrics.getLastExportBytesWritten();

    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenThrow(new RuntimeException("container listing failed"));
    waitForDone(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY).getId());

    assertEquals(2, metrics.getNumExportJobsSubmitted());
    assertEquals(1, metrics.getNumExportJobsSucceeded());
    assertEquals(1, metrics.getNumExportJobsFailed());
    // "Last successful export" must not be overwritten by a failure.
    assertEquals(rowsOfLastSuccess, metrics.getLastExportRows());
    assertEquals(bytesOfLastSuccess, metrics.getLastExportBytesWritten());
  }

  @Test
  public void testMetricsOnlyCountJobsThatWereStarted() throws Exception {
    final ContainerExportMetrics metrics = exportManager.getMetrics();
    final CountDownLatch listing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          listing.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob first = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    assertTrue(listing.await(30, TimeUnit.SECONDS));

    // Neither a repeat of the same request nor a second export while one runs starts a job.
    exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    assertThrows(NonRetriableException.class,
        () -> submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY));
    assertEquals(1, metrics.getNumExportJobsSubmitted());
    assertEquals(0, metrics.getNumExportJobsSucceeded() + metrics.getNumExportJobsFailed());

    release.countDown();
    waitForDone(first.getId());
    assertEquals(1, metrics.getNumExportJobsSubmitted());
    assertEquals(1, metrics.getNumExportJobsSucceeded());
  }

  @Test
  public void testRejectedSubmitIsNotCounted() throws Exception {
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> false);

    assertThrows(SCMException.class,
        () -> submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING));
    assertEquals(0, exportManager.getMetrics().getNumExportJobsSubmitted());
  }

  @Test
  public void testMetricsSourceIsRegisteredUntilShutdown() {
    final MetricsSystem metricsSystem = DefaultMetricsSystem.instance();
    final String sourceName = "ContainerExportMetrics-" + TEST_SCM_ID;
    assertNotNull(metricsSystem.getSource(sourceName));

    exportManager.shutdown();
    assertNull(metricsSystem.getSource(sourceName));
  }

  @Test
  public void testManagersOfDifferentScmsKeepSeparateMetricsSources() {
    final MetricsSystem metricsSystem = DefaultMetricsSystem.instance();
    final ContainerExportManager other = new ContainerExportManager("other-scm", containerManager, () -> true,
        new ExportFileManager(new File(tempDir, "other").getAbsolutePath()),
        new ExportSizing(0, 0, 0, TEST_BATCH_SIZE, TEST_PART_SIZE), 1, 1);

    other.shutdown();
    assertNull(metricsSystem.getSource("ContainerExportMetrics-other-scm"));
    assertNotNull(metricsSystem.getSource("ContainerExportMetrics-" + TEST_SCM_ID));
  }

  @Test
  public void testRepeatedSubmitWhileRunningReturnsTheRunningJobNotAnError() throws Exception {
    final CountDownLatch listing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          listing.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob first = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    assertTrue(listing.await(30, TimeUnit.SECONDS));

    assertEquals(first.getId(), exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1").getId());
    release.countDown();
    waitForDone(first.getId());
  }

  @Test
  public void testRequestIdIsForgottenWhenItsJobIsEvicted() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());
    final ExportJob first = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    waitForDone(first.getId());
    // TEST_MAX_RETAINED is 2, so two more finished jobs push the first one out.
    waitForDone(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING).getId());
    waitForDone(submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING).getId());
    assertNull(statusOf(first.getId()));

    final ExportJob again = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 0, 0, 0, "req-1");
    assertNotEquals(first.getId(), again.getId());
    waitForDone(again.getId());
  }

  @Test
  public void testExportFailsWhenItWouldWriteTooManyParts() throws Exception {
    // partSize 1 and no maxRows: more matching containers than the 3 part files this manager allows.
    final int maxParts = 3;
    exportManager.shutdown();
    exportManager = newExportManager(1, 1_000, TEST_MAX_RETAINED, maxParts, () -> true);
    final long[] firstBatch = new long[maxParts + 1];
    Arrays.setAll(firstBatch, i -> i + 1L);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, firstBatch));
    when(containerManager.getContainers(eq(ContainerID.valueOf(firstBatch.length + 1L)), anyInt()))
        .thenReturn(Collections.emptyList());

    final ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());

    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("more than " + maxParts + " part files"), status.getErrorMessage());
    assertFalse(Files.exists(tempDir.toPath().resolve(ExportFileManager.exportJobDirName(job.getId()))));
  }

  @Test
  public void testExportWritingExactlyMaxPartsSucceeds() throws Exception {
    // The limit is on the part count, so exactly maxParts parts is allowed and one more is not.
    final int maxParts = 3;
    exportManager.shutdown();
    exportManager = newExportManager(1, 1_000, TEST_MAX_RETAINED, maxParts, () -> true);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1, 2, 3));
    when(containerManager.getContainers(eq(ContainerID.valueOf(4)), anyInt()))
        .thenReturn(Collections.emptyList());

    final ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());

    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertEquals(maxParts, status.getIdsWritten());
    assertTrue(archiveFile(job).exists());
  }

  @Test
  public void testPartFileNamesSortInPartOrderUpToMaxParts() {
    // The archive adds part files in name order, so the names must sort like the part numbers do.
    final ExportJob job = new ExportJob(ExportScope.of(null, SimplifiedContainerHealthStateForReporting.MISSING),
        ContainerID.valueOf(0), new ExportSizing(0, 1, 1, 1, 1), null);
    final List<String> names = new ArrayList<>();
    for (int part = 1; part <= ExportLimits.MAX_PARTS; part++) {
      names.add(job.partFileName(part));
    }
    final List<String> sorted = new ArrayList<>(names);
    Collections.sort(sorted);
    assertEquals(names, sorted);
    assertEquals(ExportLimits.MAX_PARTS, new HashSet<>(names).size());
  }

  @Test
  public void testStatusReportsStartContainerIdAndProgressWhileRunning() throws Exception {
    final CountDownLatch secondFetch = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    // batchSize 2: the first fetch returns two IDs, the second fetch blocks so the job stays RUNNING.
    when(containerManager.getContainers(eq(ContainerID.valueOf(5)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 5, 6));
    when(containerManager.getContainers(eq(ContainerID.valueOf(7)), anyInt()))
        .thenAnswer(invocation -> {
          secondFetch.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob job = submit(ContainerID.valueOf(5), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertTrue(secondFetch.await(30, TimeUnit.SECONDS));

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.RUNNING, status.getState());
    assertEquals(5, status.getStartContainerID().getId());
    assertEquals(2, status.getIdsWritten());

    release.countDown();
    assertEquals(2, waitForDone(job.getId()).getIdsWritten());
  }

  @Test
  public void testStatusStartContainerIdDefaultsToZero() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(Collections.emptyList());
    final ExportJob job = submit(null, null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertEquals(0, waitForDone(job.getId()).getStartContainerID().getId());
  }

  @Test
  public void testContainerExportStatusOfRunningJob() throws Exception {
    final CountDownLatch listing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          listing.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob job = exportManager.submitJob(
        ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING, 5, 1, 2, null);
    assertTrue(listing.await(30, TimeUnit.SECONDS));

    final GetContainerIdExportStatusResponseProto status = statusOf(job.getId());
    assertEquals(ExecutionState.RUNNING, status.getState());
    assertFalse(isDone(status));
    assertEquals(5, status.getMaxRows());
    assertEquals(1, status.getBatchSize());
    assertEquals(2, status.getPartSize());
    assertFalse(status.hasTarPath());
    assertFalse(status.hasErrorMessage());

    release.countDown();
    waitForDone(job.getId());
  }

  @Test
  public void testSubmitAfterPreviousJobCompletes() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.MISSING, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenReturn(Collections.emptyList());
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(SimplifiedContainerHealthStateForReporting.EMPTY, 10));
    when(containerManager.getContainers(eq(ContainerID.valueOf(11)), anyInt()))
        .thenReturn(Collections.emptyList());

    ExportJob first = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    waitForDone(first.getId());

    ExportJob second = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY);
    assertNotNull(second);
    GetContainerIdExportStatusResponseProto status = waitForDone(second.getId());
    assertFalse(status.hasErrorMessage());
    assertEquals(1, status.getIdsWritten());
  }

  @Test
  public void testFailsWhenLeadershipLostDuringExport() throws Exception {
    AtomicBoolean leader = new AtomicBoolean(true);
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, leader::get);

    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          leader.set(false);
          return infos(SimplifiedContainerHealthStateForReporting.MISSING, 1);
        });

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("lost leadership"));
  }

  @Test
  public void testFailsWhenContainerManagerThrows() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenThrow(new RuntimeException("container listing failed"));

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    assertTrue(status.getErrorMessage().contains("container listing failed"));
    assertFalse(Files.exists(tempDir.toPath().resolve(ExportFileManager.exportJobDirName(job.getId()))));
  }

  @Test
  public void testCancelRunningExportKeepsTheIdsWrittenSoFarInAnArchive() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    // One container per chunk, so the job asks whether it was cancelled between any two containers.
    exportManager.setScanChunkSize(1);
    final CountDownLatch secondFetch = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt())).thenReturn(infos(health, 0));
    when(containerManager.getContainers(eq(ContainerID.valueOf(1)), anyInt())).thenReturn(infos(health, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenAnswer(invocation -> {
          secondFetch.countDown();
          release.await();
          return infos(health, 2);
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(secondFetch.await(30, TimeUnit.SECONDS));

    assertEquals(ExecutionState.RUNNING, exportManager.cancelContainerExport(job.getId().toString()).getState());
    release.countDown();

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.CANCELLED, status.getState());
    assertFalse(status.hasErrorMessage());
    assertEquals(3, status.getIdsWritten());
    assertEquals(archiveFile(job).getAbsolutePath(), status.getTarPath());
    // The name says the archive is partial, which stays true after the job status is lost.
    assertTrue(archiveFile(job).getName().endsWith("_job" + job.getId() + "_partial.tar.gz"));
    assertEquals(Arrays.asList("0", "1", "2"), idsInArchive(archiveFile(job)));
    // The cursor stops at the cancel: the next batch is never listed, and the job directory is gone.
    verify(containerManager, never()).getContainers(eq(ContainerID.valueOf(3)), anyInt());
    assertFalse(Files.exists(tempDir.toPath().resolve(ExportFileManager.exportJobDirName(job.getId()))));
    assertEquals(1, exportManager.getMetrics().getNumExportJobsCancelled());
    assertEquals(0, exportManager.getMetrics().getNumExportJobsSucceeded());
    assertEquals(0, exportManager.getMetrics().getNumExportJobsFailed());

    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt())).thenReturn(Collections.emptyList());
    final ExportJob next = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.EMPTY);
    assertEquals(ExecutionState.SUCCEEDED, waitForDone(next.getId()).getState());
  }

  @Test
  public void testCancelWhenNoIdsRemainDoesNotMakeTheExportPartial() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    final CountDownLatch listing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          listing.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(listing.await(30, TimeUnit.SECONDS));

    exportManager.cancelContainerExport(job.getId().toString());
    release.countDown();

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertFalse(status.hasTarPath());
  }

  @Test
  public void testCancelWhileEveryBatchIsFullStopsAfterTheBatchInHand() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.EMPTY;
    final CountDownLatch fetching = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    // Many matches: every batch is full after one chunk, so the job asks between two batches.
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          fetching.countDown();
          release.await();
          return infos(health, 0, 1);
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(fetching.await(30, TimeUnit.SECONDS));

    exportManager.cancelContainerExport(job.getId().toString());
    release.countDown();

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.CANCELLED, status.getState());
    assertEquals(Arrays.asList("0", "1"), idsInArchive(archiveFile(job)));
    verify(containerManager, never()).getContainers(eq(ContainerID.valueOf(2)), anyInt());
  }

  @Test
  public void testCancelDuringAScanThatFoundNothingCreatesNoArchive() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    exportManager.setScanChunkSize(2);
    final CountDownLatch scanning = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          scanning.countDown();
          release.await();
          return infos(SimplifiedContainerHealthStateForReporting.EMPTY, 0, 1);
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(scanning.await(30, TimeUnit.SECONDS));

    exportManager.cancelContainerExport(job.getId().toString());
    release.countDown();

    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.CANCELLED, status.getState());
    assertEquals(0, status.getIdsWritten());
    assertFalse(status.hasTarPath());
    assertFalse(Files.exists(tempDir.toPath().resolve(ExportFileManager.exportJobDirName(job.getId()))));
  }

  @Test
  public void testCancelAfterMaxRowsIsReachedDoesNotMakeTheExportPartial() throws Exception {
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    final CountDownLatch fetching = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          fetching.countDown();
          release.await();
          // The two requested rows are found, although more containers remain: not cancellable.
          return infos(health, 0, 1);
        });
    final ExportJob job = exportManager.submitJob(ContainerID.valueOf(0), null, health, 2, 0, 0, null);
    assertTrue(fetching.await(30, TimeUnit.SECONDS));

    exportManager.cancelContainerExport(job.getId().toString());
    release.countDown();

    // Both requested rows are written, so the cancel arrived too late to make the export partial.
    final GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertFalse(archiveFile(job).getName().contains("partial"));
    assertEquals(2, status.getIdsWritten());
    assertEquals(Arrays.asList("0", "1"), idsInArchive(archiveFile(job)));
    verify(containerManager, never()).getContainers(eq(ContainerID.valueOf(2)), anyInt());
  }

  @Test
  public void testCancelWhileArchivingLetsTheArchiveFinish() throws Exception {
    final AtomicBoolean allIdsWritten = new AtomicBoolean();
    final CountDownLatch archivingStarted = new CountDownLatch(1);
    final CountDownLatch releaseArchiving = new CountDownLatch(1);
    exportManager.shutdown();
    exportManager = newExportManager(TEST_PART_SIZE, TEST_BATCH_SIZE, TEST_MAX_RETAINED, () -> {
      if (allIdsWritten.get() && Thread.currentThread().getName().endsWith("-ContainerExportWorker")) {
        archivingStarted.countDown();
        try {
          releaseArchiving.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    });
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenReturn(infos(health, 1));
    when(containerManager.getContainers(eq(ContainerID.valueOf(2)), anyInt()))
        .thenAnswer(invocation -> {
          allIdsWritten.set(true);
          return Collections.emptyList();
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(archivingStarted.await(30, TimeUnit.SECONDS));

    // The cancel is ignored and says so, so a client does not tell its user that the job is stopping.
    final GetContainerIdExportStatusResponseProto cancelStatus =
        exportManager.cancelContainerExport(job.getId().toString());
    assertEquals(ExecutionState.RUNNING, cancelStatus.getState());
    assertTrue(cancelStatus.getArchiving());
    releaseArchiving.countDown();

    // Every ID was already listed, so the export is complete and not partial.
    assertEquals(ExecutionState.SUCCEEDED, waitForDone(job.getId()).getState());
    assertTrue(archiveFile(job).exists());
    assertEquals(0, exportManager.getMetrics().getNumExportJobsCancelled());
  }

  @Test
  public void testCancelOfFinishedJobKeepsItsArchive() throws Exception {
    final ExportJob job = exportOneContainer(SimplifiedContainerHealthStateForReporting.MISSING, 7);

    final GetContainerIdExportStatusResponseProto status = exportManager.cancelContainerExport(job.getId().toString());

    assertEquals(ExecutionState.SUCCEEDED, status.getState());
    assertTrue(archiveFile(job).exists());
    assertEquals(0, exportManager.getMetrics().getNumExportJobsCancelled());
  }

  @Test
  public void testRunningExportStatusNamesTheRunningJobAndIsEmptyWhenNoneRuns() throws Exception {
    assertNull(exportManager.getRunningContainerExportStatus());
    final SimplifiedContainerHealthStateForReporting health = SimplifiedContainerHealthStateForReporting.MISSING;
    final CountDownLatch listing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          listing.countDown();
          release.await();
          return Collections.emptyList();
        });
    final ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertTrue(listing.await(30, TimeUnit.SECONDS));

    final GetContainerIdExportStatusResponseProto running = exportManager.getRunningContainerExportStatus();
    assertEquals(job.getId().toString(), running.getJobId());
    assertEquals(ExecutionState.RUNNING, running.getState());
    assertFalse(running.getArchiving());

    release.countDown();
    waitForDone(job.getId());
    assertNull(exportManager.getRunningContainerExportStatus());
  }

  @Test
  public void testCancelOfUnknownJobReturnsNull() {
    assertNull(exportManager.cancelContainerExport(ExportJob.Id.newId().toString()));
  }

  @Test
  public void testShutdownCancelsRunningExport() throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt()))
        .thenAnswer(invocation -> {
          Thread.sleep(60_000);
          return Collections.emptyList();
        });

    ExportJob job = submit(ContainerID.valueOf(0), null, SimplifiedContainerHealthStateForReporting.MISSING);
    assertNotNull(job);

    exportManager.shutdown();
    GetContainerIdExportStatusResponseProto status = waitForDone(job.getId());
    assertEquals(ExecutionState.FAILED, status.getState());
    exportManager = null;
  }
  
  private ExportJob submit(ContainerID start, LifeCycleState lifeCycle,
      SimplifiedContainerHealthStateForReporting health) throws IOException {
    return exportManager.submitJob(start, lifeCycle, health, 0, 0, 0, null);
  }

  private File archiveFile(ExportJob job) {
    return new File(tempDir, job.getFileName());
  }

  private ContainerExportManager newExportManager(int partSize, int batchSize, int maxRetained,
      BooleanSupplier isLeaderReady) throws Exception {
    return newExportManager(partSize, batchSize, maxRetained, ExportLimits.MAX_PARTS, isLeaderReady);
  }

  private ContainerExportManager newExportManager(int partSize, int batchSize, int maxRetained,
      LongSupplier usableSpace) throws Exception {
    return newExportManager(partSize, batchSize, maxRetained, ExportLimits.MAX_PARTS, () -> true, usableSpace);
  }

  private ContainerExportManager newExportManager(int partSize, int batchSize, int maxRetained, int maxParts,
      BooleanSupplier isLeaderReady) throws Exception {
    return newExportManager(partSize, batchSize, maxRetained, maxParts, isLeaderReady, null);
  }

  private ContainerExportManager newExportManager(int partSize, int batchSize, int maxRetained, int maxParts,
      BooleanSupplier isLeaderReady, LongSupplier usableSpace) throws Exception {
    ContainerExportManager manager = new ContainerExportManager(TEST_SCM_ID, containerManager, isLeaderReady,
        new ExportFileManager(tempDir.getAbsolutePath(), usableSpace), new ExportSizing(0, 0, 0, batchSize, partSize),
        maxRetained, maxParts);
    manager.start();
    return manager;
  }

  /** Runs an export that matches exactly one container, so it produces an archive. */
  private ExportJob exportOneContainer(SimplifiedContainerHealthStateForReporting health, long containerId)
      throws Exception {
    when(containerManager.getContainers(eq(ContainerID.valueOf(0)), anyInt())).thenReturn(infos(health, containerId));
    when(containerManager.getContainers(eq(ContainerID.valueOf(containerId + 1)), anyInt()))
        .thenReturn(Collections.emptyList());
    ExportJob job = submit(ContainerID.valueOf(0), null, health);
    assertFalse(waitForDone(job.getId()).hasErrorMessage());
    return job;
  }

  /** The containers a listing call returns, all with the given health state. */
  private static List<ContainerInfo> infos(SimplifiedContainerHealthStateForReporting health, long... values) {
    return Arrays.stream(values).mapToObj(id -> mock(ContainerInfo.class, invocation -> {
      switch (invocation.getMethod().getName()) {
      case "containerID":
        return ContainerID.valueOf(id);
      case "getSimplifiedHealthStateForReporting":
        return health;
      default:
        return null;
      }
    })).collect(Collectors.toList());
  }

  private static boolean isDone(GetContainerIdExportStatusResponseProto status) {
    return status.getState() != ExecutionState.RUNNING;
  }

  private GetContainerIdExportStatusResponseProto statusOf(ExportJob.Id jobId) {
    return exportManager.getContainerExportStatus(jobId.toString());
  }

  private GetContainerIdExportStatusResponseProto waitForDone(ExportJob.Id jobId) throws Exception {
    GenericTestUtils.waitFor(() -> {
      GetContainerIdExportStatusResponseProto status = statusOf(jobId);
      return status != null && isDone(status);
    }, 100, 30_000);
    return statusOf(jobId);
  }

  /** The container IDs in all part files of an archive, in part order. */
  private static List<String> idsInArchive(File archive) throws Exception {
    final Path extractDir = Files.createTempDirectory("export-archive");
    try {
      extractGzTar(archive, extractDir);
      final List<Path> parts;
      try (Stream<Path> stream = Files.list(extractDir)) {
        parts = stream.sorted().toList();
      }
      final List<String> ids = new ArrayList<>();
      for (Path part : parts) {
        for (String line : Files.readAllLines(part)) {
          if (!line.isEmpty() && !line.startsWith("#")) {
            ids.add(line);
          }
        }
      }
      return ids;
    } finally {
      FileUtils.deleteDirectory(extractDir.toFile());
    }
  }

  private static void extractGzTar(File archive, Path extractDir) throws Exception {
    Files.createDirectories(extractDir);
    try (InputStream in = new GZIPInputStream(Files.newInputStream(archive.toPath()));
         ArchiveInputStream<TarArchiveEntry> tarIn = Archiver.untar(in)) {
      TarArchiveEntry entry;
      while ((entry = tarIn.getNextEntry()) != null) {
        Archiver.extractEntry(entry, tarIn, entry.getSize(), extractDir, extractDir.resolve(entry.getName()));
      }
    }
  }
}
