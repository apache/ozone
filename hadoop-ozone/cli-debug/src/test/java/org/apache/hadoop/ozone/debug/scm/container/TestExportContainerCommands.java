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

package org.apache.hadoop.ozone.debug.scm.container;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto.ExecutionState;
import org.apache.hadoop.hdds.scm.cli.ContainerOperationClient;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.container.export.ExportLimits;
import org.apache.hadoop.hdds.scm.ha.NonRetriableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import picocli.CommandLine;

/**
 * Tests for the {@code ozone debug scm container export} and {@code export status} commands. The SCM client is
 * replaced, so these check what the commands send to SCM and what they print.
 */
class TestExportContainerCommands {

  private static final String SCM = "localhost:9860";
  private static final SimplifiedContainerHealthStateForReporting MISSING =
      SimplifiedContainerHealthStateForReporting.MISSING;

  private final ByteArrayOutputStream outContent = new ByteArrayOutputStream();
  private final ByteArrayOutputStream errContent = new ByteArrayOutputStream();
  private PrintStream originalOut;
  private PrintStream originalErr;

  @BeforeEach
  void captureOutput() {
    originalOut = System.out;
    originalErr = System.err;
    System.setOut(new PrintStream(outContent, true));
    System.setErr(new PrintStream(errContent, true));
  }

  @AfterEach
  void restoreOutput() {
    System.setOut(originalOut);
    System.setErr(originalErr);
  }

  @Test
  void testSubmitSendsAllOptionsToScm() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"),
        "--scm", SCM, "--lifecycle-state", "CLOSED", "--health-state", "MISSING", "--start", "7", "--count", "100",
        "--batch-size", "20", "--part-size", "30", "--request-id", "req-1");

    assertEquals(0, result.exitCode, err());
    verify(result.client()).submitContainerIdExport(
        ContainerID.valueOf(7), HddsProtos.LifeCycleState.CLOSED, MISSING, 100, 20, 30, "req-1");
    assertContains(out(), "Submitted container ID export job: job-1");
    assertContains(out(), "ozone debug scm container export status --job-id job-1");
    // Without --watch the command returns right after submitting.
    verify(result.client(), never()).getContainerIdExportStatus(any());
  }

  @Test
  void testUnsetOptionsAreLeftToTheScm() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"), "--scm", SCM, "--lifecycle-state", "OPEN");

    assertEquals(0, result.exitCode, err());
    verify(result.client()).submitContainerIdExport(
        eq(ContainerID.valueOf(0)), eq(HddsProtos.LifeCycleState.OPEN), isNull(), eq(0L), eq(0), eq(0), any());
    assertFalse(err().contains("part files"), err());
  }

  @Test
  void testWarnsWhenCountAndPartSizeNeedTooManyParts() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"),
        "--scm", SCM, "--lifecycle-state", "OPEN", "--count", "9991", "--part-size", "10");

    // The export may still succeed if fewer containers match, so it is submitted anyway.
    assertEquals(0, result.exitCode, err());
    assertContains(err(), "needs more than 999 part files");
    verify(result.client()).submitContainerIdExport(any(), any(), any(), eq(9991L), anyInt(), eq(10), any());
  }

  @Test
  void testNoPartWarningWhenTheLimitIsNotExceeded() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"),
        "--scm", SCM, "--lifecycle-state", "OPEN", "--count", "9990", "--part-size", "10");

    assertEquals(0, result.exitCode, err());
    assertFalse(err().contains("part files"), err());
  }

  @Test
  void testRequestIdIsGeneratedAndShownWhenNotGiven() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"), "--scm", SCM, "--lifecycle-state", "OPEN");

    final ArgumentCaptor<String> requestId = ArgumentCaptor.forClass(String.class);
    verify(result.client()).submitContainerIdExport(
        any(), any(), any(), anyLong(), anyInt(), anyInt(), requestId.capture());
    // A valid UUID, and printed before the submit so a user can reuse it if the reply is lost.
    assertEquals(requestId.getValue(), UUID.fromString(requestId.getValue()).toString());
    assertContains(err(), "Request ID: " + requestId.getValue());
  }

  @Test
  void testHealthOnlyExportWarnsAboutAFullScan() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"), "--scm", SCM, "--health-state", "EMPTY");

    assertEquals(0, result.exitCode, err());
    assertContains(err(), "may be stale");
    assertContains(err(), "scans all containers");
  }

  @Test
  void testAFilterIsRequired() throws Exception {
    final Result result = run(client -> stubSubmit(client, "job-1"), "--scm", SCM);

    assertNotEquals(0, result.exitCode);
    assertContains(err(), "At least one of --health-state or --lifecycle-state is required");
    assertTrue(result.clients.isEmpty(), "no SCM client should be created for an invalid request");
  }

  @Test
  void testInvalidOptionsAreRejectedBeforeContactingScm() throws Exception {
    final String[][] invalid = {
        {"--start", "-1"},
        {"--count", "-1"},
        {"--batch-size", "-1"},
        {"--batch-size", String.valueOf(ExportLimits.MAX_BATCH_SIZE + 1)},
        {"--part-size", "-1"},
        {"--part-size", String.valueOf(ExportLimits.MAX_PART_SIZE + 1)},
        {"--watch", "0"},
    };
    for (String[] option : invalid) {
      outContent.reset();
      errContent.reset();
      final Result result = run(client -> stubSubmit(client, "job-1"),
          "--scm", SCM, "--lifecycle-state", "OPEN", option[0], option[1]);

      assertNotEquals(0, result.exitCode, option[0] + " " + option[1]);
      assertContains(err(), option[0]);
      assertTrue(result.clients.isEmpty(), option[0] + " " + option[1] + " reached SCM");
    }
  }

  @Test
  void testWatchPollsUntilTheJobSucceeds() throws Exception {
    final Result result = run(client -> {
      stubSubmit(client, "job-1");
      when(client.getContainerIdExportStatus("job-1")).thenReturn(
          status("job-1", ExecutionState.RUNNING).setIdsWritten(5).build(),
          status("job-1", ExecutionState.SUCCEEDED).setIdsWritten(12)
              .setTarPath("/data/exports/job-1.tar.gz").setScmNodeId("scm1").build());
    }, "--scm", SCM, "--health-state", "MISSING", "--watch", "1");

    assertEquals(0, result.exitCode, err());
    verify(result.client(), times(2)).getContainerIdExportStatus("job-1");
    assertContains(err(), "RUNNING");
    assertContains(out(), "state=SUCCEEDED");
    assertContains(out(), "idsWritten=12");
    assertContains(out(), "tarPath=/data/exports/job-1.tar.gz");
    assertContains(out(), "scmNodeId=scm1");
  }

  @Test
  void testWatchFailsTheCommandWhenTheJobFails() throws Exception {
    final Result result = run(client -> {
      stubSubmit(client, "job-1");
      when(client.getContainerIdExportStatus("job-1")).thenReturn(
          status("job-1", ExecutionState.FAILED).setErrorMessage("SCM lost leadership").build());
    }, "--scm", SCM, "--health-state", "MISSING", "--watch", "1");

    assertNotEquals(0, result.exitCode);
    assertContains(err(), "job-1 failed: SCM lost leadership");
    verify(result.client(), times(1)).getContainerIdExportStatus("job-1");
  }

  @Test
  void testStatusPrintsTheDetailsOfASucceededJob() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("job-1")).thenReturn(
        status("job-1", ExecutionState.SUCCEEDED)
            .setLifecycleState(HddsProtos.LifeCycleState.OPEN)
            .setHealthState("MISSING")
            .setStartContainerID(HddsProtos.ContainerID.newBuilder().setId(5))
            .setMaxRows(5000).setBatchSize(2).setPartSize(3)
            .setIdsWritten(4).setElapsedMs(1234)
            .setScmHostname("scm1.example.com").setScmNodeId("scm1")
            .setTarPath("/data/exports/job-1.tar.gz").build()),
        "status", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    final String out = out();
    for (String line : new String[] {"jobId=job-1", "state=SUCCEEDED", "lifecycleState=OPEN", "healthState=MISSING",
        "startContainerId=5", "maxRows=5000", "batchSize=2", "partSize=3", "idsWritten=4", "elapsedMs=1234",
        "scmHostname=scm1.example.com", "scmNodeId=scm1", "tarPath=/data/exports/job-1.tar.gz"}) {
      assertContains(out, line + System.lineSeparator());
    }
  }

  @Test
  void testStatusOfAJobWithNoMatchesSaysThereIsNoTar() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("job-1")).thenReturn(
        status("job-1", ExecutionState.SUCCEEDED).setIdsWritten(0).build()),
        "status", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "No TAR file was created");
    assertFalse(out().contains("tarPath="), out());
  }

  @Test
  void testStatusOfAFailedJobShowsTheError() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("job-1")).thenReturn(
        status("job-1", ExecutionState.FAILED).setErrorMessage("SCM lost leadership").build()),
        "status", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "state=FAILED");
    assertContains(out(), "errorMessage=SCM lost leadership");
  }

  @Test
  void testStatusOfAnUnknownJobFails() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("gone")).thenThrow(
        new NonRetriableException("Container ID export job not found: gone")),
        "status", "--scm", SCM, "--job-id", "gone");

    assertNotEquals(0, result.exitCode);
    assertContains(err(), "Container ID export job not found: gone");
  }

  @Test
  void testStatusWithoutJobIdShowsTheRunningJob() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("")).thenReturn(
        status("job-7", ExecutionState.RUNNING).build()), "status", "--scm", SCM);

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "jobId=job-7");
    assertContains(out(), "state=RUNNING");
  }

  @Test
  void testWatchFailsTheCommandWhenTheJobIsCancelled() throws Exception {
    final Result result = run(client -> {
      stubSubmit(client, "job-1");
      when(client.getContainerIdExportStatus("job-1")).thenReturn(status("job-1", ExecutionState.CANCELLED)
          .setIdsWritten(5).setTarPath("/data/exports/job-1.tar.gz").build());
    }, "--scm", SCM, "--health-state", "MISSING", "--watch", "1");

    assertNotEquals(0, result.exitCode);
    assertContains(err(), "job-1 was cancelled, so the export is partial");
    assertContains(out(), "state=CANCELLED");
  }

  @Test
  void testCancelOfACancelledJobShowsThePartialTar() throws Exception {
    final Result result = run(client -> when(client.cancelContainerIdExport("job-1")).thenReturn(
        status("job-1", ExecutionState.CANCELLED).setIdsWritten(5).setTarPath("/data/exports/job-1.tar.gz").build()),
        "cancel", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "tarPath=/data/exports/job-1.tar.gz");
    assertContains(out(), "the export is partial");
  }

  @Test
  void testCancelWithoutJobIdLooksUpTheRunningJobAndCancelsItByID() throws Exception {
    final Result result = run(client -> {
      when(client.getContainerIdExportStatus("")).thenReturn(status("job-7", ExecutionState.RUNNING).build());
      when(client.cancelContainerIdExport("job-7")).thenReturn(status("job-7", ExecutionState.RUNNING).build());
    }, "cancel", "--scm", SCM);

    assertEquals(0, result.exitCode, err());
    // The cancel RPC always names the job, so a retried request cannot reach another export.
    verify(result.client()).cancelContainerIdExport("job-7");
    verify(result.client(), never()).cancelContainerIdExport(isNull());
    assertContains(out(), "Cancelling the running container ID export job job-7");
    assertContains(out(), "--job-id job-7");
  }

  @Test
  void testCancelWithoutJobIdFailsWhenNoExportIsRunning() throws Exception {
    final Result result = run(client -> when(client.getContainerIdExportStatus("")).thenThrow(
        new NonRetriableException("No container ID export is running on this SCM")),
        "cancel", "--scm", SCM);

    assertNotEquals(0, result.exitCode);
    assertContains(err(), "No container ID export is running");
    verify(result.client(), never()).cancelContainerIdExport(any());
  }

  @Test
  void testCancelOfAJobThatIsArchivingSaysTheCancelHasNoEffect() throws Exception {
    final Result result = run(client -> when(client.cancelContainerIdExport("job-1")).thenReturn(
        status("job-1", ExecutionState.RUNNING).setArchiving(true).build()),
        "cancel", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "writing its TAR, so the cancel has no effect");
    assertFalse(out().contains("Cancel requested"), out());
  }

  @Test
  void testCancelOfAFinishedJobSaysThereIsNothingToCancel() throws Exception {
    final Result result = run(client -> when(client.cancelContainerIdExport("job-1")).thenReturn(
        status("job-1", ExecutionState.SUCCEEDED).build()),
        "cancel", "--scm", SCM, "--job-id", "job-1");

    assertEquals(0, result.exitCode, err());
    assertContains(out(), "already finished (SUCCEEDED); nothing to cancel");
  }

  private static void stubSubmit(ContainerOperationClient client, String jobId) throws Exception {
    when(client.submitContainerIdExport(any(), any(), any(), anyLong(), anyInt(), anyInt(), any()))
        .thenReturn(jobId);
  }

  private static GetContainerIdExportStatusResponseProto.Builder status(String jobId, ExecutionState state) {
    return GetContainerIdExportStatusResponseProto.newBuilder().setJobId(jobId).setState(state);
  }

  /** Runs {@code ozone debug scm container export <args>} with every SCM client it creates set up by {@code stubs}. */
  private Result run(Stubs stubs, String... args) throws Exception {
    try (MockedConstruction<ContainerOperationClient> constructed = mockConstruction(
        ContainerOperationClient.class, (client, context) -> stubs.apply(client))) {
      final int exitCode = new CommandLine(new ExportContainerIDs()).execute(args);
      // Copied here: the list Mockito returns is emptied when the construction mock is closed.
      return new Result(exitCode, new ArrayList<>(constructed.constructed()), out(), err());
    }
  }

  private String out() {
    return outContent.toString(StandardCharsets.UTF_8);
  }

  private String err() {
    return errContent.toString(StandardCharsets.UTF_8);
  }

  private static void assertContains(String actual, String expected) {
    assertTrue(actual.contains(expected), "Expected <" + expected + "> in:" + System.lineSeparator() + actual);
  }

  /** Sets up the behaviour of a mocked SCM client. */
  private interface Stubs {
    void apply(ContainerOperationClient client) throws Exception;
  }

  /** Exit code of a command, and the SCM clients it created. */
  private static final class Result {
    private final int exitCode;
    private final List<ContainerOperationClient> clients;
    private final String output;

    private Result(int exitCode, List<ContainerOperationClient> clients, String out, String err) {
      this.exitCode = exitCode;
      this.clients = clients;
      this.output = "stdout:" + System.lineSeparator() + out + "stderr:" + System.lineSeparator() + err;
    }

    private ContainerOperationClient client() {
      assertEquals(1, clients.size(), "expected exactly one SCM client. " + output);
      return clients.get(0);
    }
  }
}
