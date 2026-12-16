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

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.cli.AbstractSubcommand;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto.ExecutionState;
import org.apache.hadoop.hdds.scm.cli.ScmOption;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.container.export.ExportLimits;
import picocli.CommandLine;

/**
 * Command to export container IDs to a TAR file on the SCM leader.
 * The export is best-effort, not a point-in-time snapshot: containers are read in batches while SCM keeps
 * running, so a container whose lifecycle or health state changes during the export may or may not be included.
 * Health filters use Replication Manager's last-known health state and may be stale if it has not evaluated a
 * container yet.
 */
@CommandLine.Command(
    name = "export",
    description = {"Export container IDs matching filters to a TAR on the SCM leader."
          + "The export is best-effort, not a point-in-time snapshot: a container whose lifecycle or health state "
          + "changes while it runs may or may not be included. Part files and the TAR are written on the SCM leader's "
          + "DB volume. The export is refused, or fails, if less than " + (ExportLimits.MIN_FREE_SPACE_BYTES >> 30) 
          + " GiB of that volume would stay free."},
    subcommands = {
        ExportContainerStatus.class,
        ExportContainerCancel.class
    })
public class ExportContainerIDs extends AbstractSubcommand implements Callable<Void> {

  @CommandLine.Mixin
  private ScmOption scmOption;

  @CommandLine.Option(
      names = {"--lifecycle-state"},
      description = "Only export containers in this lifecycle state. Candidates: ${COMPLETION-CANDIDATES}")
  private HddsProtos.LifeCycleState lifeCycleState;

  @CommandLine.Option(
      names = {"--health-state"},
      description = "Only export containers in this health state, as last evaluated by Replication Manager "
          + "(may be stale). Candidates: ${COMPLETION-CANDIDATES}")
  private SimplifiedContainerHealthStateForReporting healthState;

  @CommandLine.Option(
      names = {"--start"},
      description = "Container ID to start from, inclusive (default: 0)")
  private long startId;

  @CommandLine.Option(
      names = {"--count"},
      description = "Maximum number of container IDs to export (default: all matching containers)")
  private long count;

  @CommandLine.Option(
      names = {"--batch-size"},
      description = "Container IDs fetched per SCM read, up to " + ExportLimits.MAX_BATCH_SIZE
          + " (default: the SCM's setting)")
  private int batchSize;

  @CommandLine.Option(
      names = {"--part-size"},
      description = "Container IDs written per part file, up to " + ExportLimits.MAX_PART_SIZE
          + " (default: the SCM's setting)")
  private int partSize;

  @CommandLine.Option(
      names = {"--request-id"},
      description = "Identifies this export request. Running the command again with the same ID returns the job "
          + "already started instead of starting another. If the other options differ, SCM rejects the request. "
          + "This only works while the same SCM still holds the job: after a restart, leader change or eviction, "
          + "the same ID starts a new export (default: a new UUID)")
  private String requestId;

  @CommandLine.Option(
      names = {"-n", "--watch"},
      description = "Poll the export status every N seconds until the job finishes. "
          + "Exits with an error if the job fails or is cancelled (a cancelled job keeps a partial TAR).")
  private Long watchIntervalSec;

  @Override
  public Void call() throws Exception {
    validateOptions();
    printNotes();

    final String id = requestId == null || requestId.isEmpty() ? UUID.randomUUID().toString() : requestId;
    try (ScmClient client = scmOption.createScmClient()) {
      err().printf("Request ID: %s. Run again with --request-id %s to get this export back instead of starting "
          + "another one.%n", id, id);
      final String jobId = client.submitContainerIdExport(
          ContainerID.valueOf(startId), lifeCycleState, healthState, count, batchSize, partSize, id);
      out().printf("Submitted container ID export job: %s%n", jobId);
      out().printf("Check status with: ozone debug scm container export status --job-id %s%n", jobId);
      out().println("The job is tracked only in the memory of the SCM leader that runs it. If leadership changes or "
          + "that SCM restarts, the job ID can no longer be queried, but a finished TAR stays in the export "
          + "directory of the SCM that wrote it. Submit again only if it is not there.");

      if (watchIntervalSec != null) {
        watch(client, jobId);
      }
    }
    return null;
  }

  private void watch(ScmClient client, String jobId) throws IOException, InterruptedException {
    GetContainerIdExportStatusResponseProto status = client.getContainerIdExportStatus(jobId);
    printProgress(status);
    while (status.getState() == ExecutionState.RUNNING) {
      TimeUnit.SECONDS.sleep(watchIntervalSec);
      status = client.getContainerIdExportStatus(jobId);
      printProgress(status);
    }
    if (status.getState() == ExecutionState.FAILED) {
      throw new IOException("Container ID export job " + jobId + " failed: " + status.getErrorMessage());
    }
    ExportContainerStatus.printStatus(out(), status);
    if (status.getState() == ExecutionState.CANCELLED) {
      throw new IOException("Container ID export job " + jobId + " was cancelled, so the export is partial");
    }
  }

  private void printProgress(GetContainerIdExportStatusResponseProto status) {
    err().printf("[export %s] %s: %,d container IDs written (elapsed %,d ms)%n",
        status.getJobId(), status.getState(), status.getIdsWritten(), status.getElapsedMs());
  }

  private void printNotes() {
    if (healthState != null) {
      err().println("Note: --health-state reflects Replication Manager's last-known health and may be stale.");
    }
    if (healthState != null && lifeCycleState == null) {
      err().println("Note: a health-only export scans all containers (there is no health index). "
          + "Prefer adding --lifecycle-state when possible. On a large cluster this can take long and load SCM even"
          + "if few containers match.");
    }
    if (count > 0 && partSize > 0 && (count + partSize - 1) / partSize > ExportLimits.MAX_PARTS) {
      err().printf("Warning: --count %,d with --part-size %,d needs more than %d part files, which is the limit. "
          + "The export fails once it reaches the limit, unless fewer containers match. "
          + "Raise --part-size or lower --count.%n", count, partSize, ExportLimits.MAX_PARTS);
    }
  }

  private void validateOptions() {
    if (healthState == null && lifeCycleState == null) {
      throw parameterError("At least one of --health-state or --lifecycle-state is required.");
    }
    if (startId < 0) {
      throw parameterError("--start must be greater than or equal to 0.");
    }
    if (count < 0) {
      throw parameterError("--count must be greater than or equal to 0.");
    }
    if (batchSize < 0 || batchSize > ExportLimits.MAX_BATCH_SIZE) {
      throw parameterError("--batch-size must be between 0 and " + ExportLimits.MAX_BATCH_SIZE
          + " (0 uses the SCM's setting).");
    }
    if (partSize < 0 || partSize > ExportLimits.MAX_PART_SIZE) {
      throw parameterError("--part-size must be between 0 and " + ExportLimits.MAX_PART_SIZE
          + " (0 uses the SCM's setting).");
    }
    if (watchIntervalSec != null && watchIntervalSec <= 0) {
      throw parameterError("--watch interval must be greater than 0.");
    }
  }

  private CommandLine.ParameterException parameterError(String message) {
    return new CommandLine.ParameterException(spec().commandLine(), message);
  }
}
