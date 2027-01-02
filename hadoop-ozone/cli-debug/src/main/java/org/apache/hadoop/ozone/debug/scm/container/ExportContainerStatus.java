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

import java.io.PrintStream;
import java.util.concurrent.Callable;
import org.apache.hadoop.hdds.cli.AbstractSubcommand;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto.ExecutionState;
import org.apache.hadoop.hdds.scm.cli.ScmOption;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import picocli.CommandLine;

/**
 * Command to check status of a container ID export job on the SCM leader.
 */
@CommandLine.Command(
    name = "status",
    description = {"Get status of a container ID export job on the SCM leader.",
        "Exits 0 whenever the status could be read, including for a failed job: check the state line. "
          + "(export --watch exits with an error if the job fails.)"})
public class ExportContainerStatus extends AbstractSubcommand implements Callable<Void> {

  @CommandLine.Mixin
  private ScmOption scmOption;

  @CommandLine.Option(
      names = {"--job-id"},
      description = "Export job ID returned by the export command (default: the running job)")
  private String jobId;

  @Override
  public Void call() throws Exception {
    try (ScmClient client = scmOption.createScmClient()) {
      printStatus(out(), client.getContainerIdExportStatus(jobId == null ? "" : jobId));
    }
    return null;
  }

  static void printStatus(PrintStream out, GetContainerIdExportStatusResponseProto status) {
    out.printf("jobId=%s%n", status.getJobId());
    out.printf("state=%s%n", status.getState());
    if (status.getArchiving()) {
      out.println("archiving=true");
    }
    if (status.hasLifecycleState()) {
      out.printf("lifecycleState=%s%n", status.getLifecycleState());
    }
    if (status.hasHealthState()) {
      out.printf("healthState=%s%n", status.getHealthState());
    }
    if (status.hasStartContainerID()) {
      out.printf("startContainerId=%d%n", status.getStartContainerID().getId());
    }
    if (status.getMaxRows() > 0) {
      out.printf("maxRows=%d%n", status.getMaxRows());
    }
    out.printf("batchSize=%d%n", status.getBatchSize());
    out.printf("partSize=%d%n", status.getPartSize());
    out.printf("idsWritten=%d%n", status.getIdsWritten());
    out.printf("elapsedMs=%d%n", status.getElapsedMs());
    if (status.hasScmHostname()) {
      out.printf("scmHostname=%s%n", status.getScmHostname());
    }
    if (status.hasScmNodeId()) {
      out.printf("scmNodeId=%s%n", status.getScmNodeId());
    }
    if (status.hasTarPath()) {
      out.printf("tarPath=%s%n", status.getTarPath());
      out.println("The TAR file is on the SCM leader that ran the export. SCM removes the oldest export archives "
          + "on its own.");
    } else if (status.getState() == ExecutionState.SUCCEEDED) {
      out.println("No TAR file was created because no container matched.");
    } else if (status.getState() == ExecutionState.CANCELLED) {
      out.println("No TAR file was created because the job was cancelled before any container ID was written.");
    }
    if (status.getState() == ExecutionState.CANCELLED) {
      out.println("The job was cancelled, so the export is partial: it holds only the container IDs written before "
          + "the cancel.");
    }
    if (status.hasErrorMessage()) {
      out.printf("errorMessage=%s%n", status.getErrorMessage());
    }
  }
}
