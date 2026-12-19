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

import java.util.concurrent.Callable;
import org.apache.hadoop.hdds.cli.AbstractSubcommand;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetContainerIdExportStatusResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmOption;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import picocli.CommandLine;

/**
 * Command to cancel a container ID export job on the SCM leader.
 */
@CommandLine.Command(
    name = "cancel",
    description = {"Cancel a container ID export job on the SCM leader. Without --job-id, cancels the running one "
          + "(only one export runs at a time). The SCM stops listing containers at its next check and keeps the "
          + "container IDs written so far in a TAR on the SCM leader, like a finished export. "
          + "A job that already finished is left as it is."})
public class ExportContainerCancel extends AbstractSubcommand implements Callable<Void> {

  @CommandLine.Mixin
  private ScmOption scmOption;

  @CommandLine.Option(
      names = {"--job-id"},
      description = "Export job ID returned by the export command (default: the running job)",
      required = false)
  private String jobId;

  @Override
  public Void call() throws Exception {
    try (ScmClient client = scmOption.createScmClient()) {
      final GetContainerIdExportStatusResponseProto status = client.cancelContainerIdExport(jobId);
      final String id = status.getJobId();
      switch (status.getState()) {
      case RUNNING:
        out().printf("Cancel requested for container ID export job %s. The job stops shortly and keeps the IDs "
            + "written so far. Check with: ozone debug scm container export status --job-id %s%n", id, id);
        break;
      case CANCELLED:
        out().printf("Container ID export job %s is cancelled.%n", id);
        ExportContainerStatus.printStatus(out(), status);
        break;
      default:
        out().printf("Container ID export job %s already finished (%s); nothing to cancel.%n", id,
            status.getState());
        break;
      }
    }
    return null;
  }
}
