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

package org.apache.hadoop.ozone.debug;

import java.io.IOException;
import org.apache.hadoop.hdds.cli.DebugSubcommand;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientException;
import org.apache.hadoop.ozone.shell.Handler;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.apache.hadoop.ozone.shell.Shell;
import org.kohsuke.MetaInfServices;
import picocli.CommandLine;

/**
 * Lists the files and directories with ':' in their name in FSO buckets, and optionally in LEGACY buckets.
 */
@CommandLine.Command(
    name = "find-colon-paths",
    description = "List the files and directories with ':' in their name in FSO buckets, and in LEGACY buckets with "
        + "--include-legacy. Such names are not supported in buckets that use filesystem paths. Rename them with "
        + "'ozone repair om fix-colon-paths', or rename or delete them with 'ozone sh key rename' or "
        + "'ozone sh key delete'. Directories are listed with a trailing '/', paths below them are not listed "
        + "unless their own name contains ':'.")
@MetaInfServices(DebugSubcommand.class)
public class FindColonPaths extends Handler implements DebugSubcommand {

  @CommandLine.Parameters(arity = "1", description = Shell.OZONE_URI_DESCRIPTION
      + " Use '/' to check all volumes. A key prefix after the bucket limits the check to the keys under it.")
  private String uri;

  @CommandLine.Option(names = "--include-legacy",
      description = "Check LEGACY buckets too. Use it if ozone.om.enable.filesystem.paths is enabled in OM.")
  private boolean includeLegacy;

  @Override
  protected OzoneAddress getAddress() throws OzoneClientException {
    return new OzoneAddress(uri);
  }

  @Override
  protected void execute(OzoneClient client, OzoneAddress address) throws IOException {
    for (OzoneBucket bucket : ColonPathFinder.getBuckets(client.getObjectStore(), address.getVolumeName(),
        address.getBucketName(), includeLegacy, err()::println)) {
      ColonPathFinder.forEachColonPath(bucket, address.getKeyName(),
          path -> out().println(ColonPathFinder.display(bucket, path)));
    }
  }
}
