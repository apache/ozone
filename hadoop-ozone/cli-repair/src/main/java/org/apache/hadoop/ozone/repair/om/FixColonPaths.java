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

package org.apache.hadoop.ozone.repair.om;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.debug.ColonPathFinder;
import org.apache.hadoop.ozone.repair.RepairTool;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.apache.hadoop.ozone.shell.Shell;
import picocli.CommandLine;

/**
 * Renames the files and directories with ':' in their name in FSO buckets, and optionally in LEGACY buckets, replacing
 * ':' with a given character.
 */
@CommandLine.Command(
    name = "fix-colon-paths",
    description = "Rename the files and directories with ':' in their name in FSO buckets, and in LEGACY buckets with "
        + "--include-legacy, replacing ':' with the given character. Such names are not supported in buckets that "
        + "use filesystem paths. A path is skipped, with everything below it, if its new name already exists. "
        + "Requires running OM.")
public class FixColonPaths extends RepairTool {

  @CommandLine.Parameters(arity = "1", description = Shell.OZONE_URI_DESCRIPTION
      + " Use '/' to fix all volumes. A key prefix after the bucket limits the fix to the keys under it. A directory"
      + " with ':' above the key prefix is not renamed, so the paths below it are skipped.")
  private String uri;

  @CommandLine.Option(names = "--replace-with", required = true,
      description = "The character to replace ':' with. It cannot be '/' or ':'.")
  private char replacement;

  @CommandLine.Option(names = "--include-legacy",
      description = "Fix LEGACY buckets too. Use it if ozone.om.enable.filesystem.paths is enabled in OM.")
  private boolean includeLegacy;

  private int failures;

  @Override
  protected void execute() throws Exception {
    if (replacement == '/' || replacement == ':') {
      throw new CommandLine.ParameterException(spec().commandLine(), "--replace-with cannot be '" + replacement + "'");
    }
    OzoneAddress address = new OzoneAddress(uri);
    try (OzoneClient client = address.createClient(getOzoneConf())) {
      for (OzoneBucket bucket : ColonPathFinder.getBuckets(client.getObjectStore(), address.getVolumeName(),
          address.getBucketName(), includeLegacy, msg -> info("%s", msg))) {
        fixBucket(bucket, address.getKeyName());
      }
    }
    if (failures > 0) {
      fatal("%d path(s) could not be renamed, see the errors above.", failures);
    }
  }

  /**
   * Renames the paths with ':' in a name, the shortest first, so that a path is renamed after its parent directory.
   * In FSO buckets a directory is renamed with everything below it. In LEGACY buckets directories are only prefixes
   * of key names, so each key is renamed, replacing ':' in all names of its path at once.
   * A directory with ':' above {@code prefix} is not renamed, as it contains more than the keys under the prefix, so it
   * is skipped with everything below it.
   */
  private void fixBucket(OzoneBucket bucket, String prefix) throws IOException {
    String prefixName = stripSlash(prefix);
    String prefixParent = prefixName.substring(0, prefixName.lastIndexOf('/') + 1);
    boolean fso = bucket.getBucketLayout().isFileSystemOptimized();
    Set<String> paths = new LinkedHashSet<>();
    List<String> keysWithColon = new ArrayList<>();
    ColonPathFinder.forEachKeyWithColon(bucket, prefix, keyName -> {
      paths.addAll(ColonPathFinder.colonPaths(keyName));
      if (!fso) {
        keysWithColon.add(keyName);
      }
    });
    List<String> sortedPaths = new ArrayList<>(paths);
    sortedPaths.sort(Comparator.comparingInt(FixColonPaths::depth));

    Set<String> skipped = new HashSet<>();
    Set<String> newPaths = new HashSet<>();
    for (String path : sortedPaths) {
      String skippedParent = findSkipped(skipped, path);
      String newPath = path.replace(':', replacement);
      String reason = null;
      if (skippedParent != null) {
        reason = ColonPathFinder.display(bucket, skippedParent) + " was not renamed";
      } else if (path.length() <= prefixParent.length()) {
        reason = "it is above the key prefix " + ColonPathFinder.display(bucket, prefix)
            + ", rename it first or use a shorter key prefix";
      } else if (!newPaths.add(stripSlash(newPath)) || exists(bucket, newPath)) {
        reason = ColonPathFinder.display(bucket, newPath) + " already exists";
      } else {
        String currentPath = parent(path).replace(':', replacement) + path.substring(parent(path).length());
        info("Renaming %s to %s", ColonPathFinder.display(bucket, currentPath),
            ColonPathFinder.display(bucket, newPath));
        if (fso && !isDryRun()) {
          try {
            bucket.renameKey(stripSlash(currentPath), stripSlash(newPath));
          } catch (IOException e) {
            reason = e.getMessage();
          }
        }
      }
      if (reason != null) {
        error("Skipped %s: %s", ColonPathFinder.display(bucket, path), reason);
        failures++;
        skipped.add(path);
      }
    }

    if (!fso && !isDryRun()) {
      for (String keyName : keysWithColon) {
        if (findSkipped(skipped, keyName) == null) {
          try {
            bucket.renameKey(keyName, keyName.replace(':', replacement));
          } catch (IOException e) {
            error("Failed to rename %s: %s", ColonPathFinder.display(bucket, keyName), e.getMessage());
            failures++;
          }
        }
      }
    }
  }

  /** Returns the skipped path that is {@code path} or a directory above it, or null if there is none. */
  private static String findSkipped(Set<String> skipped, String path) {
    for (String s : skipped) {
      if (s.endsWith("/") ? path.startsWith(s) : path.equals(s)) {
        return s;
      }
    }
    return null;
  }

  /** Whether a file or directory exists at {@code path}, or a key below it. */
  private static boolean exists(OzoneBucket bucket, String path) throws IOException {
    String name = stripSlash(path);
    for (Iterator<? extends OzoneKey> it = bucket.listKeys(name); it.hasNext();) {
      String keyName = it.next().getName();
      if (keyName.equals(name) || keyName.startsWith(name + "/")) {
        return true;
      }
    }
    return false;
  }

  private static int depth(String path) {
    return stripSlash(path).split("/").length;
  }

  private static String parent(String path) {
    String name = stripSlash(path);
    return name.substring(0, name.lastIndexOf('/') + 1);
  }

  private static String stripSlash(String path) {
    return path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
  }
}
