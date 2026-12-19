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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;

/**
 * Finds the files and directories with ':' in their name in FSO buckets, and optionally in LEGACY buckets. Such names
 * are not supported in buckets that use filesystem paths, but may exist from before they were rejected.
 */
public final class ColonPathFinder {

  private ColonPathFinder() {
  }

  /**
   * Returns the buckets to check: the given bucket, or the buckets of the given volume, or of all volumes. Only FSO
   * buckets are returned, and LEGACY buckets if {@code includeLegacy} is set, as ':' is a valid character in the other
   * buckets. Link buckets are not returned when listing buckets, as their source bucket is checked on its own.
   *
   * @param skipped receives a message about each skipped bucket that the user may want to know about
   */
  public static List<OzoneBucket> getBuckets(ObjectStore store, String volumeName, String bucketName,
      boolean includeLegacy, Consumer<String> skipped) throws IOException {
    List<OzoneBucket> result = new ArrayList<>();
    if (!bucketName.isEmpty()) {
      OzoneBucket bucket = store.getVolume(volumeName).getBucket(bucketName);
      if (isChecked(bucket, includeLegacy, skipped)) {
        result.add(bucket);
      } else if (bucket.getBucketLayout() == BucketLayout.OBJECT_STORE) {
        skipped.accept("Skipping OBJECT_STORE bucket " + bucketPath(bucket) + ": ':' is allowed in its key names.");
      }
      return result;
    }
    List<OzoneVolume> volumes = new ArrayList<>();
    if (volumeName.isEmpty()) {
      store.listVolumes(null).forEachRemaining(volumes::add);
    } else {
      volumes.add(store.getVolume(volumeName));
    }
    for (OzoneVolume volume : volumes) {
      for (Iterator<? extends OzoneBucket> it = volume.listBuckets(null); it.hasNext();) {
        OzoneBucket bucket = it.next();
        if (!bucket.isLink() && isChecked(bucket, includeLegacy, skipped)) {
          result.add(bucket);
        }
      }
    }
    return result;
  }

  private static boolean isChecked(OzoneBucket bucket, boolean includeLegacy, Consumer<String> skipped) {
    switch (bucket.getBucketLayout()) {
    case FILE_SYSTEM_OPTIMIZED:
      return true;
    case LEGACY:
      if (!includeLegacy) {
        skipped.accept("Skipping LEGACY bucket " + bucketPath(bucket) + ": use --include-legacy if "
            + "ozone.om.enable.filesystem.paths is enabled in OM.");
      }
      return includeLegacy;
    default:
      return false;
    }
  }

  /**
   * Calls {@code action} with the name of each key under {@code prefix} that contains ':'. In FSO buckets directories
   * are listed too, with a trailing '/'.
   */
  public static void forEachKeyWithColon(OzoneBucket bucket, String prefix, Consumer<String> action)
      throws IOException {
    for (Iterator<? extends OzoneKey> it = bucket.listKeys(prefix); it.hasNext();) {
      String keyName = it.next().getName();
      if (keyName.contains(":")) {
        action.accept(keyName);
      }
    }
  }

  /**
   * Calls {@code action} once with each path under {@code prefix} that ends with a file or directory name containing
   * ':', directories with a trailing '/'. A directory is reported before the paths below it.
   */
  public static void forEachColonPath(OzoneBucket bucket, String prefix, Consumer<String> action)
      throws IOException {
    Set<String> directories = new HashSet<>();
    forEachKeyWithColon(bucket, prefix, keyName -> {
      for (String path : colonPaths(keyName)) {
        if (!path.endsWith("/") || directories.add(path)) {
          action.accept(path);
        }
      }
    });
  }

  /**
   * Returns the paths in {@code keyName} that end with a file or directory name containing ':', the shortest first.
   * Directory paths end with '/'. For example, for {@code a:b/c/d:e} it returns {@code a:b/} and {@code a:b/c/d:e}.
   */
  public static List<String> colonPaths(String keyName) {
    List<String> result = new ArrayList<>();
    boolean directoryKey = keyName.endsWith("/");
    String[] names = keyName.split("/");
    StringBuilder path = new StringBuilder();
    for (int i = 0; i < names.length; i++) {
      path.append(names[i]);
      if (i < names.length - 1 || directoryKey) {
        path.append('/');
      }
      if (names[i].contains(":")) {
        result.add(path.toString());
      }
    }
    return result;
  }

  /** Returns the path in the format of the Ozone shell, like {@code /vol/bucket/dir/file}. */
  public static String display(OzoneBucket bucket, String path) {
    return bucketPath(bucket) + "/" + path;
  }

  private static String bucketPath(OzoneBucket bucket) {
    return "/" + bucket.getVolumeName() + "/" + bucket.getName();
  }
}
