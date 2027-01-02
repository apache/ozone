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

/**
 * Shared limits and defaults for container ID export.
 *
 * <p>A <b>batch</b> is the container IDs returned by one {@code ContainerManager} listing
 * call during export. A <b>part</b> is one text file in the export archive; export rotates to a
 * new part after {@code partSize} container IDs have been written.
 *
 * <p>{@code DEFAULT_*} values apply when a submit request passes {@code 0} for that setting.
 * {@code MAX_*} values bound per-job overrides.
 */
public final class ExportLimits {

  public static final String EXPORT_SUBDIR = "exports";

  /** Default container IDs fetched per listing call. */
  public static final int DEFAULT_BATCH_SIZE = 100_000;
  /** Default container IDs written into each part text file. */
  public static final int DEFAULT_PART_SIZE = 500_000;
  /** Maximum allowed {@code batchSize} override for a single export job. */
  public static final int MAX_BATCH_SIZE = 1_000_000;
  /** Maximum allowed {@code partSize} override for a single export job. */
  public static final int MAX_PART_SIZE = 5_000_000;
  /** Free space that must stay available on the export directory's volume, which SCM's own DB shares. */
  public static final long MIN_FREE_SPACE_BYTES = 1L << 30;
  /** Maximum number of part files a single export job may write, which bounds its temporary files on the SCM disk. */
  public static final int MAX_PARTS = 999;
  /**
   * The most containers a listing looks at during one hold of the container state read lock, whether they match or
   * not. An export also checks whether it was cancelled between two such scans.
   */
  public static final int MAX_SCANNED_PER_LOCK = 100_000;

  private ExportLimits() {
  }
}
