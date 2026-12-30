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

package org.apache.hadoop.ozone.om.snapshot.diff;

import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.CREATE;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.DELETE;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.MODIFY;
import static org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType.RENAME;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffReportOzone.getDiffReportEntry;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.DoubleConsumer;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffReportEntry;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffType;
import org.apache.hadoop.ozone.om.snapshot.SnapshotDiffManager;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Merge join and classification, top-level delete retention, ancestor backtrack path resolution,
 * dependency ordering, and batched report write of diff entries.
 *
 */
public final class MergeJoinSnapDiffWriter {

  private static final Logger LOG = LoggerFactory.getLogger(MergeJoinSnapDiffWriter.class);

  private static final DiffType[] FSO_RESOLVE_ORDER =
      {MODIFY, RENAME, CREATE};

  private static final double FSO_CLASSIFY_END = 0.5;
  private static final double FSO_RESOLVE_END_ORDERED = 0.9;
  private static final double FSO_RESOLVE_END_UNORDERED = 1.0;
  private static final double FSO_ORDER_END = 1.0;

  private MergeJoinSnapDiffWriter() {
  }

  /**
   * {@code dependencyOrderingEnabled} applies to FSO buckets only; OBS entries are always
   * resolved and written directly to the report table.
   * Call {@link SnapDiffJobStore#isReportDependencyOrdered()} on {@code store} after this
   * returns to read whether dependency ordering was applied.
   */
  public static ReportWriteResult writeReport(SnapshotDiffManager manager,
      SnapDiffJobStore store, long bucketObjectId, boolean isFso,
      boolean dependencyOrderingEnabled, DoubleConsumer reportProgress) throws IOException {
    store.beginReportWrite();
    boolean orderedReportOutcome;
    if (isFso) {
      long classifyStart = Time.monotonicNow();
      classifyMergeJoin(store, true, reportProgress);
      long classifyElapsed = Time.monotonicNow() - classifyStart;
      store.getStats().add(SnapDiffJobStats.Stat.CLASSIFY_MS, classifyElapsed);
      LOG.info("SnapDiff job {} classify stage elapsed: {}ms", store.getJobId(), classifyElapsed);
      store.dropListColumnFamilies();

      ResolveProgress resolveProgress = new ResolveProgress(store, reportProgress,
          dependencyOrderingEnabled);

      long deleteResolveStart = Time.monotonicNow();
      SnapDiffPathResolver fromResolver = store.newFromPathResolver(bucketObjectId);
      boolean[] dependencyOrderingEnabledRef = {dependencyOrderingEnabled};
      int nodeCount = filterAndResolveTopLevelDeletes(manager, store, bucketObjectId,
          fromResolver, dependencyOrderingEnabledRef, resolveProgress);
      long deleteResolveElapsed = Time.monotonicNow() - deleteResolveStart;
      store.getStats().add(SnapDiffJobStats.Stat.RESOLVE_DELETES_MS, deleteResolveElapsed);
      LOG.info("SnapDiff job {} filter and resolve deletes stage elapsed: {}ms", store.getJobId(),
          deleteResolveElapsed);
      store.dropDirectoryIdColumnFamilies();
      store.dropClassifiedColumnFamily(DELETE);

      long pathResolveStart = Time.monotonicNow();
      SnapDiffPathResolver toResolver = store.newToPathResolver(bucketObjectId);
      nodeCount = resolveDiffPaths(store, fromResolver, toResolver, dependencyOrderingEnabledRef,
          nodeCount, resolveProgress);
      long pathResolveElapsed = Time.monotonicNow() - pathResolveStart;
      store.getStats().add(SnapDiffJobStats.Stat.RESOLVE_PATHS_MS, pathResolveElapsed);
      LOG.info("SnapDiff job {} resolve paths stage elapsed: {}ms", store.getJobId(), pathResolveElapsed);
      fromResolver.clearPathCache();
      toResolver.clearPathCache();
      for (DiffType diffType : FSO_RESOLVE_ORDER) {
        store.dropClassifiedColumnFamily(diffType);
      }
      store.dropEdgeColumnFamilies();

      if (reportProgress != null) {
        reportProgress.accept(dependencyOrderingEnabledRef[0] ? FSO_RESOLVE_END_ORDERED : FSO_RESOLVE_END_UNORDERED);
      }

      if (dependencyOrderingEnabledRef[0]) {
        long orderStart = Time.monotonicNow();
        dependencyOrderingEnabledRef[0] = orderAndWriteReport(store, nodeCount, reportProgress);
        long orderElapsed = Time.monotonicNow() - orderStart;
        store.getStats().add(SnapDiffJobStats.Stat.ORDER_MS, orderElapsed);
        LOG.info("SnapDiff job {} ordering stage elapsed: {}ms", store.getJobId(), orderElapsed);
        if (reportProgress != null) {
          reportProgress.accept(FSO_ORDER_END);
        }
      }
      store.dropDependencyGraphColumnFamilies();
      orderedReportOutcome = dependencyOrderingEnabledRef[0];

    } else {
      long classifyStart = Time.monotonicNow();
      classifyMergeJoin(store, false, reportProgress);
      long classifyElapsed = Time.monotonicNow() - classifyStart;
      store.getStats().add(SnapDiffJobStats.Stat.CLASSIFY_MS, classifyElapsed);
      LOG.info("SnapDiff job {} classify stage elapsed: {}ms", store.getJobId(), classifyElapsed);
      store.dropListColumnFamilies();
      if (reportProgress != null) {
        reportProgress.accept(1.0);
      }
      orderedReportOutcome = true;
    }
    return store.finishReportWrite(orderedReportOutcome);
  }

  private static void classifyMergeJoin(SnapDiffJobStore store, boolean isFso,
      DoubleConsumer reportProgress) throws IOException {
    try (SnapDiffJobStore.ListIterator newHead = store.newListIterator();
         SnapDiffJobStore.ListIterator oldHead = store.oldListIterator()) {
      Map.Entry<Long, byte[]> newEntry = newHead.nextOrNull();
      Map.Entry<Long, byte[]> oldEntry = oldHead.nextOrNull();
      long mergeSteps = 0L;
      long mergeDenominator = store.mergeJoinStepDenominator();
      double classifyEnd = isFso ? FSO_CLASSIFY_END : 1.0;
      SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
          new SnapDiffProgressHelper.TenPercentCheckpoint();

      while (newEntry != null || oldEntry != null) {
        if (oldEntry == null || (newEntry != null && newEntry.getKey() < oldEntry.getKey())) {
          emitCreate(store, newEntry, isFso);
          newEntry = newHead.nextOrNull();
        } else if (newEntry == null || newEntry.getKey() > oldEntry.getKey()) {
          emitDelete(store, oldEntry, isFso);
          oldEntry = oldHead.nextOrNull();
        } else {
          emitBothPresent(store, newEntry, oldEntry, isFso);
          newEntry = newHead.nextOrNull();
          oldEntry = oldHead.nextOrNull();
        }
        mergeSteps++;
        SnapDiffProgressHelper.reportEveryTenPercentInSlice(reportProgress, 0.0, classifyEnd,
            mergeSteps, mergeDenominator, checkpoint);
      }
    } catch (RocksDatabaseException e) {
      throw new IOException(e);
    }
    store.flushWrites();
    if (reportProgress != null) {
      reportProgress.accept(isFso ? FSO_CLASSIFY_END : 1.0);
    }
  }

  private static final class ResolveProgress {
    private final DoubleConsumer reportProgress;
    private final long resolveDenominator;
    private final double resolveEnd;
    private long resolveSteps;
    private final SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
        new SnapDiffProgressHelper.TenPercentCheckpoint();

    ResolveProgress(SnapDiffJobStore store, DoubleConsumer reportProgress,
        boolean dependencyOrderingEnabled) {
      this.reportProgress = reportProgress;
      this.resolveDenominator = store.classifiedEntryDenominator();
      this.resolveEnd = dependencyOrderingEnabled ? FSO_RESOLVE_END_ORDERED : FSO_RESOLVE_END_UNORDERED;
    }

    void onClassifiedEntry(DiffType diffType) {
      resolveSteps++;
      SnapDiffProgressHelper.reportEveryTenPercentInSlice(reportProgress, FSO_CLASSIFY_END, resolveEnd,
          resolveSteps, resolveDenominator, checkpoint);
    }
  }

  private static void emitCreate(SnapDiffJobStore store, Map.Entry<Long, byte[]> newEntry,
      boolean isFso) throws IOException {
    if (store.isPresentMarker(newEntry.getValue())) {
      return;
    }
    store.getStats().add(SnapDiffJobStats.Stat.CREATE_ENTRIES, 1L);
    EntryValue value = EntryValue.fromBytes(newEntry.getValue());
    if (isFso) {
      store.putClassified(CREATE, newEntry.getKey(),
          SnapDiffJobStore.encodeEdgeLink(value.getParentId(), nameBytes(value.getName())));
    } else {
      store.putReportEntry(getDiffReportEntry(CREATE, value.getName()));
    }

  }

  private static void emitDelete(SnapDiffJobStore store, Map.Entry<Long, byte[]> oldEntry,
      boolean isFso) throws IOException {
    store.getStats().add(SnapDiffJobStats.Stat.DELETE_ENTRIES, 1L);
    EntryValue value = EntryValue.fromBytes(oldEntry.getValue());
    if (isFso) {
      if (value.isDir()) {
        store.addDeletedDirectoryId(oldEntry.getKey());
      }
      store.putClassified(DELETE, oldEntry.getKey(),
          SnapDiffJobStore.encodeEdgeLink(value.getParentId(), nameBytes(value.getName())));
    } else {
      store.putReportEntry(getDiffReportEntry(DELETE, value.getName()));
    }

  }

  private static void emitBothPresent(SnapDiffJobStore store,
      Map.Entry<Long, byte[]> newEntry, Map.Entry<Long, byte[]> oldEntry, boolean isFso)
      throws IOException {
    byte[] newBytes = newEntry.getValue();
    if (store.isPresentMarker(newBytes)) {
      return;
    }
    EntryValue newValue = EntryValue.fromBytes(newBytes);
    EntryValue oldValue = EntryValue.fromBytes(oldEntry.getValue());
    if (newValue.isDir() != oldValue.isDir()) {
      LOG.error("SnapDiff job {} objectId {} has isDir mismatch (new={}, old={})",
          store.getJobId(), newEntry.getKey(), newValue.isDir(), oldValue.isDir());
      throw new IOException(String.format(
          "Stage 1 invariant violation for job %s objectId %d: isDir mismatch",
          store.getJobId(), newEntry.getKey()));
    }
    boolean pathDiffers = newValue.getParentId() != oldValue.getParentId()
        || !newValue.getName().equals(oldValue.getName());
    boolean contentDiffers = !Arrays.equals(newValue.getSignature(), oldValue.getSignature());
    if (pathDiffers) {
      store.getStats().add(SnapDiffJobStats.Stat.RENAME_ENTRIES, 1L);
      if (isFso) {
        store.putClassified(RENAME, oldEntry.getKey(), SnapDiffJobStore.encodeClassifiedRename(
            oldValue.getParentId(), nameBytes(oldValue.getName()),
            newValue.getParentId(), nameBytes(newValue.getName())));
        if (oldValue.isDir()) {
          store.addRenamedDirectoryId(oldEntry.getKey());
        }
      } else {
        store.putReportEntry(getDiffReportEntry(RENAME, oldValue.getName(), newValue.getName()));
      }
    }
    if (contentDiffers) {
      store.getStats().add(SnapDiffJobStats.Stat.MODIFY_ENTRIES, 1L);
      if (isFso) {
        store.putClassified(MODIFY, oldEntry.getKey(), SnapDiffJobStore.encodeEdgeLink(
            oldValue.getParentId(), nameBytes(oldValue.getName())));
      } else {
        store.putReportEntry(getDiffReportEntry(MODIFY, oldValue.getName()));
      }

    }
  }

  private static int filterAndResolveTopLevelDeletes(SnapshotDiffManager manager,
      SnapDiffJobStore store, long bucketObjectId, SnapDiffPathResolver fromResolver,
      boolean[] dependencyOrderingEnabled, ResolveProgress resolveProgress) throws IOException {
    Map<Long, Boolean> ancestorMemo = newAncestorMemo(store);
    int nodeIndex = 0;
    int writeBatchSize = store.getWriteBatchSize();
    List<Map.Entry<Long, byte[]>> deleteBatch = new ArrayList<>(writeBatchSize);
    try (SnapDiffJobStore.ClassifiedIterator deleteIter = store.classifiedIterator(DELETE)) {
      while (deleteIter.hasNext()) {
        deleteBatch.add(deleteIter.next());
        if (resolveProgress != null) {
          resolveProgress.onClassifiedEntry(DELETE);
        }
        if (deleteBatch.size() == writeBatchSize) {
          nodeIndex = filterAndResolveTopLevelDeleteBatch(manager, store, bucketObjectId,
              fromResolver, dependencyOrderingEnabled, ancestorMemo, nodeIndex, deleteBatch);
          deleteBatch.clear();
        }
      }
    } catch (RocksDatabaseException e) {
      throw new IOException(e);
    }
    if (!deleteBatch.isEmpty()) {
      nodeIndex = filterAndResolveTopLevelDeleteBatch(manager, store, bucketObjectId,
          fromResolver, dependencyOrderingEnabled, ancestorMemo, nodeIndex, deleteBatch);
    }
    store.flushWrites();
    ancestorMemo.clear();
    return dependencyOrderingEnabled[0] ? nodeIndex : 0;
  }

  private static Map<Long, Boolean> newAncestorMemo(SnapDiffJobStore store) {
    final int capacity = store.ancestorMemoCapacity();
    return new LinkedHashMap<Long, Boolean>(capacity, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<Long, Boolean> eldest) {
        return size() > capacity;
      }
    };
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static int filterAndResolveTopLevelDeleteBatch(SnapshotDiffManager manager,
      SnapDiffJobStore store, long bucketObjectId, SnapDiffPathResolver fromResolver,
      boolean[] dependencyOrderingEnabled, Map<Long, Boolean> ancestorMemo, int nodeIndex,
      List<Map.Entry<Long, byte[]>> deleteBatch) throws IOException {
    List<Long> parentObjectIds = new ArrayList<>(deleteBatch.size());
    for (Map.Entry<Long, byte[]> row : deleteBatch) {
      parentObjectIds.add(SnapDiffJobStore.decodeEdgeLinkParentId(row.getValue()));
    }
    boolean[] hasDeletedAncestor = manager.hasDeletedAncestors(parentObjectIds,
        store::isDeletedDirectoryId, store::isRenamedDirectoryId, store::multiGetFromParentIds,
        bucketObjectId, ancestorMemo);
    List<Long> survivorObjectIds = new ArrayList<>();
    List<String> survivorNames = new ArrayList<>();
    int survivorIndex = 0;
    for (int i = 0; i < deleteBatch.size(); i++) {
      if (hasDeletedAncestor[i]) {
        store.getStats().add(SnapDiffJobStats.Stat.CHILD_DELETES_AVOIDED, 1L);
        continue;
      }
      Map.Entry<Long, byte[]> row = deleteBatch.get(i);
      survivorObjectIds.add(row.getKey());
      survivorNames.add(SnapDiffJobStore.decodeEdgeLinkName(row.getValue()));
      if (survivorIndex != i) {
        parentObjectIds.set(survivorIndex, parentObjectIds.get(i));
      }
      survivorIndex++;
    }
    if (survivorIndex == 0) {
      return nodeIndex;
    }
    parentObjectIds.subList(survivorIndex, parentObjectIds.size()).clear();
    List<DiffReportEntry> reportEntries = resolveReportEntries(DELETE, parentObjectIds, null, survivorNames,
        null, fromResolver, null);
    return writeReportEntriesForRows(store, DELETE, survivorObjectIds, parentObjectIds, null,
        reportEntries, dependencyOrderingEnabled, nodeIndex);
  }

  private static int resolveDiffPaths(SnapDiffJobStore store,
      SnapDiffPathResolver fromResolver, SnapDiffPathResolver toResolver,
      boolean[] dependencyOrderingEnabled, int nodeIndex, ResolveProgress resolveProgress)
      throws IOException {
    int writeBatchSize = store.getWriteBatchSize();
    for (DiffType diffType : FSO_RESOLVE_ORDER) {
      List<Map.Entry<Long, byte[]>> batch = new ArrayList<>(writeBatchSize);
      try (SnapDiffJobStore.ClassifiedIterator iter = store.classifiedIterator(diffType)) {
        while (iter.hasNext()) {
          batch.add(iter.next());
          if (resolveProgress != null) {
            resolveProgress.onClassifiedEntry(diffType);
          }
          if (batch.size() == writeBatchSize) {
            nodeIndex = resolveDiffPathBatch(store, diffType, fromResolver, toResolver,
                dependencyOrderingEnabled, nodeIndex, batch);
            batch.clear();
          }
        }
      } catch (RocksDatabaseException e) {
        throw new IOException(e);
      }
      if (!batch.isEmpty()) {
        nodeIndex = resolveDiffPathBatch(store, diffType, fromResolver, toResolver,
            dependencyOrderingEnabled, nodeIndex, batch);
      }
    }
    store.flushWrites();
    return dependencyOrderingEnabled[0] ? nodeIndex : 0;
  }

  private static int resolveDiffPathBatch(SnapDiffJobStore store, DiffType diffType,
      SnapDiffPathResolver fromResolver, SnapDiffPathResolver toResolver,
      boolean[] dependencyOrderingEnabled, int nodeIndex,
      List<Map.Entry<Long, byte[]>> batch) throws IOException {
    List<Long> objectIds = new ArrayList<>(batch.size());
    List<Long> sourceParentIds = new ArrayList<>(batch.size());
    List<Long> targetParentIds = new ArrayList<>(batch.size());
    List<String> sourceNames = new ArrayList<>(batch.size());
    List<String> targetNames = new ArrayList<>(batch.size());
    decodeClassifiedBatch(diffType, batch, objectIds, sourceParentIds,
        targetParentIds, sourceNames, targetNames);
    List<DiffReportEntry> reportEntries = resolveReportEntries(diffType, sourceParentIds, targetParentIds,
        sourceNames, targetNames, fromResolver, toResolver);
    return writeReportEntriesForRows(store, diffType, objectIds, sourceParentIds,
        targetParentIds, reportEntries, dependencyOrderingEnabled, nodeIndex);
  }

  private static void decodeClassifiedBatch(DiffType diffType, List<Map.Entry<Long, byte[]>> batch,
      List<Long> objectIds, List<Long> sourceParentIds, List<Long> targetParentIds,
      List<String> sourceNames, List<String> targetNames) {
    for (Map.Entry<Long, byte[]> row : batch) {
      objectIds.add(row.getKey());
      byte[] value = row.getValue();
      if (diffType == RENAME) {
        byte[] sourceLink = SnapDiffJobStore.decodeClassifiedRenameSourceLink(value);
        byte[] targetLink = SnapDiffJobStore.decodeClassifiedRenameTargetLink(value);
        sourceParentIds.add(SnapDiffJobStore.decodeEdgeLinkParentId(sourceLink));
        targetParentIds.add(SnapDiffJobStore.decodeEdgeLinkParentId(targetLink));
        sourceNames.add(SnapDiffJobStore.decodeEdgeLinkName(sourceLink));
        targetNames.add(SnapDiffJobStore.decodeEdgeLinkName(targetLink));
      } else {
        sourceParentIds.add(SnapDiffJobStore.decodeEdgeLinkParentId(value));
        sourceNames.add(SnapDiffJobStore.decodeEdgeLinkName(value));
      }
    }
  }

  private static List<DiffReportEntry> resolveReportEntries(DiffType diffType,
      List<Long> sourceParentIds, List<Long> targetParentIds,
      List<String> sourceNames, List<String> targetNames,
      SnapDiffPathResolver fromResolver, SnapDiffPathResolver toResolver) throws IOException {
    switch (diffType) {
    case CREATE:
      return resolvePathsFromParentAndName(toResolver, sourceParentIds, sourceNames, CREATE);
    case DELETE:
    case MODIFY:
      return resolvePathsFromParentAndName(fromResolver, sourceParentIds, sourceNames, diffType);
    case RENAME:
      List<String> sourceParentPaths = fromResolver.resolvePaths(sourceParentIds);
      List<String> targetParentPaths = toResolver.resolvePaths(targetParentIds);
      List<DiffReportEntry> reportEntries = new ArrayList<>(sourceNames.size());
      for (int i = 0; i < sourceNames.size(); i++) {
        String sourcePath = buildChildPath(sourceParentPaths.get(i), sourceNames.get(i));
        String targetPath = buildChildPath(targetParentPaths.get(i), targetNames.get(i));
        if (sourcePath != null && targetPath != null) {
          reportEntries.add(getDiffReportEntry(RENAME, sourcePath, targetPath));
        } else if (sourcePath != null) {
          // Moved under a directory deleted before its children were purged: gone from the to-snapshot.
          reportEntries.add(getDiffReportEntry(DELETE, sourcePath));
        } else {
          reportEntries.add(null);
        }
      }
      return reportEntries;
    default:
      throw new IllegalArgumentException("Unsupported diff type: " + diffType);
    }
  }

  private static List<DiffReportEntry> resolvePathsFromParentAndName(
      SnapDiffPathResolver resolver, List<Long> parentIds, List<String> names, DiffType diffType)
      throws IOException {
    List<String> parentPaths = resolver.resolvePaths(parentIds);
    List<DiffReportEntry> reportEntries = new ArrayList<>(names.size());
    for (int i = 0; i < names.size(); i++) {
      String path = buildChildPath(parentPaths.get(i), names.get(i));
      reportEntries.add(path != null ? getDiffReportEntry(diffType, path) : null);
    }
    return reportEntries;
  }

  private static String buildChildPath(String parentPath, String name) {
    if (parentPath == null) {
      return null;
    }
    return parentPath.isEmpty() ? name : parentPath + OM_KEY_PREFIX + name;
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static int writeReportEntriesForRows(SnapDiffJobStore store, DiffType diffType,
      List<Long> objectIds, List<Long> sourceParentIds, List<Long> targetParentIds,
      List<DiffReportEntry> reportEntries, boolean[] dependencyOrderingEnabled, int nodeIndex) throws IOException {
    for (int i = 0; i < objectIds.size(); i++) {
      DiffReportEntry reportEntry = reportEntries.get(i);
      if (reportEntry == null) {
        store.getStats().add(SnapDiffJobStats.Stat.UNRESOLVED_ENTRIES_DROPPED, 1L);
        LOG.debug("SnapDiff job {}: dropping {} report entry for unresolvable objectId: {}",
            store.getJobId(), diffType.name(), objectIds.get(i));
        continue;
      }
      nodeIndex++;
      if (!dependencyOrderingEnabled[0]) {
        store.putReportEntry(reportEntry);
      } else {
        if (nodeIndex > store.getMaxInMemoryEntries()) {
          LOG.error("SnapDiff job {}: dependency node count exceeds limit of {} for job; "
                  + "falling back to direct report write",
              store.getJobId(), store.getMaxInMemoryEntries());
          flushUnorderedDependencyNodes(store, nodeIndex);
          dependencyOrderingEnabled[0] = false;
          store.putReportEntry(reportEntry);
        } else {
          long sourceParentId;
          long targetParentId;
          if (diffType == RENAME) {
            sourceParentId = sourceParentIds.get(i);
            targetParentId = targetParentIds.get(i);
          } else {
            sourceParentId = sourceParentIds.get(i);
            targetParentId = sourceParentId;
          }
          store.putDependencyNode(nodeIndex,
              buildDependencyEntry(objectIds.get(i), sourceParentId, targetParentId, reportEntry));
        }
      }
    }
    return nodeIndex;
  }

  private static void flushUnorderedDependencyNodes(SnapDiffJobStore store, int nodeIndex)
      throws IOException {
    if (nodeIndex <= 1) {
      return;
    }
    store.flushWrites();
    int writeBatchSize = store.getWriteBatchSize();
    for (int position = 1; position < nodeIndex; position += writeBatchSize) {
      int end = Math.min(position + writeBatchSize, nodeIndex);
      List<Integer> nodeBatch = new ArrayList<>(end - position);
      for (int batchPosition = position; batchPosition < end; batchPosition++) {
        nodeBatch.add(batchPosition);
      }
      List<DiffReportEntry> reportEntries = store.multiGetDependencyReportEntries(nodeBatch);
      store.putReportEntries(reportEntries);
    }
  }

  private static SnapDiffDependencyEntry buildDependencyEntry(long objectId, long sourceParentId,
      long targetParentId, DiffReportEntry reportEntry) {
    return new SnapDiffDependencyEntry(objectId, sourceParentId, targetParentId, reportEntry);
  }

  /**
   * Writes the dependency nodes in dependency order, or in node order when the graph has a cycle.
   *
   * @return whether the report was written in dependency order
   */
  private static boolean orderAndWriteReport(SnapDiffJobStore store, int nodeCount,
      DoubleConsumer reportProgress) throws IOException {
    List<Integer> orderedNodeIds;
    try (SnapDiffJobStore.DependencyNodeIterator dependencyEntries = store.dependencyNodeIterator()) {
      orderedNodeIds = buildOrderedNodeIds(store.getJobId(), dependencyEntries);
    }
    if (orderedNodeIds == null) {
      // Node indices are 1-based, so this flushes nodes 1..nodeCount.
      flushUnorderedDependencyNodes(store, nodeCount + 1);
      return false;
    }
    int writeBatchSize = store.getWriteBatchSize();
    long orderDenominator = Math.max(1, nodeCount);
    SnapDiffProgressHelper.TenPercentCheckpoint checkpoint =
        new SnapDiffProgressHelper.TenPercentCheckpoint();
    for (int position = 0; position < nodeCount; position += writeBatchSize) {
      int end = Math.min(position + writeBatchSize, nodeCount);
      List<Integer> nodeBatch = new ArrayList<>(end - position);
      for (int batchPosition = position; batchPosition < end; batchPosition++) {
        nodeBatch.add(orderedNodeIds.get(batchPosition) + 1);
      }
      List<DiffReportEntry> reportEntries = store.multiGetDependencyReportEntries(nodeBatch);
      store.putOrderedReportEntries(reportEntries);
      SnapDiffProgressHelper.reportEveryTenPercentInSlice(reportProgress, FSO_RESOLVE_END_ORDERED,
          FSO_ORDER_END, end, orderDenominator, checkpoint);
    }
    return true;
  }

  /**
   * @return the node ids in dependency order, or null if the graph has a cycle
   */
  private static List<Integer> buildOrderedNodeIds(String jobId,
      java.util.Iterator<SnapDiffDependencyEntry> dependencyEntries) {
    SnapDiffDependencyGraph graph = new SnapDiffDependencyGraph(dependencyEntries);
    try {
      return graph.getOrderedNodeIds();
    } catch (IllegalStateException e) {
      if (e.getMessage() != null && e.getMessage().contains("Cycle detected")) {
        LOG.warn("SnapDiff job {} dependency graph cycle, falling back to unordered report: {}",
            jobId, e.getMessage());
        return null;
      }
      throw e;
    }
  }

  private static byte[] nameBytes(String name) {
    return name.getBytes(StandardCharsets.UTF_8);
  }
}
