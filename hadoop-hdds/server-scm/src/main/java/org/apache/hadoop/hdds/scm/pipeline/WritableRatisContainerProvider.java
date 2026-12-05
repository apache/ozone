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

package org.apache.hadoop.hdds.scm.pipeline;

import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.StorageTier;
import org.apache.hadoop.hdds.scm.PipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.PipelineRequestInformation;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline.PipelineState;
import org.apache.ratis.util.function.CheckedSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class to obtain a writable container for Ratis and Standalone pipelines.
 */
public class WritableRatisContainerProvider
    implements WritableContainerProvider<ReplicationConfig> {

  private static final Logger LOG = LoggerFactory
      .getLogger(WritableRatisContainerProvider.class);

  private final PipelineManager pipelineManager;
  private final PipelineChoosePolicy pipelineChoosePolicy;
  private final ContainerManager containerManager;

  public WritableRatisContainerProvider(
      PipelineManager pipelineManager,
      ContainerManager containerManager,
      PipelineChoosePolicy pipelineChoosePolicy) {
    this.pipelineManager = pipelineManager;
    this.containerManager = containerManager;
    this.pipelineChoosePolicy = pipelineChoosePolicy;
  }

  @Override
  public ContainerInfo getContainer(final long size,
      ReplicationConfig repConfig, String owner, ExcludeList excludeList,
      @Nonnull StorageTier storageTier)
      throws IOException {
    Objects.requireNonNull(storageTier);
    return getContainer(size, repConfig, storageTier,
        state -> findPipelinesByState(repConfig, excludeList, state, storageTier),
        () -> pipelineManager.createPipeline(repConfig, storageTier),
        pipeline -> containerManager.getMatchingContainer(size, owner, pipeline, excludeList.getContainerIds(),
            storageTier));
  }

  @Override
  public ContainerInfo getContainer(long size, ReplicationConfig replication, String owner,
      ExcludeList excludeList) throws IOException {
    return getContainer(size, replication, null,
        state -> findPipelinesByState(replication, excludeList, state),
        () -> pipelineManager.createPipeline(replication),
        pipeline -> containerManager.getMatchingContainer(size, owner, pipeline, excludeList.getContainerIds()));
  }

  private ContainerInfo getContainer(long size, ReplicationConfig repConfig, @Nullable StorageTier storageTier,
      Function<PipelineState, List<Pipeline>> findPipelines, CheckedSupplier<Pipeline, IOException> createPipeline,
      Function<Pipeline, ContainerInfo> matchContainer) throws IOException {
    /*
      Here is the high level logic.

      1. We try to find pipelines in open state.

      2. If there are no pipelines in OPEN state, then we try to create one.

      3. We allocate a block from the available containers in the selected
      pipeline.

      TODO : #CLUTIL Support random picking of two containers from the list.
      So we can use different kind of policies.
    */

    String failureReason = null;
    IOException allocationFailure = null;
    PipelineNotFoundException missingPipeline = null;

    //TODO we need to continue the refactor to use repConfig everywhere
    //in downstream managers.

    PipelineRequestInformation req =
        PipelineRequestInformation.Builder.getBuilder().setSize(size).build();

    ContainerInfo containerInfo =
        getOpenContainer(req, findPipelines, matchContainer);
    if (containerInfo != null) {
      return containerInfo;
    }

    try {
      // TODO: #CLUTIL Remove creation logic when all replication types
      //  and factors are handled by pipeline creator
      Pipeline pipeline = createPipeline.get();

      // wait until pipeline is ready
      pipelineManager.waitPipelineReady(pipeline.getId(), 0);

    } catch (SCMException se) {
      allocationFailure = se;
      LOG.warn("Pipeline creation failed for repConfig: {} storageTier: {} " +
          "Datanodes may be used up. Try to see if any pipeline is in " +
              "ALLOCATED state, and then will wait for it to be OPEN",
              repConfig, storageTier, se);
      List<Pipeline> allocatedPipelines = findPipelines.apply(PipelineState.ALLOCATED);
      if (!allocatedPipelines.isEmpty()) {
        // Creation may fail while an existing pipeline becomes usable. Do not retain that obsolete reason.
        allocationFailure = null;
        List<PipelineID> allocatedPipelineIDs =
                allocatedPipelines.stream()
                        .map(p -> p.getId())
                        .collect(Collectors.toList());
        try {
          pipelineManager
                  .waitOnePipelineReady(allocatedPipelineIDs, 0);
        } catch (PipelineNotFoundException e) {
          allocationFailure = e;
          LOG.warn("Waiting for one of pipelines {} to be OPEN failed. ",
                  allocatedPipelineIDs, e);
          failureReason = "Waiting for one of pipelines to be OPEN failed. "
              + e.getMessage();
          missingPipeline = e;
        } catch (IOException e) {
          allocationFailure = e;
          LOG.warn("Waiting for one of pipelines {} to be OPEN failed. ",
                  allocatedPipelineIDs, e);
          failureReason = "Waiting for one of pipelines to be OPEN failed. "
              + e.getMessage();
        }
      } else {
        failureReason = se.getMessage();
      }
    } catch (IOException e) {
      allocationFailure = e;
      LOG.warn("Pipeline creation failed for repConfig: {} storageTier: {}. "
          + "Retrying get pipelines call once.", repConfig, storageTier, e);
      failureReason = e.getMessage();
    }

    // If Exception occurred or successful creation of pipeline do one
    // final try to fetch pipelines.
    containerInfo = getOpenContainer(req, findPipelines, matchContainer);
    if (containerInfo != null) {
      return containerInfo;
    }

    // we have tried all strategies we know but somehow we are not able
    // to get a container for this block. Log that info and throw an exception.
    LOG.error(
        "Unable to allocate a block for the size: {}, repConfig: {}, storageTier: {}",
        size, repConfig, storageTier);
    if (storageTier != null) {
      pipelineManager.getMetrics().incTierPlacementFailure(storageTier, allocationFailure);
    }
    String message = "Unable to allocate a container to the block of size: " + size
        + ", replicationConfig: " + repConfig
        + ", for storageTier: " + storageTier + ". " + failureReason;
    if (missingPipeline != null) {
      throw new SCMException(message, missingPipeline, SCMException.ResultCodes.PIPELINE_NOT_FOUND);
    }
    throw new IOException(message);
  }

  @Nullable
  private ContainerInfo getOpenContainer(PipelineRequestInformation request,
      Function<PipelineState, List<Pipeline>> findPipelines, Function<Pipeline, ContainerInfo> matchContainer) {
    // Keep pipeline selection and container allocation under the same read lock (HDDS-5655).
    pipelineManager.acquireReadLock();
    try {
      List<Pipeline> pipelines = findPipelines.apply(PipelineState.OPEN);
      while (!pipelines.isEmpty()) {
        Pipeline pipeline = pipelineChoosePolicy.choosePipeline(pipelines, request);
        ContainerInfo container = matchContainer.apply(pipeline);
        if (container != null) {
          return container;
        }
        pipelines.remove(pipeline);
      }
      return null;
    } finally {
      pipelineManager.releaseReadLock();
    }
  }

  private List<Pipeline> findPipelinesByState(ReplicationConfig replication, ExcludeList excludeList,
      PipelineState state) {
    List<Pipeline> pipelines = pipelineManager.getPipelines(replication, state);
    if (excludeList.isEmpty()) {
      return pipelines;
    }
    List<Pipeline> eligible = pipelines.stream()
        .filter(PipelineStateMap.getPredicate(excludeList.getDatanodes(), excludeList.getPipelineIds()))
        .collect(Collectors.toList());
    // Retry without client pipeline/node exclusions if they leave no candidates.
    return eligible.isEmpty() ? pipelines : eligible;
  }

  private List<Pipeline> findPipelinesByState(
          final ReplicationConfig repConfig,
          final ExcludeList excludeList,
          final PipelineState pipelineState,
          @Nonnull StorageTier storageTier) {
    List<Pipeline> pipelines = pipelineManager.getPipelines(repConfig,
            pipelineState, excludeList.getDatanodes(),
            excludeList.getPipelineIds(), storageTier);
    if (pipelines.isEmpty() && !excludeList.isEmpty()) {
      // if no pipelines can be found, try finding pipeline without
      // exclusion
      pipelines = pipelineManager.getPipelines(repConfig, pipelineState,
          storageTier);
    }
    return pipelines;
  }
}
