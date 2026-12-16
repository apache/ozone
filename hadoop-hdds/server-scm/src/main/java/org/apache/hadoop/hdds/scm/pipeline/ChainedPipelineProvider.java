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

import static org.apache.hadoop.hdds.HDDSVersion.STREAM_PUTBLOCK_WITHOUT_RAFT;
import static org.apache.hadoop.hdds.protocol.DatanodeDetails.Port.Name.RATIS_DATASTREAM;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.client.ChainedReplicationConfig;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.server.upgrade.ScmVersionManager;
import org.apache.hadoop.hdds.server.events.EventPublisher;

/**
 * Implements Api for creating CHAINED (V3) pipelines.
 * Factor ONE and THREE are supported.
 * All the datanodes in a CHAINED pipeline must have the
 * {@link DatanodeDetails.Port.Name#RATIS_DATASTREAM} port.
 * CHAINED pipelines can only be created after {@link org.apache.hadoop.hdds.HDDSVersion#STREAM_PUTBLOCK_WITHOUT_RAFT}
 * is finalized.
 */
public class ChainedPipelineProvider extends NCopyPipelineProvider<ChainedReplicationConfig> {

  private final ScmVersionManager versionManager;

  public ChainedPipelineProvider(NodeManager nodeManager,
                                 PipelineStateManager stateManager,
                                 ConfigurationSource conf,
                                 EventPublisher eventPublisher,
                                 SCMContext scmContext,
                                 ScmVersionManager versionManager,
                                 Supplier<PipelineID> pipelineIdGenerator) {
    super(ReplicationType.CHAINED, nodeManager, stateManager, conf, eventPublisher, scmContext, pipelineIdGenerator);
    this.versionManager = Objects.requireNonNull(versionManager, "versionManager == null");
  }

  private void checkFinalized() throws SCMException {
    if (!versionManager.isAllowed(STREAM_PUTBLOCK_WITHOUT_RAFT)) {
      throw new SCMException("Cannot create " + ReplicationType.CHAINED + " pipelines since "
          + STREAM_PUTBLOCK_WITHOUT_RAFT + " is not yet finalized.",
          SCMException.ResultCodes.UNSUPPORTED_OPERATION);
    }
  }

  /**
   * Choose datanodes for a factor THREE CHAINED pipeline, using only the datanodes with the
   * {@link DatanodeDetails.Port.Name#RATIS_DATASTREAM} port.
   * <p>
   * The datanodes which have reached their pipeline limit are also excluded.
   * Only CHAINED pipelines are counted for the pipeline limit.
   *
   * @return the chosen datanodes, which all have the port.
   * @throws SCMException if there are not enough datanodes with the port.
   */
  private List<DatanodeDetails> chooseThreeFactorDatanodesOnDataStream(
      List<DatanodeDetails> excludedNodes, List<DatanodeDetails> favoredNodes, int requiredNode)
      throws IOException {
    final List<DatanodeDetails> healthyNodes = getNodeManager().getNodes(NodeStatus.inServiceHealthy());
    excludedNodes = excludeNodesReachedLimit(healthyNodes, excludedNodes);
    final List<DatanodeDetails> strictExcludedNodes = excludeNonStreamNodes(healthyNodes, excludedNodes);
    return chooseDatanodes(strictExcludedNodes != null ? strictExcludedNodes : excludedNodes,
        favoredNodes, requiredNode);
  }

  @Override
  public synchronized Pipeline create(ChainedReplicationConfig replicationConfig,
      List<DatanodeDetails> excludedNodes, List<DatanodeDetails> favoredNodes)
      throws IOException {
    checkFinalized();

    final List<DatanodeDetails> dns;
    final ReplicationFactor factor = replicationConfig.getReplicationFactor();
    switch (factor) {
    case ONE:
      dns = pickNodesNotUsed(replicationConfig, getMinRatisVolumeSizeBytes(), getContainerSizeBytes(),
          d -> d.hasPort(RATIS_DATASTREAM));
      break;
    case THREE:
      dns = chooseThreeFactorDatanodesOnDataStream(excludedNodes, favoredNodes, factor.getNumber());
      break;
    default:
      throw new IllegalArgumentException("Unsupported factor " + factor + " for " + replicationConfig);
    }
    return createPipeline(replicationConfig, dns);
  }
}
