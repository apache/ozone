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

package org.apache.hadoop.ozone.container.common.transport.server.ratis;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.PipelineReport;
import org.apache.hadoop.hdds.ratis.RatisHelper;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test that {@link XceiverServerRatis} reports itself as the pipeline leader to SCM only after the Ratis leader is
 * ready, so that SCM does not open the pipeline before the leader can serve requests.
 */
public class TestXceiverServerRatisLeaderReport {
  @TempDir
  private File dir;
  private DatanodeDetails dn;
  private XceiverServerRatis server;

  @BeforeEach
  void setup() throws Exception {
    dn = MockPipeline.createPipeline(1).getFirstNode();
    final OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR, dir.getAbsolutePath());
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_RANDOM_PORT, true);
    server = ContainerTestUtils.newXceiverServerRatis(dn, conf);
    server.start();
  }

  @AfterEach
  void teardown() {
    if (server != null) {
      server.stop();
    }
  }

  @Test
  void testLeaderReportedOnlyAfterLeaderReady() throws Exception {
    // The other peers are not running, so this datanode cannot win an election and Ratis sends no leader
    // notifications of its own.
    final List<DatanodeDetails> others = MockPipeline.createPipeline(2).getNodes();
    final List<DatanodeDetails> peers = Arrays.asList(dn, others.get(0), others.get(1));
    final PipelineID pipelineID = PipelineID.randomId();
    final RaftGroupId groupId = pipelineID.getGroupId();
    server.addGroup(pipelineID, ReplicationType.RATIS, peers, Arrays.asList(0, 0, 0));
    assertFalse(isLeader(pipelineID));

    final RaftPeerId self = server.getServer().getId();
    final RaftGroupMemberId memberId = RaftGroupMemberId.valueOf(self, groupId);
    server.handleLeaderChangedNotification(memberId, self);
    assertFalse(isLeader(pipelineID), "a new leader must not be reported before it is ready");

    server.handleLeaderReadyNotification(groupId);
    assertTrue(isLeader(pipelineID));

    server.handleLeaderChangedNotification(memberId, RatisHelper.toRaftPeerId(others.get(0)));
    assertFalse(isLeader(pipelineID), "a datanode that lost leadership must not be reported as leader");
  }

  @Test
  void testLeaderReportedAfterRatisLeaderReady() throws Exception {
    final PipelineID pipelineID = PipelineID.randomId();
    server.addGroup(pipelineID, ReplicationType.RATIS, Collections.singletonList(dn), Collections.singletonList(0));

    GenericTestUtils.waitFor(() -> isLeader(pipelineID), 100, 30000);
    assertTrue(server.getServerDivision(pipelineID.getGroupId()).getInfo().isLeaderReady());
  }

  private boolean isLeader(PipelineID pipelineID) {
    return server.getPipelineReport().stream()
        .filter(r -> PipelineID.getFromProtobuf(r.getPipelineID()).equals(pipelineID))
        .anyMatch(PipelineReport::getIsLeader);
  }
}
