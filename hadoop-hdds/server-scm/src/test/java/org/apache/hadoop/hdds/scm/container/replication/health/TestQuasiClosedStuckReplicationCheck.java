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

package org.apache.hadoop.hdds.scm.container.replication.health;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.CLOSED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState.QUASI_CLOSED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.IN_SERVICE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.THREE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto.State;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.ReplicationManagerReport;
import org.apache.hadoop.hdds.scm.container.SimplifiedContainerHealthStateForReporting;
import org.apache.hadoop.hdds.scm.container.replication.ContainerCheckRequest;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaOp;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationManager;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationQueue;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationTestUtil;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationTestUtil.NodeOperationalStateAndOrigin;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the QuasiClosedStuckReplicationCheck class.
 */
public class TestQuasiClosedStuckReplicationCheck {

  private QuasiClosedStuckReplicationCheck handler;
  private final DatanodeID origin1 = DatanodeID.randomID();
  private final DatanodeID origin2 = DatanodeID.randomID();
  private final DatanodeID origin3 = DatanodeID.randomID();

  private ReplicationManager.ReplicationManagerConfiguration rmConf;
  private ReplicationManagerReport report;
  private ReplicationQueue queue;

  @BeforeEach
  public void setup() {
    rmConf = new OzoneConfiguration().getObject(ReplicationManager.ReplicationManagerConfiguration.class);
    handler = new QuasiClosedStuckReplicationCheck(rmConf);
    report = new ReplicationManagerReport(rmConf.getContainerSampleLimit());
    queue = new ReplicationQueue();
  }

  @Test
  public void testClosedContainerReturnsFalse() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, CLOSED);

    Set<ContainerReplica> containerReplicas = ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.QUASI_CLOSED,
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE));
    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(new ReplicationManagerReport(rmConf.getContainerSampleLimit()))
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertFalse(handler.handle(request));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.OVER_REPLICATED));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testQuasiClosedNotStuckReturnsFalse() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    Set<ContainerReplica> containerReplicas = ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.QUASI_CLOSED,
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE),
            new NodeOperationalStateAndOrigin(origin2, IN_SERVICE),
            new NodeOperationalStateAndOrigin(origin3, IN_SERVICE));
    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertFalse(handler.handle(request));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.OVER_REPLICATED));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testQuasiClosedStuckWithOpenReturnsFalse() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    Set<ContainerReplica> containerReplicas = ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.QUASI_CLOSED,
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE),
            new NodeOperationalStateAndOrigin(origin2, IN_SERVICE));
    containerReplicas.addAll(ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.OPEN,
            new NodeOperationalStateAndOrigin(origin3, IN_SERVICE)));
    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertFalse(handler.handle(request));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.OVER_REPLICATED));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testCorrectlyReplicated() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    // origin1 is the best origin (seqId=10, target=3): has 3 copies, at target.
    // origin2 is an other origin (seqId=5, target=2): has 2 copies, at target.
    Set<ContainerReplica> containerReplicas = new HashSet<>();
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin1, IN_SERVICE, State.QUASI_CLOSED, 10, 3);
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin2, IN_SERVICE, State.QUASI_CLOSED, 5, 2);

    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertFalse(handler.handle(request));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.OVER_REPLICATED));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testNoReplicasReturnsTrue() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    Set<ContainerReplica> containerReplicas = new HashSet<>();
    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertTrue(handler.handle(request));
    // Container with no replicas = QUASI_CLOSED_STUCK_MISSING combination
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_OVER_REPLICATED));
    assertEquals(1, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_MISSING));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testUnderReplicatedOneOriginNotHandled() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    Set<ContainerReplica> containerReplicas = ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.QUASI_CLOSED,
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE),
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE));

    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertFalse(handler.handle(request));
  }

  @Test
  public void testAtRiskWithOneHealthyReplica() {
    ContainerReplica healthy = createReplica(origin1, State.QUASI_CLOSED, 10);
    ContainerReplica unhealthy = createReplica(origin2, State.UNHEALTHY, 20);
    assertAtRisk(1, Collections.emptyList(), healthy, unhealthy);
    assertAtRisk(0, Collections.emptyList(), healthy, unhealthy, createReplica(origin1, State.QUASI_CLOSED, 10));
  }

  @Test
  public void testAtRiskWithOneReplicaOfNewestData() {
    ContainerReplica newest = createReplica(origin1, State.QUASI_CLOSED, 20);
    ContainerReplica older1 = createReplica(origin2, State.QUASI_CLOSED, 10);
    ContainerReplica older2 = createReplica(origin2, State.QUASI_CLOSED, 10);
    assertAtRisk(1, Collections.emptyList(), newest, older1, older2);
    assertAtRisk(0, Collections.emptyList(), newest, older1, older2, createReplica(origin1, State.QUASI_CLOSED, 20));
    // The newest data can also be on more than one origin.
    assertAtRisk(0, Collections.emptyList(), newest, older1, older2, createReplica(origin3, State.CLOSED, 20));
  }

  @Test
  public void testAtRiskWithPendingDelete() {
    ContainerReplica replica1 = createReplica(origin1, State.QUASI_CLOSED, 10);
    ContainerReplica replica2 = createReplica(origin2, State.QUASI_CLOSED, 10);
    assertAtRisk(0, Collections.emptyList(), replica1, replica2);
    assertAtRisk(1, Collections.singletonList(new ContainerReplicaOp(ContainerReplicaOp.PendingOpType.DELETE,
        replica2.getDatanodeDetails(), 0, null, Long.MAX_VALUE, 0)), replica1, replica2);
    // A pending add does not make the data safer until the new replica exists.
    assertAtRisk(1, Collections.singletonList(new ContainerReplicaOp(ContainerReplicaOp.PendingOpType.ADD,
        MockDatanodeDetails.randomDatanodeDetails(), 0, null, Long.MAX_VALUE, 0)),
        replica1, createReplica(origin2, State.UNHEALTHY, 10));
  }

  private static ContainerReplica createReplica(DatanodeID origin, State state, long sequenceId) {
    return ReplicationTestUtil.createReplicaWithOriginAndSeqId(ContainerID.valueOf(1), origin, IN_SERVICE, state,
        sequenceId);
  }

  private void assertAtRisk(int expected, List<ContainerReplicaOp> pendingOps, ContainerReplica... replicas) {
    long before = report.getAtRiskCount();
    assertTrue(handler.handle(new ContainerCheckRequest.Builder()
        .setPendingOps(pendingOps)
        .setReport(report)
        .setContainerInfo(ReplicationTestUtil.createContainerInfo(
            RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED))
        .setContainerReplicas(new HashSet<>(Arrays.asList(replicas)))
        .setReplicationQueue(queue)
        .build()));
    assertEquals(expected, report.getAtRiskCount() - before);
  }

  @Test
  public void testUnderReplicatedWithPendingAddIsNotQueued() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    Set<ContainerReplica> containerReplicas = ReplicationTestUtil
        .createReplicasWithOriginAndOpState(containerInfo.containerID(), State.QUASI_CLOSED,
            new NodeOperationalStateAndOrigin(origin1, IN_SERVICE),
            new NodeOperationalStateAndOrigin(origin2, IN_SERVICE));

    List<ContainerReplicaOp> pendingOps = new ArrayList<>();
    pendingOps.add(new ContainerReplicaOp(
        ContainerReplicaOp.PendingOpType.ADD, MockDatanodeDetails.randomDatanodeDetails(), 0, null, Long.MAX_VALUE, 0));

    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .setPendingOps(pendingOps)
        .build();

    assertTrue(handler.handle(request));
    // QuasiClosedStuckReplicationCheck sets combination state
    assertEquals(1, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_UNDER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_OVER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_MISSING));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

  @Test
  public void testOverReplicatedIsQueued() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    // origin1 is the best origin (seqId=10, target=3): has 3 copies, at target.
    // origin2 is an other origin (seqId=5, target=2): has 3 copies, over-replicated by 1.
    Set<ContainerReplica> containerReplicas = new HashSet<>();
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin1, IN_SERVICE, State.QUASI_CLOSED, 10, 3);
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin2, IN_SERVICE, State.QUASI_CLOSED, 5, 3);

    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .build();

    assertTrue(handler.handle(request));
    // QuasiClosedStuckReplicationCheck sets combination state
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_UNDER_REPLICATED));
    assertEquals(1, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_OVER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_MISSING));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(1, queue.overReplicatedQueueSize());
  }

  @Test
  public void testOverReplicatedWithPendingDeleteIsNotQueued() {
    ContainerInfo containerInfo = ReplicationTestUtil.createContainerInfo(
        RatisReplicationConfig.getInstance(THREE), 1, QUASI_CLOSED);

    // origin1 is the best origin (seqId=10, target=3): has 3 copies, at target.
    // origin2 is an other origin (seqId=5, target=2): has 3 copies, over-replicated by 1.
    Set<ContainerReplica> containerReplicas = new HashSet<>();
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin1, IN_SERVICE, State.QUASI_CLOSED, 10, 3);
    ReplicationTestUtil.addReplicasWithOriginAndSeqId(containerReplicas, containerInfo.containerID(),
        origin2, IN_SERVICE, State.QUASI_CLOSED, 5, 3);

    List<ContainerReplicaOp> pendingOps = new ArrayList<>();
    pendingOps.add(new ContainerReplicaOp(
        ContainerReplicaOp.PendingOpType.DELETE,
        MockDatanodeDetails.randomDatanodeDetails(),
        0,
        null,
        Long.MAX_VALUE,
        0));

    ContainerCheckRequest request = new ContainerCheckRequest.Builder()
        .setPendingOps(Collections.emptyList())
        .setReport(report)
        .setContainerInfo(containerInfo)
        .setContainerReplicas(containerReplicas)
        .setReplicationQueue(queue)
        .setPendingOps(pendingOps)
        .build();

    assertTrue(handler.handle(request));
    // QuasiClosedStuckReplicationCheck sets combination state
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_UNDER_REPLICATED));
    assertEquals(1, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_OVER_REPLICATED));
    assertEquals(0, report.getStat(SimplifiedContainerHealthStateForReporting.QUASI_CLOSED_STUCK_MISSING));
    assertEquals(0, queue.underReplicatedQueueSize());
    assertEquals(0, queue.overReplicatedQueueSize());
  }

}
