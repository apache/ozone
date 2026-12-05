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

package org.apache.hadoop.ozone.om.request.key;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.client.ContainerBlockID;
import org.apache.hadoop.hdds.client.OzoneStoragePolicy;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.client.StoragePolicy;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.scm.container.common.helpers.AllocatedBlock;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.om.KeyManager;
import org.apache.hadoop.ozone.om.OmWritePlacement;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.AllocateBlockRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.UserInfo;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/**
 * Tests OMAllocateBlockRequest class.
 */
public class TestOMAllocateBlockRequest extends OMKeyRequestTests {

  @Test
  public void testMissingPipelineMapsToRetryableError() throws Exception {
    String message = "Waited pipeline disappeared";
    SCMException cause = new SCMException(message, SCMException.ResultCodes.PIPELINE_NOT_FOUND);
    OMException error = assertInstanceOf(OMException.class, allocateBlockWithScmFailure(cause));

    assertEquals(OMException.ResultCodes.KEY_ALLOCATION_ERROR, error.getResult());
    assertEquals(message, error.getMessage());
  }

  @Test
  public void testScmSafeModeMappingIsPreserved() throws Exception {
    SCMException cause = new SCMException("SCM is in safe mode", SCMException.ResultCodes.SAFE_MODE_EXCEPTION);
    OMException error = assertInstanceOf(OMException.class, allocateBlockWithScmFailure(cause));

    assertEquals(OMException.ResultCodes.SCM_IN_SAFE_MODE, error.getResult());
  }

  @Test
  public void testOtherScmAllocationFailureIsNotReclassified() throws Exception {
    SCMException cause = new SCMException("No suitable datanode",
        SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    SCMException error = assertInstanceOf(SCMException.class, allocateBlockWithScmFailure(cause));

    assertSame(cause, error);
  }

  private IOException allocateBlockWithScmFailure(SCMException cause) throws Exception {
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), anyString(), any(StoragePolicy.class), anyBoolean())).thenThrow(cause);

    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());
    return assertThrows(IOException.class,
        () -> request.allocateBlock(replicationConfig, new ExcludeList(), scmBlockSize, false,
            UserInfo.newBuilder().build(), ozoneManager, OzoneStoragePolicy.getDefaultPolicy(), true));
  }

  @Test
  public void testPreExecute() throws Exception {

    doPreExecute(createAllocateBlockRequest(OzoneStoragePolicy.getDefaultPolicy()));

  }

  @Test
  public void testValidateAndUpdateCache() throws Exception {
    // Add volume, bucket, key entries to DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, getBucketLayout());

    addKeyToOpenKeyTable(volumeName, bucketName);

    OMRequest modifiedOmRequest =
        doPreExecute(createAllocateBlockRequest());

    OMAllocateBlockRequest omAllocateBlockRequest =
            getOmAllocateBlockRequest(modifiedOmRequest);

    // Check before calling validateAndUpdateCache. As adding DB entry has
    // not added any blocks, so size should be zero.

    OmKeyInfo omKeyInfo = verifyPathInOpenKeyTable(keyName, clientID,
            true);

    List<OmKeyLocationInfo> omKeyLocationInfo =
        omKeyInfo.getLatestVersionLocations().createLocationList();

    assertEquals(0, omKeyLocationInfo.size());

    OMClientResponse omAllocateBlockResponse =
        omAllocateBlockRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertEquals(OzoneManagerProtocolProtos.Status.OK,
        omAllocateBlockResponse.getOMResponse().getStatus());

    // Check open table whether new block is added or not.

    omKeyInfo = verifyPathInOpenKeyTable(keyName, clientID,
            true);

    // Check modification time
    assertEquals(modifiedOmRequest.getAllocateBlockRequest()
        .getKeyArgs().getModificationTime(), omKeyInfo.getModificationTime());

    // creationTime was assigned at OMRequestTestUtils.addKeyToTable
    // modificationTime was assigned at
    // doPreExecute(createAllocateBlockRequest())
    assertThat(omKeyInfo.getCreationTime())
        .isLessThanOrEqualTo(omKeyInfo.getModificationTime());

    // Check data of the block
    OzoneManagerProtocolProtos.KeyLocation keyLocation =
        modifiedOmRequest.getAllocateBlockRequest().getKeyLocation();

    omKeyLocationInfo =
        omKeyInfo.getLatestVersionLocations().createLocationList();

    assertEquals(1, omKeyLocationInfo.size());

    assertEquals(keyLocation.getBlockID().getContainerBlockID()
        .getContainerID(), omKeyLocationInfo.get(0).getContainerID());

    assertEquals(keyLocation.getBlockID().getContainerBlockID()
            .getLocalID(), omKeyLocationInfo.get(0).getLocalID());

  }

  @Nonnull
  protected OMAllocateBlockRequest getOmAllocateBlockRequest(
          OMRequest modifiedOmRequest) {
    return new OMAllocateBlockRequest(modifiedOmRequest, BucketLayout.DEFAULT);
  }

  @Test
  public void testValidateAndUpdateCacheWithVolumeNotFound() throws Exception {

    OMRequest modifiedOmRequest =
        doPreExecute(createAllocateBlockRequest(OzoneStoragePolicy.getDefaultPolicy()));

    OMAllocateBlockRequest omAllocateBlockRequest =
            getOmAllocateBlockRequest(modifiedOmRequest);


    OMClientResponse omAllocateBlockResponse =
        omAllocateBlockRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertSame(omAllocateBlockResponse.getOMResponse().getStatus(),
        OzoneManagerProtocolProtos.Status.VOLUME_NOT_FOUND);

  }

  @Test
  public void testValidateAndUpdateCacheWithBucketNotFound() throws Exception {

    OMRequest modifiedOmRequest =
        doPreExecute(createAllocateBlockRequest(OzoneStoragePolicy.getDefaultPolicy()));

    OMAllocateBlockRequest omAllocateBlockRequest =
            getOmAllocateBlockRequest(modifiedOmRequest);


    // Added only volume to DB.
    OMRequestTestUtils.addVolumeToDB(volumeName, OzoneConsts.OZONE,
        omMetadataManager);

    OMClientResponse omAllocateBlockResponse =
        omAllocateBlockRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertSame(omAllocateBlockResponse.getOMResponse().getStatus(),
        OzoneManagerProtocolProtos.Status.BUCKET_NOT_FOUND);

  }

  @Test
  public void testValidateAndUpdateCacheWithKeyNotFound() throws Exception {

    OMRequest modifiedOmRequest =
        doPreExecute(createAllocateBlockRequest(OzoneStoragePolicy.getDefaultPolicy()));

    OMAllocateBlockRequest omAllocateBlockRequest =
            getOmAllocateBlockRequest(modifiedOmRequest);

    // Add volume, bucket entries to DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager, omAllocateBlockRequest.getBucketLayout());


    OMClientResponse omAllocateBlockResponse =
        omAllocateBlockRequest.validateAndUpdateCache(ozoneManager, 100L);

    assertSame(omAllocateBlockResponse.getOMResponse().getStatus(),
        OzoneManagerProtocolProtos.Status.KEY_NOT_FOUND);

  }

  @Test
  public void testPreExecuteUsesPolicyStoredOnOpenKey() throws Exception {
    // The bucket policy changed to HOT after the key was opened with COLD.
    addVolumeAndBucketWithPolicy(OzoneStoragePolicy.HOT, false);
    addKeyToOpenKeyTable(volumeName, bucketName, OzoneStoragePolicy.COLD);

    // The client does not send the policy back.
    doPreExecute(createAllocateBlockRequest());

    verifyPolicySentToScm(OzoneStoragePolicy.COLD, false);
  }

  @Test
  public void testPreExecuteUsesBucketPolicyWhenOpenKeyHasNoPolicy() throws Exception {
    // The key was opened before storage policy support was finalized, so it has no policy. The bucket policy applies.
    addVolumeAndBucketWithPolicy(OzoneStoragePolicy.COLD, false);
    addKeyToOpenKeyTable(volumeName, bucketName, null);

    doPreExecute(createAllocateBlockRequest());

    verifyPolicySentToScm(OzoneStoragePolicy.COLD, false);
  }

  @Test
  public void testPreExecuteUsesDefaultPolicyWhenOpenKeyAndBucketHaveNoPolicy() throws Exception {
    addVolumeAndBucketWithPolicy(null, true);
    addKeyToOpenKeyTable(volumeName, bucketName, null);

    doPreExecute(createAllocateBlockRequest());

    verifyPolicySentToScm(OzoneStoragePolicy.getDefaultPolicy(), true);
  }

  @Test
  public void testPreExecuteWithKeyNotFound() throws Exception {
    addVolumeAndBucketWithPolicy(OzoneStoragePolicy.HOT, true);

    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());

    assertThatThrownBy(() -> request.preExecute(ozoneManager))
        .isInstanceOfSatisfying(OMException.class,
            e -> assertThat(e.getResult()).isEqualTo(OMException.ResultCodes.KEY_NOT_FOUND));
    verify(scmBlockLocationProtocol, never()).allocateBlock(anyLong(), anyInt(), any(), any(), any(), any(),
        any(StoragePolicy.class), anyBoolean());
  }

  @Test
  public void testPreExecuteUsesPolicySentByClient() throws Exception {
    // No open key is needed when the client sends the policy; the fallback flag still comes from the bucket.
    addVolumeAndBucketWithPolicy(OzoneStoragePolicy.HOT, false);

    doPreExecute(createAllocateBlockRequest(OzoneStoragePolicy.COLD));

    verifyPolicySentToScm(OzoneStoragePolicy.COLD, false);
  }

  /**
   * This method calls preExecute and verify the modified request.
   * @param originalOMRequest
   * @return OMRequest - modified request returned from preExecute.
   * @throws Exception
   */
  protected OMRequest doPreExecute(OMRequest originalOMRequest)
      throws Exception {

    OMAllocateBlockRequest omAllocateBlockRequest =
            getOmAllocateBlockRequest(originalOMRequest);

    OMRequest modifiedOmRequest =
        omAllocateBlockRequest.preExecute(ozoneManager);


    assertEquals(originalOMRequest.getCmdType(),
        modifiedOmRequest.getCmdType());
    assertEquals(originalOMRequest.getClientId(),
        modifiedOmRequest.getClientId());

    assertTrue(modifiedOmRequest.hasAllocateBlockRequest());
    AllocateBlockRequest allocateBlockRequest =
        modifiedOmRequest.getAllocateBlockRequest();
    // Time should be set
    assertThat(allocateBlockRequest.getKeyArgs().getModificationTime())
        .isGreaterThan(0);

    // KeyLocation should be set.
    assertTrue(allocateBlockRequest.hasKeyLocation());
    assertEquals(CONTAINER_ID,
        allocateBlockRequest.getKeyLocation().getBlockID()
            .getContainerBlockID().getContainerID());
    assertEquals(LOCAL_ID,
        allocateBlockRequest.getKeyLocation().getBlockID()
            .getContainerBlockID().getLocalID());
    assertTrue(allocateBlockRequest.getKeyLocation().hasPipeline());

    assertEquals(allocateBlockRequest.getClientID(),
        allocateBlockRequest.getClientID());

    return modifiedOmRequest;
  }

  @Test
  public void testAllocateBlockSendsClientMachineToScmWhenFlagOff() throws Exception {
    // Flag off (default): OM must NOT sort; SCM receives the real client address
    // so it performs the sort.
    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(false);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequestWithSort());
    preExecuteWithClient(request, "1.2.3.4");

    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    verify(scmBlockLocationProtocol).allocateBlock(anyLong(), anyInt(), any(),
        any(), any(), clientMachine.capture(), any(StoragePolicy.class), anyBoolean());
    assertEquals("1.2.3.4", clientMachine.getValue());
    verify(mockKeyManager, never()).resolveClientForWrite(anyString(), any());
    verify(mockKeyManager, never()).sortDatanodesForWrite(any(), anyString(), any(), any());
  }

  @Test
  public void testAllocateBlockDoesNotSendClientMachineToScm() throws Exception {
    // OM now sorts the write pipeline locally, so SCM must receive an empty
    // clientMachine even when the client requests sorted datanodes.
    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(mockKeyManager.resolveClientForWrite(anyString(), any())).thenReturn(mock(Node.class));
    when(mockKeyManager.sortDatanodesForWrite(any(), any(), any(), any()))
        .thenAnswer(inv -> inv.getArgument(0));
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequestWithSort());
    preExecuteWithClient(request, "1.2.3.4");

    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    verify(scmBlockLocationProtocol).allocateBlock(anyLong(), anyInt(), any(),
        any(), any(), clientMachine.capture(), any(StoragePolicy.class), anyBoolean());
    assertEquals("", clientMachine.getValue());
  }

  @Test
  public void testAllocateBlockFallsBackToScmWhenTopologyUnavailable() throws Exception {
    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequestWithSort());
    preExecuteWithClient(request, "1.2.3.4");

    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    verify(scmBlockLocationProtocol).allocateBlock(anyLong(), anyInt(), any(),
        any(), any(), clientMachine.capture(), any(StoragePolicy.class), anyBoolean());
    assertEquals("1.2.3.4", clientMachine.getValue());
    verify(mockKeyManager, never()).resolveClientForWrite(anyString(), any());
    verify(mockKeyManager, never()).sortDatanodesForWrite(any(), anyString(), any(), any());
  }

  @Test
  public void testAllocateBlockFallsBackToScmWhenClientUnresolved() throws Exception {
    // Flag on and topology available, but OM cannot place the client in its
    // topology: OM must not sort, and SCM receives the client address so it can
    // try with its own node manager and mapping.
    List<DatanodeDetails> nodes = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    List<DatanodeDetails> scmOrder = new ArrayList<>(nodes);
    Collections.reverse(scmOrder);
    Pipeline pipeline = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes)
        .setNodesInOrder(scmOrder)
        .build();
    AllocatedBlock block = new AllocatedBlock.Builder().setPipeline(pipeline)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID, LOCAL_ID)).build();
    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), clientMachine.capture(), any(StoragePolicy.class), anyBoolean()))
        .thenReturn(Collections.singletonList(block));

    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(mockKeyManager.resolveClientForWrite(anyString(), any())).thenReturn(null);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());
    List<OmKeyLocationInfo> locations = request.allocateBlock(replicationConfig,
        new ExcludeList(), scmBlockSize, true,
        UserInfo.newBuilder().setRemoteAddress("1.2.3.4").build(), ozoneManager,
        OzoneStoragePolicy.getDefaultPolicy(), true);

    assertEquals("1.2.3.4", clientMachine.getValue());
    verify(mockKeyManager, times(1)).resolveClientForWrite(eq("1.2.3.4"), any());
    verify(mockKeyManager, never()).sortDatanodesForWrite(any(), anyString(), any(), any());
    assertEquals(1, locations.size());
    // SCM's order is kept as-is.
    assertEquals(scmOrder, locations.get(0).getPipeline().getNodesInOrder());
  }

  @Test
  public void testAllocateBlockResolvesClientOnceAcrossPipelines() throws Exception {
    // Two blocks on two different pipelines (different datanode sets): the
    // client is resolved once for the request and reused for both sorts.
    List<DatanodeDetails> nodes1 = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    List<DatanodeDetails> nodes2 = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    Pipeline pipeline1 = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes1)
        .build();
    Pipeline pipeline2 = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes2)
        .build();
    AllocatedBlock block1 = new AllocatedBlock.Builder().setPipeline(pipeline1)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID, LOCAL_ID)).build();
    AllocatedBlock block2 = new AllocatedBlock.Builder().setPipeline(pipeline2)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID + 1, LOCAL_ID + 1)).build();
    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), clientMachine.capture(), any(StoragePolicy.class), anyBoolean()))
        .thenReturn(Arrays.asList(block1, block2));

    Node client = mock(Node.class);
    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(mockKeyManager.resolveClientForWrite(eq("1.2.3.4"), any())).thenReturn(client);
    when(mockKeyManager.sortDatanodesForWrite(any(), any(), any(), any()))
        .thenAnswer(inv -> inv.getArgument(0));
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());
    List<OmKeyLocationInfo> locations = request.allocateBlock(replicationConfig,
        new ExcludeList(), 2 * scmBlockSize, true,
        UserInfo.newBuilder().setRemoteAddress("1.2.3.4").build(), ozoneManager,
        OzoneStoragePolicy.getDefaultPolicy(), true);

    assertEquals(2, locations.size());
    // OM sorts, so SCM is told not to.
    assertEquals("", clientMachine.getValue());
    verify(mockKeyManager, times(1)).resolveClientForWrite(eq("1.2.3.4"), any());
    verify(mockKeyManager, times(2)).sortDatanodesForWrite(any(), eq("1.2.3.4"), eq(client), any());
  }

  @Test
  public void testAllocateBlockSortsSharedPipelineOnce() throws Exception {
    // Two blocks on the same 3-node pipeline must be sorted once, and the
    // sorted order must land in every block's pipeline.
    List<DatanodeDetails> nodes = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    Pipeline pipeline = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes)
        .build();
    AllocatedBlock.Builder blockBuilder =
        new AllocatedBlock.Builder().setPipeline(pipeline);
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), anyString(), any(StoragePolicy.class), anyBoolean())).thenAnswer(inv -> {
          int num = inv.getArgument(1);
          List<AllocatedBlock> blocks = new ArrayList<>(num);
          for (int i = 0; i < num; i++) {
            blockBuilder.setContainerBlockID(
                new ContainerBlockID(CONTAINER_ID + i, LOCAL_ID + i));
            blocks.add(blockBuilder.build());
          }
          return blocks;
        });

    List<DatanodeDetails> sortedOrder = new ArrayList<>(nodes);
    Collections.reverse(sortedOrder);
    Node client = mock(Node.class);
    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(mockKeyManager.resolveClientForWrite(eq("1.2.3.4"), any())).thenReturn(client);
    when(mockKeyManager.sortDatanodesForWrite(any(), any(), any(), any()))
        .thenAnswer(inv -> sortedOrder);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequest());
    // requestedSize spans two scmBlockSize blocks on the same pipeline.
    List<OmKeyLocationInfo> locations = request.allocateBlock(replicationConfig,
        new ExcludeList(), 2 * scmBlockSize, true,
        UserInfo.newBuilder().setRemoteAddress("1.2.3.4").build(), ozoneManager,
        OzoneStoragePolicy.getDefaultPolicy(), true);

    // Sorted once for the shared pipeline...
    verify(mockKeyManager, times(1)).resolveClientForWrite(eq("1.2.3.4"), any());
    verify(mockKeyManager, times(1)).sortDatanodesForWrite(any(), eq("1.2.3.4"), eq(client), any());
    // ...and the sorted order is applied to every block's pipeline.
    assertEquals(2, locations.size());
    for (OmKeyLocationInfo location : locations) {
      assertEquals(sortedOrder, location.getPipeline().getNodesInOrder());
    }
  }

  @Test
  public void testAllocateBlockKeepsPerPipelineOrderWhenSortSkipped() throws Exception {
    // Pipelines sharing a datanode set must keep their own order when sorting is skipped.
    DatanodeDetails a = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails b = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails c = MockDatanodeDetails.randomDatanodeDetails();
    List<DatanodeDetails> nodes1 = Arrays.asList(a, b, c);
    List<DatanodeDetails> nodes2 = Arrays.asList(c, b, a);
    // Use a different nodesInOrder to catch a skipped sort overwriting it with getNodes().
    List<DatanodeDetails> inOrder1 = Arrays.asList(b, c, a);
    List<DatanodeDetails> inOrder2 = Arrays.asList(a, c, b);
    Pipeline pipeline1 = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes1)
        .setNodesInOrder(inOrder1)
        .build();
    Pipeline pipeline2 = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes2)
        .setNodesInOrder(inOrder2)
        .build();
    AllocatedBlock block1 = new AllocatedBlock.Builder().setPipeline(pipeline1)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID, LOCAL_ID)).build();
    AllocatedBlock block2 = new AllocatedBlock.Builder().setPipeline(pipeline2)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID + 1, LOCAL_ID + 1)).build();
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), anyString(), any(StoragePolicy.class), anyBoolean()))
        .thenReturn(Arrays.asList(block1, block2));

    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(mockKeyManager.resolveClientForWrite(anyString(), any())).thenReturn(mock(Node.class));
    when(mockKeyManager.sortDatanodesForWrite(any(), any(), any(), any())).thenReturn(null);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequest());
    List<OmKeyLocationInfo> locations = request.allocateBlock(replicationConfig,
        new ExcludeList(), 2 * scmBlockSize, true,
        UserInfo.newBuilder().setRemoteAddress("1.2.3.4").build(), ozoneManager,
        OzoneStoragePolicy.getDefaultPolicy(), true);

    assertEquals(2, locations.size());
    assertEquals(inOrder1, locations.get(0).getPipeline().getNodesInOrder());
    assertEquals(inOrder2, locations.get(1).getPipeline().getNodesInOrder());
  }

  @Test
  public void testAllocateBlockKeepsOrderWhenRemoteAddressEmpty() throws Exception {
    // Sort enabled and topology available, but the client has no remote address:
    // OM must not sort, SCM receives an empty clientMachine, and the pipeline
    // order is preserved.
    List<DatanodeDetails> nodes = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    Pipeline pipeline = Pipeline.newBuilder()
        .setState(Pipeline.PipelineState.OPEN)
        .setId(PipelineID.randomId())
        .setReplicationConfig(
            StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setNodes(nodes)
        .build();
    AllocatedBlock block = new AllocatedBlock.Builder().setPipeline(pipeline)
        .setContainerBlockID(new ContainerBlockID(CONTAINER_ID, LOCAL_ID)).build();
    ArgumentCaptor<String> clientMachine = ArgumentCaptor.forClass(String.class);
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(),
        anyString(), any(ExcludeList.class), clientMachine.capture(), any(StoragePolicy.class), anyBoolean()))
        .thenReturn(Collections.singletonList(block));

    KeyManager mockKeyManager = mock(KeyManager.class);
    when(mockKeyManager.isSortDatanodesForWriteEnabled()).thenReturn(true);
    when(ozoneManager.getKeyManager()).thenReturn(mockKeyManager);
    when(ozoneManager.getClusterMapAllowNull()).thenReturn(mock(NetworkTopology.class));

    OMAllocateBlockRequest request =
        getOmAllocateBlockRequest(createAllocateBlockRequest());
    List<OmKeyLocationInfo> locations = request.allocateBlock(replicationConfig,
        new ExcludeList(), scmBlockSize, true,
        UserInfo.newBuilder().setRemoteAddress("").build(), ozoneManager,
        OzoneStoragePolicy.getDefaultPolicy(), true);

    assertEquals("", clientMachine.getValue());
    verify(mockKeyManager, never()).resolveClientForWrite(anyString(), any());
    verify(mockKeyManager, never()).sortDatanodesForWrite(any(), anyString(), any(), any());
    assertEquals(1, locations.size());
    // Assert the write order (nodesInOrder), which copyWithNodesInOrder would
    // have changed had OM sorted; it must stay as the original pipeline order.
    assertEquals(nodes, locations.get(0).getPipeline().getNodesInOrder());
  }

  @Test
  public void sortDatanodesForWriteRequiresClientMachine() {
    List<DatanodeDetails> nodes = Arrays.asList(
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails(),
        MockDatanodeDetails.randomDatanodeDetails());
    assertThrows(IllegalArgumentException.class,
        () -> keyManager.sortDatanodesForWrite(nodes, "", mock(Node.class), mock(NetworkTopology.class)));
    assertThrows(IllegalArgumentException.class,
        () -> keyManager.resolveClientForWrite("", mock(NetworkTopology.class)));
  }

  @Test
  public void sortDatanodesForWriteRequiresClient() {
    NullPointerException exception = assertThrows(NullPointerException.class,
        () -> keyManager.sortDatanodesForWrite(Collections.emptyList(), "1.2.3.4", null, mock(NetworkTopology.class)));
    assertEquals("client is null", exception.getMessage());
  }

  // Like createAllocateBlockRequest, but sets sortDatanodes so preExecute
  // resolves the client address from the RPC context.
  private OMRequest createAllocateBlockRequestWithSort() {
    KeyArgs keyArgs = KeyArgs.newBuilder()
        .setVolumeName(volumeName).setBucketName(bucketName).setKeyName(keyName)
        .setFactor(((RatisReplicationConfig) replicationConfig).getReplicationFactor())
        .setType(replicationConfig.getReplicationType())
        .setStoragePolicy(OzoneStoragePolicy.toProto(OzoneStoragePolicy.getDefaultPolicy()))
        .setSortDatanodes(true)
        .build();
    AllocateBlockRequest allocateBlockRequest = AllocateBlockRequest.newBuilder()
        .setClientID(clientID).setKeyArgs(keyArgs).build();
    return OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.AllocateBlock)
        .setClientId(UUID.randomUUID().toString())
        .setAllocateBlockRequest(allocateBlockRequest).build();
  }

  // Run preExecute with a mocked RPC context so UserInfo carries clientAddress,
  // the way an OM RPC handler thread would see it.
  private void preExecuteWithClient(OMAllocateBlockRequest request, String clientAddress) throws Exception {
    InetAddress clientIp = InetAddress.getByAddress(clientAddress, InetAddress.getByName(clientAddress).getAddress());
    UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
    try (MockedStatic<Server> mockedRpcServer = mockStatic(Server.class)) {
      mockedRpcServer.when(Server::getRemoteUser).thenReturn(ugi);
      mockedRpcServer.when(Server::getRemoteIp).thenReturn(clientIp);
      request.preExecute(ozoneManager);
    }
  }

  private void addVolumeAndBucketWithPolicy(StoragePolicy storagePolicy, boolean allowFallback) throws Exception {
    final OmBucketInfo bucket = OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName, omMetadataManager,
        getBucketLayout(), storagePolicy, allowFallback);
    // OMKeyRequestTests stubs OzoneManager#getBucketInfo with an empty bucket, which preExecute reads.
    when(ozoneManager.getBucketInfo(volumeName, bucketName)).thenReturn(bucket);
  }

  @Test
  public void testOrdinaryRequestUsesSixArgumentAllocation() throws Exception {
    when(ozoneManager.getWritePlacement(any())).thenReturn(OmWritePlacement.ORDINARY);
    addVolumeAndBucketWithPolicy(null, true);
    addKeyToOpenKeyTable(volumeName, bucketName);
    IOException failure = new IOException("SCM unavailable");
    when(scmBlockLocationProtocol.allocateBlock(anyLong(), anyInt(), any(), any(), any(), any())).thenThrow(failure);
    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());
    assertSame(failure, assertThrows(IOException.class, () -> request.preExecute(ozoneManager)));
    verify(scmBlockLocationProtocol, never()).allocateBlock(anyLong(), anyInt(), any(), any(), any(), any(),
        any(), anyBoolean());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testOffRejectsAllocationForRecordedPolicy(boolean policyOnBucket) throws Exception {
    when(ozoneManager.getWritePlacement(any())).thenReturn(OmWritePlacement.ORDINARY);
    addVolumeAndBucketWithPolicy(policyOnBucket ? OzoneStoragePolicy.WARM : null, true);
    addKeyToOpenKeyTable(volumeName, bucketName, policyOnBucket ? null : OzoneStoragePolicy.HOT);
    OMAllocateBlockRequest request = getOmAllocateBlockRequest(createAllocateBlockRequest());
    assertEquals(OMException.ResultCodes.INVALID_REQUEST,
        assertThrows(OMException.class, () -> request.preExecute(ozoneManager)).getResult());
    verify(scmBlockLocationProtocol, never()).allocateBlock(anyLong(), anyInt(), any(), any(), any(), any());
    verify(scmBlockLocationProtocol, never()).allocateBlock(anyLong(), anyInt(), any(), any(), any(), any(),
        any(), anyBoolean());
  }

  private void verifyPolicySentToScm(StoragePolicy expectedPolicy, boolean expectedAllowFallback) throws Exception {
    ArgumentCaptor<StoragePolicy> policy = ArgumentCaptor.forClass(StoragePolicy.class);
    ArgumentCaptor<Boolean> allowFallback = ArgumentCaptor.forClass(Boolean.class);
    verify(scmBlockLocationProtocol).allocateBlock(anyLong(), anyInt(), any(), any(), any(), any(),
        policy.capture(), allowFallback.capture());
    assertThat(policy.getValue()).isEqualTo(expectedPolicy);
    assertThat(allowFallback.getValue()).isEqualTo(expectedAllowFallback);
  }

  protected OMRequest createAllocateBlockRequest() {
    return createAllocateBlockRequest(null);
  }

  /** Creates the request the way a client sends it: without a policy when {@code storagePolicy} is null. */
  protected OMRequest createAllocateBlockRequest(StoragePolicy storagePolicy) {

    KeyArgs.Builder keyArgsBuilder = KeyArgs.newBuilder()
        .setVolumeName(volumeName).setBucketName(bucketName)
        .setKeyName(keyName)
        .setFactor(((RatisReplicationConfig) replicationConfig).getReplicationFactor())
        .setType(replicationConfig.getReplicationType());
    if (storagePolicy != null) {
      keyArgsBuilder.setStoragePolicy(OzoneStoragePolicy.toProto(storagePolicy));
    }
    KeyArgs keyArgs = keyArgsBuilder.build();

    AllocateBlockRequest allocateBlockRequest =
        AllocateBlockRequest.newBuilder().setClientID(clientID)
            .setKeyArgs(keyArgs).build();

    return OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.AllocateBlock)
        .setClientId(UUID.randomUUID().toString())
        .setAllocateBlockRequest(allocateBlockRequest).build();

  }

  protected String addKeyToOpenKeyTable(String volumeName, String bucketName)
          throws Exception {
    return addKeyToOpenKeyTable(volumeName, bucketName, null);
  }

  /** Adds the open key with the given stored policy; null leaves it unset, as for a key opened before the upgrade. */
  protected String addKeyToOpenKeyTable(String volumeName, String bucketName, StoragePolicy storagePolicy)
          throws Exception {
    OmKeyInfo omKeyInfo = OMRequestTestUtils.createOmKeyInfo(volumeName, bucketName, keyName, replicationConfig)
        .setStoragePolicy(storagePolicy)
        .build();
    OMRequestTestUtils.addKeyToTable(true, false, omKeyInfo, clientID, 0L, omMetadataManager);
    return "";
  }
}
