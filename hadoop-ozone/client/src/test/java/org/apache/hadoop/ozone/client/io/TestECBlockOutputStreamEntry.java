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

package org.apache.hadoop.ozone.client.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.ContainerClientMetrics;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamBufferArgs;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientManager;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.scm.storage.BufferPool;
import org.apache.hadoop.hdds.scm.storage.ECBlockOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;

/**
 * {@link ECBlockOutputStreamEntry} tests.
 */
public class TestECBlockOutputStreamEntry {

  @Test
  public void
      testAcquireDifferentClientForECBlocksOnTheSameHostButDifferentPort()
      throws IOException {
    PipelineID randomId = PipelineID.randomId();
    ReplicationConfig ecReplicationConfig =
        new ECReplicationConfig("RS-3-2-1024k");
    DatanodeDetails node1 = aNode("127.0.0.1", "localhost", 2001);
    DatanodeDetails node2 = aNode("127.0.0.1", "localhost", 2002);
    DatanodeDetails node3 = aNode("127.0.0.1", "localhost", 2003);
    DatanodeDetails node4 = aNode("127.0.0.1", "localhost", 2004);
    DatanodeDetails node5 = aNode("127.0.0.1", "localhost", 2005);
    List<DatanodeDetails> nodes =
        Arrays.asList(node1, node2, node3, node4, node5);
    Pipeline anECPipeline = Pipeline.newBuilder()
        .setId(randomId)
        .setReplicationConfig(ecReplicationConfig)
        .setState(Pipeline.PipelineState.OPEN)
        .setNodes(nodes)
        .build();
    try (XceiverClientManager manager =
        new XceiverClientManager(new OzoneConfiguration())) {
      HashSet<XceiverClientSpi> clients = new HashSet<>();
      final ECBlockOutputStreamEntry.Builder b = new ECBlockOutputStreamEntry.Builder();
      b.setXceiverClientManager(manager)
          .setPipeline(anECPipeline);
      final ECBlockOutputStreamEntry entry = b.build();
      for (int i = 0; i < nodes.size(); i++) {
        clients.add(
            manager.acquireClient(
                entry.createSingleECBlockPipeline(
                    anECPipeline, nodes.get(i), i
                )));
      }
      assertEquals(5, clients.size());
    }
  }

  @Test
  public void
      testAcquireDifferentClientForECBlocksOnTheSameHostWithSomeOnSamePortAlso()
      throws IOException {
    PipelineID randomId = PipelineID.randomId();
    ReplicationConfig ecReplicationConfig =
        new ECReplicationConfig("RS-3-2-1024k");
    DatanodeDetails node1 = aNode("127.0.0.1", "localhost", 2001);
    DatanodeDetails node2 = aNode("127.0.0.1", "localhost", 2001);
    DatanodeDetails node3 = aNode("127.0.0.1", "localhost", 2003);
    DatanodeDetails node4 = aNode("127.0.0.1", "localhost", 2001);
    DatanodeDetails node5 = aNode("127.0.0.1", "localhost", 2005);
    List<DatanodeDetails> nodes =
        Arrays.asList(node1, node2, node3, node4, node5);
    Pipeline anECPipeline = Pipeline.newBuilder()
        .setId(randomId)
        .setReplicationConfig(ecReplicationConfig)
        .setState(Pipeline.PipelineState.OPEN)
        .setNodes(nodes)
        .build();
    try (XceiverClientManager manager =
        new XceiverClientManager(new OzoneConfiguration())) {
      HashSet<XceiverClientSpi> clients = new HashSet<>();
      final ECBlockOutputStreamEntry.Builder b = new ECBlockOutputStreamEntry.Builder();
      b.setXceiverClientManager(manager)
          .setPipeline(anECPipeline);
      final ECBlockOutputStreamEntry entry = b.build();
      for (int i = 0; i < nodes.size(); i++) {
        clients.add(
            manager.acquireClient(
                entry.createSingleECBlockPipeline(
                    anECPipeline, nodes.get(i), i
                )));
      }
      assertEquals(3, clients.size());
      assertEquals(1,
          clients.stream().filter(c -> c.getRefcount() == 3).count());
      assertEquals(2,
          clients.stream().filter(c -> c.getRefcount() == 1).count());
    }
  }

  /**
   * Every node stream of an EC block gets the storage type of the entry, so that it is sent to the datanodes.
   */
  @ParameterizedTest
  @NullSource
  @EnumSource(value = StorageType.class, names = {"SSD", "DISK", "ARCHIVE"})
  public void testNodeStreamsGetStorageTypeOfEntry(StorageType storageType) throws IOException {
    ECReplicationConfig replicationConfig = new ECReplicationConfig("RS-3-2-1024k");
    List<DatanodeDetails> nodes = IntStream.range(0, replicationConfig.getRequiredNodes())
        .mapToObj(i -> aNode("127.0.0.1", "localhost", 2001 + i))
        .collect(Collectors.toList());
    Pipeline pipeline = Pipeline.newBuilder()
        .setId(PipelineID.randomId())
        .setReplicationConfig(replicationConfig)
        .setState(Pipeline.PipelineState.OPEN)
        .setNodes(nodes)
        .build();
    XceiverClientFactory clientFactory = mock(XceiverClientFactory.class);
    when(clientFactory.acquireClient(any())).thenReturn(mock(XceiverClientSpi.class));
    OzoneClientConfig clientConfig = new OzoneClientConfig();

    ECBlockOutputStreamEntry.Builder builder = new ECBlockOutputStreamEntry.Builder();
    builder.setBlockID(new BlockID(1, 1))
        .setXceiverClientManager(clientFactory)
        .setPipeline(pipeline)
        .setLength(1024)
        .setConfig(clientConfig)
        .setBufferPool(BufferPool.empty())
        .setClientMetrics(ContainerClientMetrics.acquire())
        .setStreamBufferArgs(StreamBufferArgs.getDefaultStreamBufferArgs(replicationConfig, clientConfig))
        .setExecutorServiceSupplier(() -> mock(ExecutorService.class))
        .setStorageType(storageType);
    ECBlockOutputStreamEntry entry = builder.build();

    entry.checkStream();

    for (int i = 0; i < replicationConfig.getRequiredNodes(); i++) {
      assertThat(((ECBlockOutputStream) entry.getOutputStream()).getStorageType()).isEqualTo(storageType);
      entry.useNextBlockStream();
    }
  }

  private DatanodeDetails aNode(String ip, String hostName, int port) {
    return DatanodeDetails.newBuilder()
        .setUuid(UUID.randomUUID())
        .setIpAddress(ip)
        .setHostName(hostName)
        .addPort(
            DatanodeDetails.newStandalonePort(port))
        .build();
  }
}
