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

package org.apache.hadoop.hdds.scm;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.tracing.InMemorySpanCollectorForTesting;
import org.junit.jupiter.api.Test;

/**
 * Tests the spans of {@link XceiverClientGrpc}.
 */
class TestXceiverClientGrpcTracing {

  @Test
  void testGetBlockRequestIsRecordedOnSpan() throws IOException {
    ContainerCommandRequestProto request = request(ContainerProtos.Type.GetBlock)
        .setGetBlock(ContainerProtos.GetBlockRequestProto.newBuilder().setBlockID(blockID()))
        .build();
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("client");
         XceiverClientGrpc client = newClient()) {
      client.sendCommand(request);

      collector.assertAttribute("XceiverClientGrpc.GetBlock", "hdds.container.id", 1L);
      collector.assertAttribute("XceiverClientGrpc.GetBlock", "hdds.block.local_id", 2L);
      collector.assertNoAttribute("XceiverClientGrpc.GetBlock", "hdds.chunk.offset");
    }
  }

  @Test
  void testReadChunkRequestIsRecordedOnSpan() throws IOException {
    ContainerCommandRequestProto request = request(ContainerProtos.Type.ReadChunk)
        .setReadChunk(ContainerProtos.ReadChunkRequestProto.newBuilder()
            .setBlockID(blockID())
            .setChunkData(ContainerProtos.ChunkInfo.newBuilder()
                .setChunkName("chunk")
                .setOffset(8)
                .setLen(4)
                .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
                    .setType(ContainerProtos.ChecksumType.NONE)
                    .setBytesPerChecksum(4))))
        .build();
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("client");
         XceiverClientGrpc client = newClient()) {
      client.sendCommand(request);

      collector.assertAttribute("XceiverClientGrpc.ReadChunk", "hdds.container.id", 1L);
      collector.assertAttribute("XceiverClientGrpc.ReadChunk", "hdds.block.local_id", 2L);
      collector.assertAttribute("XceiverClientGrpc.ReadChunk", "hdds.chunk.offset", 8L);
      collector.assertAttribute("XceiverClientGrpc.ReadChunk", "hdds.chunk.length", 4L);
    }
  }

  private static XceiverClientGrpc newClient() throws IOException {
    return new XceiverClientGrpc(MockPipeline.createSingleNodePipeline(), new OzoneConfiguration()) {
      @Override
      public XceiverClientReply sendCommandAsync(ContainerCommandRequestProto request,
          DatanodeDetails dn) {
        return new XceiverClientReply(CompletableFuture.completedFuture(ContainerCommandResponseProto.newBuilder()
            .setCmdType(request.getCmdType()).setResult(ContainerProtos.Result.SUCCESS).build()));
      }
    };
  }

  private static ContainerCommandRequestProto.Builder request(ContainerProtos.Type type) {
    return ContainerCommandRequestProto.newBuilder()
        .setCmdType(type)
        .setContainerID(1L)
        .setDatanodeUuid("dn");
  }

  private static ContainerProtos.DatanodeBlockID blockID() {
    return ContainerProtos.DatanodeBlockID.newBuilder().setContainerID(1L).setLocalID(2L).build();
  }
}
