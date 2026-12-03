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

package org.apache.hadoop.ozone.container.common.transport.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.XceiverClientGrpc;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.ratis.thirdparty.io.grpc.InternalChannelz;
import org.apache.ratis.thirdparty.io.grpc.InternalChannelz.ServerStats;
import org.apache.ratis.thirdparty.io.grpc.InternalInstrumented;
import org.apache.ratis.thirdparty.io.grpc.InternalWithLogId;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelOption;
import org.junit.jupiter.api.Test;

/** Tests for {@link XceiverServerGrpc}'s connection settings. */
class TestXceiverServerGrpc {

  @Test
  void serverAppliesChildWaterMarkToConnections() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OzoneConfigKeys.HDDS_CONTAINER_IPC_RANDOM_PORT, true);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    ContainerDispatcher dispatcher = mock(ContainerDispatcher.class);
    when(dispatcher.dispatch(any(), any()))
        .thenAnswer(invocation -> ContainerTestHelper.getCreateContainerResponse(invocation.getArgument(0)));
    ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    XceiverServerGrpc server = new XceiverServerGrpc(pipeline.getFirstNode(), conf, executor, dispatcher, null);
    server.start();
    XceiverClientGrpc client = new XceiverClientGrpc(pipeline, conf);
    try {
      client.connect();
      client.sendCommand(ContainerTestHelper.getCreateContainerRequest(ContainerTestHelper.getTestContainerID(),
          pipeline));
      assertThat(connectionWaterMarks(server.getIPCPort()))
          .hasSize(1)
          .containsOnly(XceiverServerGrpc.CHILD_WRITE_BUFFER_WATER_MARK.toString());
    } finally {
      client.close();
      server.stop();
      executor.shutdownNow();
    }
  }

  /**
   * NettyServerBuilder has no getter for child options, so this reads the options of the accepted connections from
   * gRPC's channelz. It relies on the Internal* channelz API and on how channelz formats an option value (toString()).
   * @return the write-buffer watermarks of the server's connections on port, as gRPC's channelz reports them
   */
  private static List<String> connectionWaterMarks(int port) {
    InternalChannelz channelz = InternalChannelz.instance();
    List<String> waterMarks = new ArrayList<>();
    for (InternalInstrumented<ServerStats> grpcServer : channelz.getServers(0, 100).servers) {
      for (InternalWithLogId socket : channelz.getServerSockets(InternalChannelz.id(grpcServer), 0, 100).sockets) {
        InternalChannelz.SocketStats stats;
        try {
          stats = channelz.getSocket(InternalChannelz.id(socket)).getStats().get();
        } catch (InterruptedException | ExecutionException e) {
          throw new IllegalStateException(e);
        }
        if (((InetSocketAddress) stats.local).getPort() == port) {
          waterMarks.add(stats.socketOptions.others.get(ChannelOption.WRITE_BUFFER_WATER_MARK.name()));
        }
      }
    }
    return waterMarks;
  }
}
