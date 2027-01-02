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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.net.BindException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.PipelineReport;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.hdds.tracing.GrpcServerInterceptor;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.HddsServerUtil;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptors;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelOption;
import org.apache.ratis.thirdparty.io.netty.channel.EventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.ServerChannel;
import org.apache.ratis.thirdparty.io.netty.channel.WriteBufferWaterMark;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.Epoll;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SupportedCipherSuiteFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates a Grpc server endpoint that acts as the communication layer for
 * Ozone containers.
 */
public final class XceiverServerGrpc implements XceiverServerSpi {
  /**
   * Write-buffer watermarks of each client connection. Netty's default high watermark (64 KiB) is below one
   * positioned-read reply (64 KiB plus framing), so every reply flipped the connection unwritable and back, costing an
   * extra socket write. Raising it hardly changes memory use: replies wait in the flow controller's queue anyway. The
   * low watermark is half the high one, as in Netty's default, so a connection does not flip back on every small drain.
   */
  @VisibleForTesting
  static final WriteBufferWaterMark CHILD_WRITE_BUFFER_WATER_MARK = new WriteBufferWaterMark(512 << 10, 1 << 20);
  private static final Logger
      LOG = LoggerFactory.getLogger(XceiverServerGrpc.class);
  private int port;
  private DatanodeID id;
  private Server server;
  private final ContainerDispatcher storageContainer;
  private final GrpcXceiverService xceiverService;
  private boolean isStarted;
  private DatanodeDetails datanodeDetails;
  private EventLoopGroup eventLoopGroup;
  private final XceiverServerGrpcMetrics metrics;

  /**
   * Constructs a Grpc server class.
   *
   * @param conf - Configuration
   */
  public XceiverServerGrpc(DatanodeDetails datanodeDetails,
      ConfigurationSource conf, ThreadPoolExecutor executor,
      ContainerDispatcher dispatcher, CertificateClient caClient) {
    Objects.requireNonNull(conf, "conf == null");

    this.id = datanodeDetails.getID();
    this.datanodeDetails = datanodeDetails;
    this.port = conf.getInt(OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT,
        OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT_DEFAULT);

    if (conf.getBoolean(OzoneConfigKeys.HDDS_CONTAINER_IPC_RANDOM_PORT,
        OzoneConfigKeys.HDDS_CONTAINER_IPC_RANDOM_PORT_DEFAULT)) {
      this.port = 0;
    }

    ThreadPoolExecutor readExecutors = executor;
    DatanodeConfiguration dnConf = conf.getObject(DatanodeConfiguration.class);
    if (readExecutors == null) {
      // this branch is to avoid updating all existing related tests
      final int threadCountPerDisk = dnConf.getNumReadThreadPerVolume();
      final int numberOfDisks =
          HddsServerUtil.getDatanodeStorageDirs(conf).size();
      final int poolSize = threadCountPerDisk * numberOfDisks;
      final int soBacklog = dnConf.getGrpcSoBacklog();
      LOG.info("Datanode gRPC server SO_BACKLOG: {}", soBacklog);

      readExecutors = new ThreadPoolExecutor(poolSize, poolSize,
          60, TimeUnit.SECONDS,
          new LinkedBlockingQueue<>(),
          new ThreadFactoryBuilder().setDaemon(true)
              .setNameFormat(datanodeDetails.threadNamePrefix() +
                  "ChunkReader-%d")
              .build());
    }
    metrics = new XceiverServerGrpcMetrics(readExecutors, datanodeDetails.getUuidString(),
        conf.getInts(HddsConfigKeys.HDDS_METRICS_PERCENTILES_INTERVALS_KEY));

    ThreadFactory factory = new ThreadFactoryBuilder()
        .setDaemon(true)
        .setNameFormat(datanodeDetails.threadNamePrefix() +
            "ChunkReader-ELG-%d")
        .build();

    Class<? extends ServerChannel> channelType;
    if (Epoll.isAvailable()) {
      eventLoopGroup = new EpollEventLoopGroup(readExecutors.getCorePoolSize() / 10, factory);
      channelType = EpollServerSocketChannel.class;
    } else {
      eventLoopGroup = new NioEventLoopGroup(readExecutors.getCorePoolSize() / 10, factory);
      channelType = NioServerSocketChannel.class;
    }

    LOG.info("GrpcServer channel type {}", channelType.getSimpleName());
    xceiverService = new GrpcXceiverService(dispatcher, dnConf.getStreamReadFileIdleTimeout(),
        datanodeDetails.threadNamePrefix(), metrics);
    NettyServerBuilder nettyServerBuilder = NettyServerBuilder.forPort(port)
        .maxInboundMessageSize(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE)
        .bossEventLoopGroup(eventLoopGroup)
        .workerEventLoopGroup(eventLoopGroup)
        .channelType(channelType)
        .withOption(ChannelOption.SO_BACKLOG, dnConf.getGrpcSoBacklog())
        .withChildOption(ChannelOption.WRITE_BUFFER_WATER_MARK, CHILD_WRITE_BUFFER_WATER_MARK)
        .executor(timedExecutor(readExecutors, metrics))
        // If a client does not send an actual functional business RPC for 15 minutes,
        // the server kicks them off with a GOAWAY frame.
        .maxConnectionIdle(15, TimeUnit.MINUTES)
        // If the server receives absolutely zero network traffic from a client for
        // 5 minutes, the server proactively sends an HTTP/2 PING frame to verify
        // if the network wire or client machine is still alive.
        .keepAliveTime(5, TimeUnit.MINUTES)
        // If the server fires a ping and the client fails to respond with a
        // PING ACK within 30 seconds, the server assumes the socket is a dead
        // "zombie connection" and immediately destroys the TCP socket.
        .keepAliveTimeout(30, TimeUnit.SECONDS)
        .addService(ServerInterceptors.intercept(
            xceiverService.bindServiceWithZeroCopy(),
            new GrpcServerInterceptor()))
        .addTransportFilter(metrics.newTransportFilter());

    SecurityConfig secConf = new SecurityConfig(conf);
    if (secConf.isSecurityEnabled() && secConf.isGrpcTlsEnabled()) {
      try {
        SslContextBuilder sslClientContextBuilder = SslContextBuilder.forServer(
            caClient.getKeyManager());
        SslContextBuilder sslContextBuilder = GrpcSslContexts.configure(
            sslClientContextBuilder, secConf.getGrpcSslProvider());
        sslContextBuilder.protocols(secConf.getGrpcTlsProtocols());
        sslContextBuilder.ciphers(
            secConf.getGrpcTlsCiphers(),
            SupportedCipherSuiteFilter.INSTANCE);
        nettyServerBuilder.sslContext(sslContextBuilder.build());
      } catch (Exception ex) {
        LOG.error("Unable to setup TLS for secure datanode GRPC endpoint.", ex);
      }
    }
    server = nettyServerBuilder.build();
    storageContainer = dispatcher;
    metrics.register();
  }

  /**
   * Wraps the read executor so that each gRPC task records how long it waited before a thread ran it.
   */
  @VisibleForTesting
  static Executor timedExecutor(Executor readExecutor, XceiverServerGrpcMetrics metrics) {
    return task -> {
      final long submitNanos = System.nanoTime();
      readExecutor.execute(() -> {
        metrics.addReadExecutorQueueTime(System.nanoTime() - submitNanos);
        task.run();
      });
    };
  }

  @VisibleForTesting
  public XceiverServerGrpc(DatanodeDetails datanodeDetails, ConfigurationSource conf,
      ContainerDispatcher dispatcher, CertificateClient caClient) {
    this(datanodeDetails, conf, null, dispatcher, caClient);
  }

  @Override
  public int getIPCPort() {
    return this.port;
  }

  @Override
  public void start() throws IOException {
    if (!isStarted) {
      try {
        server.start();
      } catch (IOException e) {
        LOG.error("Error while starting the server", e);
        if (e.getMessage().contains("Failed to bind to address")) {
          throw new BindException(e.getMessage());
        } else {
          throw e;
        }
      }
      int realPort = server.getPort();

      if (port == 0) {
        LOG.info("{} {} is started using port {}", getClass().getSimpleName(),
            this.id, realPort);
        port = realPort;
      }

      //register the real port to the datanode details.
      datanodeDetails.setPort(DatanodeDetails.newStandalonePort(realPort));

      isStarted = true;
    }
  }

  @Override
  public void stop() {
    metrics.unregister();
    if (isStarted) {
      isStarted = false;
      try {
        server.shutdown();
        server.awaitTermination(5, TimeUnit.SECONDS);
        xceiverService.shutdown();
        eventLoopGroup.shutdownGracefully().sync();
      } catch (InterruptedException e) {
        LOG.error("failed to shutdown XceiverServerGrpc", e);
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isStarted() {
    return isStarted;
  }

  @Override
  public void submitRequest(ContainerCommandRequestProto request, PipelineID pipelineID) throws IOException {
    Span span = TracingUtil
        .importAndCreateSpan(
            "XceiverServerGrpc." + request.getCmdType().name(),
            request.getTraceID(),
            SpanKind.SERVER);
    try (Scope ignore = span.makeCurrent()) {
      ContainerProtos.ContainerCommandResponseProto response =
          storageContainer.dispatch(request, null);
      if (response.getResult() != ContainerProtos.Result.SUCCESS) {
        throw new StorageContainerException(response.getMessage(),
            response.getResult());
      }
    } finally {
      span.end();
    }
  }

  @Override
  public boolean isExist(PipelineID pipelineId) {
    return id.toPipelineID().equals(pipelineId);
  }

  @Override
  public List<PipelineReport> getPipelineReport() {
    return Collections.singletonList(PipelineReport.newBuilder()
        .setPipelineID(id.toPipelineID().getProtobuf())
        .build());
  }
}
