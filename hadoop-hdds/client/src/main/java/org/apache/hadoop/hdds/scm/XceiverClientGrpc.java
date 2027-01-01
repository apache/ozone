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

import static org.apache.hadoop.hdds.HddsUtils.processForDebug;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.TimeDurationUtil;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DatanodeBlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.XceiverClientProtocolServiceGrpc;
import org.apache.hadoop.hdds.protocol.datanode.proto.XceiverClientProtocolServiceGrpc.XceiverClientProtocolServiceStub;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState;
import org.apache.hadoop.hdds.scm.client.ClientTrustManager;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.exception.SCMSecurityException;
import org.apache.hadoop.hdds.tracing.GrpcClientInterceptor;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.thirdparty.com.google.protobuf.TextFormat;
import org.apache.ratis.thirdparty.io.grpc.ConnectivityState;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.InternalNettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientResponseObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link XceiverClientSpi} implementation, the standalone client.
 *
 * This class can be used to connect to a DataNode and use the
 * DatanodeClientProtocol to read and write data.
 * Writes via this client does not go through the Ratis protocol, and does not
 * replicate to any other nodes, usage of this client implementation to
 * write replicated data is ill-advised.
 *
 * User's of this class should consult the documentation that can be found in
 * the README.gRPC.md file in the package of this class for broader context on
 * how it works, and how it is integrated with the Ozone client.
 */
public class XceiverClientGrpc extends XceiverClientSpi {
  public static final Logger LOG = LoggerFactory.getLogger(XceiverClientGrpc.class);
  private static final int SHUTDOWN_WAIT_MAX_SECONDS = 5;
  // well below the datanode's 15 minute maxConnectionIdle, which counts only while the connection has no open stream
  private static final long IDLE_STREAM_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(1);
  private final Pipeline pipeline;
  private final ConfigurationSource config;
  private final XceiverClientMetrics metrics;
  private final Semaphore semaphore;
  // Caps long-lived read streams; separate from the request semaphore so streams cannot starve short RPCs.
  private final Semaphore streamSemaphore;
  private final int maxConcurrentStreams;
  private long timeout;
  private final long streamReadTimeoutNanos;
  private final boolean pooledStreamsEnabled;
  private long idleStreamTimeoutNanos = IDLE_STREAM_TIMEOUT_NANOS;
  private final SecurityConfig secConfig;
  private final boolean topologyAwareRead;
  private final ClientTrustManager trustManager;
  private final ConcurrentMap<DatanodeID, ChannelInfo> dnChannelInfoMap;
  // Cache the DN which returned the GetBlock command so that the ReadChunk
  // command can be sent to the same DN.
  private final Map<DatanodeBlockID, DatanodeDetails> getBlockDNcache;

  private final AtomicBoolean isClosed = new AtomicBoolean(false);

  /**
   * Constructs a client that can communicate with the Container framework on
   * data nodes via DatanodeClientProtocol.
   *
   * @param pipeline - Pipeline that defines the machines.
   * @param config   -- Ozone Config
   * @param trustManager - a {@link ClientTrustManager} with proper CA handling.
   */
  public XceiverClientGrpc(Pipeline pipeline, ConfigurationSource config,
      ClientTrustManager trustManager) {
    super();
    Objects.requireNonNull(pipeline, "pipeline == null");
    Objects.requireNonNull(config, "config == null");
    setTimeout(getTimeoutMillis(config, OzoneConfigKeys.OZONE_CLIENT_READ_TIMEOUT,
        OzoneConfigKeys.OZONE_CLIENT_READ_TIMEOUT_DEFAULT));
    final OzoneClientConfig clientConfig = config.getObject(OzoneClientConfig.class);
    this.streamReadTimeoutNanos = clientConfig.getStreamReadTimeout().toNanos();
    this.pooledStreamsEnabled = clientConfig.isPooledStreamsEnabled();
    final int configuredMaxStreams = clientConfig.getStreamReadMaxConcurrentStreams();
    // Non-positive inherits the request limit, matching the capacity streams had when they shared its semaphore.
    this.maxConcurrentStreams = configuredMaxStreams > 0 ? configuredMaxStreams
        : HddsClientUtils.getMaxOutstandingRequests(config);
    // Fair, so a waiter is not starved by streams that open and close in a loop while the pool is full.
    this.streamSemaphore = new Semaphore(maxConcurrentStreams, true);
    this.pipeline = pipeline;
    this.config = config;
    this.secConfig = new SecurityConfig(config);
    this.semaphore =
        new Semaphore(HddsClientUtils.getMaxOutstandingRequests(config));
    this.metrics = XceiverClientManager.getXceiverClientMetrics();
    this.dnChannelInfoMap = new ConcurrentHashMap<>();
    this.topologyAwareRead = config.getBoolean(
        OzoneConfigKeys.OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY,
        OzoneConfigKeys.OZONE_NETWORK_TOPOLOGY_AWARE_READ_DEFAULT);
    this.trustManager = trustManager;
    this.getBlockDNcache = new ConcurrentHashMap<>();
    LOG.info("{} is created for pipeline {}", XceiverClientGrpc.class.getSimpleName(), pipeline);
  }

  /**
   * Constructs a client that can communicate with the Container framework on
   * data nodes via DatanodeClientProtocol.
   *
   * @param pipeline - Pipeline that defines the machines.
   * @param config   -- Ozone Config
   */
  public XceiverClientGrpc(Pipeline pipeline, ConfigurationSource config) {
    this(pipeline, config, null);
  }

  /**
   * Sets up the connection to a DataNode. Initializes the gRPC server stub, and
   * opens the gRPC channel to be used to send requests to the server.
   */
  @Override
  public void connect() throws Exception {
    // connect to the closest node, if closest node doesn't exist, delegate to
    // first node, which is usually the leader in the pipeline.
    DatanodeDetails dn = topologyAwareRead
        ? this.pipeline.getClosestNode()
        : this.pipeline.getFirstNode();
    // just make a connection to the picked datanode at the beginning
    connectToDatanode(dn);
  }

  private void connectToDatanode(DatanodeDetails dn) throws IOException {
    if (isClosed.get()) {
      throw new IOException("Client is closed.");
    }

    try {
      dnChannelInfoMap.compute(dn.getID(), (dnId, channelInfo) -> {
        // channel is absent or stale
        if (channelInfo == null || channelInfo.isChannelInactive()) {
          LOG.debug("Connecting to server: {}; nodes in pipeline: {}", dn, pipeline.getNodes());
          try {
            return generateNewChannel(dn);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        }

        // channel is present and active
        return channelInfo;
      });
    } catch (UncheckedIOException e) {
      LOG.error("Failed to create channel to datanode {}", dn, e);
      throw e.getCause();
    }
  }

  private ChannelInfo generateNewChannel(DatanodeDetails dn) throws IOException {
    // read port from the data node, on failure use default configured port
    int port = dn.getStandalonePort().getValue();
    if (port == 0) {
      port = config.getInt(OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT, OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT_DEFAULT);
    }

    ManagedChannel channel = createChannel(dn, port).build();
    XceiverClientProtocolServiceStub stub = XceiverClientProtocolServiceGrpc.newStub(channel);
    return new ChannelInfo(channel, stub, idleStreamTimeoutNanos);
  }

  protected NettyChannelBuilder createChannel(DatanodeDetails dn, int port)
      throws IOException {
    String dnHost;
    if (datanodeUseHostName()) {
      dnHost = dn.getHostName();
    } else {
      dnHost = dn.getIpAddress();
    }
    NettyChannelBuilder channelBuilder = NettyChannelBuilder.forAddress(dnHost, port)
            .maxInboundMessageSize(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE)
            .proxyDetector(uri -> null)
            .intercept(new GrpcClientInterceptor());
    // grpc-census is not bundled in ratis-thirdparty, so the lookup in build() always fails and is not cached.
    InternalNettyChannelBuilder.setStatsEnabled(channelBuilder, false);
    InternalNettyChannelBuilder.setTracingEnabled(channelBuilder, false);
    if (secConfig.isSecurityEnabled() && secConfig.isGrpcTlsEnabled()) {
      SslContextBuilder sslContextBuilder = GrpcSslContexts.forClient();
      if (trustManager != null) {
        sslContextBuilder.trustManager(trustManager);
      }
      if (secConfig.useTestCert()) {
        channelBuilder.overrideAuthority("localhost");
      }
      channelBuilder.useTransportSecurity().
          sslContext(sslContextBuilder.build());
    } else {
      channelBuilder.usePlaintext();
    }
    return channelBuilder;
  }

  private boolean datanodeUseHostName() {
    return config.getBoolean(
            HddsConfigKeys.HDDS_DATANODE_USE_DN_HOSTNAME,
            HddsConfigKeys.HDDS_DATANODE_USE_DN_HOSTNAME_DEFAULT);
  }

  /**
   * Checks if the client has a live connection channel to the specified
   * Datanode.
   *
   * @return True if the connection is alive, false otherwise.
   */
  @VisibleForTesting
  public boolean isConnected(DatanodeDetails details) {
    if (details == null) {
      return false;
    }

    ChannelInfo channelInfo = dnChannelInfoMap.get(details.getID());
    return channelInfo != null && !channelInfo.isChannelInactive();
  }

  /**
   * Closes all the communication channels of the client one-by-one.
   * When a channel is closed, no further requests can be sent via the channel,
   * and any in-flight RPCs are cancelled immediately (shutdownNow semantics).
   */
  @Override
  public void close() {
    if (!isClosed.compareAndSet(false, true)) {
      // we should allow only one thread to perform the close operation to make it idempotent
      return;
    }

    // Use shutdownNow() (not the graceful shutdown()) so in-flight RPCs are
    // cancelled and the channel terminates immediately. close() is frequently
    // invoked from cache eviction while the XceiverClientManager clientCache
    // monitor is held (HDDS-15849); a blocking graceful drain there serializes
    // every concurrent acquireClient()/releaseClient() call.
    for (ChannelInfo channelInfo : dnChannelInfoMap.values()) {
      ManagedChannel channel = channelInfo.getChannel();
      channel.shutdownNow();
      try {
        if (!channel.awaitTermination(SHUTDOWN_WAIT_MAX_SECONDS, TimeUnit.SECONDS)) {
          LOG.warn("Channel {} did not terminate within {}s.", channel, SHUTDOWN_WAIT_MAX_SECONDS);
        }
      } catch (InterruptedException e) {
        LOG.error("Interrupted while waiting for channel termination", e);
        Thread.currentThread().interrupt();
        break;
      }
    }

    dnChannelInfoMap.clear();
  }

  @Override
  public boolean isClosed() {
    return isClosed.get();
  }

  @Override
  public Pipeline getPipeline() {
    return pipeline;
  }

  @Override
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request) throws IOException {
    try {
      return sendCommandWithTraceIDAndRetry(request, null).
          getResponse().get();
    } catch (ExecutionException e) {
      throw getIOExceptionForSendCommand(request, e);
    } catch (InterruptedException e) {
      LOG.error("Command execution was interrupted.");
      Thread.currentThread().interrupt();
      throw (IOException) new InterruptedIOException(
          "Command " + processForDebug(request) + " was interrupted.")
          .initCause(e);
    }
  }

  @Override
  public Map<DatanodeDetails, ContainerCommandResponseProto>
      sendCommandOnAllNodes(
      ContainerCommandRequestProto request) throws IOException {
    HashMap<DatanodeDetails, ContainerCommandResponseProto>
            responseProtoHashMap = new HashMap<>();
    List<DatanodeDetails> datanodeList = pipeline.getNodes();
    HashMap<DatanodeDetails, CompletableFuture<ContainerCommandResponseProto>>
            futureHashMap = new HashMap<>();
    if (!request.hasVersion()) {
      ContainerCommandRequestProto.Builder builder = ContainerCommandRequestProto.newBuilder(request);
      builder.setVersion(ClientVersion.CURRENT.serialize());
      request = builder.build();
    }
    for (DatanodeDetails dn : datanodeList) {
      try {
        request = reconstructRequestIfNeeded(request, dn);
        // the caller waits for the replies one by one, so the requests to the other nodes must not wait for it
        futureHashMap.put(dn, sendCommandAsync(request, dn, new CompletableFuture<>()).getResponse());
      } catch (InterruptedException e) {
        LOG.error("Command execution was interrupted.");
        // Re-interrupt the thread while catching InterruptedException
        Thread.currentThread().interrupt();
      }
    }
    for (Map.Entry<DatanodeDetails,
              CompletableFuture<ContainerCommandResponseProto> >
              entry : futureHashMap.entrySet()) {
      try {
        responseProtoHashMap.put(entry.getKey(), entry.getValue().get());
      } catch (InterruptedException e) {
        LOG.error("Command execution was interrupted.");
        // Re-interrupt the thread while catching InterruptedException
        Thread.currentThread().interrupt();
      } catch (ExecutionException e) {
        String message =
            "Failed to execute command {} on datanode " + entry.getKey()
                .getHostName();
        if (LOG.isDebugEnabled()) {
          LOG.debug(message, processForDebug(request), e);
        } else {
          LOG.error(message + " Exception Class: {}, Exception Message: {}",
              request.getCmdType(), e.getClass().getName(), e.getMessage());
        }
      }
    }
    return responseProtoHashMap;
  }

  /**
   * @param request
   * @param dn
   * In case of getBlock for EC keys, it is required to set replicaIndex for
   * every request with the replicaIndex for that DN for which the request is
   * sent to. This method unpacks proto and reconstructs request after setting
   * the replicaIndex field.
   * @return new updated Request
   */
  private ContainerCommandRequestProto reconstructRequestIfNeeded(
      ContainerCommandRequestProto request, DatanodeDetails dn) {
    boolean isEcRequest = pipeline.getReplicationConfig()
        .getReplicationType() == HddsProtos.ReplicationType.EC;
    if (request.hasReadContainer() && isEcRequest) {
      request = request.toBuilder().setDatanodeUuid(dn.getUuidString()).build();
    }
    if (request.hasGetBlock() && isEcRequest) {
      ContainerProtos.GetBlockRequestProto gbr = request.getGetBlock();
      request = request.toBuilder().setDatanodeUuid(dn.getUuidString()).setGetBlock(gbr.toBuilder().setBlockID(
          gbr.getBlockID().toBuilder().setReplicaIndex(
              pipeline.getReplicaIndex(dn)).build()).build()).build();
    }
    return request;
  }

  @Override
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request, List<Validator> validators)
      throws IOException {
    try {
      XceiverClientReply reply = sendCommandWithTraceIDAndRetry(request, validators);
      return reply.getResponse().get();
    } catch (ExecutionException e) {
      throw getIOExceptionForSendCommand(request, e);
    } catch (InterruptedException e) {
      LOG.error("Command execution was interrupted.");
      Thread.currentThread().interrupt();
      throw (IOException) new InterruptedIOException(
          "Command " + processForDebug(request) + " was interrupted.")
          .initCause(e);
    }
  }

  @Override
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request, List<Validator> validators,
      DatanodeDetails datanode) throws IOException {
    return TracingUtil.executeInNewSpan(getSpanName(request), SpanKind.CLIENT,
        () -> {
          final ContainerCommandRequestProto requestWithTraceID = withTraceIDAndVersion(request);
          try {
            return sendCommandToDatanode(requestWithTraceID, validators, datanode);
          } catch (ExecutionException e) {
            if (LOG.isDebugEnabled()) {
              LOG.debug("Failed to execute command {} on datanode {}",
                  processForDebug(requestWithTraceID), datanode, e);
            }
            throw toIOException(e);
          } catch (InterruptedException e) {
            LOG.error("Command execution was interrupted ", e);
            Thread.currentThread().interrupt();
            throw (IOException) new InterruptedIOException(
                "Command " + processForDebug(requestWithTraceID) + " was interrupted.")
                .initCause(e);
          }
        });
  }

  @Override
  public List<DatanodeDetails> getDatanodesInOrder(DatanodeBlockID blockID,
      ContainerProtos.Type cmdType) throws IOException {
    return sortDatanodes(blockID, cmdType);
  }

  private XceiverClientReply sendCommandWithTraceIDAndRetry(
      ContainerCommandRequestProto request, List<Validator> validators)
      throws IOException {
    return TracingUtil.executeInNewSpan(getSpanName(request), SpanKind.CLIENT,
        () -> sendCommandWithRetry(withTraceIDAndVersion(request), validators));
  }

  private static String getSpanName(ContainerCommandRequestProto request) {
    return "XceiverClientGrpc." + request.getCmdType().name();
  }

  private static ContainerCommandRequestProto withTraceIDAndVersion(
      ContainerCommandRequestProto request) {
    ContainerCommandRequestProto.Builder builder =
        ContainerCommandRequestProto.newBuilder(request)
            .setTraceID(TracingUtil.exportCurrentSpan());
    if (!request.hasVersion()) {
      builder.setVersion(ClientVersion.CURRENT.serialize());
    }
    return builder.build();
  }

  private List<DatanodeDetails> sortDatanodes(ContainerCommandRequestProto request) throws IOException {
    return sortDatanodes(getRequestBlockID(request), request.getCmdType());
  }

  List<DatanodeDetails> sortDatanodes(DatanodeBlockID blockID, ContainerProtos.Type cmdType) throws IOException {
    if (pipeline.size() == 1) {
      // nothing to order: every rule below yields the same single node
      return pipeline.getNodes();
    }
    List<DatanodeDetails> datanodeList = null;

    if (blockID != null) {
      if (cmdType != ContainerProtos.Type.ReadChunk) {
        datanodeList = pipeline.getNodes();
        int getBlockDNLeaderIndex = datanodeList.indexOf(pipeline.getLeaderNode());
        if (getBlockDNLeaderIndex > 0) {
          // Pull the leader DN to the top of the DN list
          Collections.swap(datanodeList, 0, getBlockDNLeaderIndex);
        }
      }
      // Check if the DN to which the GetBlock command was sent has been cached.
      DatanodeDetails cachedDN = getBlockDNcache.get(toCacheKey(blockID));
      if (cachedDN != null && !topologyAwareRead) {
        datanodeList = pipeline.getNodes();
        int getBlockDNCacheIndex = datanodeList.indexOf(cachedDN);
        if (getBlockDNCacheIndex > 0) {
          // Pull the Cached DN to the top of the DN list
          Collections.swap(datanodeList, 0, getBlockDNCacheIndex);
        }
      }
    }
    if (datanodeList == null) {
      if (topologyAwareRead) {
        datanodeList = pipeline.getNodesInOrder();
      } else {
        datanodeList = pipeline.getNodes();
        // Shuffle datanode list so that clients do not read in the same order
        // every time.
        Collections.shuffle(datanodeList);
      }
    }

    boolean allInService = datanodeList.stream()
        .allMatch(dn -> dn.getPersistedOpState() == NodeOperationalState.IN_SERVICE);
    if (!allInService) {
      datanodeList = sortDatanodeByOperationalState(datanodeList);
    }
    return datanodeList;
  }

  private static DatanodeBlockID getRequestBlockID(ContainerCommandRequestProto request) {
    DatanodeBlockID blockID = null;
    if (request.getCmdType() == ContainerProtos.Type.GetBlock) {
      blockID = request.getGetBlock().getBlockID();
    } else if  (request.getCmdType() == ContainerProtos.Type.ReadChunk) {
      blockID = request.getReadChunk().getBlockID();
    } else if (request.getCmdType() == ContainerProtos.Type.GetSmallFile) {
      blockID = request.getGetSmallFile().getBlock().getBlockID();
    } else if (request.getCmdType() == ContainerProtos.Type.ReadBlock) {
      blockID = request.getReadBlock().getBlockID();
    }
    return blockID;
  }

  /**
   * Sends the command to the given datanode only and validates the response.
   */
  private ContainerCommandResponseProto sendCommandToDatanode(
      ContainerCommandRequestProto request, List<Validator> validators,
      DatanodeDetails dn)
      throws IOException, ExecutionException, InterruptedException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Executing command {} on datanode {}",
          processForDebug(request), dn);
    }
    final ContainerCommandResponseProto responseProto =
        sendCommandAsync(request, dn).getResponse().get();
    if (validators != null && !validators.isEmpty()) {
      for (Validator validator : validators) {
        validator.accept(request, responseProto);
      }
    }
    if (request.getCmdType() == ContainerProtos.Type.GetBlock) {
      DatanodeBlockID getBlockID = request.getGetBlock().getBlockID();
      getBlockDNcache.put(toCacheKey(getBlockID), dn);
    }
    return responseProto;
  }

  /**
   * The replicaIndex is unset or 0 depending on how the caller built the block ID,
   * so it is dropped from the key of {@link #getBlockDNcache}.
   */
  private static DatanodeBlockID toCacheKey(DatanodeBlockID blockID) {
    return blockID.hasReplicaIndex() ? blockID.toBuilder().clearReplicaIndex().build() : blockID;
  }

  /**
   * @return the IOException for a failed command
   * @throws SCMSecurityException if the datanode rejected the block token
   */
  private static IOException toIOException(ExecutionException e)
      throws SCMSecurityException {
    if (Status.fromThrowable(e.getCause()).getCode()
        == Status.UNAUTHENTICATED.getCode()) {
      throw new SCMSecurityException("Failed to authenticate with "
          + "GRPC XceiverServer with Ozone block token.");
    }
    return new IOException(e);
  }

  private XceiverClientReply sendCommandWithRetry(
      ContainerCommandRequestProto request, List<Validator> validators)
      throws IOException {
    ContainerCommandResponseProto responseProto = null;
    IOException ioException = null;

    // In case of an exception or an error, we will try to read from the
    // datanodes in the pipeline in a round-robin fashion.
    XceiverClientReply reply = new XceiverClientReply(null);
    List<DatanodeDetails> datanodeList = sortDatanodes(request);

    for (DatanodeDetails dn : datanodeList) {
      try {
        // In case the command gets retried on a 2nd datanode,
        // sendCommandAsyncCall will create a new channel and async stub
        // in case these don't exist for the specific datanode.
        reply.addDatanode(dn);
        responseProto = sendCommandToDatanode(request, validators, dn);
        break;
      } catch (IOException e) {
        ioException = e;
        if (LOG.isDebugEnabled()) {
          LOG.debug("Failed to execute command {} on datanode {}",
              processForDebug(request), dn, e);
        }
      } catch (ExecutionException e) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Failed to execute command {} on datanode {}",
              processForDebug(request), dn, e);
        }
        ioException = toIOException(e);
      } catch (InterruptedException e) {
        LOG.error("Command execution was interrupted ", e);
        Thread.currentThread().interrupt();
        throw (IOException) new InterruptedIOException(
            "Command " + processForDebug(request) + " was interrupted.")
            .initCause(e);
      }
    }

    if (responseProto != null) {
      reply.setResponse(CompletableFuture.completedFuture(responseProto));
      return reply;
    } else {
      Objects.requireNonNull(ioException, "ioException == null");
      String message = "Failed to execute command {}";
      if (LOG.isDebugEnabled()) {
        LOG.debug(message + " on the pipeline {}.",
            processForDebug(request), pipeline);
      } else {
        LOG.warn(message + " on the pipeline {}.",
                request.getCmdType(), pipeline);
      }
      throw ioException;
    }
  }

  @Override
  public void streamRead(ContainerCommandRequestProto request,
      StreamingReadResponse streamObserver) throws IOException {
    final ClientCallStreamObserver<ContainerCommandRequestProto> obs = streamObserver.getRequestObserver();

    if (!obs.isReady()) {
      LOG.debug("->{}: flow control stall (isReady=false) for block={} offset={} length={}. Waiting.",
          streamObserver,
          request.getReadBlock().getBlockID().getLocalID(),
          request.getReadBlock().getOffset(),
          request.getReadBlock().getLength());
      try {
        if (!streamObserver.awaitReady(streamReadTimeoutNanos)) {
          throw new TimeoutIOException("Timed out waiting for stream to become ready: " + streamObserver);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw (IOException) new InterruptedIOException(
            "Interrupted while waiting for stream to become ready: " + streamObserver)
            .initCause(e);
      }
    }

    if (LOG.isDebugEnabled()) {
      LOG.debug("->{}, send onNext request {}",
          streamObserver, TextFormat.shortDebugString(request.getReadBlock()));
    }
    obs.onNext(request);
  }

  @Override
  public void initStreamRead(BlockID blockID, StreamingReaderSpi streamObserver) throws IOException {
    initStreamRead(blockID, streamObserver, Collections.emptySet());
  }

  /**
   * Start a streaming read, skipping datanodes that previously failed for this block stream.
   */
  public void initStreamRead(BlockID blockID, StreamingReaderSpi streamObserver,
      Set<DatanodeID> excludedDatanodes) throws IOException {
    // Select the candidates before waiting for a permit: an open that no datanode can serve must not queue for one.
    final List<DatanodeDetails> datanodeList = new ArrayList<>();
    for (DatanodeDetails dn : sortDatanodes(null, ContainerProtos.Type.ReadBlock)) {
      if (excludedDatanodes.contains(dn.getID())) {
        LOG.debug("Skipping excluded datanode {} (uuid={}) for initStreamRead {}",
            dn, dn.getUuidString(), blockID.getContainerBlockID());
      } else {
        datanodeList.add(dn);
      }
    }
    if (datanodeList.isEmpty()) {
      throw new IOException("Failed to start streaming read to any available DataNodes");
    }
    acquireStreamPermit(blockID);
    boolean started = false;
    try {
      IOException lastException = null;
      for (DatanodeDetails dn : datanodeList) {
        try {
          checkOpen(dn);
          XceiverClientProtocolServiceStub stub = dnChannelInfoMap.get(dn.getID()).getStub();
          if (stub == null) {
            throw new IOException("Failed to get gRPC stub for DataNode: " + dn);
          }
          LOG.debug("initStreamRead {} on datanode {}", blockID.getContainerBlockID(), dn);
          // No deadline: it would bound the entire long-lived streaming call. Per-request timeliness is
          // enforced by streamReadTimeout in streamRead() and StreamingReader.poll().
          stub.send(new ReadyAwareResponseObserver(dn, streamObserver));
          started = true;
          return;
        } catch (IOException e) {
          LOG.error("Failed to start streaming read to DataNode {}", dn, e);
          lastException = e;
        }
      }
      throw lastException;
    } finally {
      if (!started) {
        streamSemaphore.release();
      }
    }
  }

  @VisibleForTesting
  void acquireStreamPermit(BlockID blockID) throws IOException {
    try {
      // Bounded: a reader that already holds a stream on this client (sequential read plus pread, or seeks across
      // blocks) would otherwise wait forever for a permit only it can release.
      if (!streamSemaphore.tryAcquire(streamReadTimeoutNanos, TimeUnit.NANOSECONDS)) {
        // Retriable for the reader: a stream of another reader may be closed within its read retries.
        throw new TimeoutIOException("Failed to start streaming read for " + blockID.getContainerBlockID()
            + " on pipeline " + pipeline.getId() + ": " + maxConcurrentStreams
            + " block streams are already open on this pipeline client."
            + " Close unused input streams or increase ozone.client.stream.read.max-concurrent-streams.");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw (IOException) new InterruptedIOException("Interrupted while waiting to start streaming read for "
          + blockID).initCause(e);
    }
  }

  @VisibleForTesting
  int availableStreamPermits() {
    return streamSemaphore.availablePermits();
  }

  @VisibleForTesting
  int availableRequestPermits() {
    return semaphore.availablePermits();
  }

  /**
   * Registers the request stream's {@code onReadyHandler} in {@code beforeStart}, the only point gRPC allows it,
   * hands the {@link StreamingReadResponse} to the reader from there, and tells it when the call terminates so a
   * sender blocked in {@link StreamingReadResponse#awaitReady(long)} fails right away.
   */
  @VisibleForTesting
  static final class ReadyAwareResponseObserver
      implements ClientResponseObserver<ContainerCommandRequestProto, ContainerCommandResponseProto> {
    private final DatanodeDetails dn;
    private final StreamingReaderSpi reader;
    private StreamingReadResponse response;

    ReadyAwareResponseObserver(DatanodeDetails dn, StreamingReaderSpi reader) {
      this.dn = dn;
      this.reader = reader;
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<ContainerCommandRequestProto> requestStream) {
      response = new StreamingReadResponse(dn, requestStream);
      requestStream.setOnReadyHandler(response::signalReady);
      reader.setStreamingReadResponse(response);
    }

    @Override
    public void onNext(ContainerCommandResponseProto value) {
      reader.onNext(value);
    }

    @Override
    public void onError(Throwable t) {
      response.signalTerminated(t);
      reader.onError(t);
    }

    @Override
    public void onCompleted() {
      response.signalTerminated(null);
      reader.onCompleted();
    }
  }

  /**
   * Indicates the end of a streaming read: releases the stream permit acquired in initStreamRead.
   */
  @Override
  public void completeStreamRead() {
    streamSemaphore.release();
  }

  private static List<DatanodeDetails> sortDatanodeByOperationalState(
      List<DatanodeDetails> datanodeList) {
    List<DatanodeDetails> sortedDatanodeList = new ArrayList<>(datanodeList);
    // Make IN_SERVICE's Datanode precede all other State's Datanodes.
    // This is a stable sort that does not change the order of the
    // IN_SERVICE's Datanode.
    Comparator<DatanodeDetails> byOpStateStable = (first, second) -> {
      boolean firstInService = first.getPersistedOpState() ==
          NodeOperationalState.IN_SERVICE;
      boolean secondInService = second.getPersistedOpState() ==
          NodeOperationalState.IN_SERVICE;

      if (firstInService == secondInService) {
        return 0;
      } else if (firstInService) {
        return -1;
      } else {
        return 1;
      }
    };
    sortedDatanodeList.sort(byOpStateStable);
    return sortedDatanodeList;
  }

  @Override
  public XceiverClientReply sendCommandAsync(
      ContainerCommandRequestProto request)
      throws IOException, ExecutionException, InterruptedException {

    try (TracingUtil.TraceCloseable ignored = TracingUtil.createActivatedSpan(
        "XceiverClientGrpc." + request.getCmdType().name(), SpanKind.CLIENT)) {

      ContainerCommandRequestProto.Builder builder =
          ContainerCommandRequestProto.newBuilder(request)
              .setTraceID(TracingUtil.exportCurrentSpan());
      if (!request.hasVersion()) {
        builder.setVersion(ClientVersion.CURRENT.serialize());
      }
      XceiverClientReply asyncReply =
          sendCommandAsync(builder.build(), pipeline.getFirstNode(), new CompletableFuture<>());
      if (shouldBlockAndWaitAsyncReply(request)) {
        asyncReply.getResponse().get();
      }
      return asyncReply;
    }
  }

  /**
   * During data writes the ordering of WriteChunk and PutBlock is not ensured
   * by any outside logic, therefore in this original implementation, all reads
   * and writes are synchronized.
   * This method is providing the possibility for subclasses to override this
   * behaviour.
   *
   * @param request the request we need the decision about
   * @return true if the request is a write request.
   */
  protected boolean shouldBlockAndWaitAsyncReply(
      ContainerCommandRequestProto request) {
    return !HddsUtils.isReadOnly(request);
  }

  /**
   * Sends the request to the given datanode for a caller that waits for the
   * reply with {@link CompletableFuture#get()}: the response is delivered on
   * the waiting thread, see {@link CallerRunsReplyFuture}.
   */
  @VisibleForTesting
  public XceiverClientReply sendCommandAsync(
      ContainerCommandRequestProto request, DatanodeDetails dn)
      throws IOException, InterruptedException {
    return sendCommandAsync(request, dn, new CallerRunsReplyFuture());
  }

  /**
   * @param replyFuture completed with the reply; if it is an {@link Executor}
   *        the call's callbacks run on it, otherwise on gRPC's default executor
   */
  private XceiverClientReply sendCommandAsync(
      ContainerCommandRequestProto request, DatanodeDetails dn,
      CompletableFuture<ContainerCommandResponseProto> replyFuture)
      throws IOException, InterruptedException {
    checkOpen(dn);
    DatanodeID dnId = dn.getID();
    if (LOG.isDebugEnabled()) {
      LOG.debug("Send command {} to datanode {}",
          request.getCmdType(), dn);
    }
    semaphore.acquire();
    long requestTime = Time.monotonicNow();
    metrics.incrPendingContainerOpsMetrics(request.getCmdType());

    final ChannelInfo channelInfo = dnChannelInfoMap.get(dnId);
    final ReplyObserver reply = new ReplyObserver(request, dn, replyFuture, requestTime);
    if (pooledStreamsEnabled && replyFuture instanceof CallerRunsReplyFuture
        && !Span.current().getSpanContext().isValid()) {
      // No trace context to send, so a pooled stream carries the same headers as a new one would.
      channelInfo.leaseStream().send(request, reply, (CallerRunsReplyFuture) replyFuture,
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout));
      return new XceiverClientReply(replyFuture);
    }

    XceiverClientProtocolServiceStub stub = channelInfo.getStub().withDeadlineAfter(timeout, TimeUnit.MILLISECONDS);
    if (replyFuture instanceof Executor) {
      stub = stub.withExecutor((Executor) replyFuture);
    }
    // create a new grpc message stream pair for each call.
    final ClientCallStreamObserver<ContainerCommandRequestProto> requestObserver =
        (ClientCallStreamObserver<ContainerCommandRequestProto>) stub.send(reply);
    if (replyFuture instanceof CallerRunsReplyFuture) {
      // once its waiter gave up, a late reply would be parsed on the event loop: cancel the call instead
      ((CallerRunsReplyFuture) replyFuture).setDeadline(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout),
          () -> requestObserver.cancel("request abandoned by the client", null));
    }
    requestObserver.onNext(request);
    requestObserver.onCompleted();
    return new XceiverClientReply(replyFuture);
  }

  /**
   * Receives the reply to one request: completes its future, then releases
   * its semaphore permit and updates the metrics.
   */
  @VisibleForTesting
  final class ReplyObserver implements StreamObserver<ContainerCommandResponseProto> {
    private final ContainerCommandRequestProto request;
    private final DatanodeDetails dn;
    private final CompletableFuture<ContainerCommandResponseProto> replyFuture;
    private final long requestTime;
    // a call cancelled after its reply arrived still ends with onError, which follows the reply's onNext
    private final AtomicBoolean released = new AtomicBoolean();

    ReplyObserver(ContainerCommandRequestProto request, DatanodeDetails dn,
        CompletableFuture<ContainerCommandResponseProto> replyFuture, long requestTime) {
      this.request = request;
      this.dn = dn;
      this.replyFuture = replyFuture;
      this.requestTime = requestTime;
    }

    @Override
    public void onNext(ContainerCommandResponseProto value) {
      replyFuture.complete(value);
      decreasePendingMetricsAndReleaseSemaphore();
    }

    @Override
    public void onError(Throwable t) {
      replyFuture.completeExceptionally(t);
      decreasePendingMetricsAndReleaseSemaphore();
    }

    @Override
    public void onCompleted() {
      if (!replyFuture.isDone()) {
        replyFuture.completeExceptionally(new IOException(
            "Stream completed but no reply for request " +
                processForDebug(request)));
      }
    }

    private void decreasePendingMetricsAndReleaseSemaphore() {
      if (!released.compareAndSet(false, true)) {
        return;
      }
      metrics.decrPendingContainerOpsMetrics(request.getCmdType());
      long cost = Time.monotonicNow() - requestTime;
      metrics.addContainerOpsLatency(request.getCmdType(), cost);
      if (LOG.isDebugEnabled()) {
        LOG.debug("Executed command {} on datanode {}, cost = {}, cmdType = {}",
            processForDebug(request), dn, cost, request.getCmdType());
      }
      semaphore.release();
    }
  }

  /**
   * A send stream kept open across requests, so a request does not pay for
   * opening and closing an HTTP/2 stream. It carries one request at a time:
   * the datanode serves the requests of a stream in order and replies to each
   * one, so the next reply always belongs to the current request. The gRPC
   * callbacks run on the current request's {@link CallerRunsReplyFuture}, as
   * for a stream opened per request.
   */
  @VisibleForTesting
  static final class PooledStream implements Executor,
      ClientResponseObserver<ContainerCommandRequestProto, ContainerCommandResponseProto> {
    private final ChannelInfo owner;
    private ClientCallStreamObserver<ContainerCommandRequestProto> requestStream;
    private final AtomicReference<ReplyObserver> current = new AtomicReference<>();
    private volatile CallerRunsReplyFuture currentFuture;
    private volatile boolean closed;
    private volatile long idleSinceNanos;

    PooledStream(ChannelInfo owner) {
      this.owner = owner;
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<ContainerCommandRequestProto> stream) {
      requestStream = stream;
    }

    void send(ContainerCommandRequestProto request, ReplyObserver reply, CallerRunsReplyFuture future,
        long deadlineNanos) {
      future.setDeadline(deadlineNanos, () -> cancel(reply));
      currentFuture = future;
      current.set(reply);
      if (closed && current.compareAndSet(reply, null)) {
        // the stream ended after it was leased, before the request was attached, so its callbacks did not fail it
        currentFuture = null;
        reply.onError(Status.UNAVAILABLE.withDescription("pooled stream closed before the request was sent")
            .asRuntimeException());
        return;
      }
      requestStream.onNext(request);
    }

    @Override
    public void execute(Runnable task) {
      final CallerRunsReplyFuture future = current.get() != null ? currentFuture : null;
      if (future != null) {
        future.execute(task);
      } else {
        task.run();
      }
    }

    @Override
    public void onNext(ContainerCommandResponseProto value) {
      final ReplyObserver reply = current.getAndSet(null);
      currentFuture = null;
      if (reply == null) {
        // no request is attached, e.g. it was abandoned just before this reply: never reuse the stream
        closed = true;
        requestStream.cancel("reply without a request", null);
        return;
      }
      // back in the pool before the permit is released, so the thread woken by the permit finds the stream
      owner.releaseStream(this);
      reply.onNext(value);
    }

    @Override
    public void onError(Throwable t) {
      closed = true;
      final ReplyObserver reply = current.getAndSet(null);
      currentFuture = null;
      if (reply != null) {
        reply.onError(t);
      }
    }

    @Override
    public void onCompleted() {
      closed = true;
      final ReplyObserver reply = current.getAndSet(null);
      currentFuture = null;
      if (reply != null) {
        reply.onCompleted();
      }
    }

    boolean isClosed() {
      return closed;
    }

    void setIdleSince(long nanos) {
      idleSinceNanos = nanos;
    }

    long getIdleSince() {
      return idleSinceNanos;
    }

    /** Ends an idle stream, the datanode then completes it. */
    void halfClose() {
      closed = true;
      requestStream.onCompleted();
    }

    /**
     * Called when the request timed out or its waiter gave up: fails the request and drops the stream, unless
     * its reply already returned the stream to the pool, where the stream may carry another request by now.
     */
    private void cancel(ReplyObserver reply) {
      if (current.compareAndSet(reply, null)) {
        currentFuture = null;
        closed = true;
        requestStream.cancel("request abandoned by the client", null);
        reply.onError(Status.CANCELLED.withDescription("request abandoned by the client").asRuntimeException());
      }
    }
  }

  /**
   * Reply future that is also the gRPC call executor. The callbacks of the
   * call are queued and run by the thread waiting in {@link #get()}, so the
   * response is parsed and the future completed on the caller, without a
   * hand-off through gRPC's shared executor (as gRPC blocking stubs do).
   * Once the waiter returns, queued and later callbacks run directly.
   * Only {@code get} runs the callbacks and enforces the deadline: without a
   * caller in {@code get}, {@code join()} or a dependent stage never completes.
   */
  @VisibleForTesting
  static final class CallerRunsReplyFuture
      extends CompletableFuture<ContainerCommandResponseProto> implements Executor {
    private static final Runnable WAKE_UP = () -> { };
    private final LinkedBlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
    private boolean detached;
    // set by the blocking calls; a request on a pooled stream has no gRPC deadline but this one
    private long deadlineNanos;
    private Runnable onAbandon;

    /**
     * The waiter fails the request with DEADLINE_EXCEEDED once {@code deadline}
     * (in {@link System#nanoTime()}) passes, and runs {@code abandon} when it
     * times out or gives up before the reply.
     */
    void setDeadline(long deadline, Runnable abandon) {
      this.deadlineNanos = deadline;
      this.onAbandon = abandon;
    }

    // A pooled stream's callbacks may run on another request's waiter, so wake this one up.
    @Override
    public boolean complete(ContainerCommandResponseProto value) {
      final boolean completed = super.complete(value);
      execute(WAKE_UP);
      return completed;
    }

    @Override
    public boolean completeExceptionally(Throwable ex) {
      final boolean completed = super.completeExceptionally(ex);
      execute(WAKE_UP);
      return completed;
    }

    @Override
    public void execute(Runnable task) {
      synchronized (tasks) {
        if (!detached) {
          tasks.add(task);
          return;
        }
      }
      task.run();
    }

    @Override
    public ContainerCommandResponseProto get() throws InterruptedException, ExecutionException {
      try {
        if (onAbandon == null) {
          while (!isDone()) {
            tasks.take().run();
          }
        } else {
          runTasksUntil(deadlineNanos);
        }
      } finally {
        detach();
      }
      return super.get();
    }

    @Override
    public ContainerCommandResponseProto get(long time, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      final long deadline = System.nanoTime() + unit.toNanos(time);
      boolean timedOut = false;
      try {
        if (onAbandon != null && deadlineNanos - deadline <= 0) {
          runTasksUntil(deadlineNanos);
        } else {
          runTasksUntil(deadline, false);
          timedOut = !isDone();
        }
      } finally {
        detach();
      }
      if (timedOut) {
        throw new TimeoutException("timed out waiting for the reply");
      }
      return super.get(0, TimeUnit.NANOSECONDS);
    }

    /** Runs the queued callbacks until the reply arrives or the request deadline passes. */
    private void runTasksUntil(long deadline) throws InterruptedException {
      runTasksUntil(deadline, true);
    }

    private void runTasksUntil(long deadline, boolean requestDeadline) throws InterruptedException {
      while (!isDone()) {
        final long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          if (requestDeadline) {
            // what the gRPC call deadline reports for a stream opened per request
            completeExceptionally(Status.DEADLINE_EXCEEDED.withDescription(
                "deadline exceeded waiting for the reply").asRuntimeException());
            onAbandon.run();
          }
          return;
        }
        final Runnable task = tasks.poll(remaining, TimeUnit.NANOSECONDS);
        if (task != null) {
          task.run();
        }
      }
    }

    private void detach() {
      if (!isDone() && onAbandon != null) {
        // the waiter was interrupted or timed out: nobody waits for the reply any more
        onAbandon.run();
      }
      synchronized (tasks) {
        detached = true;
      }
      for (Runnable task = tasks.poll(); task != null; task = tasks.poll()) {
        task.run();
      }
    }
  }

  private void checkOpen(DatanodeDetails dn)
      throws IOException {
    connectToDatanode(dn);

    if (!isConnected(dn)) {
      throw new IOException("This channel is not connected.");
    }
  }

  @Override
  public long getReplicatedMinCommitIndex() {
    return 0;
  }

  @Override
  public HddsProtos.ReplicationType getPipelineType() {
    return HddsProtos.ReplicationType.STAND_ALONE;
  }

  public ConfigurationSource getConfig() {
    return config;
  }

  /**
   * Returns the timeout configured by {@code key} in milliseconds.
   * A value without unit is in seconds, for compatibility.
   */
  static long getTimeoutMillis(ConfigurationSource config, String key, String defaultValue) {
    return TimeDurationUtil.getDuration(key, config.get(key, defaultValue), TimeUnit.SECONDS).toMillis();
  }

  @VisibleForTesting
  long getTimeout() {
    return timeout;
  }

  @VisibleForTesting
  int getAvailablePermits() {
    return semaphore.availablePermits();
  }

  /** Returns the number of idle pooled streams of the channel to {@code dn} that can still carry a request. */
  @VisibleForTesting
  int getIdleStreamCount(DatanodeDetails dn) {
    final ChannelInfo channelInfo = dnChannelInfoMap.get(dn.getID());
    return channelInfo == null ? 0 : channelInfo.getIdleStreamCount();
  }

  /** Sets how long a pooled stream stays idle before it is half-closed; applies to channels opened afterwards. */
  @VisibleForTesting
  void setIdleStreamTimeout(long millis) {
    this.idleStreamTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(millis);
  }

  /** Sets the deadline of each request in milliseconds. */
  public void setTimeout(long timeout) {
    this.timeout = timeout;
  }

  /**
   * Group the channel and stub so that they are published together.
   */
  private static class ChannelInfo {
    private final ManagedChannel channel;
    private final XceiverClientProtocolServiceStub stub;
    // Idle pooled streams, most recently used first. There are never more than the most requests in flight at once
    // (bounded by the client semaphore) within the last idle stream timeout; older idle streams are half-closed.
    private final ConcurrentLinkedDeque<PooledStream> idleStreams = new ConcurrentLinkedDeque<>();
    private final AtomicBoolean watchingState = new AtomicBoolean();
    private final long idleStreamTimeoutNanos;
    private final AtomicBoolean trimScheduled = new AtomicBoolean();

    ChannelInfo(ManagedChannel channel, XceiverClientProtocolServiceStub stub, long idleStreamTimeoutNanos) {
      this.channel = channel;
      this.stub = stub;
      this.idleStreamTimeoutNanos = idleStreamTimeoutNanos;
    }

    public ManagedChannel getChannel() {
      return channel;
    }

    public XceiverClientProtocolServiceStub getStub() {
      return stub;
    }

    public boolean isChannelInactive() {
      return channel == null
          || channel.isTerminated()
          || channel.isShutdown();
    }

    /** Takes an idle pooled stream, or opens a new one. */
    PooledStream leaseStream() {
      for (PooledStream stream = idleStreams.poll(); stream != null; stream = idleStreams.poll()) {
        if (!stream.isClosed()) {
          return stream;
        }
      }
      if (watchingState.compareAndSet(false, true)) {
        onStateChange();
      }
      final PooledStream stream = new PooledStream(this);
      stub.withExecutor(stream).send(stream);
      return stream;
    }

    int getIdleStreamCount() {
      int count = 0;
      for (PooledStream stream : idleStreams) {
        if (!stream.isClosed()) {
          count++;
        }
      }
      return count;
    }

    void releaseStream(PooledStream stream) {
      if (stream.isClosed()) {
        return;
      }
      stream.setIdleSince(System.nanoTime());
      idleStreams.push(stream);
      if (channel.getState(false) != ConnectivityState.READY) {
        closeIdleStreams();
      } else {
        scheduleTrim(idleStreamTimeoutNanos);
      }
    }

    private void scheduleTrim(long delayNanos) {
      if (trimScheduled.compareAndSet(false, true)) {
        IdleStreamTrimmer.EXECUTOR.schedule(this::trimIdleStreams, delayNanos, TimeUnit.NANOSECONDS);
      }
    }

    /**
     * Half-closes the streams idle for longer than the timeout. An open stream
     * keeps the connection active on both ends, so without this a quiet client
     * would hold its streams, and the connection, which the datanode reaps only
     * after it has had no open stream for a while.
     */
    private void trimIdleStreams() {
      trimScheduled.set(false);
      final long now = System.nanoTime();
      // the least recently used streams are at the tail
      for (PooledStream oldest = idleStreams.pollLast(); oldest != null; oldest = idleStreams.pollLast()) {
        final long idleNanos = now - oldest.getIdleSince();
        if (idleNanos < idleStreamTimeoutNanos) {
          idleStreams.offerLast(oldest);
          scheduleTrim(idleStreamTimeoutNanos - idleNanos);
          return;
        }
        if (!oldest.isClosed()) {
          oldest.halfClose();
        }
      }
    }

    /**
     * Ends the idle streams once the connection is not ready, e.g. when the
     * datanode sends GOAWAY on shutdown, so that open streams do not hold up
     * its graceful shutdown. Later requests open new streams.
     */
    private void onStateChange() {
      final ConnectivityState state = channel.getState(false);
      if (state != ConnectivityState.READY) {
        closeIdleStreams();
      }
      if (state != ConnectivityState.SHUTDOWN) {
        channel.notifyWhenStateChanged(state, this::onStateChange);
      }
    }

    private void closeIdleStreams() {
      for (PooledStream stream = idleStreams.poll(); stream != null; stream = idleStreams.poll()) {
        if (!stream.isClosed()) {
          stream.halfClose();
        }
      }
    }
  }

  /** Runs the idle stream trims of all channels; a single daemon thread created on first use. */
  private static final class IdleStreamTrimmer {
    private static final ScheduledExecutorService EXECUTOR = Executors.newSingleThreadScheduledExecutor(
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat("XceiverClientGrpc-idle-stream-trimmer").build());
  }
}
