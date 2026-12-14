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

package org.apache.hadoop.ozone.om.protocolPB;

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.SSL_CONNECTION_FAILURE;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.net.HostAndPort;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.NoRouteToHostException;
import java.net.UnknownHostException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ipc_.RemoteException;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.ha.GrpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.GrpcOMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientAddressClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OzoneManagerServiceGrpcBinding;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.util.UUIDUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Grpc transport for grpc between s3g and om.
 */
public class GrpcOmTransport implements OmTransport {
  private static final Logger LOG =
      LoggerFactory.getLogger(GrpcOmTransport.class);

  private static final String CLIENT_NAME = "GrpcOmTransport";
  private static final int SHUTDOWN_WAIT_INTERVAL = 100;
  private static final int SHUTDOWN_MAX_WAIT_SECONDS = 5;
  private final AtomicBoolean isRunning = new AtomicBoolean(false);

  // gRPC specific
  private static List<X509Certificate> caCerts = null;

  private final Map<String, Channel> clients;
  private final Map<String, ManagedChannel> channels;
  private final ConfigurationSource conf;

  private final AtomicReference<String> host;
  private AtomicInteger globalFailoverCount;
  private final int maxSize;
  private final SecurityConfig secConfig;

  private RetryPolicy retryPolicy;
  private final GrpcOMFailoverProxyProvider<OzoneManagerProtocolPB>
      omFailoverProxyProvider;
  private final GrpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider;

  // Sent with every request, and resent unchanged on its retries, so that OM finds a retried write in its retry cache.
  private final byte[] clientId = UUIDUtil.randomUUIDBytes();
  private final AtomicInteger callIdCounter = new AtomicInteger();
  // Whether every OM is known to be finalized to use the client ID and call ID for its retry cache, from the last
  // ServiceList. Until then, a write is resent only when OM rejected it as not the leader or not ready, or it was not
  // sent.
  private volatile boolean omSupportsClientRetryId;

  public static void setCaCerts(List<X509Certificate> x509Certificates) {
    caCerts = x509Certificates;
  }

  public GrpcOmTransport(ConfigurationSource conf,
                          UserGroupInformation ugi, String omServiceId)
      throws IOException {

    this.channels = new HashMap<>();
    this.clients = new HashMap<>();
    this.conf = conf;
    this.host = new AtomicReference<>();
    this.globalFailoverCount = new AtomicInteger();

    secConfig =  new SecurityConfig(conf);
    maxSize = conf.getInt(OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH,
        OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT);

    omFailoverProxyProvider = new GrpcOMFailoverProxyProvider<>(
        conf,
        ugi,
        omServiceId,
        OzoneManagerProtocolPB.class);

    boolean defaultFollowerReadEnabled = conf.getBoolean(
        OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_DEFAULT);
    String defaultFollowerReadConsistencyStr = conf.get(
        OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_DEFAULT
    );
    ReadConsistency defaultFollowerReadConsistency =
        ReadConsistency.valueOf(defaultFollowerReadConsistencyStr);
    String defaultLeaderReadConsistencyStr = conf.get(
        OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY,
        OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_DEFAULT);
    ReadConsistency defaultLeaderReadConsistency =
        ReadConsistency.valueOf(defaultLeaderReadConsistencyStr);
    this.followerReadFailoverProxyProvider = new GrpcOMFollowerReadFailoverProxyProvider(omFailoverProxyProvider,
        defaultFollowerReadConsistency, defaultLeaderReadConsistency, defaultFollowerReadEnabled);

    start();
  }

  public void start() throws IOException {
    host.set(omFailoverProxyProvider
        .getGrpcProxyAddress(
            omFailoverProxyProvider.getCurrentProxyOMNodeId()));

    if (!isRunning.compareAndSet(false, true)) {
      LOG.info("Ignore. already started.");
      return;
    }

    for (String nodeId : omFailoverProxyProvider.getOMProxyMap().getNodeIds()) {
      String hostaddr = omFailoverProxyProvider.getGrpcProxyAddress(nodeId);
      HostAndPort hp = HostAndPort.fromString(hostaddr);

      NettyChannelBuilder channelBuilder =
          NettyChannelBuilder.forAddress(hp.getHost(), hp.getPort())
              .usePlaintext()
              .proxyDetector(uri -> null)
              .maxInboundMessageSize(maxSize);

      if (secConfig.isSecurityEnabled() && secConfig.isGrpcTlsEnabled()) {
        try {
          SslContextBuilder sslContextBuilder = GrpcSslContexts.forClient();
          if (caCerts != null) {
            sslContextBuilder.trustManager(caCerts);
          } else {
            LOG.error("x509Certificates empty");
          }
          channelBuilder.useTransportSecurity().
              sslContext(sslContextBuilder.build());
        } catch (Exception ex) {
          LOG.error("cannot establish TLS for grpc om transport client");
        }
      } else {
        channelBuilder.usePlaintext();
      }

      channels.put(hostaddr,
          channelBuilder.intercept(new ClientAddressClientInterceptor(), new ClientCallIdClientInterceptor())
              .build());
      clients.put(hostaddr, channels.get(hostaddr));
    }
    int maxFailovers = conf.getInt(
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_DEFAULT);

    retryPolicy = omFailoverProxyProvider.getRetryPolicy(maxFailovers);
    LOG.info("{}: started", CLIENT_NAME);
  }

  @Override
  public OMResponse submitRequest(OMRequest payload) throws IOException {
    int requestFailoverCount = 0;
    boolean tryOtherHost = true;
    int expectedFailoverCount = 0;
    ResultCodes resultCode = ResultCodes.INTERNAL_ERROR;
    int callId = nextCallId();
    while (tryOtherHost) {
      tryOtherHost = false;
      expectedFailoverCount = globalFailoverCount.get();
      Context attemptContext = Context.current()
          .withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId)
          .withValue(GrpcClientConstants.CALL_ID_CTX_KEY, callId);
      Context previous = attemptContext.attach();
      try {
        OMResponse response = followerReadFailoverProxyProvider.submitRequest(payload, this::submitRequestToHost,
            this::submitRequestToLeader);
        updateOmSupportsClientRetryId(response);
        return response;
      } catch (StatusRuntimeException e) {
        LOG.error("Failed to submit request", e);
        if (e.getStatus().getCode() == Status.Code.UNAVAILABLE) {
          if (e.getCause() != null &&
              e.getCause() instanceof javax.net.ssl.SSLHandshakeException) {
            throw new OMException(SSL_CONNECTION_FAILURE);
          }
          resultCode = ResultCodes.TIMEOUT;
        }
        Exception exp = new Exception(e);
        tryOtherHost = shouldRetry(unwrapException(exp), payload,
            expectedFailoverCount, requestFailoverCount++);
        if (!tryOtherHost) {
          throw new OMException(e, resultCode);
        }
      } finally {
        attemptContext.detach(previous);
      }
    }
    throw new OMException(resultCode);
  }

  /** @return the next call ID, which is always positive. */
  private int nextCallId() {
    return callIdCounter.updateAndGet(callId -> callId == Integer.MAX_VALUE ? 1 : callId + 1);
  }

  private void updateOmSupportsClientRetryId(OMResponse response) {
    if (response == null || response.getCmdType() != Type.ServiceList || !response.hasServiceListResponse()) {
      return;
    }
    omSupportsClientRetryId = OmUtils.isSupportedByAllOms(OzoneManagerVersion.GRPC_CLIENT_RETRY_ID,
        response.getServiceListResponse().getServiceInfoList());
  }

  /**
   * @return true if the request that failed with {@code ex} was rejected by an OM that is not the leader or not
   *     ready, or was not sent because no connection could be made. This is best effort: OM may reply not the leader
   *     after the request was appended to its Ratis log, so the request may still be run.
   */
  // TODO: HDDS-18129 Document that a write resent on NotLeader can run twice while an OM runs older software.
  private static boolean isRejectedOrNotSent(Exception ex) {
    return OMFailoverProxyProviderBase.getNotLeaderException(ex) != null
        || OMFailoverProxyProviderBase.getLeaderNotReadyException(ex) != null
        || ExceptionUtils.indexOfType(ex, ConnectException.class) >= 0
        || ExceptionUtils.indexOfType(ex, NoRouteToHostException.class) >= 0
        || ExceptionUtils.indexOfType(ex, UnknownHostException.class) >= 0;
  }

  private OMResponse submitRequestToLeader(OMRequest payload) throws IOException {
    return submitRequestToHost(payload, host.get());
  }

  private OMResponse submitRequestToHost(OMRequest payload, String targetHost)
      throws IOException {
    AtomicReference<OMResponse> resp = new AtomicReference<>();
    InetAddress inetAddress = InetAddress.getLocalHost();
    Context.current()
        .withValue(GrpcClientConstants.CLIENT_IP_ADDRESS_CTX_KEY,
            inetAddress.getHostAddress())
        .withValue(GrpcClientConstants.CLIENT_HOSTNAME_CTX_KEY,
            inetAddress.getHostName())
        .run(() -> resp.set(OzoneManagerServiceGrpcBinding.submitRequest(clients.get(targetHost), payload)));
    return resp.get();
  }

  public static Exception unwrapException(Exception ex) {
    StatusRuntimeException srexp = (StatusRuntimeException) ex.getCause();
    Status status = srexp.getStatus();
    LOG.debug("GRPC exception wrapped: {}", status.getDescription());
    if (status.getCode() == Status.Code.INTERNAL) {
      OMGrpcError omError = OMGrpcError.fromStatusRuntimeException(srexp);
      if (omError != null) {
        // exception generated by OzoneManagerServiceGrpc
        return new ServiceException(omError.toException());
      }
      // exception generated by OzoneManagerServiceGrpc before HDDS-17462, described as "<class name>: <message>"
      String description = status.getDescription();
      int colonIndex = description != null ? description.indexOf(": ") : -1;
      if (colonIndex > 0) {
        return new ServiceException(
            new RemoteException(description.substring(0, colonIndex), description.substring(colonIndex + 2)));
      }
    } else if ((status.getCode() == Status.Code.RESOURCE_EXHAUSTED) ||
            (status.getCode() == Status.Code.DATA_LOSS)) {
      return srexp;
    }
    // exception generated by gRPC, e.g. a connection failure
    return ex;
  }

  // TODO: HDDS-18129 Fail at once on INVALID_ARGUMENT, which every OM would reject the same way.
  private boolean shouldRetry(Exception ex, OMRequest payload, int expectedFailoverCount, int requestFailoverCount) {
    // An OM that is not finalized to use the client ID and call ID for its retry cache would run a resent write again.
    boolean safeToResend = omSupportsClientRetryId || OmUtils.isReadOnly(payload);
    boolean retry = false;
    RetryPolicy.RetryAction action = null;
    try {
      action = retryPolicy.shouldRetry(ex, 0, requestFailoverCount, safeToResend);
      LOG.debug("grpc failover retry action {}", action.action);
      if (action.action == RetryPolicy.RetryAction.RetryDecision.FAIL) {
        LOG.error("Retry request failed. Action : {}, {}",
            action.action, ex.toString());
      } else {
        if (action.action == RetryPolicy.RetryAction.RetryDecision.RETRY ||
            (action.action == RetryPolicy.RetryAction.RetryDecision
                .FAILOVER_AND_RETRY)) {
          if (!safeToResend && !isRejectedOrNotSent(ex)) {
            LOG.error("Not resending {} request, as OM may have run it and not every OM is finalized to {}: {}",
                payload.getCmdType(), OzoneManagerVersion.GRPC_CLIENT_RETRY_ID, ex.toString());
            // Still fail over, so that the next request goes to the OM this one would have been resent to.
            failover(expectedFailoverCount);
            return false;
          }
          if (action.delayMillis > 0) {
            try {
              Thread.sleep(action.delayMillis);
            } catch (Exception e) {
              LOG.error("Error trying sleep thread for {}", action.delayMillis);
            }
          }
          failover(expectedFailoverCount);
          retry = true;
        }
      }
    } catch (Exception e) {
      LOG.error("Failed failover exception {}", e);
    }
    return retry;
  }

  private void failover(int expectedFailoverCount) throws IOException {
    // switch om host to current proxy OMNodeId
    if (globalFailoverCount.get() == expectedFailoverCount) {
      omFailoverProxyProvider.performFailover(null);
      globalFailoverCount.getAndIncrement();
    } else {
      LOG.warn("A failover has occurred since the start of current" +
          " thread retry, NOT failover using current proxy");
    }
    host.set(omFailoverProxyProvider
        .getGrpcProxyAddress(
            omFailoverProxyProvider.getCurrentProxyOMNodeId()));
  }

  // stub implementation for interface
  @Override
  public Text getDelegationTokenService() {
    return new Text();
  }

  public void shutdown() {
    for (ManagedChannel channel : channels.values()) {
      channel.shutdown();
    }

    final long maxWaitNanos = TimeUnit.SECONDS.toNanos(SHUTDOWN_MAX_WAIT_SECONDS);
    long deadline = System.nanoTime() + maxWaitNanos;
    List<ManagedChannel> nonTerminated = new ArrayList<>(channels.values());

    while (!nonTerminated.isEmpty() && System.nanoTime() < deadline) {
      nonTerminated.removeIf(ManagedChannel::isTerminated);
      if (nonTerminated.isEmpty()) {
        break;
      }
      try {
        Thread.sleep(SHUTDOWN_WAIT_INTERVAL);
      } catch (InterruptedException e) {
        LOG.error("Interrupted while waiting for channels to terminate", e);
        Thread.currentThread().interrupt();
        break;
      }
    }

    if (!nonTerminated.isEmpty()) {
      List<String> failedChannels = channels.entrySet().stream()
          .filter(e -> !e.getValue().isTerminated())
          .map(Map.Entry::getKey)
          .collect(Collectors.toList());
      LOG.warn("Channels {} did not terminate within timeout.", failedChannels);
    }

    LOG.info("{}: stopped", CLIENT_NAME);
  }

  @Override
  public void close() throws IOException {
    shutdown();
  }

  /**
   * GrpcOmTransport configuration in Java style configuration class.
   */
  @ConfigGroup(prefix = "ozone.om.grpc")
  public static final class GrpcOmTransportConfig {
    @Config(key = "ozone.om.grpc.port", defaultValue = "8981",
        description = "Port used for"
            + " the GrpcOmTransport OzoneManagerServiceGrpc server",
        tags = {ConfigTag.MANAGEMENT})
    private int port;

    public int getPort() {
      return port;
    }

    public GrpcOmTransportConfig setPort(int portParam) {
      this.port = portParam;
      return this;
    }
  }

  @VisibleForTesting
  public void startClient(ManagedChannel testChannel) throws IOException {
    for (String nodeId : omFailoverProxyProvider.getOMProxyMap().getNodeIds()) {
      String hostaddr = omFailoverProxyProvider.getGrpcProxyAddress(nodeId);

      clients.put(hostaddr, testChannel);
    }
    LOG.info("{}: started", CLIENT_NAME);
  }

  @VisibleForTesting
  public void startClient(String nodeId, ManagedChannel testChannel) throws IOException {
    String hostaddr = omFailoverProxyProvider.getGrpcProxyAddress(nodeId);
    clients.put(hostaddr, testChannel);
    LOG.info("{}: started test client for {}", CLIENT_NAME, nodeId);
  }

  @VisibleForTesting
  public void changeFollowerReadInitialProxy(String nodeId) {
    followerReadFailoverProxyProvider.changeInitialProxyForTest(nodeId);
  }

  @VisibleForTesting
  public void changeLeaderProxyForTest(String nodeId) throws IOException {
    omFailoverProxyProvider.setNextOmProxy(nodeId);
    omFailoverProxyProvider.performFailover(null);
    host.set(omFailoverProxyProvider.getGrpcProxyAddress(nodeId));
  }

}
