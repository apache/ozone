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
import java.net.InetAddress;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.ha.GrpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.GrpcOMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMProxyInfo;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientAddressClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OzoneManagerServiceGrpcBinding;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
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

  public static void setCaCerts(List<X509Certificate> x509Certificates) {
    caCerts = x509Certificates;
  }

  public GrpcOmTransport(ConfigurationSource conf,
                          UserGroupInformation ugi, String omServiceId)
      throws IOException {

    this.channels = new ConcurrentHashMap<>();
    this.clients = new ConcurrentHashMap<>();
    this.conf = conf;
    this.host = new AtomicReference<>();
    this.globalFailoverCount = new AtomicInteger();

    secConfig =  new SecurityConfig(conf);
    maxSize = conf.getInt(OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH,
        OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT);

    omFailoverProxyProvider = new GrpcOMFailoverProxyProvider<OzoneManagerProtocolPB>(
        conf,
        ugi,
        omServiceId,
        OzoneManagerProtocolPB.class) {
      @Override
      protected OMResponse submitRequestDirectly(String nodeId, OMRequest request) throws IOException {
        try {
          return submitRequestToHost(request, getGrpcProxyAddress(nodeId));
        } catch (StatusRuntimeException e) {
          throw new IOException("Failed to submit " + request.getCmdType() + " to OM " + nodeId, e);
        }
      }

      @Override
      protected void onOmProxiesRefreshed(List<OMProxyInfo<OzoneManagerProtocolPB>> removed) {
        final Set<String> addresses = getOMProxies().stream()
            .map(OMProxyInfo::getAddressString)
            .collect(Collectors.toSet());
        for (OMProxyInfo<OzoneManagerProtocolPB> info : removed) {
          final String address = info.getAddressString();
          if (!addresses.contains(address)) {
            clients.remove(address);
            final ManagedChannel channel = channels.remove(address);
            if (channel != null) {
              channel.shutdown();
            }
          }
        }
      }
    };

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
      getClient(omFailoverProxyProvider.getGrpcProxyAddress(nodeId));
    }
    int maxFailovers = conf.getInt(
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_DEFAULT);

    retryPolicy = omFailoverProxyProvider.getRetryPolicy(maxFailovers);
    LOG.info("{}: started", CLIENT_NAME);
  }

  /**
   * Get the client of the given OM address. The client is created if absent,
   * e.g. for an OM node added by refreshing the OM nodes from the OM service list.
   */
  private Channel getClient(String hostaddr) {
    return clients.computeIfAbsent(hostaddr, addr -> channels.computeIfAbsent(addr, this::createChannel));
  }

  private ManagedChannel createChannel(String hostaddr) {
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

    return channelBuilder.intercept(new ClientAddressClientInterceptor()).build();
  }

  @Override
  public OMResponse submitRequest(OMRequest payload) throws IOException {
    int requestFailoverCount = 0;
    boolean tryOtherHost = true;
    int expectedFailoverCount = 0;
    ResultCodes resultCode = ResultCodes.INTERNAL_ERROR;
    while (tryOtherHost) {
      tryOtherHost = false;
      expectedFailoverCount = globalFailoverCount.get();
      try {
        return followerReadFailoverProxyProvider.submitRequest(payload, this::submitRequestToHost,
            this::submitRequestToLeader);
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
        tryOtherHost = shouldRetry(unwrapException(exp),
            expectedFailoverCount, requestFailoverCount++);
        if (!tryOtherHost) {
          throw new OMException(resultCode);
        }
      }
    }
    throw new OMException(resultCode);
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
        .run(() -> resp.set(OzoneManagerServiceGrpcBinding.submitRequest(getClient(targetHost), payload)));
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
    } else if ((status.getCode() == Status.Code.RESOURCE_EXHAUSTED) ||
            (status.getCode() == Status.Code.DATA_LOSS)) {
      return srexp;
    }
    // exception generated by gRPC, e.g. a connection failure
    return ex;
  }

  private boolean shouldRetry(Exception ex, int expectedFailoverCount, int requestFailoverCount) {
    boolean retry = false;
    RetryPolicy.RetryAction action = null;
    try {
      action = retryPolicy.shouldRetry(ex, 0, requestFailoverCount, true);
      LOG.debug("grpc failover retry action {}", action.action);
      if (action.action == RetryPolicy.RetryAction.RetryDecision.FAIL) {
        LOG.error("Retry request failed. Action : {}, {}",
            action.action, ex.toString());
      } else {
        if (action.action == RetryPolicy.RetryAction.RetryDecision.RETRY ||
            (action.action == RetryPolicy.RetryAction.RetryDecision
                .FAILOVER_AND_RETRY)) {
          if (action.delayMillis > 0) {
            try {
              Thread.sleep(action.delayMillis);
            } catch (Exception e) {
              LOG.error("Error trying sleep thread for {}", action.delayMillis);
            }
          }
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
          retry = true;
        }
      }
    } catch (Exception e) {
      LOG.error("Failed failover exception {}", e);
    }
    return retry;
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

  @VisibleForTesting
  public GrpcOMFailoverProxyProvider<OzoneManagerProtocolPB> getOmFailoverProxyProvider() {
    return omFailoverProxyProvider;
  }

}
