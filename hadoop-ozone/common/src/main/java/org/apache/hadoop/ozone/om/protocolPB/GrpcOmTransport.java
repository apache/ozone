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

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.RpcController;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.reflect.UndeclaredThrowableException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NoRouteToHostException;
import java.net.UnknownHostException;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.io_.retry.RetryProxy;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.ha.GrpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase;
import org.apache.hadoop.ozone.om.ha.OMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientAddressClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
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

  /**
   * RpcController is not used and hence is set to null.
   */
  private static final RpcController NULL_RPC_CONTROLLER = null;

  // The command type of a write that is not safe to resend, as OM may have run it; not set for any other request.
  private static final Context.Key<Type> NOT_RESENT_WRITE_CTX_KEY = Context.key("ozone-not-resent-write");

  // gRPC specific
  private static List<X509Certificate> caCerts = null;

  private final int maxSize;
  private final SecurityConfig secConfig;

  private final GrpcOMFailoverProxyProvider omFailoverProxyProvider;
  private final OMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider;
  private final OzoneManagerProtocolPB rpcProxy;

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

    secConfig = new SecurityConfig(conf);
    maxSize = conf.getInt(OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH,
        OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT);

    omFailoverProxyProvider = new GrpcOMFailoverProxyProvider(conf, ugi, omServiceId, this::createChannel);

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
    this.followerReadFailoverProxyProvider = new OMFollowerReadFailoverProxyProvider(omFailoverProxyProvider,
        defaultFollowerReadConsistency, defaultLeaderReadConsistency, defaultFollowerReadEnabled);
    int maxFailovers = conf.getInt(
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_DEFAULT);
    this.rpcProxy = (OzoneManagerProtocolPB) RetryProxy.create(OzoneManagerProtocolPB.class,
        followerReadFailoverProxyProvider,
        new ResendPolicy(followerReadFailoverProxyProvider.getRetryPolicy(maxFailovers)));
  }

  private ManagedChannel createChannel(InetSocketAddress address) {
    NettyChannelBuilder channelBuilder =
        NettyChannelBuilder.forAddress(address.getHostString(), address.getPort())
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
        channelBuilder.useTransportSecurity()
            .sslContext(sslContextBuilder.build());
      } catch (Exception ex) {
        LOG.error("cannot establish TLS for grpc om transport client");
      }
    } else {
      channelBuilder.usePlaintext();
    }

    return channelBuilder.intercept(new ClientAddressClientInterceptor(), new ClientCallIdClientInterceptor()).build();
  }

  @Override
  public OMResponse submitRequest(OMRequest payload) throws IOException {
    final InetAddress localHost = InetAddress.getLocalHost();
    // An OM that is not finalized to use the client ID and call ID for its retry cache would run a resent write again.
    final boolean safeToResend = omSupportsClientRetryId || OmUtils.isReadOnly(payload);
    final Context context = Context.current()
        .withValue(GrpcClientConstants.CLIENT_IP_ADDRESS_CTX_KEY, localHost.getHostAddress())
        .withValue(GrpcClientConstants.CLIENT_HOSTNAME_CTX_KEY, localHost.getHostName())
        .withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId)
        .withValue(GrpcClientConstants.CALL_ID_CTX_KEY, nextCallId())
        .withValue(NOT_RESENT_WRITE_CTX_KEY, safeToResend ? null : payload.getCmdType());
    final Context previous = context.attach();
    try {
      OMResponse response = rpcProxy.submitRequest(NULL_RPC_CONTROLLER, payload);
      updateOmSupportsClientRetryId(response);
      return response;
    } catch (ServiceException e) {
      throw toOMException(e);
    } catch (UndeclaredThrowableException e) {
      // The protocol proxy only declares ServiceException, so it wraps interruptions during the retry wait.
      if (e.getCause() instanceof InterruptedIOException) {
        throw (InterruptedIOException) e.getCause();
      }
      throw e;
    } finally {
      context.detach(previous);
    }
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

  /**
   * @return the exception for a request that has failed after all the retries.
   *         An {@link OMException}, such as {@link ResultCodes#SSL_CONNECTION_FAILURE}, is returned as is.
   *         Any other failure becomes {@link ResultCodes#TIMEOUT} if the OM is unavailable,
   *         otherwise {@link ResultCodes#INTERNAL_ERROR}.
   */
  private static OMException toOMException(ServiceException e) {
    final Throwable cause = e.getCause();
    if (cause instanceof OMException) {
      return (OMException) cause;
    }
    final boolean unavailable = cause instanceof StatusRuntimeException
        && ((StatusRuntimeException) cause).getStatus().getCode() == Status.Code.UNAVAILABLE;
    // No message, as S3 Gateway may return it to the S3 client; the failure is kept as the cause.
    return new OMException(null, cause, unavailable ? ResultCodes.TIMEOUT : ResultCodes.INTERNAL_ERROR);
  }

  // stub implementation for interface
  @Override
  public Text getDelegationTokenService() {
    return new Text();
  }

  public void shutdown() {
    omFailoverProxyProvider.close();
  }

  @Override
  public void close() throws IOException {
    shutdown();
  }

  /**
   * The retry policy of the OM proxy provider, except that a write that OM may have run is not resent
   * before every OM is finalized to {@link OzoneManagerVersion#GRPC_CLIENT_RETRY_ID}.
   */
  private final class ResendPolicy implements RetryPolicy {
    private final RetryPolicy policy;

    private ResendPolicy(RetryPolicy policy) {
      this.policy = policy;
    }

    // TODO: HDDS-18129 Fail at once on INVALID_ARGUMENT, which every OM would reject the same way.
    @Override
    public RetryAction shouldRetry(Exception e, int retries, int failovers, boolean isIdempotentOrAtMostOnce)
        throws Exception {
      final RetryAction action = policy.shouldRetry(e, retries, failovers, isIdempotentOrAtMostOnce);
      final Type notResentWrite = NOT_RESENT_WRITE_CTX_KEY.get();
      if (action.action == RetryAction.RetryDecision.FAIL || notResentWrite == null || isRejectedOrNotSent(e)) {
        return action;
      }
      LOG.error("Not resending {} request, as OM may have run it and not every OM is finalized to {}: {}",
          notResentWrite, OzoneManagerVersion.GRPC_CLIENT_RETRY_ID, e.toString());
      if (action.action == RetryAction.RetryDecision.FAILOVER_AND_RETRY) {
        // Still fail over, so that the next request goes to the OM this one would have been resent to.
        omFailoverProxyProvider.performFailover(null);
      }
      return RetryAction.FAIL;
    }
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
  public void startClient(Channel testChannel) {
    for (String nodeId : omFailoverProxyProvider.getOMProxyMap().getNodeIds()) {
      startClient(nodeId, testChannel);
    }
  }

  @VisibleForTesting
  public void startClient(String nodeId, Channel testChannel) {
    omFailoverProxyProvider.setChannelForTesting(nodeId, testChannel);
  }

  @VisibleForTesting
  public void changeFollowerReadInitialProxy(String nodeId) {
    followerReadFailoverProxyProvider.changeInitialProxyForTest(nodeId);
  }

  @VisibleForTesting
  public void changeLeaderProxyForTest(String nodeId) {
    omFailoverProxyProvider.setNextOmProxy(nodeId);
    omFailoverProxyProvider.performFailover(null);
  }

}
