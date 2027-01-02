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

package org.apache.hadoop.ozone.om.ha;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.getLeaderNotReadyException;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.getLocalLeaseReadException;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.getNotLeaderException;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.getReadException;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.getReadIndexException;
import static org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase.isSslConnectionFailure;

import com.google.protobuf.RpcController;
import com.google.protobuf.ServiceException;
import jakarta.annotation.Nonnull;
import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.io.retry.FailoverProxyProvider;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.io_.retry.RetryProxy;
import org.apache.hadoop.ipc_.RpcNoSuchProtocolException;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseReadException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link FailoverProxyProvider} that supports reading from follower OM(s).
 * <p>
 * If follower read is enabled, eligible read requests are sent to the current follower read OM node,
 * which can be either a leader or a follower. If that OM node fails, the request tries the next OM node.
 * After exhausting all OM nodes, it falls back to the leader OM via the inner {@link OMFailoverProxyProviderBase}.
 * <p>
 * Write requests, and read requests when follower read is disabled, are sent to the leader OM.
 */
public class OMFollowerReadFailoverProxyProvider implements FailoverProxyProvider<OzoneManagerProtocolPB> {
  private static final Logger LOG = LoggerFactory.getLogger(OMFollowerReadFailoverProxyProvider.class);

  /** The inner proxy provider used for leader-based failover. */
  private final OMFailoverProxyProviderBase<OzoneManagerProtocolPB> leaderProxy;

  /** The combined proxy which redirects to other proxies as necessary. */
  private final ProxyInfo<OzoneManagerProtocolPB> combinedProxy;

  /** Whether follower reads are supported by the OM service. */
  private volatile boolean omServiceSupportsFollowerRead;

  /** Whether eligible reads without an explicit consistency hint use followers. */
  private final boolean defaultFollowerReadEnabled;

  /** The read consistency hint used when follower read is enabled. */
  private final ReadConsistencyHint followerReadConsistency;
  /** The default hint for requests that start on the leader path. */
  private final ReadConsistencyHint leaderReadConsistency;

  /**
   * The index of the OM node used for follower read, in the order of the leader proxy's OM nodes.
   * Should only be accessed in synchronized methods.
   */
  private int currentIndex = 0;

  public OMFollowerReadFailoverProxyProvider(OMFailoverProxyProviderBase<OzoneManagerProtocolPB> leaderProxy) {
    this.leaderProxy = leaderProxy;
    // At the start, we don't know whether OM service supports follower read. Therefore, if the client
    // is configured to use follower read, we should assume that OM service supports follower read and
    // only sets this to false if there is an evidence otherwise (i.e. OM throws OMNotLeaderException).
    this.omServiceSupportsFollowerRead = true;
    // TODO: In the future, we might support more FollowerReadProxyProvider strategies depending on factors
    //  like latency, applied index, etc.
    //  So instead of enabling using follower read configuration, we can simply let user to configure the
    //  failover proxy provider instead (similar to dfs.client.failover.proxy.provider.<nameservice>)
    this.defaultFollowerReadEnabled = leaderProxy.getConf().getBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY,
        OZONE_CLIENT_FOLLOWER_READ_ENABLED_DEFAULT);
    this.followerReadConsistency = getFollowerReadHint();
    this.leaderReadConsistency = getLeaderReadHint();
    final String combinedInfo = leaderProxy.getOMProxies().stream()
        .map(p -> p.proxyInfo)
        .collect(Collectors.joining(", ", "[", "]"));
    this.combinedProxy = new ProxyInfo<>(new FollowerReadProxy(), combinedInfo);
  }

  private ReadConsistencyHint getFollowerReadHint() {
    final ReadConsistency value = leaderProxy.getConf().getEnum(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY,
        ReadConsistency.valueOf(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_DEFAULT));
    Preconditions.assertTrue(value.allowFollowerRead(), "Invalid follower read consistency " + value);
    return value.getHint();
  }

  private ReadConsistencyHint getLeaderReadHint() {
    final ReadConsistency value = leaderProxy.getConf().getEnum(OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY,
        ReadConsistency.valueOf(OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_DEFAULT));
    Preconditions.assertTrue(!value.allowFollowerRead(), "Invalid leader read consistency " + value);
    return value.getHint();
  }

  /** @return the inner proxy provider used for leader-based failover. */
  protected OMFailoverProxyProviderBase<OzoneManagerProtocolPB> getLeaderProxy() {
    return leaderProxy;
  }

  @Override
  public Class<OzoneManagerProtocolPB> getInterface() {
    return OzoneManagerProtocolPB.class;
  }

  @Override
  public ProxyInfo<OzoneManagerProtocolPB> getProxy() {
    return combinedProxy;
  }

  @Override
  public void performFailover(OzoneManagerProtocolPB currProxy) {
    // Since FollowerReadProxy might use or fall back to leader-based failover logic,
    // we should delegate the failover logic to the leader's failover.
    leaderProxy.performFailover(currProxy);
  }

  public RetryPolicy getRetryPolicy(int maxFailovers) {
    // We use the OMFailoverProxyProviderBase's RetryPolicy instead of using our own retry policy
    // for a few reasons
    // 1. We want to ensure that the retry policy behavior remains the same when we use the leader proxy
    //    (when follower read is disabled or using write request)
    // 2. The FollowerReadProxy is also written so that the thrown exception is handled by the
    //    OMFailoverProxyProviderBase's RetryPolicy
    return leaderProxy.getRetryPolicy(maxFailovers);
  }

  /**
   * Choose the default hint before entering the retry loop. A follower read keeps its hint on leader fallback
   * and all retries. Disabling follower reads only changes the default for subsequent requests.
   */
  public OzoneManagerProtocolPB newProxy(int maxFailovers) {
    return new ReadConsistencyProxy(maxFailovers);
  }

  /** Applies the request's consistency hint before the retry proxy selects an OM. */
  protected class ReadConsistencyProxy implements OzoneManagerProtocolPB {
    private final OzoneManagerProtocolPB retryProxy;

    ReadConsistencyProxy(int maxFailovers) {
      retryProxy = (OzoneManagerProtocolPB) RetryProxy.create(OzoneManagerProtocolPB.class,
          OMFollowerReadFailoverProxyProvider.this, getRetryPolicy(maxFailovers));
    }

    OzoneManagerProtocolPB getRetryProxy() {
      return retryProxy;
    }

    @Override
    public OMResponse submitRequest(RpcController controller, OMRequest request) throws ServiceException {
      if (request == null) {
        // Reject invalid requests before entering the retry loop.
        throw new ServiceException(new RpcNoSuchProtocolException("OMRequest == null"));
      }
      return retryProxy.submitRequest(controller, addReadConsistencyHint(request, shouldUseFollowerRead(request)));
    }
  }

  @Override
  public synchronized void close() throws IOException {
    // All the proxies are stored in the underlying leaderProxy
    // so we invoke close on the underlying leaderProxy
    leaderProxy.close();
  }

  public List<OMProxyInfo<OzoneManagerProtocolPB>> getOMProxies() {
    return leaderProxy.getOMProxies();
  }

  /**
   * Return the proxy of the OM node currently used for follower read.
   */
  public OMProxyInfo<OzoneManagerProtocolPB> getCurrentProxy() {
    return leaderProxy.createOMProxyIfNeeded(getCurrentFollowerReadNodeId());
  }

  public boolean isOmServiceSupportsFollowerRead() {
    return omServiceSupportsFollowerRead;
  }

  /**
   * Stop sending reads to OM followers, since an OM follower does not support follower read
   * (i.e. it throws OMNotLeaderException).
   */
  void disableFollowerRead() {
    omServiceSupportsFollowerRead = false;
  }

  /**
   * Determines whether an eligible read request may be sent to an OM follower.
   *
   * <p>An explicit consistency hint takes precedence over the configured
   * default follower-read behavior.</p>
   */
  protected boolean shouldUseFollowerRead(OMRequest request) {
    if (!omServiceSupportsFollowerRead || !OmUtils.shouldSendToFollower(request)) {
      return false;
    }
    if (request.hasReadConsistencyHint()) {
      return getReadConsistency(request).allowFollowerRead();
    }
    return defaultFollowerReadEnabled;
  }

  /**
   * Add the default follower or leader read consistency hint to the request
   * if the request does not have a consistency hint.
   */
  protected OMRequest addReadConsistencyHint(OMRequest request, boolean followerRead) {
    if (request.hasReadConsistencyHint()) {
      return request;
    }
    final ReadConsistencyHint hint = followerRead ? followerReadConsistency : leaderReadConsistency;
    return request.toBuilder().setReadConsistencyHint(hint).build();
  }

  private static ReadConsistency getReadConsistency(OMRequest request) {
    return request.hasReadConsistencyHint()
        ? ReadConsistency.fromProto(request.getReadConsistencyHint().getReadConsistency())
        : ReadConsistency.DEFAULT;
  }

  private int getOMNodeCount() {
    return leaderProxy.getOMProxyMap().size();
  }

  synchronized String getCurrentFollowerReadNodeId() {
    return leaderProxy.getOMProxyMap().getNodeId(currentIndex);
  }

  /**
   * Move to the next OM node for follower read. If the current node is no longer
   * the given node, the call is ignored; this is to handle concurrent calls
   * (to avoid changing the node multiple times).
   *
   * @param nodeId the expected current node.
   */
  synchronized void changeFollowerReadNodeId(@Nonnull String nodeId) {
    if (nodeId.equals(getCurrentFollowerReadNodeId())) {
      currentIndex = (currentIndex + 1) % getOMNodeCount();
      LOG.debug("Changed follower read OM node from {} to {}", nodeId, getCurrentFollowerReadNodeId());
    }
  }

  /**
   * Select the OM node to send a follower read with the given consistency to.
   * A {@link ReadConsistency#LOCAL_LEASE} read skips the known leader whether the caller sets the hint
   * explicitly or the client uses its configured follower read default.
   *
   * @return the selected node, or null if no node other than the known leader is available.
   */
  synchronized String selectFollowerReadNodeId(ReadConsistency readConsistency) {
    String nodeId = getCurrentFollowerReadNodeId();
    if (readConsistency != ReadConsistency.LOCAL_LEASE) {
      return nodeId;
    }

    final String leaderNodeId = leaderProxy.getCurrentProxyOMNodeId();
    for (int i = 0; i < getOMNodeCount(); i++) {
      if (!nodeId.equals(leaderNodeId)) {
        return nodeId;
      }
      changeFollowerReadNodeId(nodeId);
      nodeId = getCurrentFollowerReadNodeId();
    }
    return null;
  }

  public synchronized void setCurrentFollowerReadNodeId(String nodeId) {
    final Integer index = leaderProxy.getOMProxyMap().indexOf(nodeId);
    if (index == null) {
      throw new IllegalArgumentException("OM node " + nodeId + " is missing from the client's proxy list");
    }
    currentIndex = index;
  }

  /**
   * Preserve ServiceException instances and wrap other failures in the protocol's declared exception type.
   */
  private static ServiceException toServiceException(Throwable e) {
    return e instanceof ServiceException ? (ServiceException) e : new ServiceException(e);
  }

  /**
   * A protocol implementation that redirects incoming requests to followers.
   * <p>
   * If follower reads are enabled, attempt to send read operations to the
   * current proxy which can be either a leader or follower. If the current
   * proxy's OM node fails, adjust the current proxy and retry on the next one.
   * <p>
   * Write requests are always forwarded to the leader.
   */
  protected class FollowerReadProxy implements OzoneManagerProtocolPB, Closeable {

    @Override
    public OMResponse submitRequest(RpcController controller, OMRequest request) throws ServiceException {
      final boolean followerRead = shouldUseFollowerRead(request);
      // Direct calls through getProxy() bypass ReadConsistencyProxy and may still need a default hint.
      final OMRequest omRequest = addReadConsistencyHint(request, followerRead);
      if (followerRead) {
        final ReadConsistency readConsistency = getReadConsistency(omRequest);
        int failedCount = 0;
        for (int i = 0; i < getOMNodeCount(); i++) {
          final String nodeId = selectFollowerReadNodeId(readConsistency);
          if (nodeId == null) {
            break;
          }
          final OMProxyInfo<OzoneManagerProtocolPB> current = leaderProxy.createOMProxyIfNeeded(nodeId);
          LOG.debug("Attempting to service submitRequest with cmdType {} using proxy {}",
              omRequest.getCmdType(), current.proxyInfo);
          try {
            final OMResponse response = current.getProxy().submitRequest(controller, omRequest);
            LOG.debug("Invocation of submitRequest with cmdType {} using {} was successful",
                omRequest.getCmdType(), current.proxyInfo);
            return response;
          } catch (Throwable failure) {
            LOG.debug("Invocation of submitRequest with cmdType {} using proxy {} failed",
                omRequest.getCmdType(), current.proxyInfo, failure);
            if (!(failure instanceof Exception)) {
              throw toServiceException(failure);
            }
            Exception e = (Exception) failure;
            if (e instanceof InterruptedIOException || e instanceof InterruptedException) {
              // If interrupted, do not retry.
              LOG.warn("Invocation returned interrupted exception on [{}];", current.proxyInfo, e);
              throw toServiceException(e);
            }

            if (e instanceof ServiceException) {
              OMLocalLeaseReadException localLeaseReadException = getLocalLeaseReadException(e);
              if (localLeaseReadException != null) {
                // The OM fails (or does not enable) the local lease check.
                // Other reads can still use followers, so only this read goes to the leader.
                LOG.debug("Encountered OMLocalLeaseReadException from {}: {} Retry OM leader directly.",
                    current.proxyInfo, localLeaseReadException.getMessage());
                changeFollowerReadNodeId(nodeId);
                break;
              }

              OMNotLeaderException notLeaderException = getNotLeaderException(e);
              if (notLeaderException != null) {
                // We should disable follower read here since this means
                // the OM follower does not support / disable follower read or something is misconfigured
                LOG.debug("Encountered OMNotLeaderException from {}. "
                    + "Disable OM follower read and retry OM leader directly.", current.proxyInfo);
                disableFollowerRead();
                // Break here instead of throwing exception so that it is not counted as a failover
                break;
              }

              OMLeaderNotReadyException leaderNotReadyException = getLeaderNotReadyException(e);
              if (leaderNotReadyException != null) {
                LOG.debug("Encountered OMLeaderNotReadyException from {}. "
                    + "Directly throw the exception to trigger retry", current.proxyInfo);
                // Throw here to trigger retry since we already communicate to the leader.
                // If we break here instead, we will retry the same leader again without waiting.
                throw toServiceException(e);
              }

              ReadIndexException readIndexException = getReadIndexException(e);
              if (readIndexException != null) {
                // This should trigger failover in the following shouldFailover
                LOG.debug("Encountered ReadIndexException from {}. ", current.proxyInfo);
              }

              ReadException readException = getReadException(e);
              if (readException != null) {
                // This should trigger failover in the following shouldFailover
                LOG.debug("Encountered ReadException from {}. ", current.proxyInfo);
              }
            }

            if (!leaderProxy.shouldFailover(e)) {
              if (isSslConnectionFailure(e.getCause())) {
                // Fail this read immediately, but let the next read try another OM.
                changeFollowerReadNodeId(nodeId);
              }
              // We reuse the leader proxy provider failover since we want to ensure
              // if the follower read proxy decides that the exception should be failed,
              // the leader proxy provider failover retry policy (i.e. OMFailoverProxyProviderBase#getRetryPolicy)
              // should also fail the call.
              LOG.debug("Invocation with cmdType {} returned exception on [{}] that cannot be retried; "
                      + "{} failure(s) so far",
                  omRequest.getCmdType(), current.proxyInfo, failedCount, e);
              throw toServiceException(e);
            } else {
              failedCount++;
              LOG.warn("Invocation with cmdType {} returned exception on [{}]; {} failure(s) so far",
                  omRequest.getCmdType(), current.proxyInfo, failedCount, e);
              changeFollowerReadNodeId(nodeId);
            }
          }
        }

        // Only log message if there are actual follower failures.
        // Getting here with failedCount = 0 could be that there is simply no Follower node running at all.
        if (failedCount > 0) {
          LOG.warn("{} nodes have failed for submitRequest with cmdType {}. Falling back to leader.",
              failedCount, omRequest.getCmdType());
        } else {
          if (LOG.isDebugEnabled()) {
            LOG.debug("Read falling back to leader without follower read fail, is there no follower node running?");
          }
        }
      }

      // Either all followers have failed, follower reads are disabled,
      // or this is a write request. In any case, forward the request to the leader OM.
      LOG.debug("Using leader-based failoverProxy to service submitRequest");
      final OMProxyInfo<OzoneManagerProtocolPB> currentLeaderProxy = leaderProxy.getProxy();
      try {
        return currentLeaderProxy.getProxy().submitRequest(controller, omRequest);
      } catch (Throwable e) {
        LOG.debug("Exception thrown from leader-based failoverProxy", e);
        // This exception will be handled by the OMFailoverProxyProviderBase#getRetryPolicy
        throw toServiceException(e);
      }
    }

    @Override
    public void close() throws IOException {
      // The provider owns the underlying OM proxies.
    }
  }
}
