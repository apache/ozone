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

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ServiceException;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeType;
import org.apache.hadoop.hdds.utils.ConnectionFailureUtils;
import org.apache.hadoop.io.retry.FailoverProxyProvider;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.io.retry.RetryPolicy.RetryAction.RetryDecision;
import org.apache.hadoop.io_.retry.RetryPolicies;
import org.apache.hadoop.ipc_.ProtobufRpcEngine;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.RemoteException;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A failover proxy provider base abstract class.
 * Provides common methods for failover proxy provider
 * implementations. Failover proxy provider allows clients to configure
 * multiple OMs to connect to. In case of OM failover, client can try
 * connecting to another OM node from the list of proxies.
 */
public abstract class OMFailoverProxyProviderBase<T> implements
    FailoverProxyProvider<T>, Closeable {

  private static final Logger LOG =
      LoggerFactory.getLogger(OMFailoverProxyProviderBase.class);

  private final ConfigurationSource conf;
  private final Class<T> protocolClass;
  private final String omServiceId;

  // Replaced as a whole when the OM nodes are refreshed from the OM service list.
  private volatile OMProxyInfo.OrderedMap<T> omProxies;

  // These are used to identify the current and next OM node
  // Note that these fields need to be modified atomically (e.g. using synchronized)
  private int currentProxyIndex;
  private int nextProxyIndex;

  // OMFailoverProxyProvider, on encountering certain exception, tries each OM
  // once in a round robin fashion. After that it waits for configured time
  // before attempting to contact all the OMs again. For other exceptions
  // such as LeaderNotReadyException, the same OM is contacted again with a
  // linearly increasing wait time.
  private final Set<String> attemptedOMs = new HashSet<>();
  private String lastAttemptedOM;
  private int numAttemptsOnSameOM = 0;
  private final long waitBetweenRetries;
  private final Set<String> accessControlExceptionOMs = new HashSet<>();
  private boolean performFailoverDone;

  private final UserGroupInformation ugi;
  private static final ClientId CLIENT_ID = ClientId.randomId();
  private static final int MAX_UPDATE_OM_PROXIES_ATTEMPTS = 3;

  /**
   * When true, on each connection-class failure the provider re-resolves
   * the cached OM hostname for the current proxy and discards the cached
   * proxy if the IP has changed (Kubernetes pod-IP-change recovery).
   * Off by default. Mirrors the design intent of HADOOP-17068.
   */
  private final boolean resolveOnFailureEnabled;

  public OMFailoverProxyProviderBase(ConfigurationSource configuration,
                                     UserGroupInformation ugi,
                                     String omServiceId,
                                     Class<T> protocol) throws IOException {
    this.conf = configuration;
    this.protocolClass = protocol;
    this.omServiceId = omServiceId;
    this.performFailoverDone = true;
    this.ugi = ugi;

    waitBetweenRetries = conf.getLong(
        OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY,
        OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_DEFAULT);

    this.omProxies = new OMProxyInfo.OrderedMap<>(initOmProxiesFromConfigs(conf, omServiceId));
    nextProxyIndex = 0;
    currentProxyIndex = 0;
    this.resolveOnFailureEnabled = conf.getBoolean(
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_RESOLVE_NEEDED_KEY,
        OzoneConfigKeys.OZONE_CLIENT_FAILOVER_RESOLVE_NEEDED_DEFAULT);
  }

  /**
   * Initialize the OM proxies from the configuration and the OM service ID.
   *
   * @param config configuration containing OM node information
   * @param omSvcId OM service ID
   * @throws IOException if any exception occurs while trying to initialize the proxy.
   */
  protected abstract List<OMProxyInfo<T>> initOmProxiesFromConfigs(ConfigurationSource config, String omSvcId)
      throws IOException;

  /**
   * Get the protocol proxy for provided address.
   * @param omAddress An instance of {@link InetSocketAddress} which contains the address to connect
   * @return the proxy connection to the address and the set of methods supported by the server at the address
   * @throws IOException if any error occurs while trying to get the proxy
   */
  protected T createOMProxy(InetSocketAddress omAddress) throws IOException {
    Configuration hadoopConf = HddsUtils.getFailoverProxyConfiguration(getConf());

    RPC.setProtocolEngine(hadoopConf, getInterface(), ProtobufRpcEngine.class);

    // Ensure we do not attempt retry on the same OM in case of exceptions
    RetryPolicy connectionRetryPolicy = RetryPolicies.failoverOnNetworkException(0);

    return RPC.getProtocolProxy(
        getInterface(),
        RPC.getProtocolVersion(protocolClass),
        omAddress,
        ugi,
        hadoopConf,
        NetUtils.getDefaultSocketFactory(hadoopConf),
        (int) OmUtils.getOMClientRpcTimeOut(getConf()),
        connectionRetryPolicy
    ).getProxy();
  }

  static boolean isSslConnectionFailure(Throwable cause) {
    return cause instanceof OMException
        && ((OMException) cause).getResult() == OMException.ResultCodes.SSL_CONNECTION_FAILURE;
  }

  protected synchronized boolean shouldFailover(Exception ex) {
    Throwable unwrappedException = HddsUtils.getUnwrappedException(ex);
    if (unwrappedException instanceof AccessControlException ||
        unwrappedException instanceof SecretManager.InvalidToken) {
      // Retry all available OMs once before failing with
      // AccessControlException.
      final String nextProxyOMNodeId = omProxies.getNodeId(nextProxyIndex);
      if (accessControlExceptionOMs.contains(nextProxyOMNodeId)) {
        accessControlExceptionOMs.clear();
        return false;
      } else {
        accessControlExceptionOMs.add(nextProxyOMNodeId);
        return !accessControlExceptionOMs.containsAll(omProxies.getNodeIds());
      }
    } else if (HddsUtils.shouldNotFailoverOnRpcException(unwrappedException)) {
      return false;
    } else if (ex instanceof StateMachineException) {
      StateMachineException smEx = (StateMachineException) ex;
      Throwable cause = smEx.getCause();
      if (cause instanceof OMException) {
        OMException omEx = (OMException) cause;
        // Do not failover if the operation was blocked because the OM was
        // prepared.
        // Current OMs do not support prepare for upgrade, but the client may encounter an old OM server.
        return omEx.getResult() !=
           OMException.ResultCodes.NOT_SUPPORTED_OPERATION_WHEN_PREPARED;
      }
    }
    return true;
  }

  @VisibleForTesting
  public synchronized String getCurrentProxyOMNodeId() {
    return omProxies.getNodeId(currentProxyIndex);
  }

  @VisibleForTesting
  public synchronized String getNextProxyOMNodeId() {
    return omProxies.getNodeId(nextProxyIndex);
  }

  @VisibleForTesting
  public RetryPolicy getRetryPolicy(int maxFailovers) {
    // Client will attempt up to maxFailovers number of failovers between
    // available OMs before throwing exception.
    RetryPolicy retryPolicy = new RetryPolicy() {
      // Stores the failed OMs per request, to debounce repeatedly failed OM-suggested leaders.
      private final ThreadLocal<Set<String>> failedOMs = ThreadLocal.withInitial(HashSet::new);

      @Override
      public RetryAction shouldRetry(Exception exception, int retries,
          int failovers, boolean isIdempotentOrAtMostOnce)
          throws Exception {

        String omNodeId = getCurrentProxyOMNodeId();
        final Set<String> failedOMsOfRequest = failedOMs.get();
        if (failovers == 0) {
          failedOMsOfRequest.clear();
        }
        failedOMsOfRequest.add(omNodeId);

        if (LOG.isDebugEnabled()) {
          if (exception.getCause() != null) {
            LOG.debug("RetryProxy: OM {}: {}: {}", omNodeId,
                exception.getCause().getClass().getSimpleName(),
                exception.getCause().getMessage());
          } else {
            LOG.debug("RetryProxy: OM {}: {}", omNodeId,
                exception.getMessage());
          }
        }

        if (exception instanceof ServiceException) {
          OMNotLeaderException notLeaderException =
              getNotLeaderException(exception);
          if (notLeaderException != null) {
            // Prepare the next OM to be tried. This will help with calculation
            // of the wait times needed get creating the retryAction.
            String suggestedNodeId =
                notLeaderException.getSuggestedLeaderNodeId();
            if (suggestedNodeId != null && omProxies.get(suggestedNodeId) != null
                && !failedOMsOfRequest.contains(suggestedNodeId)) {
              setNextOmProxy(suggestedNodeId);
              return getRetryAction(RetryDecision.FAILOVER_AND_RETRY,
                  failovers);
            }

            // The suggested leader is unknown to this client (e.g. a newly added OM),
            // refresh the OM nodes from the service list of the OM which returned the exception.
            if (suggestedNodeId != null && omProxies.indexOf(suggestedNodeId) == null) {
              refreshOmProxies(omNodeId);
              if (omProxies.indexOf(suggestedNodeId) != null) {
                setNextOmProxy(suggestedNodeId);
                return getRetryAction(RetryDecision.FAILOVER_AND_RETRY, failovers);
              }
            }

            selectNextOmProxy();
            return getRetryAction(RetryDecision.FAILOVER_AND_RETRY, failovers);
          }

          OMLeaderNotReadyException leaderNotReadyException =
              getLeaderNotReadyException(exception);
          if (leaderNotReadyException != null) {
            // Retry on same OM again as leader OM is not ready.
            // Failing over to same OM so that wait time between retries is
            // incremented
            setNextOmProxy(omNodeId);
            return getRetryAction(RetryDecision.FAILOVER_AND_RETRY, failovers);
          }
        }

        if (!shouldFailover(exception)) {
          return RetryAction.FAIL; // do not retry
        }

        // Before advancing failover index, give the cached OM address a
        // chance to be re-resolved -- the same nodeId may have been
        // rescheduled to a new IP (Kubernetes pod-IP-change recovery).
        // Restricted to connection-class exceptions so we don't add DNS
        // load on application-level errors.
        if (resolveOnFailureEnabled
            && ConnectionFailureUtils.isConnectionFailure(exception)
            && maybeRefreshCurrentOmAddress()) {
          // Pin nextProxyIndex back to the current nodeId so that the
          // RetryInvocationHandler's subsequent performFailover() call
          // does NOT advance to a different peer. Without this,
          // performFailover() would read whatever nextProxyIndex was
          // last set to (often already advanced from prior retries) and
          // bypass the freshly-fixed peer for up to N-1 attempts in an
          // N-OM HA cluster -- defeating the purpose of the refresh.
          // Mirrors the OMLeaderNotReady "retry same OM" pattern above.
          setNextOmProxy(omNodeId);
          return getRetryAction(RetryDecision.FAILOVER_AND_RETRY, failovers);
        }

        // Prepare the next OM to be tried. This will help with calculation
        // of the wait times needed get creating the retryAction.
        selectNextOmProxy();
        return getRetryAction(RetryDecision.FAILOVER_AND_RETRY, failovers);
      }

      private RetryAction getRetryAction(RetryDecision fallbackAction,
          int failovers) {
        if (failovers < maxFailovers) {
          return new RetryAction(fallbackAction, getWaitTime());
        } else {
          LOG.error("Failed to connect to OMs: {}. Attempted {} failovers.",
              omProxies.getNodeIds(), maxFailovers);
          return RetryAction.FAIL;
        }
      }
    };

    return retryPolicy;
  }

  /**
   * Get the proxy object which should be used until the next failover event
   * occurs. RPC proxy object is initialized lazily.
   * @return the OM proxy object to invoke methods upon
   */
  @Override
  public OMProxyInfo<T> getProxy() {
    return createOMProxyIfNeeded(getCurrentOMProxyInfo());
  }

  protected OMProxyInfo<T> createOMProxyIfNeeded(String nodeId) {
    return createOMProxyIfNeeded(getOMProxyMap().get(nodeId));
  }

  OMProxyInfo<T> createOMProxyIfNeeded(OMProxyInfo<T> omProxyInfo) {
    omProxyInfo.createProxyIfNeeded(this::createOMProxy);
    return omProxyInfo;
  }

  @Override
  public final Class<T> getInterface() {
    return protocolClass;
  }

  /**
   * Called whenever an error warrants failing over. It is determined by the
   * retry policy. This method is supposed to called only once in a
   * multithreaded environment. This where the failover occurs.
   * performFailOver updates the currentProxyOmNodeId
   * When 2 or more threads run in parallel, the
   * RetryInvocationHandler will check the expectedFailOverCount
   * and not execute performFailOver() for one of them. So the other thread(s)
   * shall not call performFailOver(), instead it will call getProxy().
   */
  @Override
  public synchronized void performFailover(T currentProxy) {
    if (LOG.isDebugEnabled()) {
      final String c = omProxies.getNodeId(currentProxyIndex);
      final String n = omProxies.getNodeId(nextProxyIndex);
      LOG.debug("Failing over OM from {}:{} to {}:{}", c, currentProxyIndex, n, nextProxyIndex);
    }
    currentProxyIndex = nextProxyIndex;
    performFailoverDone = true;
  }

  /**
   * Set the next leaderOMNodeId returned through OMResponse if it does
   * not match the current leaderOMNodeId cached by the proxy provider.
   */
  public void setNextOmProxy(String newLeaderOMNodeId) {
    if (newLeaderOMNodeId == null) {
      LOG.debug("No suggested leader nodeId. Performing failover to next peer" +
          " node");
      selectNextOmProxy();
    } else {
      if (updateLeaderOMNodeId(newLeaderOMNodeId)) {
        LOG.debug("Failing over OM proxy to nodeId: {}", newLeaderOMNodeId);
      }
    }
  }

  /**
   * Selects the next OM Leader to try.
   */
  public synchronized void selectNextOmProxy() {
    if (performFailoverDone) {
      performFailoverDone = false;
      int newProxyIndex = incrementNextProxyIndex();
      if (LOG.isDebugEnabled()) {
        LOG.debug("Incrementing OM proxy index to {}, nodeId: {}",
            newProxyIndex, omProxies.getNodeId(newProxyIndex));
      }
    }
  }

  /**
   * Update the proxy index to the next proxy in the list.
   * @return the new proxy index
   */
  private synchronized int incrementNextProxyIndex() {
    // Before failing over to next proxy, add the proxy OM (which has
    // returned an exception) to the list of attemptedOMs.
    lastAttemptedOM = omProxies.getNodeId(nextProxyIndex);
    attemptedOMs.add(lastAttemptedOM);

    nextProxyIndex = (nextProxyIndex + 1) % omProxies.size();
    return nextProxyIndex;
  }

  /**
   * Failover to the OM proxy specified by the new leader OMNodeId.
   * @param newLeaderOMNodeId OMNodeId to failover to.
   * @return true if failover is successful, false otherwise.
   */
  private synchronized boolean updateLeaderOMNodeId(String newLeaderOMNodeId) {
    final String nextProxyOMNodeId = omProxies.getNodeId(nextProxyIndex);
    if (!nextProxyOMNodeId.equals(newLeaderOMNodeId)) {
      final Integer i = omProxies.indexOf(newLeaderOMNodeId);
      if (i != null) {
        lastAttemptedOM = nextProxyOMNodeId;
        nextProxyIndex = i;
        return true;
      }
    } else {
      lastAttemptedOM = nextProxyOMNodeId;
    }
    return false;
  }

  /**
   * Get the wait time based on
   * 1. Were all the OMs visited once and retries need to be resumed after a
   * delay.
   * 2. Is the same OM being retried based on response from OM.
   * 3. Is this a new OM that is being used.
   * @return delay in milliseconds
   */
  public synchronized long getWaitTime() {
    // OMs are being contacted in Round Robin way. If all the OMs have been
    // contacted once in this attempt, clear the list. The OMs will be retried
    // in a Round Robin fashion again after a fixed delay. This is checked first
    // because with a single OM, Round Robin selects the same OM again, which is
    // not a retry on the same OM based on response from OM.
    if (attemptedOMs.containsAll(omProxies.getNodeIds())) {
      attemptedOMs.clear();
      numAttemptsOnSameOM = 0;
      return waitBetweenRetries;
    }

    if (omProxies.getNodeId(nextProxyIndex).equals(lastAttemptedOM)) {
      // Clear attemptedOMs list as the same OM has been selected again.
      attemptedOMs.clear();

      // The same OM will be contacted again. So wait and then retry.
      numAttemptsOnSameOM++;
      return (waitBetweenRetries * numAttemptsOnSameOM);
    }
    // Reset numAttemptsOnSameOM as we failed over to a different OM.
    numAttemptsOnSameOM = 0;
    return 0;
  }

  public List<OMProxyInfo<T>> getOMProxies() {
    return omProxies.getProxies();
  }

  public OMProxyInfo.OrderedMap<T> getOMProxyMap() {
    return omProxies;
  }

  /**
   * @return the {@link OMProxyInfo} of the current OM node, read atomically
   *         with respect to {@link #refreshOmProxies(String)}.
   */
  protected synchronized OMProxyInfo<T> getCurrentOMProxyInfo() {
    return omProxies.get(currentProxyIndex);
  }

  protected String getOmServiceId() {
    return omServiceId;
  }

  /**
   * Submit the request to the given OM node directly, bypassing the retry policy.
   *
   * @return the response, or null if this provider does not support it.
   */
  protected OMResponse submitRequestDirectly(String nodeId, OMRequest request) throws IOException {
    return null;
  }

  /**
   * @return the address ("host:port") this provider uses to connect to the given OM,
   *         or null if it cannot be determined.
   */
  protected abstract String getOmAddress(String nodeId, ServiceInfo serviceInfo);

  /**
   * Called after {@link #refreshOmProxies(String)} replaced the OM nodes, outside the provider lock.
   *
   * @param removed the {@link OMProxyInfo}s of the OM nodes which are removed.
   */
  protected void onOmProxiesRefreshed(List<OMProxyInfo<T>> removed) {
    // no-op by default
  }

  /**
   * Refresh the OM nodes from the service list returned by the given OM node.
   * OM nodes missing in the service list (e.g. decommissioned) are removed and
   * new OM nodes (e.g. newly added) are added. Listener OM nodes are excluded.
   * <p>
   * The service list RPC is sent outside the provider lock.
   *
   * @return true if the OM nodes are refreshed.
   */
  @VisibleForTesting
  public boolean refreshOmProxies(String nodeId) {
    final OMRequest request = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(ClientVersion.CURRENT.serialize())
        .setClientId(CLIENT_ID.toString())
        .setServiceListRequest(ServiceListRequest.newBuilder().build())
        .build();
    final List<ServiceInfo> serviceList;
    try {
      final OMResponse response = submitRequestDirectly(nodeId, request);
      if (response == null) {
        return false;
      }
      if (response.getStatus() != Status.OK) {
        LOG.warn("Failed to get the service list from OM {}: {} {}",
            nodeId, response.getStatus(), response.getMessage());
        return false;
      }
      serviceList = response.getServiceListResponse().getServiceInfoList();
    } catch (IOException e) {
      // An older OM follower rejects ServiceList with OMNotLeaderException, which is expected on every refresh
      // until the OMs are upgraded, so it is not logged.
      final IOException unwrapped = e instanceof RemoteException ? ((RemoteException) e).unwrapRemoteException() : e;
      if (!(unwrapped instanceof OMNotLeaderException)) {
        LOG.warn("Failed to get the service list from OM {}", nodeId, e);
      } else {
        LOG.debug("OM {} is not leader, skip refreshing the service list", nodeId);
      }
      return false;
    }

    return updateOmProxies(serviceList);
  }

  /**
   * Replace the OM nodes with the OM nodes in the given service list.
   * The existing {@link OMProxyInfo}s (with the configured addresses) are kept
   * for the OM nodes still in the service list; the service list addresses are
   * only used for the new OM nodes.
   * <p>
   * Creating the {@link OMProxyInfo} of a new OM node resolves its address, which is a DNS lookup,
   * so it is done outside the provider lock (see {@link #maybeRefreshCurrentOmAddress()}).
   *
   * @return true if the OM nodes are updated, i.e. there is a newly added node or an old node removed.
   */
  private boolean updateOmProxies(List<ServiceInfo> serviceList) {
    final Map<String, String> addresses = new LinkedHashMap<>();
    for (ServiceInfo info : serviceList) {
      if (info.getNodeType() != NodeType.OM || !info.hasOmRole()
          || RaftPeerRole.LISTENER.name().equals(info.getOmRole().getServerRole())) {
        continue;
      }
      final String nodeId = info.getOmRole().getNodeId();
      final String address = getOmAddress(nodeId, info);
      if (address != null) {
        addresses.put(nodeId, address);
      }
    }
    if (addresses.isEmpty()) {
      LOG.warn("No OM node found in the service list {}, keep the current OM nodes {}",
          serviceList, omProxies.getNodeIds());
      return false;
    }

    final Map<String, OMProxyInfo<T>> newNodes = new HashMap<>();
    for (int i = 0; i < MAX_UPDATE_OM_PROXIES_ATTEMPTS; i++) {
      final OMProxyInfo.OrderedMap<T> snapshot = omProxies;
      addresses.forEach((nodeId, address) -> {
        if (snapshot.get(nodeId) == null) {
          newNodes.computeIfAbsent(nodeId, id -> OMProxyInfo.newInstance(null, omServiceId, id, address));
        }
      });
      synchronized (this) {
        if (omProxies == snapshot) {
          return replaceOmProxies(addresses.keySet(), newNodes);
        }
      }
      // omProxies was replaced by a concurrent refresh, compare with the replaced OM nodes again.
    }
    LOG.warn("OM nodes were concurrently refreshed {} times, skip updating to the service list {}",
        MAX_UPDATE_OM_PROXIES_ATTEMPTS, serviceList);
    return false;
  }

  private synchronized boolean replaceOmProxies(Set<String> nodeIds, Map<String, OMProxyInfo<T>> newNodes) {
    final List<OMProxyInfo<T>> newProxies = new ArrayList<>();
    final List<OMProxyInfo<T>> removed = new ArrayList<>();
    for (OMProxyInfo<T> info : omProxies.getProxies()) {
      if (nodeIds.contains(info.getNodeId())) {
        newProxies.add(info);
      } else {
        removed.add(info);
      }
    }
    final int keptCount = newProxies.size();
    for (String nodeId : nodeIds) {
      if (omProxies.get(nodeId) == null) {
        newProxies.add(newNodes.get(nodeId));
      }
    }
    if (removed.isEmpty() && newProxies.size() == keptCount) {
      return false;
    }

    final String currentNodeId = omProxies.getNodeId(currentProxyIndex);
    final String nextNodeId = omProxies.getNodeId(nextProxyIndex);
    final OMProxyInfo.OrderedMap<T> newOmProxies = new OMProxyInfo.OrderedMap<>(newProxies);
    LOG.info("Refreshed OM nodes from {} to {}", omProxies, newOmProxies);
    omProxies = newOmProxies;
    final Integer current = newOmProxies.indexOf(currentNodeId);
    currentProxyIndex = current != null ? current : 0;
    final Integer next = newOmProxies.indexOf(nextNodeId);
    nextProxyIndex = next != null ? next : currentProxyIndex;

    onAddressRefreshed(null);
    if (!removed.isEmpty()) {
      CompletableFuture.runAsync(() -> onOmProxiesRefreshed(removed));
    }
    return true;
  }

  /**
   * Unwrap the exception and return the wrapped OMLeaderNotReadyException if any.
   *
   * @param exception exception to unwrap.
   * @return the unwrapped OMLeaderNotReadyException or null if the wrapped
   *         exception is not OMLeaderNotReadyException.
   */
  public static OMLeaderNotReadyException getLeaderNotReadyException(
      Exception exception) {
    return getCause(exception, OMLeaderNotReadyException.class);
  }

  /**
   * Unwrap the exception and return the wrapped OMNotLeaderException if any.
   *
   * @param exception exception to unwrap.
   * @return the unwrapped OMNotLeaderException or null if the wrapped
   *         exception is not OMNotLeaderException.
   */
  public static OMNotLeaderException getNotLeaderException(
      Exception exception) {
    return getCause(exception, OMNotLeaderException.class);
  }

  /**
   * Unwrap the exception and return the wrapped ReadIndexException if any.
   *
   * @param exception exception to unwrap.
   * @return the unwrapped ReadIndexException or null if the wrapped
   *         exception is not ReadIndexException.
   */
  public static ReadIndexException getReadIndexException(Exception exception) {
    return getCause(exception, ReadIndexException.class);
  }

  /**
   * Unwrap the exception and return the wrapped ReadException if any.
   *
   * @param exception exception to unwrap.
   * @return the unwrapped ReadException or null if the wrapped
   *         exception is not ReadException.
   */
  public static ReadException getReadException(Exception exception) {
    return getCause(exception, ReadException.class);
  }

  /**
   * @return the cause of the given exception if it has the given type, otherwise null.
   *         A cause in a {@link RemoteException} is unwrapped first.
   */
  private static <T extends IOException> T getCause(Exception exception, Class<T> type) {
    Throwable cause = exception.getCause();
    if (cause instanceof RemoteException) {
      cause = ((RemoteException) cause).unwrapRemoteException();
    }
    return type.isInstance(cause) ? type.cast(cause) : null;
  }

  protected ConfigurationSource getConf() {
    return conf;
  }

  protected UserGroupInformation getUGI() {
    return ugi;
  }

  /**
   * Asks the current proxy's {@link OMProxyInfo} to re-resolve its
   * configured hostname. If DNS now returns a different IP, the
   * OMProxyInfo replaces its cached address and discards the cached
   * proxy so the next dial happens against the new IP.
   * <p>
   * Calls {@link #onAddressRefreshed(String)} when a swap occurs so
   * subclasses (specifically {@code HadoopRpcOMFailoverProxyProvider})
   * can refresh derived state such as the aggregated delegation-token
   * service identifier.
   * <p>
   * The DNS lookup performed inside {@link OMProxyInfo#refreshAddressIfChanged}
   * is run OUTSIDE this provider's monitor. {@link OMProxyInfo} maintains
   * its own monitor for the swap commit; if we held the provider monitor
   * across the resolve, a slow / dead resolver would freeze every
   * concurrent caller of synchronized provider methods (e.g.
   * {@link #performFailover}, {@link #selectNextOmProxy}). The provider
   * monitor is only re-acquired briefly to invoke the refresh hook.
   *
   * @return true if a swap actually happened.
   */
  @VisibleForTesting
  boolean maybeRefreshCurrentOmAddress() {
    // getCurrentOMProxyInfo() is synchronized so that it is consistent with
    // a concurrent refreshOmProxies(..) replacing omProxies.
    final OMProxyInfo<T> info = Objects.requireNonNull(getCurrentOMProxyInfo(),
        "Current proxy info is null");
    final String nodeId = info.getNodeId();
    // refreshAddressIfChanged handles its own locking and performs the
    // DNS lookup outside its entry monitor.
    boolean swapped = info.refreshAddressIfChanged();
    if (swapped) {
      synchronized (this) {
        onAddressRefreshed(nodeId);
      }
    }
    return swapped;
  }

  /**
   * Hook called immediately after a successful per-node DNS refresh.
   * Default implementation is a no-op. Subclasses override to refresh
   * any state derived from the cached set of OM addresses (e.g. the
   * aggregated delegation-token service in
   * {@code HadoopRpcOMFailoverProxyProvider}).
   *
   * @param nodeId the OM nodeId whose address was just refreshed.
   */
  protected void onAddressRefreshed(String nodeId) {
    // no-op by default
  }
}
