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

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;

import com.google.protobuf.ServiceException;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ipc_.ProtobufHelper;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServicePort;
import org.apache.hadoop.ozone.security.OzoneTokenIdentifier;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A failover proxy provider implementation which allows clients to configure
 * multiple OMs to connect to. In case of OM failover, client can try
 * connecting to another OM node from the list of proxies.
 */
public class HadoopRpcOMFailoverProxyProvider<T> extends
      OMFailoverProxyProviderBase<T> {

  protected static final Logger LOG =
      LoggerFactory.getLogger(HadoopRpcOMFailoverProxyProvider.class);

  /**
   * Aggregated delegation-token service identifier (the comma-joined
   * list of per-OM service strings, sorted for stability). Replaced
   * after a DNS refresh or an OM list refresh. Ozone tokens on this
   * provider's UGI whose service equals the previous aggregate are
   * updated to the new aggregate, so a connection to a newly added OM
   * can still select them.
   */
  private volatile Text delegationTokenService;

  // HadoopRpcOMFailoverProxyProvider, on encountering certain exception,
  // tries each OM once in a round robin fashion. After that it waits
  // for configured time before attempting to contact all the OMs again.
  // For other exceptions such as LeaderNotReadyException, the same OM
  // is contacted again with a linearly increasing wait time.

  public HadoopRpcOMFailoverProxyProvider(ConfigurationSource configuration,
                                 UserGroupInformation ugi,
                                 String omServiceId,
                                 Class<T> protocol) throws IOException {
    super(configuration, ugi, omServiceId, protocol);
    this.delegationTokenService = computeDelegationTokenService();
  }

  @Override
  protected List<OMProxyInfo<T>> initOmProxiesFromConfigs(ConfigurationSource config, String omSvcId) {
    final List<OMProxyInfo<T>> omProxies = new ArrayList<>();

    Collection<String> omNodeIds = OmUtils.getActiveNonListenerOMNodeIds(config,
        omSvcId);

    for (String nodeId : OmUtils.emptyAsSingletonNull(omNodeIds)) {

      String rpcAddrKey = ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY,
          omSvcId, nodeId);
      String rpcAddrStr = OmUtils.getOmRpcAddress(config, rpcAddrKey);
      if (rpcAddrStr == null) {
        continue;
      }

      // ProxyInfo.proxy will be set during first time call to server.
      final OMProxyInfo<T> omProxyInfo = OMProxyInfo.newInstance(null, omSvcId, nodeId, rpcAddrStr);

      if (omProxyInfo.getAddress() != null) {
        omProxies.add(omProxyInfo);
      } else {
        LOG.error("Failed to create OM proxy for {} at address {}",
            nodeId, rpcAddrStr);
      }
    }

    if (omProxies.isEmpty()) {
      throw new IllegalArgumentException("Could not find any configured " +
          "addresses for OM. Please configure the system with "
          + OZONE_OM_ADDRESS_KEY);
    }
    Collections.shuffle(omProxies);
    return omProxies;
  }

  /**
   * Get the proxy object which should be used until the next failover event
   * occurs. RPC proxy object is intialized lazily.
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
  protected OMResponse submitRequestDirectly(String nodeId, OMRequest request) throws IOException {
    final OMProxyInfo<T> omProxyInfo = getOMProxyMap().get(nodeId);
    if (omProxyInfo == null || !OzoneManagerProtocolPB.class.isAssignableFrom(getInterface())) {
      return null;
    }
    final OzoneManagerProtocolPB proxy = (OzoneManagerProtocolPB) createOMProxyIfNeeded(omProxyInfo).getProxy();
    try {
      return proxy.submitRequest(null, request);
    } catch (ServiceException e) {
      throw ProtobufHelper.getRemoteException(e);
    }
  }

  @Override
  protected String getOmAddress(String nodeId, ServiceInfo serviceInfo) {
    for (ServicePort port : serviceInfo.getServicePortsList()) {
      if (port.getType() == ServicePort.Type.RPC) {
        return HddsUtils.getHostPortString(serviceInfo.getHostname(), port.getValue());
      }
    }
    return null;
  }

  /**
   * stop the proxies which are no longer used.
   */
  @Override
  protected void onOmProxiesRefreshed(List<OMProxyInfo<T>> removed) {
    for (OMProxyInfo<T> proxyInfo : removed) {
      final T p = proxyInfo.getProxy();
      if (p == null) {
        continue;
      }
      try {
        if (p instanceof Closeable) {
          ((Closeable) p).close();
        } else {
          RPC.stopProxy(p);
        }
      } catch (IOException | RuntimeException e) {
        LOG.warn("Failed to stop the proxy of removed OM {}", proxyInfo, e);
      }
    }
  }

  public Text getCurrentProxyDelegationToken() {
    return delegationTokenService;
  }

  /**
   * After a per-node DNS refresh, the {@link OMProxyInfo#getDelegationTokenService()}
   * for that node has been rewritten against the new resolved IP. The
   * aggregated identifier built from the full peer set is therefore
   * stale and must be recomputed. Volatile assignment ensures readers
   * either see the old value in full or the new value in full.
   */
  @Override
  protected void onAddressRefreshed(String nodeId) {
    final Text previous = delegationTokenService;
    this.delegationTokenService = computeDelegationTokenService();
    updateHeldDelegationTokens(previous, delegationTokenService);
  }

  /**
   * Add the refreshed OM addresses to the service of the Ozone tokens issued by this OM service.
   * {@link org.apache.hadoop.ozone.security.OzoneDelegationTokenSelector} selects a token only when
   * its service contains the address being dialed.
   * Existing addresses are kept, since the token may be shared with clients configured with other OMs.
   * Edge case like:
   *  1. ClientA and ClientB use the same delegation token, OM HA is om1, om2, om3
   *  2. ClientA gets a not-leader redirect to om4 with OM HA(om2, om3, om4).
   *     Delegation token should be refreshed to om2, om3, om4
   *  3. ClientB gets a not-leader redirect to om5 with OM HA(om3, om4, om5).
   *     Delegation token should be refreshed to om3, om4, om5
   * Merging addresses instead of replacing them fixes the problem.
   */
  private void updateHeldDelegationTokens(Text previous, Text updated) {
    if (updated == null || updated.equals(previous) || getUGI() == null) {
      return;
    }
    for (Token<? extends TokenIdentifier> token : getUGI().getTokens()) {
      // Jobs that span two clusters, such as cross-cluster distcp, might hold both kinds,
      // or the same kind but the different OM cluster ID
      if (!OzoneTokenIdentifier.KIND_NAME.equals(token.getKind()) || !isIssuedByThisOmService(token, previous)) {
        continue;
      }
      final Text before = token.getService();
      // There is no harm to keep the decommissioned OM included in the final Text service,
      // as the service is only used at client side to pick which token to authenticate to remote OM.
      final Text merged = mergeTokenService(before, updated);
      if (!merged.equals(before)) {
        token.setService(merged);
        LOG.info("Updated delegation token service from {} to {}", before, merged);
      }
    }
  }

  /**
   * Tokens identify their OM service by {@link OzoneTokenIdentifier#getOmServiceId()}.
   * Tokens without it, or a provider without a service id, fall back to matching the previous aggregate service.
   */
  private boolean isIssuedByThisOmService(Token<? extends TokenIdentifier> token, Text previous) {
    final String omServiceId = getOmServiceId();
    if (omServiceId != null) {
      try {
        final String tokenOmServiceId = OzoneTokenIdentifier.readProtoBuf(token.getIdentifier()).getOmServiceId();
        if (tokenOmServiceId != null) {
          return omServiceId.equals(tokenOmServiceId);
        }
      } catch (IOException e) {
        LOG.debug("Failed to decode Ozone token identifier of service {}", token.getService(), e);
      }
    }
    return previous != null && previous.equals(token.getService());
  }

  private static Text mergeTokenService(Text tokenService, Text updated) {
    final Set<String> addresses = new TreeSet<>();
    for (Text service : Arrays.asList(tokenService, updated)) {
      if (service != null && service.getLength() > 0) {
        addresses.addAll(Arrays.asList(service.toString().split(",")));
      }
    }
    return new Text(String.join(",", addresses));
  }

  protected Text computeDelegationTokenService() {
    // For HA, this will return "," separated address of all OM's.
    List<String> addresses = new ArrayList<>();

    for (OMProxyInfo<T> omProxyInfo : getOMProxyMap().getProxies()) {
      final Text dtService = omProxyInfo.getDelegationTokenService();

      // During client object creation when one of the OM configured address
      // in unreachable, dtService can be null.
      if (dtService != null) {
        addresses.add(dtService.toString());
      }
    }

    if (!addresses.isEmpty()) {
      Collections.sort(addresses);
      return new Text(String.join(",", addresses));
    } else {
      // If all OM addresses are unresolvable, set dt service to null. Let
      // this fail in later step when during connection setup.
      return null;
    }
  }

  /**
   * Close all the proxy objects which have been opened over the lifetime of
   * the proxy provider.
   */
  @Override
  public synchronized void close() throws IOException {
    for (OMProxyInfo<T> proxyInfo : getOMProxies()) {
      final T p = proxyInfo.getProxy();
      if (p instanceof Closeable) {
        ((Closeable) p).close();
      } else if (p != null) {
        RPC.stopProxy(p);
      }
    }
  }
}

