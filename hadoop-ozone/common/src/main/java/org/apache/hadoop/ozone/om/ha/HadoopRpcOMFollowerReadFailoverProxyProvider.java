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

import com.google.protobuf.RpcController;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import org.apache.hadoop.ipc_.Client.ConnectionId;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.RpcNoSuchProtocolException;
import org.apache.hadoop.ipc_.RpcProxy;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;

/**
 * Hadoop RPC {@link OMFollowerReadFailoverProxyProvider} that implements {@link RpcProxy}
 * and applies the default read consistency hint once before retries.
 */
public class HadoopRpcOMFollowerReadFailoverProxyProvider extends OMFollowerReadFailoverProxyProvider {

  /** The combined Hadoop RPC proxy which redirects to other proxies as necessary. */
  private final ProxyInfo<OzoneManagerProtocolPB> combinedProxy;

  public HadoopRpcOMFollowerReadFailoverProxyProvider(
      HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> leaderProxy,
      ReadConsistency followerReadConsistencyType,
      ReadConsistency leaderReadConsistencyType,
      boolean defaultFollowerReadEnabled) {
    super(leaderProxy, followerReadConsistencyType, leaderReadConsistencyType, defaultFollowerReadEnabled);
    this.combinedProxy = new ProxyInfo<>(new HadoopRpcFollowerReadProxy(), super.getProxy().proxyInfo);
  }

  @Override
  public ProxyInfo<OzoneManagerProtocolPB> getProxy() {
    return combinedProxy;
  }

  /**
   * Create a client that applies the default consistency hint once, before retries.
   * <p>
   * Proxy/provider structure:
   * <pre>{@code
   * ReadConsistencyProxy
   * └── RetryProxy
   *     └── HadoopRpcOMFollowerReadFailoverProxyProvider
   *         ├── HadoopRpcFollowerReadProxy
   *         └── HadoopRpcOMFailoverProxyProvider (leaderProxy)
   * }</pre>
   */
  @Override
  public OzoneManagerProtocolPB newProxy(int maxFailovers) {
    return new ReadConsistencyProxy(super.newProxy(maxFailovers));
  }

  private class HadoopRpcFollowerReadProxy extends FollowerReadProxy implements RpcProxy {
    @Override
    public ConnectionId getConnectionId() {
      // Read the proxy through the synchronized accessor instead of the inherited public field.
      // With DNS-refresh-on-failure, OMProxyInfo mutates the proxy field under its monitor, so a direct
      // unsynchronized field read can return a stale reference after a refresh swaps the proxy.
      return RPC.getConnectionIdForProxy(isOmServiceSupportsFollowerRead()
          ? getCurrentProxy().getProxy() : getLeaderProxy().getProxy().getProxy());
    }
  }

  private class ReadConsistencyProxy implements OzoneManagerProtocolPB, RpcProxy {
    private final OzoneManagerProtocolPB retryProxy;

    ReadConsistencyProxy(OzoneManagerProtocolPB retryProxy) {
      this.retryProxy = retryProxy;
    }

    @Override
    public OMResponse submitRequest(RpcController controller, OMRequest request) throws ServiceException {
      return retryProxy.submitRequest(controller, applyReadConsistency(request));
    }

    private OMRequest applyReadConsistency(OMRequest request) throws ServiceException {
      if (request == null) {
        // Reject invalid requests before entering the retry loop.
        throw new ServiceException(new RpcNoSuchProtocolException("OMRequest == null"));
      }
      return addReadConsistencyHint(request, shouldUseFollowerRead(request));
    }

    @Override
    public ConnectionId getConnectionId() {
      return RPC.getConnectionIdForProxy(retryProxy);
    }

    @Override
    public void close() throws IOException {
      HadoopRpcOMFollowerReadFailoverProxyProvider.this.close();
    }
  }
}
