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

import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_GRPC_TLS_ENABLED;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_GRPC_TLS_ENABLED_DEFAULT;

import java.io.IOException;
import java.util.Objects;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.client.ClientTrustManager;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.storage.DomainSocketFactory;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneSecurityUtil;

/**
 * Factory for XceiverClientSpi implementations.  Client instances are not cached.
 */
public class XceiverClientCreator implements XceiverClientFactory {
  private static ErrorInjector errorInjector;

  private final ConfigurationSource conf;
  private final boolean topologyAwareRead;
  private final ClientTrustManager trustManager;
  private final boolean securityEnabled;
  private boolean shortCircuitEnabled;
  private DomainSocketFactory domainSocketFactory;

  public XceiverClientCreator(ConfigurationSource conf) {
    this(conf, null);
  }

  public XceiverClientCreator(ConfigurationSource conf, ClientTrustManager trustManager) {
    this.conf = conf;
    this.securityEnabled = OzoneSecurityUtil.isSecurityEnabled(conf);
    topologyAwareRead = conf.getBoolean(
        OzoneConfigKeys.OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY,
        OzoneConfigKeys.OZONE_NETWORK_TOPOLOGY_AWARE_READ_DEFAULT);
    this.trustManager = trustManager;
    if (securityEnabled) {
      Objects.requireNonNull(trustManager, "trustManager == null");
    }
    final OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    if (clientConfig.isNettyWarmUpEnabled()) {
      NettyWarmUp.start(securityEnabled && conf.getBoolean(HDDS_GRPC_TLS_ENABLED, HDDS_GRPC_TLS_ENABLED_DEFAULT));
    }
    XceiverClientMetrics.setMetricsMode(clientConfig.getMetricsMode());
    shortCircuitEnabled = clientConfig.isShortCircuitEnabled();
    if (shortCircuitEnabled) {
      domainSocketFactory = DomainSocketFactory.getInstance(conf);
    }
  }

  public static void enableErrorInjection(ErrorInjector injector) {
    errorInjector = injector;
  }

  public boolean isSecurityEnabled() {
    return securityEnabled;
  }

  @Override
  public boolean isShortCircuitEnabled() {
    return shortCircuitEnabled;
  }

  @Override
  public boolean isShortCircuitReady() {
    return shortCircuitEnabled && domainSocketFactory.isServiceReady();
  }

  protected XceiverClientSpi newClient(Pipeline pipeline) throws IOException {
    return newClient(pipeline, null);
  }

  protected XceiverClientSpi newClient(Pipeline pipeline, DatanodeDetails dn) throws IOException {
    // before the client, so the shared metrics read this configuration instead of loading a new one
    XceiverClientManager.initXceiverClientMetrics(conf);
    XceiverClientSpi client;
    switch (pipeline.getType()) {
    case RATIS:
      client = XceiverClientRatis.newXceiverClientRatis(pipeline, conf, trustManager, errorInjector);
      break;
    case STAND_ALONE:
      if (dn != null) {
        client = new XceiverClientShortCircuit(pipeline, conf, dn);
      } else {
        client = new XceiverClientGrpc(pipeline, conf, trustManager);
      }
      break;
    case EC:
      client = new ECXceiverClientGrpc(pipeline, conf, trustManager);
      break;
    case CHAINED:
    default:
      throw new IOException("not implemented " + pipeline.getType());
    }
    try {
      TracingUtil.executeInNewSpan(client.getClass().getSimpleName() + ".connect", client::connect);
    } catch (Exception e) {
      throw new IOException(e);
    }
    return client;
  }

  @Override
  public XceiverClientSpi acquireClient(Pipeline pipeline) throws IOException {
    return acquireClient(pipeline, false);
  }

  @Override
  public void releaseClient(XceiverClientSpi xceiverClient, boolean invalidateClient) {
    releaseClient(xceiverClient, invalidateClient, false);
  }

  @Override
  public XceiverClientSpi acquireClientForReadData(Pipeline pipeline, boolean allowShortCircuit)
      throws IOException {
    return acquireClient(pipeline, false, allowShortCircuit);
  }

  @Override
  public XceiverClientSpi acquireClient(Pipeline pipeline, boolean topologyAware, boolean allowShortCircuit)
      throws IOException {
    return acquireClient(pipeline);
  }

  @Override
  public void releaseClientForReadData(XceiverClientSpi xceiverClient, boolean invalidateClient) {
    releaseClient(xceiverClient, invalidateClient, topologyAwareRead);
  }

  @Override
  public XceiverClientSpi acquireClient(Pipeline pipeline, boolean topologyAware) throws IOException {
    return newClient(pipeline);
  }

  @Override
  public void releaseClient(XceiverClientSpi xceiverClient, boolean invalidateClient, boolean topologyAware) {
    IOUtils.closeQuietly(xceiverClient);
  }

  @Override
  public void close() {
    // clients are not tracked, closing each client is the responsibility of users of this class
    if (domainSocketFactory != null) {
      domainSocketFactory.close();
    }
  }
}
