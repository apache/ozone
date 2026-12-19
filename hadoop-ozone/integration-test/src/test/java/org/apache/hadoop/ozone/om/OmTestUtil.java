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

package org.apache.hadoop.ozone.om;

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;

import java.util.Map;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMFailoverProxyProviderBase;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransport;
import org.apache.hadoop.ozone.om.protocolPB.Hadoop3OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolClientSideTranslatorPB;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;

/** Utilities for testing {@link OzoneManager}. */
public interface OmTestUtil {
  static HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> getFailoverProxyProvider(ObjectStore store) {
    OzoneManagerProtocolClientSideTranslatorPB ozoneManagerClient =
        (OzoneManagerProtocolClientSideTranslatorPB) store.getClientProxy().getOzoneManagerClient();
    
    Hadoop3OmTransport transport =
        (Hadoop3OmTransport) ozoneManagerClient.getTransport();
    return transport.getOmFailoverProxyProvider();
  }

  static HadoopRpcOMFollowerReadFailoverProxyProvider getFollowerReadFailoverProxyProvider(
      ObjectStore store) {
    OzoneManagerProtocolClientSideTranslatorPB ozoneManagerClient =
        (OzoneManagerProtocolClientSideTranslatorPB) store.getClientProxy().getOzoneManagerClient();

    Hadoop3OmTransport transport =
        (Hadoop3OmTransport) ozoneManagerClient.getTransport();
    return transport.getOmFollowerReadFailoverProxyProvider();
  }

  static GrpcOmTransport getGrpcOmTransport(ObjectStore store) {
    OzoneManagerProtocolClientSideTranslatorPB ozoneManagerClient =
        (OzoneManagerProtocolClientSideTranslatorPB) store.getClientProxy().getOzoneManagerClient();

    return (GrpcOmTransport) ozoneManagerClient.getTransport();
  }

  static String getCurrentOmProxyNodeId(ObjectStore store) {
    return getFailoverProxyProvider(store).getCurrentProxyOMNodeId();
  }

  static OMFailoverProxyProviderBase<OzoneManagerProtocolPB> getOmFailoverProxyProviderBase(
      ObjectStore store) {
    OzoneManagerProtocolClientSideTranslatorPB ozoneManagerClient =
        (OzoneManagerProtocolClientSideTranslatorPB) store.getClientProxy().getOzoneManagerClient();
    OmTransport transport = ozoneManagerClient.getTransport();
    if (transport instanceof Hadoop3OmTransport) {
      return ((Hadoop3OmTransport) transport).getOmFailoverProxyProvider();
    }
    if (transport instanceof GrpcOmTransport) {
      return ((GrpcOmTransport) transport).getOmFailoverProxyProvider();
    }
    throw new IllegalStateException("Unexpected OM transport: " + transport.getClass());
  }

  /**
   * Copy the OM nodes, OM address and OM gRPC port keys of the given OM service from the cluster config
   * to the client config, e.g. so that a client can resolve the gRPC address of a bootstrapped OM.
   */
  static void syncOmHaKeysFromCluster(MiniOzoneCluster cluster, OzoneConfiguration clientConf, String omServiceId) {
    String addressPrefix = ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, omServiceId, "");
    String grpcPrefix = ConfUtils.addKeySuffixes(OZONE_OM_GRPC_PORT_KEY, omServiceId, "");
    String omNodesKey = ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, omServiceId);
    for (Map.Entry<String, String> entry : cluster.getConf()) {
      String key = entry.getKey();
      if (key.equals(omNodesKey) || key.startsWith(addressPrefix) || key.startsWith(grpcPrefix)) {
        clientConf.set(key, entry.getValue());
      }
    }
  }
}
