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

package org.apache.hadoop.ozone.freon;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_INITIAL_NODE_ID_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRoleInfo;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import picocli.CommandLine;

class TestOmMetadataGenerator {

  @Test
  void testFollowerReadAffinity() throws Exception {
    OmMetadataGenerator generator = spy(new OmMetadataGenerator());
    new CommandLine(generator).parseArgs("--operation", "INFO_BUCKET", "--clients", "3",
        "--enable-follower-read-affinity");
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneClient client = mock(OzoneClient.class);
    ClientProtocol proxy = mock(ClientProtocol.class);
    when(client.getProxy()).thenReturn(proxy);
    when(proxy.getOmRoleInfos()).thenReturn(Arrays.asList(
        role("om1", "FOLLOWER"), role("om2", "LEADER"), role("om3", "FOLLOWER")));

    doNothing().when(generator).init();
    doReturn(conf).when(generator).createOzoneConfiguration();
    doNothing().when(generator).ensureVolumeAndBucketExist(any(), anyString(), anyString());
    doNothing().when(generator).runTests(any());
    ArgumentCaptor<OzoneConfiguration> configs = ArgumentCaptor.forClass(OzoneConfiguration.class);
    doReturn(client).when(generator).createOzoneClient(isNull(), configs.capture());
    generator.call();

    // The setup client keeps its original configuration. Worker clients start on successive followers.
    List<OzoneConfiguration> clients = configs.getAllValues();
    assertEquals(4, clients.size());
    assertNull(clients.get(0).get(OZONE_CLIENT_FOLLOWER_READ_INITIAL_NODE_ID_KEY));
    assertEquals("om1", clients.get(1).get(OZONE_CLIENT_FOLLOWER_READ_INITIAL_NODE_ID_KEY));
    assertEquals("om3", clients.get(2).get(OZONE_CLIENT_FOLLOWER_READ_INITIAL_NODE_ID_KEY));
    assertEquals("om1", clients.get(3).get(OZONE_CLIENT_FOLLOWER_READ_INITIAL_NODE_ID_KEY));
  }

  private static OMRoleInfo role(String nodeId, String role) {
    return OMRoleInfo.newBuilder().setNodeId(nodeId).setServerRole(role).build();
  }
}
