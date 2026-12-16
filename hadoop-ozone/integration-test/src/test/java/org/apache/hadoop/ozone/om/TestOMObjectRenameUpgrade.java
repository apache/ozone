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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.om.OMUpgradeTestUtils.waitForFinalization;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.KEY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.UUID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.client.protocol.RenameObjectOptions;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Upgrade testing for S3 RenameObject.
 * <p>
 * Expected behavior:
 * 1. Pre-Finalize: the client does not send the request, and OM rejects one that is sent anyway.
 * <p>
 * 2. Post-Finalize: the same client renames the object.
 *
 * Test cases are run on the same single cluster. Order is important, because "upgrade" changes its state.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TestOMObjectRenameUpgrade {

  private static final int PRE_UPGRADE = 100;
  private static final int DURING_UPGRADE = 200;
  private static final int POST_UPGRADE = 300;

  private static final String BUCKET_NAME = "bucket";
  private static final String FROM_KEY = "dir/from";
  private static final String TO_KEY = "dir/to";

  private MiniOzoneCluster cluster;
  private OzoneClient client;
  private ClientProtocol proxy;
  private OzoneManagerProtocol omClient;
  private String volumeName;
  private OzoneBucket bucket;

  @BeforeAll
  void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt(OMStorage.TESTING_INIT_APPARENT_VERSION_KEY,
        OzoneManagerVersion.MULTIPART_PART_RENUMBERING.serialize());
    conf.set(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL, "10ms");
    // The client asks for the OM version again soon after the finalization.
    conf.set(OzoneConfigKeys.OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL, "10ms");

    cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(1).build();
    cluster.waitForClusterToBeReady();
    client = cluster.newClient();
    proxy = client.getObjectStore().getClientProxy();
    omClient = proxy.getOzoneManagerClient();

    volumeName = "vol-" + UUID.randomUUID();
    client.getObjectStore().createVolume(volumeName);
    OzoneVolume volume = client.getObjectStore().getVolume(volumeName);
    volume.createBucket(BUCKET_NAME,
        BucketArgs.newBuilder().setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED).build());
    bucket = volume.getBucket(BUCKET_NAME);
    bucket.createKey(FROM_KEY, 0, RatisReplicationConfig.getInstance(ONE), new HashMap<>()).close();
  }

  @AfterAll
  void shutdown() {
    IOUtils.closeQuietly(client);
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Test
  @Order(PRE_UPGRADE)
  void renameObjectIsRejectedBeforeFinalization() throws Exception {
    // OM does not advertise the version yet, so the client does not send the request.
    assertFalse(OzoneManagerVersion.S3_RENAME_OBJECT.isSupportedBy(proxy.getOmVersion()));
    OMException e = assertThrows(OMException.class, this::renameObject);
    assertEquals(NOT_SUPPORTED_OPERATION, e.getResult());

    // OM rejects a request that is sent to it anyway.
    OmKeyArgs fromKeyArgs = new OmKeyArgs.Builder().setVolumeName(volumeName).setBucketName(BUCKET_NAME)
        .setKeyName(FROM_KEY).build();
    e = assertThrows(OMException.class, () -> omClient.renameObject(fromKeyArgs, TO_KEY, null));
    assertEquals(NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, e.getResult());

    assertEquals(FROM_KEY, bucket.getKey(FROM_KEY).getName());
  }

  @Test
  @Order(DURING_UPGRADE)
  void finalizeUpgrade() throws Exception {
    omClient.finalizeUpgrade();
    waitForFinalization(omClient);
    GenericTestUtils.waitFor(() -> OzoneManagerVersion.S3_RENAME_OBJECT.isSupportedBy(proxy.getOmVersion()),
        100, 30000);
  }

  @Test
  @Order(POST_UPGRADE)
  void renameObjectSucceedsAfterFinalization() throws Exception {
    renameObject();

    assertEquals(TO_KEY, bucket.getKey(TO_KEY).getName());
    OMException e = assertThrows(OMException.class, () -> bucket.getKey(FROM_KEY));
    assertEquals(KEY_NOT_FOUND, e.getResult());
  }

  private void renameObject() throws Exception {
    proxy.renameObject(volumeName, BUCKET_NAME, FROM_KEY, TO_KEY, RenameObjectOptions.newBuilder().build());
  }
}
