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

import static org.apache.hadoop.ozone.OzoneManagerVersion.S3_OBJECT_LOCK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType.READ;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType.BUCKET;
import static org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType.OZONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetBucketObjectLockConfigRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.protocolPB.OzoneManagerRequestHandler;
import org.apache.ozone.test.HddsWhiteboxTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests the OM read request for bucket Object Lock configuration. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TestOzoneManagerBucketObjectLockConfiguration {
  private static final String VOLUME = "source-volume";
  private static final String SOURCE = "locked-bucket";
  private static final String LINK_VOLUME = "link-volume";
  private static final String LINK = "link-bucket";
  private static final BucketRetention RETENTION =
      new BucketRetention(COMPLIANCE, new RetentionDuration(DAYS, 30), null);

  private OmTestManagers managers;
  private OzoneManager om;
  private OMVersionManager versionManager;
  private OmMetadataReader metadataReader;
  private OzoneManagerRequestHandler handler;

  @BeforeAll
  void setup(@TempDir File folder) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    ServerUtils.setOzoneMetaDirPath(conf, folder.toString());
    managers = new OmTestManagers(conf);
    OMMetadataManager metadata = managers.getMetadataManager();
    OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, metadata, bucket(VOLUME, SOURCE)
        .setObjectLockEnabled(true).setDefaultRetention(RETENTION));
    OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, metadata,
        bucket(VOLUME, "empty-bucket").setObjectLockEnabled(true));
    OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, metadata, bucket(VOLUME, "disabled-bucket"));
    OMRequestTestUtils.addVolumeAndBucketToDB(LINK_VOLUME, metadata, bucket(LINK_VOLUME, LINK)
        .setSourceVolume(VOLUME).setSourceBucket(SOURCE));
  }

  @AfterAll
  void cleanup() {
    if (managers != null) {
      managers.stop();
    }
  }

  @BeforeEach
  void init() {
    om = spy(managers.getOzoneManager());
    versionManager = mock(OMVersionManager.class);
    when(versionManager.isAllowed(S3_OBJECT_LOCK)).thenReturn(true);
    doReturn(versionManager).when(om).getVersionManager();
    metadataReader = spy((OmMetadataReader) HddsWhiteboxTestUtils.getInternalState(om, "omMetadataReader"));
    HddsWhiteboxTestUtils.setInternalState(om, "omMetadataReader", metadataReader);
    handler = new OzoneManagerRequestHandler(om);
  }

  @Test
  void readsSourceConfigurationThroughLink() {
    OMResponse response = read(LINK_VOLUME, LINK);

    assertEquals(OK, response.getStatus());
    assertTrue(response.hasGetBucketObjectLockConfigResponse());
    assertEquals(RETENTION.toProto(), response.getGetBucketObjectLockConfigResponse().getDefaultRetention());
  }

  @Test
  void readsEnabledWithoutDefaultRetention() {
    OMResponse response = read(VOLUME, "empty-bucket");

    assertEquals(OK, response.getStatus());
    assertTrue(response.hasGetBucketObjectLockConfigResponse());
    assertFalse(response.getGetBucketObjectLockConfigResponse().hasDefaultRetention());
  }

  @ParameterizedTest
  @CsvSource({"missing-bucket, BUCKET_NOT_FOUND", "disabled-bucket, OBJECT_LOCK_CONFIGURATION_NOT_FOUND"})
  void distinguishesMissingAndDisabledBuckets(String name, Status status) {
    assertEquals(status, read(VOLUME, name).getStatus());
  }

  @Test
  void rejectsGetBeforeFinalization() throws Exception {
    when(versionManager.isAllowed(S3_OBJECT_LOCK)).thenReturn(false);

    assertEquals(Status.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, read(VOLUME, SOURCE).getStatus());
    verify(om, never()).getBucketObjectLockConfiguration(VOLUME, SOURCE);
  }

  @Test
  void rejectsGetWithoutReadOnTheLink() throws Exception {
    doReturn(true).when(om).getAclsEnabled();
    doThrow(new OMException("Denied", OMException.ResultCodes.PERMISSION_DENIED)).when(om)
        .checkAcls(eq(BUCKET), eq(OZONE), eq(READ), eq(LINK_VOLUME), eq(LINK), isNull(), any(), any(), any(), eq(true),
            any());

    assertEquals(PERMISSION_DENIED, read(LINK_VOLUME, LINK).getStatus());
    verify(metadataReader, never()).checkAcls(BUCKET, OZONE, READ, VOLUME, SOURCE, null);
  }

  @Test
  void rejectsGetWithoutReadOnTheSource() throws Exception {
    doReturn(true).when(om).getAclsEnabled();
    doReturn(true).when(om)
        .checkAcls(eq(BUCKET), eq(OZONE), eq(READ), eq(LINK_VOLUME), eq(LINK), isNull(), any(), any(), any(), eq(true),
            any());
    doThrow(new OMException("Denied", OMException.ResultCodes.PERMISSION_DENIED))
        .when(metadataReader).checkAcls(BUCKET, OZONE, READ, VOLUME, SOURCE, null);

    assertEquals(PERMISSION_DENIED, read(LINK_VOLUME, LINK).getStatus());
  }

  private OMResponse read(String volume, String name) {
    return handler.handleReadRequest(OMRequest.newBuilder()
        .setCmdType(Type.GetBucketObjectLockConfig)
        .setClientId("object-lock-test")
        .setGetBucketObjectLockConfigRequest(GetBucketObjectLockConfigRequest.newBuilder()
            .setVolumeName(volume)
            .setBucketName(name))
        .build());
  }

  private static OmBucketInfo.Builder bucket(String volume, String name) {
    return OmBucketInfo.newBuilder()
        .setVolumeName(volume)
        .setBucketName(name)
        .setBucketLayout(BucketLayout.OBJECT_STORE);
  }
}
