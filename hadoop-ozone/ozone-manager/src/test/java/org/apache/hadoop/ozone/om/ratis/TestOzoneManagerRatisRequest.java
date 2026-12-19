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

package org.apache.hadoop.ozone.om.ratis;

import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.INVALID_REQUEST;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PERMISSION_DENIED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.ProtocolMessageMetrics;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.execution.OMExecutionFlow;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.key.OMKeyRenameRequest;
import org.apache.hadoop.ozone.om.request.key.OMKeyRenameRequestWithFSO;
import org.apache.hadoop.ozone.om.request.key.OMObjectRenameRequestWithFSO;
import org.apache.hadoop.ozone.om.request.upgrade.OMCompleteFinalizeUpgradeRequest;
import org.apache.hadoop.ozone.om.request.upgrade.OMStartFinalizeUpgradeRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocolPB.OzoneManagerProtocolServerSideTranslatorPB;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Test OM Ratis request handling.
 */
public class TestOzoneManagerRatisRequest {
  @TempDir
  private Path folder;

  private OzoneManager ozoneManager;
  private OMMetadataManager metadataManager;
  private final OzoneConfiguration ozoneConfiguration =
      new OzoneConfiguration();

  @AfterEach
  void tearDown() throws Exception {
    if (metadataManager != null) {
      metadataManager.stop();
      metadataManager = null;
    }
  }

  @Test
  public void testRequestWithNonExistentBucket() throws Exception {
    ozoneManager = mock(OzoneManager.class);
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.resolve("om").toAbsolutePath().toString());
    OMMetadataManager omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration,
        ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);

    String volumeName = "vol1";
    String bucketName = "invalidBuck";

    // Add entry to Volume Table.
    OmVolumeArgs omVolumeArgs = OmVolumeArgs.newBuilder()
        .setVolume(volumeName)
        .setOwnerName("owner")
        .setAdminName("admin")
        .build();
    omMetadataManager.getVolumeTable().addCacheEntry(
        new CacheKey<>(omMetadataManager.getVolumeKey(volumeName)),
        CacheValue.get(100L, omVolumeArgs));

    OzoneManagerProtocolProtos.OMRequest omRequest = OMRequestTestUtils
        .createCompleteMPURequest(volumeName, bucketName, "mpuKey", "mpuKeyID",
            new ArrayList<>());

    OMException omException = assertThrows(OMException.class,
        () -> OzoneManagerRatisUtils.createClientRequest(omRequest,
            ozoneManager));
    assertEquals(OMException.ResultCodes.BUCKET_NOT_FOUND,
        omException.getResult());
  }

  /**
   * S3 RenameObject is dispatched by the request and never handled as a file system rename on leader-side
   * preparation, even if a client supplies an older layoutVersion. The S3 volume of the caller replaces the one in
   * the request.
   */
  @Test
  public void testObjectRenameRequestIsDispatched() throws Exception {
    OzoneManagerProtocolProtos.OMRequest omRequest = objectRenameIn(BucketLayout.FILE_SYSTEM_OPTIMIZED).toBuilder()
        .setLayoutVersion(OzoneManagerProtocolProtos.LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize()))
        .build();

    OMClientRequest request = OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager);

    assertEquals(OMObjectRenameRequestWithFSO.class, request.getClass());
    assertEquals("tenant-volume", request.getOmRequest().getRenameKeyRequest().getKeyArgs().getVolumeName());
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"OBJECT_STORE", "LEGACY"})
  public void testObjectRenameRejectedForOtherLayouts(BucketLayout layout) throws Exception {
    OzoneManagerProtocolProtos.OMRequest omRequest = objectRenameIn(layout);

    OMException e = assertThrows(OMException.class,
        () -> OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager));
    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION, e.getResult());
  }

  @Test
  public void testRegularRenameDoesNotResolveS3VolumeContext() throws Exception {
    OzoneManagerProtocolProtos.OMRequest omRequest = objectRenameIn(BucketLayout.FILE_SYSTEM_OPTIMIZED);
    OMRequestTestUtils.addVolumeAndBucketToDB("s3v", "bucket", metadataManager, BucketLayout.FILE_SYSTEM_OPTIMIZED);
    OzoneManagerProtocolProtos.OMRequest regularRename = omRequest.toBuilder()
        .setRenameKeyRequest(omRequest.getRenameKeyRequest().toBuilder().setObjectRename(false))
        .build();

    OMClientRequest request = OzoneManagerRatisUtils.createClientRequest(regularRename, ozoneManager);

    assertEquals(OMKeyRenameRequestWithFSO.class, request.getClass());
    assertEquals("s3v", request.getOmRequest().getRenameKeyRequest().getKeyArgs().getVolumeName());
    verify(ozoneManager, never()).getS3VolumeContext();
  }

  @Test
  public void testApplyDispatchesObjectRenameByLeaderLayoutVersion() throws Exception {
    OzoneManagerProtocolProtos.OMRequest base = objectRenameIn(BucketLayout.FILE_SYSTEM_OPTIMIZED);
    OzoneManagerProtocolProtos.OMRequest resolved = base.toBuilder()
        .setRenameKeyRequest(base.getRenameKeyRequest().toBuilder()
            .setKeyArgs(base.getRenameKeyRequest().getKeyArgs().toBuilder().setVolumeName("tenant-volume")))
        .build();

    // Leader-stamped S3_RENAME_OBJECT dispatches to OMObjectRenameRequestWithFSO without resolving S3 context.
    OzoneManagerProtocolProtos.OMRequest newLeaderReq = resolved.toBuilder()
        .setLayoutVersion(OzoneManagerProtocolProtos.LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.S3_RENAME_OBJECT.serialize()))
        .build();
    assertEquals(OMObjectRenameRequestWithFSO.class,
        OzoneManagerRatisUtils.createClientRequestForApply(newLeaderReq, ozoneManager).getClass());

    // Older leader stamp or missing stamp must fall back to file system rename to match the proposing leader.
    OzoneManagerProtocolProtos.OMRequest oldLeaderReq = resolved.toBuilder()
        .setLayoutVersion(OzoneManagerProtocolProtos.LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize()))
        .build();
    assertEquals(OMKeyRenameRequestWithFSO.class,
        OzoneManagerRatisUtils.createClientRequestForApply(oldLeaderReq, ozoneManager).getClass());
    assertEquals(OMKeyRenameRequestWithFSO.class,
        OzoneManagerRatisUtils.createClientRequestForApply(resolved, ozoneManager).getClass());
    verify(ozoneManager, never()).getS3VolumeContext();
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"OBJECT_STORE", "LEGACY"})
  public void testApplyOlderLeaderObjectRenameOnNonFsoLayoutFallsBack(BucketLayout layout) throws Exception {
    OzoneManagerProtocolProtos.OMRequest base = objectRenameIn(layout);
    OzoneManagerProtocolProtos.OMRequest oldLeaderReq = base.toBuilder()
        .clearAssumeS3Context()
        .setLayoutVersion(OzoneManagerProtocolProtos.LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize()))
        .setRenameKeyRequest(base.getRenameKeyRequest().toBuilder()
            .setKeyArgs(base.getRenameKeyRequest().getKeyArgs().toBuilder().setVolumeName("tenant-volume")))
        .build();

    assertEquals(OMKeyRenameRequest.class,
        OzoneManagerRatisUtils.createClientRequestForApply(oldLeaderReq, ozoneManager).getClass());
  }

  /**
   * Leader-side preparation follows bucket links to validate the target bucket layout, while apply-side dispatch
   * checks the already-resolved bucket entry directly so replacing a bucket with a link between preExecute and apply
   * fails with a recoverable OM error rather than hitting the FSO INTERNAL_ERROR precondition.
   */
  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"LEGACY", "OBJECT_STORE", "FILE_SYSTEM_OPTIMIZED"})
  public void testObjectRenameBucketLinkLeaderAllowedAndApplyRejected(BucketLayout storedLinkLayout) throws Exception {
    OzoneManagerProtocolProtos.OMRequest base = objectRenameIn(BucketLayout.FILE_SYSTEM_OPTIMIZED);
    OmBucketInfo.Builder linkBucket = OmBucketInfo.newBuilder()
        .setVolumeName("tenant-volume")
        .setBucketName("link-bucket")
        .setSourceVolume("tenant-volume")
        .setSourceBucket("bucket")
        .setBucketLayout(storedLinkLayout);
    OMRequestTestUtils.addBucketToDB(metadataManager, linkBucket);

    OzoneManagerProtocolProtos.OMRequest leaderReq = base.toBuilder()
        .setRenameKeyRequest(base.getRenameKeyRequest().toBuilder()
            .setKeyArgs(base.getRenameKeyRequest().getKeyArgs().toBuilder().setBucketName("link-bucket")))
        .build();
    assertEquals(OMObjectRenameRequestWithFSO.class,
        OzoneManagerRatisUtils.createClientRequest(leaderReq, ozoneManager).getClass());

    OzoneManagerProtocolProtos.OMRequest applyReq = leaderReq.toBuilder()
        .clearAssumeS3Context()
        .setLayoutVersion(OzoneManagerProtocolProtos.LayoutVersion.newBuilder()
            .setVersion(OzoneManagerVersion.S3_RENAME_OBJECT.serialize()))
        .setRenameKeyRequest(leaderReq.getRenameKeyRequest().toBuilder()
            .setKeyArgs(leaderReq.getRenameKeyRequest().getKeyArgs().toBuilder().setVolumeName("tenant-volume")))
        .build();
    OMException e = assertThrows(OMException.class,
        () -> OzoneManagerRatisUtils.createClientRequestForApply(applyReq, ozoneManager));
    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION, e.getResult());
  }

  /** Creates the bucket in the caller's S3 volume and returns a RenameObject request for it. */
  private OzoneManagerProtocolProtos.OMRequest objectRenameIn(BucketLayout layout) throws Exception {
    ozoneManager = mock(OzoneManager.class);
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS, folder.resolve("om").toAbsolutePath().toString());
    metadataManager = new OmMetadataManagerImpl(ozoneConfiguration, ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(metadataManager);
    OMRequestTestUtils.addVolumeAndBucketToDB("tenant-volume", "bucket", metadataManager, layout);
    when(ozoneManager.getS3VolumeContext()).thenReturn(new S3VolumeContext(
        OmVolumeArgs.newBuilder().setVolume("tenant-volume").setOwnerName("owner").setAdminName("admin").build(),
        "user"));
    return OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.RenameKey)
        .setClientId("test-client-id")
        .setAssumeS3Context(true)
        .setRenameKeyRequest(OzoneManagerProtocolProtos.RenameKeyRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("s3v").setBucketName("bucket").setKeyName("from"))
            .setToKeyName("to").setObjectRename(true))
        .build();
  }

  @Test
  public void testStartFinalizeUpgradeRequestIsDispatched() throws IOException {
    OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.StartFinalizeUpgrade)
            .setClientId("test-client-id")
            .build();

    OzoneManager mockOm = mock(OzoneManager.class);
    assertInstanceOf(OMStartFinalizeUpgradeRequest.class,
        OzoneManagerRatisUtils.createClientRequest(omRequest, mockOm));
  }

  @Test
  public void testCompleteFinalizeUpgradeRequestIsDispatched() throws IOException {
    OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.CompleteFinalizeUpgrade)
            .setClientId("test-client-id")
            .build();

    OzoneManager mockOm = mock(OzoneManager.class);
    assertInstanceOf(OMCompleteFinalizeUpgradeRequest.class,
        OzoneManagerRatisUtils.createClientRequest(omRequest, mockOm));
  }

  @Test
  public void testUnknownRequestHandling()
      throws IOException, ServiceException {
    // Create an instance of OMRequest with an unknown command type.
    OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.UnknownCommand)
            .setClientId("test-client-id")
            .build();

    ozoneManager = mock(OzoneManager.class);
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.resolve("om").toAbsolutePath().toString());
    OMMetadataManager omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration,
        ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    OMExecutionFlow omExecutionFlow = new OMExecutionFlow(ozoneManager);
    when(ozoneManager.getOmExecutionFlow()).thenReturn(omExecutionFlow);
    when(ozoneManager.getConfiguration()).thenReturn(ozoneConfiguration);
    final OmConfig omConfig = ozoneConfiguration.getObject(OmConfig.class);
    when(ozoneManager.getConfig()).thenReturn(omConfig);

    OzoneManagerRatisServer ratisServer = mock(OzoneManagerRatisServer.class);
    ProtocolMessageMetrics<OzoneManagerProtocolProtos.Type> protocolMessageMetrics =
        mock(ProtocolMessageMetrics.class);

    OzoneManagerProtocolProtos.OMResponse expectedResponse =
        OzoneManagerProtocolProtos.OMResponse.newBuilder()
            .setStatus(INVALID_REQUEST)
            .setCmdType(omRequest.getCmdType())
            .setTraceID(omRequest.getTraceID())
            .setSuccess(false)
            .setMessage("Unrecognized write command type request " +
                omRequest.getCmdType())
            .build();

    OzoneManagerProtocolServerSideTranslatorPB serverSideTranslatorPB =
        new OzoneManagerProtocolServerSideTranslatorPB(ozoneManager,
            ratisServer, protocolMessageMetrics);

    OzoneManagerProtocolProtos.OMResponse actualResponse =
        serverSideTranslatorPB.processRequest(omRequest);

    assertEquals(expectedResponse, actualResponse);
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerProtocolProtos.Type.class, names = {"PurgeKeys", "PurgeDirectories",
      "DeleteOpenKeys", "AbortExpiredMultiPartUploads", "SnapshotMoveDeletedKeys", "SnapshotMoveTableKeys",
      "SnapshotPurge", "SetSnapshotProperty", "SetRangerServiceVersion", "QuotaRepair", "DeleteRevokedSTSTokens",
      "SaveLifecycleScanState", "CompleteFinalizeUpgrade"})
  public void testInternalRequestRejectedFromClient(OzoneManagerProtocolProtos.Type cmdType) throws ServiceException {
    ozoneManager = mock(OzoneManager.class);
    OzoneManagerProtocolProtos.OMRequest omRequest = OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setCmdType(cmdType)
        .setClientId("test-client-id")
        .build();

    OzoneManagerProtocolProtos.OMResponse response = new OMExecutionFlow(ozoneManager).submit(omRequest, true);

    assertThat(response.getSuccess()).isFalse();
    assertEquals(PERMISSION_DENIED, response.getStatus());
    assertThat(response.getMessage()).contains(cmdType + " requests are not accepted from clients");
    verify(ozoneManager, never()).getOmRatisServer();
  }

  @Test
  public void testAssumeRoleRejectedWhenStsDisabled() {
    ozoneManager = mock(OzoneManager.class, CALLS_REAL_METHODS);
    when(ozoneManager.isS3STSEnabled()).thenReturn(false);

    final OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.AssumeRole)
            .setClientId(ClientId.randomId().toString())
            .build();

    final OMException omException = assertThrows(OMException.class,
        () -> OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager));
    assertEquals(OMException.ResultCodes.FEATURE_NOT_ENABLED, omException.getResult());
  }

  @Test
  public void testAssumeRoleRejectedWhenStsEnabledButNativeAuthorizerUsed() {
    ozoneManager = mock(OzoneManager.class, CALLS_REAL_METHODS);
    when(ozoneManager.isS3STSEnabled()).thenReturn(true);

    final IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);

    final OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.AssumeRole)
            .setClientId(ClientId.randomId().toString())
            .build();

    final OMException omException = assertThrows(OMException.class,
        () -> OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager));
    assertEquals(OMException.ResultCodes.FEATURE_NOT_ENABLED, omException.getResult());
  }

  @Test
  public void testAssumeRoleAllowedWhenStsEnabledAndNativeAuthorizerNotUsed() {
    ozoneManager = mock(OzoneManager.class, CALLS_REAL_METHODS);
    when(ozoneManager.isS3STSEnabled()).thenReturn(true);

    final IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(false);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);

    final OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.AssumeRole)
            .setClientId(ClientId.randomId().toString())
            .build();

    assertDoesNotThrow(() -> OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager));
  }
}
