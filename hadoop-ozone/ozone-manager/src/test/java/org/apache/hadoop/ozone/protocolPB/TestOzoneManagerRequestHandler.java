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

package org.apache.hadoop.ozone.protocolPB;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.crypto.CipherSuite;
import org.apache.hadoop.crypto.CryptoProtocolVersion;
import org.apache.hadoop.fs.FileEncryptionInfo;
import org.apache.hadoop.hdds.ComponentVersion;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.OMPerformanceMetrics;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BasicOmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.KeyInfoWithVolumeContext;
import org.apache.hadoop.ozone.om.helpers.ListKeysLightResult;
import org.apache.hadoop.ozone.om.helpers.ListKeysResult;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadList;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadListParts;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.ozone.util.ConcurrentMutableRate;
import org.apache.hadoop.util.Time;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * Test class to test out OzoneManagerRequestHandler.
 */
public class TestOzoneManagerRequestHandler {

  private OzoneManagerRequestHandler getRequestHandler(int limitListKeySize) {
    return getRequestHandler(limitListKeySize, new OzoneConfiguration());
  }

  private OzoneManagerRequestHandler getRequestHandler(int limitListKeySize, OzoneConfiguration conf) {
    OmConfig config = OzoneConfiguration.newInstanceOf(OmConfig.class);
    config.setMaxListSize(limitListKeySize);
    OzoneManager ozoneManager = Mockito.mock(OzoneManager.class);
    Mockito.when(ozoneManager.getConfig()).thenReturn(config);
    Mockito.when(ozoneManager.getConfiguration()).thenReturn(conf);
    return new OzoneManagerRequestHandler(ozoneManager);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testMultipartListingS3Context(boolean assumeContext) throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager om = handler.getOzoneManager();
    Mockito.when(om.listMultipartUploads(
        "request-volume", "bucket", "prefix/", "previous", "previous-upload", 2, true, assumeContext))
        .thenReturn(OmMultipartUploadList.newBuilder().setUploads(Collections.emptyList()).build());
    Mockito.when(om.listParts("request-volume", "bucket", "key", "upload-id", 3, 2, assumeContext))
        .thenReturn(new OmMultipartUploadListParts(
            RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE), 0, false));
    OzoneManagerProtocolProtos.OMRequest.Builder request = OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setClientId("test-client");
    if (assumeContext) {
      request.setAssumeS3Context(true);
    }
    OzoneManagerProtocolProtos.OMResponse uploads = handler.handleReadRequest(request
        .setCmdType(OzoneManagerProtocolProtos.Type.ListMultipartUploads)
        .setListMultipartUploadsRequest(OzoneManagerProtocolProtos.ListMultipartUploadsRequest.newBuilder()
            .setVolume("request-volume").setBucket("bucket").setPrefix("prefix/")
            .setKeyMarker("previous").setUploadIdMarker("previous-upload").setMaxUploads(2).setWithPagination(true))
        .build());
    OzoneManagerProtocolProtos.OMResponse parts = handler.handleReadRequest(request
        .clearListMultipartUploadsRequest().setCmdType(OzoneManagerProtocolProtos.Type.ListMultiPartUploadParts)
        .setListMultipartUploadPartsRequest(OzoneManagerProtocolProtos.MultipartUploadListPartsRequest.newBuilder()
            .setVolume("request-volume").setBucket("bucket").setKey("key").setUploadID("upload-id")
            .setPartNumbermarker(3).setMaxParts(2)).build());

    assertThat(uploads.getStatus()).isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    assertThat(parts.getStatus()).isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    Mockito.verify(om)
        .listMultipartUploads("request-volume", "bucket", "prefix/", "previous", "previous-upload", 2, true,
            assumeContext);
    Mockito.verify(om).listParts("request-volume", "bucket", "key", "upload-id", 3, 2, assumeContext);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testGetObjectLegalHoldS3Context(boolean assumeContext) throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager om = handler.getOzoneManager();
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    Mockito.when(om.getVersionManager()).thenReturn(versionManager);
    Mockito.when(om.getObjectLegalHold(any())).thenReturn(true);

    OzoneManagerProtocolProtos.OMResponse response =
        handler.handleReadRequest(getObjectLegalHoldRequest(assumeContext));

    assertThat(response.getStatus()).isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    assertThat(response.getGetObjectLegalHoldResponse().getLegalHold()).isTrue();
    ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
    Mockito.verify(om).getObjectLegalHold(args.capture());
    assertThat(args.getValue().isAssumeS3Context()).isEqualTo(assumeContext);
    assertThat(args.getValue().getBucketName()).isEqualTo("bucket");
    assertThat(args.getValue().getKeyName()).isEqualTo("key");
  }

  @Test
  void testGetObjectLegalHoldBeforeFinalization() throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager om = handler.getOzoneManager();
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    Mockito.when(om.getVersionManager()).thenReturn(versionManager);

    OzoneManagerProtocolProtos.OMResponse response = handler.handleReadRequest(getObjectLegalHoldRequest(false));

    assertThat(response.getStatus())
        .isEqualTo(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
    Mockito.verify(om, Mockito.never()).getObjectLegalHold(any());
  }

  private static OzoneManagerProtocolProtos.OMRequest getObjectLegalHoldRequest(boolean assumeContext) {
    return OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setClientId("test-client")
        .setCmdType(OzoneManagerProtocolProtos.Type.GetObjectLegalHold)
        .setAssumeS3Context(assumeContext)
        .setGetObjectLegalHoldRequest(OzoneManagerProtocolProtos.GetObjectLegalHoldRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("s3v").setBucketName("bucket").setKeyName("key")))
        .build();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testGetObjectRetentionS3Context(boolean assumeContext) throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager om = handler.getOzoneManager();
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    Mockito.when(om.getVersionManager()).thenReturn(versionManager);
    ObjectRetention retention =
        new ObjectRetention(OzoneManagerProtocolProtos.RetentionMode.GOVERNANCE, 1_800_000_000_000L, null);
    Mockito.when(om.getObjectRetention(any())).thenReturn(retention);

    OzoneManagerProtocolProtos.OMResponse response =
        handler.handleReadRequest(getObjectRetentionRequest(assumeContext));

    assertThat(response.getStatus()).isEqualTo(OzoneManagerProtocolProtos.Status.OK);
    assertThat(response.getGetObjectRetentionResponse().getRetention()).isEqualTo(retention.toProto());
    ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
    Mockito.verify(om).getObjectRetention(args.capture());
    assertThat(args.getValue().isAssumeS3Context()).isEqualTo(assumeContext);
    assertThat(args.getValue().getBucketName()).isEqualTo("bucket");
    assertThat(args.getValue().getKeyName()).isEqualTo("key");
  }

  @Test
  void testGetObjectRetentionBeforeFinalization() throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager om = handler.getOzoneManager();
    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    Mockito.when(om.getVersionManager()).thenReturn(versionManager);

    OzoneManagerProtocolProtos.OMResponse response = handler.handleReadRequest(getObjectRetentionRequest(false));

    assertThat(response.getStatus())
        .isEqualTo(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION);
    Mockito.verify(om, Mockito.never()).getObjectRetention(any());
  }

  private static OzoneManagerProtocolProtos.OMRequest getObjectRetentionRequest(boolean assumeContext) {
    return OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setClientId("test-client")
        .setCmdType(OzoneManagerProtocolProtos.Type.GetObjectRetention)
        .setAssumeS3Context(assumeContext)
        .setGetObjectRetentionRequest(OzoneManagerProtocolProtos.GetObjectRetentionRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("s3v").setBucketName("bucket").setKeyName("key")))
        .build();
  }

  private OmKeyInfo getMockedOmKeyInfo() {
    OmKeyInfo keyInfo = Mockito.mock(OmKeyInfo.class);
    OzoneManagerProtocolProtos.KeyInfo info =
        OzoneManagerProtocolProtos.KeyInfo.newBuilder().setBucketName("bucket").setKeyName("key").setVolumeName(
                "volume").setDataSize(0).setType(HddsProtos.ReplicationType.RATIS).setCreationTime(0)
            .setModificationTime(0).build();
    Mockito.when(keyInfo.getProtobuf(Mockito.anyBoolean(), any(ClientVersion.class))).thenReturn(info);
    Mockito.when(keyInfo.getProtobuf(any(ClientVersion.class))).thenReturn(info);
    return keyInfo;
  }

  private BasicOmKeyInfo getMockedBasicOmKeyInfo() {
    BasicOmKeyInfo keyInfo = Mockito.mock(BasicOmKeyInfo.class);
    Mockito.when(keyInfo.getProtobuf()).thenReturn(
        OzoneManagerProtocolProtos.BasicKeyInfo.newBuilder().setKeyName("key").setDataSize(0)
            .setType(HddsProtos.ReplicationType.RATIS).setCreationTime(0).setModificationTime(0)
            .build());
    return keyInfo;
  }

  private OzoneFileStatus getMockedOzoneFileStatus() {
    return new OzoneFileStatus(getMockedOmKeyInfo(), 256, false);
  }

  /**
   * Create OmKeyInfo object with or without FileEncryptionInfo.
   */
  private OmKeyInfo createOmKeyInfoWithEncryption(String keyName, boolean isEncrypted) {
    OmKeyInfo.Builder builder = new OmKeyInfo.Builder()
        .setVolumeName("testVolume")
        .setBucketName("testBucket")
        .setKeyName(keyName)
        .setDataSize(1024L)
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE))
        .setOmKeyLocationInfos(Collections.singletonList(new OmKeyLocationInfoGroup(0, Collections.emptyList())))
        .setAcls(Collections.emptyList())
        .setObjectID(1L)
        .setUpdateID(1L)
        .setOwnerName("testOwner");

    if (isEncrypted) {
      FileEncryptionInfo fileEncryptionInfo = new FileEncryptionInfo(
          CipherSuite.AES_CTR_NOPADDING,
          CryptoProtocolVersion.ENCRYPTION_ZONES,
          new byte[32],
          new byte[16],
          "testkey1",
          "testkey1@0"
      );
      builder.setFileEncryptionInfo(fileEncryptionInfo);
    }

    return builder.build();
  }

  private void mockOmRequest(OzoneManagerProtocolProtos.OMRequest request,
                             OzoneManagerProtocolProtos.Type cmdType,
                             int requestSize) {
    Mockito.when(request.getTraceID()).thenReturn("traceId");
    Mockito.when(request.getCmdType()).thenReturn(cmdType);
    switch (cmdType) {
    case ListKeysLight:
    case ListKeys:
      Mockito.when(request.getListKeysRequest()).thenReturn(OzoneManagerProtocolProtos.ListKeysRequest.newBuilder()
          .setCount(requestSize).setBucketName("bucket").setVolumeName("volume").setPrefix("").setStartKey("")
          .build());
      break;
    case ListStatus:
      Mockito.when(request.getListStatusRequest()).thenReturn(OzoneManagerProtocolProtos.ListStatusRequest.newBuilder()
          .setNumEntries(requestSize).setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder().setBucketName(
                  "bucket").setVolumeName("volume").setKeyName("keyName")
              .setLatestVersionLocation(true).setHeadOp(true)).setRecursive(true).setStartKey("")
          .build());
      break;
    default:
      break;
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDisallowKeyWithMultipartPartIv(boolean hasPartIv) {
    OzoneManagerProtocolProtos.KeyLocation.Builder location = OzoneManagerProtocolProtos.KeyLocation.newBuilder()
        .setBlockID(HddsProtos.BlockID.newBuilder().setContainerBlockID(
            HddsProtos.ContainerBlockID.newBuilder().setContainerID(1).setLocalID(1)))
        .setOffset(0).setLength(10).setPartNumber(1);
    if (hasPartIv) {
      location.setPartIv(ByteString.copyFrom(new byte[16]));
    }
    OzoneManagerProtocolProtos.KeyInfo keyInfo = OzoneManagerProtocolProtos.KeyInfo.newBuilder()
        .setVolumeName("volume").setBucketName("bucket").setKeyName("key").setDataSize(10)
        .setType(HddsProtos.ReplicationType.RATIS).setCreationTime(0).setModificationTime(0)
        .addKeyLocationList(OzoneManagerProtocolProtos.KeyLocationList.newBuilder()
            .setVersion(0).addKeyLocations(location))
        .build();
    OzoneManagerProtocolProtos.OMRequest request = OzoneManagerProtocolProtos.OMRequest.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.LookupKey).setClientId("client").build();

    List<OzoneManagerProtocolProtos.OMResponse> responses = Arrays.asList(
        OzoneManagerRequestHandler.disallowLookupKeyWithMultipartPartIv(request, okResponse()
            .setLookupKeyResponse(OzoneManagerProtocolProtos.LookupKeyResponse.newBuilder().setKeyInfo(keyInfo))
            .build(), null),
        OzoneManagerRequestHandler.disallowGetKeyInfoWithMultipartPartIv(request, okResponse()
            .setGetKeyInfoResponse(OzoneManagerProtocolProtos.GetKeyInfoResponse.newBuilder().setKeyInfo(keyInfo))
            .build(), null),
        OzoneManagerRequestHandler.disallowLookupFileWithMultipartPartIv(request, okResponse()
            .setLookupFileResponse(OzoneManagerProtocolProtos.LookupFileResponse.newBuilder().setKeyInfo(keyInfo))
            .build(), null));

    for (OzoneManagerProtocolProtos.OMResponse response : responses) {
      boolean hasKeyInfo = response.hasLookupKeyResponse() || response.hasGetKeyInfoResponse()
          || response.hasLookupFileResponse();
      if (hasPartIv) {
        Assertions.assertEquals(OzoneManagerProtocolProtos.Status.NOT_SUPPORTED_OPERATION, response.getStatus());
        assertThat(response.getMessage()).contains("volume/bucket/key");
        Assertions.assertFalse(hasKeyInfo);
      } else {
        Assertions.assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getStatus());
        Assertions.assertTrue(hasKeyInfo);
      }
    }
  }

  private static OzoneManagerProtocolProtos.OMResponse.Builder okResponse() {
    return OzoneManagerProtocolProtos.OMResponse.newBuilder()
        .setCmdType(OzoneManagerProtocolProtos.Type.LookupKey)
        .setStatus(OzoneManagerProtocolProtos.Status.OK);
  }

  /**
   * getFileStatus must forward the headOp flag from the request KeyArgs into
   * the OmKeyArgs handed to the OM, and must drop the (unrefreshed) block
   * locations from a head-op response so it stays small (HDDS-15678).
   */
  @Test
  public void getFileStatusForwardsHeadOpAndStripsLocations() throws IOException {
    for (boolean headOp : new boolean[] {true, false}) {
      OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
      OzoneManager ozoneManager = requestHandler.getOzoneManager();

      OzoneFileStatus status = Mockito.mock(OzoneFileStatus.class);
      OzoneManagerProtocolProtos.OzoneFileStatusProto proto =
          OzoneManagerProtocolProtos.OzoneFileStatusProto.newBuilder()
              .setKeyInfo(OzoneManagerProtocolProtos.KeyInfo.newBuilder()
                  .setVolumeName("volume").setBucketName("bucket")
                  .setKeyName("key").setDataSize(0)
                  .setType(HddsProtos.ReplicationType.RATIS)
                  .setCreationTime(0).setModificationTime(0)
                  .addKeyLocationList(
                      OzoneManagerProtocolProtos.KeyLocationList.newBuilder()
                          .setVersion(0).build())
                  .build())
              .build();
      Mockito.when(status.getProtobuf(any(ClientVersion.class))).thenReturn(proto);
      ArgumentCaptor<OmKeyArgs> captor = ArgumentCaptor.forClass(OmKeyArgs.class);
      Mockito.when(ozoneManager.getFileStatus(captor.capture())).thenReturn(status);

      OzoneManagerProtocolProtos.OMRequest request =
          Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
      Mockito.when(request.getTraceID()).thenReturn("traceId");
      Mockito.when(request.getCmdType())
          .thenReturn(OzoneManagerProtocolProtos.Type.GetFileStatus);
      Mockito.when(request.getGetFileStatusRequest()).thenReturn(
          OzoneManagerProtocolProtos.GetFileStatusRequest.newBuilder()
              .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                  .setVolumeName("volume").setBucketName("bucket")
                  .setKeyName("key").setHeadOp(headOp).build())
              .build());

      OzoneManagerProtocolProtos.OMResponse response =
          requestHandler.handleReadRequest(request);

      Assertions.assertEquals(headOp, captor.getValue().isHeadOp());
      int locations = response.getGetFileStatusResponse().getStatus()
          .getKeyInfo().getKeyLocationListCount();
      // headOp -> block locations stripped; otherwise retained.
      Assertions.assertEquals(headOp ? 0 : 1, locations);
    }
  }

  /**
   * A head-op status with no keyInfo (defensive) must be returned unchanged.
   */
  @Test
  public void getFileStatusHeadOpWithoutKeyInfoIsNoop() throws IOException {
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();

    OzoneFileStatus status = Mockito.mock(OzoneFileStatus.class);
    Mockito.when(status.getProtobuf(any(ClientVersion.class))).thenReturn(
        OzoneManagerProtocolProtos.OzoneFileStatusProto.newBuilder()
            .setIsDirectory(true).build());
    Mockito.when(ozoneManager.getFileStatus(Mockito.any())).thenReturn(status);

    OzoneManagerProtocolProtos.OMRequest request =
        Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    Mockito.when(request.getTraceID()).thenReturn("traceId");
    Mockito.when(request.getCmdType())
        .thenReturn(OzoneManagerProtocolProtos.Type.GetFileStatus);
    Mockito.when(request.getGetFileStatusRequest()).thenReturn(
        OzoneManagerProtocolProtos.GetFileStatusRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("volume").setBucketName("bucket")
                .setKeyName("key").setHeadOp(true).build())
            .build());

    OzoneManagerProtocolProtos.OMResponse response =
        requestHandler.handleReadRequest(request);
    Assertions.assertFalse(
        response.getGetFileStatusResponse().getStatus().hasKeyInfo());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 9, 10, 11, 50})
  public void testListKeysResponseSize(int resultSize) throws IOException {
    List<OmKeyInfo> keyInfos = IntStream.range(0, resultSize).mapToObj(i -> getMockedOmKeyInfo()).collect(
        Collectors.toList());
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    Mockito.when(ozoneManager.listKeys(Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt())).thenAnswer(i -> {
          int maxSize = Math.max(Math.min(resultSize, i.getArgument(4)), 0);
          return new ListKeysResult(keyInfos.isEmpty() ? keyInfos : keyInfos.subList(0, maxSize),
              maxSize < resultSize);
        });
    OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    for (int requestSize : Arrays.asList(0, resultSize - 1, resultSize, resultSize + 1, Integer.MAX_VALUE)) {
      mockOmRequest(request, OzoneManagerProtocolProtos.Type.ListKeys, requestSize);
      OzoneManagerProtocolProtos.OMResponse omResponse = requestHandler.handleReadRequest(request);
      int expectedSize = Math.max(Math.min(Math.min(10, requestSize), resultSize), 0);
      Assertions.assertEquals(expectedSize, omResponse.getListKeysResponse().getKeyInfoList().size());
      Assertions.assertEquals(expectedSize < resultSize, omResponse.getListKeysResponse().getIsTruncated());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 9, 10, 11, 50})
  public void testListLightKeysResponseSize(int resultSize) throws IOException {
    List<BasicOmKeyInfo> keyInfos = IntStream.range(0, resultSize).mapToObj(i -> getMockedBasicOmKeyInfo()).collect(
        Collectors.toList());
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    Mockito.when(ozoneManager.listKeysLight(Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt())).thenAnswer(i -> {
          int maxSize = Math.max(Math.min(resultSize, i.getArgument(4)), 0);
          return new ListKeysLightResult(keyInfos.isEmpty() ? keyInfos : keyInfos.subList(0, maxSize),
              maxSize < resultSize);
        });
    OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    for (int requestSize : Arrays.asList(0, resultSize - 1, resultSize, resultSize + 1, Integer.MAX_VALUE)) {
      mockOmRequest(request, OzoneManagerProtocolProtos.Type.ListKeysLight, requestSize);
      OzoneManagerProtocolProtos.OMResponse omResponse = requestHandler.handleReadRequest(request);
      int expectedSize = Math.max(Math.min(Math.min(10, requestSize), resultSize), 0);
      Assertions.assertEquals(expectedSize, omResponse.getListKeysLightResponse().getBasicKeyInfoList().size());
      Assertions.assertEquals(expectedSize < resultSize,
          omResponse.getListKeysLightResponse().getIsTruncated());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 9, 10, 11, 50})
  public void testListStatusResponseSize(int resultSize) throws IOException {
    List<OzoneFileStatus> statusList = IntStream.range(0, resultSize).mapToObj(i -> getMockedOzoneFileStatus())
        .collect(Collectors.toList());
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    Mockito.when(ozoneManager.listStatus(any(OmKeyArgs.class), Mockito.anyBoolean(), Mockito.anyString(),
        Mockito.anyLong(), Mockito.anyBoolean())).thenAnswer(i -> {
          long maxSize = i.getArgument(3);
          maxSize = Math.max(Math.min(resultSize, maxSize), 0);
          return statusList.isEmpty() ? statusList : statusList.subList(0, (int) maxSize);
        });
    OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    for (int requestSize : Arrays.asList(0, resultSize - 1, resultSize, resultSize + 1, Integer.MAX_VALUE)) {
      mockOmRequest(request, OzoneManagerProtocolProtos.Type.ListStatus, requestSize);
      OzoneManagerProtocolProtos.OMResponse omResponse = requestHandler.handleReadRequest(request);
      int expectedSize = Math.max(Math.min(Math.min(10, requestSize), resultSize), 0);
      Assertions.assertEquals(expectedSize, omResponse.getListStatusResponse().getStatusesList().size());
    }
  }

  /**
   * isTruncated is set when a ListStatus / ListStatusLight page is full: OM returned as many entries as the
   * request allows after ozone.om.server.list.max.size, ozone.fs.listing.page.size.max and the minimum page
   * size of 2. A shorter page is the last one.
   */
  @ParameterizedTest
  @ValueSource(strings = {"ListStatus", "ListStatusLight"})
  public void testListStatusIsTruncated(String typeName) throws IOException {
    OzoneManagerProtocolProtos.Type type = OzoneManagerProtocolProtos.Type.valueOf(typeName);
    // {server list max size, listing page size max, requested entries, effective page size}
    long[][] cases = {
        {1000, 1024, 1024, 1000},  // ozone.om.server.list.max.size is the limit
        {1000, 5, 1024, 5},        // ozone.fs.listing.page.size.max is the limit
        {1000, 1024, 7, 7},        // the request is the limit
        {1000, 1024, 1, 2},        // OM raises a page size of 1 to 2
    };
    for (long[] c : cases) {
      OzoneConfiguration conf = new OzoneConfiguration();
      conf.setInt(OzoneConfigKeys.OZONE_FS_LISTING_PAGE_SIZE_MAX, (int) c[1]);
      OzoneManagerRequestHandler requestHandler = getRequestHandler((int) c[0], conf);
      long effective = c[3];
      for (long returned : new long[] {0, effective - 1, effective}) {
        mockListStatusResult(requestHandler.getOzoneManager(), (int) returned);
        OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
        Mockito.when(request.getTraceID()).thenReturn("traceId");
        Mockito.when(request.getCmdType()).thenReturn(type);
        Mockito.when(request.getListStatusRequest()).thenReturn(
            OzoneManagerProtocolProtos.ListStatusRequest.newBuilder()
                .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                    .setVolumeName("volume").setBucketName("bucket").setKeyName("dir"))
                .setRecursive(false).setStartKey("").setNumEntries(c[2])
                .build());
        OzoneManagerProtocolProtos.OMResponse response = requestHandler.handleReadRequest(request);
        boolean truncated = type == OzoneManagerProtocolProtos.Type.ListStatus
            ? response.getListStatusResponse().getIsTruncated()
            : response.getListStatusLightResponse().getIsTruncated();
        Assertions.assertEquals(returned >= effective, truncated,
            "case " + Arrays.toString(c) + ", returned " + returned);
      }
    }
  }

  private void mockListStatusResult(OzoneManager ozoneManager, int count) throws IOException {
    List<OzoneFileStatus> statuses = IntStream.range(0, count)
        .mapToObj(i -> getMockedOzoneFileStatus()).collect(Collectors.toList());
    List<OzoneFileStatusLight> lightStatuses = IntStream.range(0, count)
        .mapToObj(i -> new OzoneFileStatusLight())
        .collect(Collectors.toList());
    Mockito.when(ozoneManager.listStatus(any(OmKeyArgs.class), Mockito.anyBoolean(), Mockito.anyString(),
        Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(statuses);
    Mockito.when(ozoneManager.listStatusLight(any(OmKeyArgs.class), Mockito.anyBoolean(), Mockito.anyString(),
        Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(lightStatuses);
  }

  /**
   * ListStatus and ListStatusLight must forward requireFileSystemLayout from
   * the request into the OmKeyArgs handed to the OM.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testListStatusForwardsRequireFileSystemLayout(boolean require) throws IOException {
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    OzoneManagerProtocolProtos.ListStatusRequest listStatusRequest =
        OzoneManagerProtocolProtos.ListStatusRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("volume").setBucketName("bucket").setKeyName("dir"))
            .setRecursive(false).setStartKey("").setNumEntries(10)
            .setRequireFileSystemLayout(require)
            .build();

    for (OzoneManagerProtocolProtos.Type type : Arrays.asList(
        OzoneManagerProtocolProtos.Type.ListStatus, OzoneManagerProtocolProtos.Type.ListStatusLight)) {
      OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
      Mockito.when(request.getTraceID()).thenReturn("traceId");
      Mockito.when(request.getCmdType()).thenReturn(type);
      Mockito.when(request.getListStatusRequest()).thenReturn(listStatusRequest);
      requestHandler.handleReadRequest(request);
    }

    ArgumentCaptor<OmKeyArgs> listStatusArgs = ArgumentCaptor.forClass(OmKeyArgs.class);
    Mockito.verify(ozoneManager).listStatus(listStatusArgs.capture(), Mockito.anyBoolean(), Mockito.anyString(),
        Mockito.anyLong(), Mockito.anyBoolean());
    Assertions.assertEquals(require, listStatusArgs.getValue().isRequireFileSystemLayout());
    ArgumentCaptor<OmKeyArgs> listStatusLightArgs = ArgumentCaptor.forClass(OmKeyArgs.class);
    Mockito.verify(ozoneManager).listStatusLight(listStatusLightArgs.capture(), Mockito.anyBoolean(),
        Mockito.anyString(), Mockito.anyLong(), Mockito.anyBoolean());
    Assertions.assertEquals(require, listStatusLightArgs.getValue().isRequireFileSystemLayout());
  }

  /**
   * GetKeyInfo must forward requireFileSystemLayout from the request into the
   * OmKeyArgs handed to the OM.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetKeyInfoForwardsRequireFileSystemLayout(boolean require) throws IOException {
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    KeyInfoWithVolumeContext keyInfo = KeyInfoWithVolumeContext.newBuilder().setKeyInfo(getMockedOmKeyInfo()).build();
    Mockito.when(ozoneManager.getKeyInfo(any(OmKeyArgs.class), Mockito.anyBoolean())).thenReturn(keyInfo);
    OzoneManagerProtocolProtos.GetKeyInfoRequest getKeyInfoRequest =
        OzoneManagerProtocolProtos.GetKeyInfoRequest.newBuilder()
            .setKeyArgs(OzoneManagerProtocolProtos.KeyArgs.newBuilder()
                .setVolumeName("volume").setBucketName("bucket").setKeyName("key"))
            .setRequireFileSystemLayout(require)
            .build();
    OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    Mockito.when(request.getTraceID()).thenReturn("traceId");
    Mockito.when(request.getCmdType()).thenReturn(OzoneManagerProtocolProtos.Type.GetKeyInfo);
    Mockito.when(request.getGetKeyInfoRequest()).thenReturn(getKeyInfoRequest);

    OzoneManagerProtocolProtos.OMResponse response = requestHandler.handleReadRequest(request);
    Assertions.assertEquals(OzoneManagerProtocolProtos.Status.OK, response.getStatus());

    ArgumentCaptor<OmKeyArgs> keyArgs = ArgumentCaptor.forClass(OmKeyArgs.class);
    Mockito.verify(ozoneManager).getKeyInfo(keyArgs.capture(), Mockito.eq(false));
    Assertions.assertEquals(require, keyArgs.getValue().isRequireFileSystemLayout());
  }

  /**
   * Test to verify BasicOmKeyInfo encryption field works in listKeysLight.
   */
  @Test
  public void testListKeysLightEncryptionFromOmKeyInfo() throws IOException {
    // Create OmKeyInfo objects with and without FileEncryptionInfo
    OmKeyInfo encryptedOmKeyInfo = createOmKeyInfoWithEncryption("encrypted-key", true);
    OmKeyInfo normalOmKeyInfo = createOmKeyInfoWithEncryption("normal-key", false);

    // Convert to BasicOmKeyInfo
    BasicOmKeyInfo encryptedBasicKey = BasicOmKeyInfo.fromOmKeyInfo(encryptedOmKeyInfo);
    BasicOmKeyInfo normalBasicKey = BasicOmKeyInfo.fromOmKeyInfo(normalOmKeyInfo);

    Assertions.assertTrue(encryptedBasicKey.isEncrypted());
    Assertions.assertFalse(normalBasicKey.isEncrypted());

    List<BasicOmKeyInfo> keyInfos = Arrays.asList(encryptedBasicKey, normalBasicKey);
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);
    OzoneManager ozoneManager = requestHandler.getOzoneManager();
    Mockito.when(ozoneManager.listKeysLight(Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyInt()))
        .thenReturn(new ListKeysLightResult(keyInfos, false));
    OzoneManagerProtocolProtos.OMRequest request = Mockito.mock(OzoneManagerProtocolProtos.OMRequest.class);
    mockOmRequest(request, OzoneManagerProtocolProtos.Type.ListKeysLight, 10);
    OzoneManagerProtocolProtos.OMResponse omResponse = requestHandler.handleReadRequest(request);

    List<OzoneManagerProtocolProtos.BasicKeyInfo> basicKeyInfoList =
        omResponse.getListKeysLightResponse().getBasicKeyInfoList();

    Assertions.assertEquals(2, basicKeyInfoList.size());
    Assertions.assertTrue(basicKeyInfoList.get(0).getIsEncrypted(), "encrypted-key should have isEncrypted=true");
    Assertions.assertFalse(basicKeyInfoList.get(1).getIsEncrypted(), "normal-key should have isEncrypted=false");
  }

  /**
   * Test to verify prepare-related requests return success as no-ops, since the Ozone Manager no longer supports this
   * operation.
   */
  @Test
  public void testPrepareRequestsAreNoOps() {
    OzoneManagerRequestHandler requestHandler = getRequestHandler(10);

    // Prepare command should be a no-op.
    OzoneManagerProtocolProtos.OMRequest prepareRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.Prepare)
            .setClientId("test-client")
            .setPrepareRequest(OzoneManagerProtocolProtos.PrepareRequest.newBuilder()
                .setArgs(OzoneManagerProtocolProtos.PrepareRequestArgs.newBuilder().build())
                .build())
            .build();

    OzoneManagerProtocolProtos.OMResponse prepareResponse =
        requestHandler.handleReadRequest(prepareRequest);

    Assertions.assertTrue(prepareResponse.getSuccess(), "Prepare should return success");
    Assertions.assertTrue(prepareResponse.hasPrepareResponse(), "Prepare response should be present");
    Assertions.assertEquals(0, prepareResponse.getPrepareResponse().getTxnID(),
        "Prepare should return empty txnID of 0");
    Assertions.assertEquals("Prepare is no longer required in this version",
        prepareResponse.getMessage(), "Prepare should return deprecation message");

    // PrepareStatus should always return PREPARE_COMPLETED.
    OzoneManagerProtocolProtos.OMRequest prepareStatusRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.PrepareStatus)
            .setClientId("test-client")
            .setPrepareStatusRequest(OzoneManagerProtocolProtos.PrepareStatusRequest.newBuilder()
                .setTxnID(0)
                .build())
            .build();

    OzoneManagerProtocolProtos.OMResponse prepareStatusResponse =
        requestHandler.handleReadRequest(prepareStatusRequest);

    Assertions.assertTrue(prepareStatusResponse.getSuccess(), "PrepareStatus should return success");
    Assertions.assertTrue(prepareStatusResponse.hasPrepareStatusResponse(),
        "PrepareStatus response should be present");
    Assertions.assertEquals(
        OzoneManagerProtocolProtos.PrepareStatusResponse.PrepareStatus.PREPARE_COMPLETED,
        prepareStatusResponse.getPrepareStatusResponse().getStatus(),
        "PrepareStatus should always return PREPARE_COMPLETED for backward compatibility");
    Assertions.assertEquals(0, prepareStatusResponse.getPrepareStatusResponse().getCurrentTxnIndex(),
        "PrepareStatus should return currentTxnIndex of 0");

    // CancelPrepare command should be a no-op.
    OzoneManagerProtocolProtos.OMRequest cancelPrepareRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.CancelPrepare)
            .setClientId("test-client")
            .setCancelPrepareRequest(OzoneManagerProtocolProtos.CancelPrepareRequest.newBuilder().build())
            .build();

    OzoneManagerProtocolProtos.OMResponse cancelPrepareResponse =
        requestHandler.handleReadRequest(cancelPrepareRequest);

    Assertions.assertTrue(cancelPrepareResponse.getSuccess(), "CancelPrepare should return success");
    Assertions.assertTrue(cancelPrepareResponse.hasCancelPrepareResponse(),
        "CancelPrepare response should be present");
    Assertions.assertEquals("Cancel Prepare is no longer required in this version",
        cancelPrepareResponse.getMessage(), "CancelPrepare should return deprecation message");
  }

  /**
   * Verify that when handleWriteRequestImpl encounters an exception during
   * validateAndUpdateCache, the audit logger is called with the correct
   * Transaction index and Command type in the audit message.
   */
  @Test
  public void testWriteRequestExceptionAuditLog() {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager ozoneManager = handler.getOzoneManager();

    // Set up audit logger mock
    AuditLogger auditLogger = Mockito.mock(AuditLogger.class);
    Mockito.when(ozoneManager.getAuditLogger()).thenReturn(auditLogger);

    // Set up perf metrics (needed by captureLatencyNs)
    OMPerformanceMetrics perfMetrics = Mockito.mock(OMPerformanceMetrics.class);
    Mockito.when(perfMetrics.getValidateAndUpdateCacheLatencyNs())
        .thenReturn(Mockito.mock(ConcurrentMutableRate.class));
    Mockito.when(ozoneManager.getPerfMetrics()).thenReturn(perfMetrics);

    // Disable ACLs so preExecute doesn't need ACL setup
    Mockito.when(ozoneManager.getAclsEnabled()).thenReturn(false);

    // Leave getMetrics() returning null -> NPE in validateAndUpdateCache
    // when OMVolumeCreateRequest calls ozoneManager.getMetrics().incNumVolumeCreates()

    // Build a CreateVolume OMRequest
    OzoneManagerProtocolProtos.VolumeInfo volInfo =
        OzoneManagerProtocolProtos.VolumeInfo.newBuilder()
            .setAdminName("admin").setOwnerName("owner")
            .setVolume("testVol").build();
    OzoneManagerProtocolProtos.OMRequest omRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCreateVolumeRequest(
                OzoneManagerProtocolProtos.CreateVolumeRequest.newBuilder()
                    .setVolumeInfo(volInfo))
            .setCmdType(OzoneManagerProtocolProtos.Type.CreateVolume)
            .setClientId("test-client")
            .setUserInfo(OzoneManagerProtocolProtos.UserInfo.newBuilder()
                .setUserName("testUser").setHostName("localhost")
                .setRemoteAddress("127.0.0.1"))
            .build();

    ExecutionContext context = ExecutionContext.of(10, TermIndex.valueOf(1, 10));

    // handleWriteRequestImpl should throw (NPE from null getMetrics())
    // but the catch block logs the audit message first
    Assertions.assertThrows(NullPointerException.class,
        () -> handler.handleWriteRequestImpl(omRequest, context));

    // Verify auditLogger.logWrite was called with correct content
    ArgumentCaptor<AuditMessage> captor =
        ArgumentCaptor.forClass(AuditMessage.class);
    Mockito.verify(auditLogger).logWrite(captor.capture());

    String formatted = captor.getValue().getFormattedMessage();
    Assertions.assertTrue(formatted.contains("Transaction") && formatted.contains("10"),
        "Audit message should contain Transaction 10, got: " + formatted);
    Assertions.assertTrue(formatted.contains("Command") && formatted.contains("CreateVolume"),
        "Audit message should contain Command CreateVolume, got: " + formatted);
  }

  @Test
  public void testQueryUpgradeStatusDispatch() throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager ozoneManager = handler.getOzoneManager();

    // Test verifies that the same upgrade status is passed through the response regardless of its values.
    HddsProtos.UpgradeStatus hddsStatus = HddsProtos.UpgradeStatus.newBuilder()
        .setScmFinalizationStatus(HddsProtos.FinalizationStatus.FINALIZED)
        .setHddsFinalizationStatus(HddsProtos.FinalizationStatus.FINALIZED)
        .setNumDatanodesFinalized(3)
        .setNumDatanodesTotal(3)
        .build();
    OzoneManagerProtocolProtos.QueryUpgradeStatusResponse expected =
        OzoneManagerProtocolProtos.QueryUpgradeStatusResponse.newBuilder()
            .setOmFinalizationStatus(HddsProtos.FinalizationStatus.FINALIZED)
            .setHddsStatus(hddsStatus)
            .build();
    Mockito.when(ozoneManager.queryUpgradeStatus()).thenReturn(expected);

    OzoneManagerProtocolProtos.OMRequest request =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.QueryUpgradeStatus)
            .setClientId("test-client")
            .build();

    OzoneManagerProtocolProtos.OMResponse response = handler.handleReadRequest(request);

    Assertions.assertTrue(response.getSuccess());
    Assertions.assertTrue(response.hasQueryUpgradeStatusResponse());
    Assertions.assertEquals(expected, response.getQueryUpgradeStatusResponse());
    Mockito.verify(ozoneManager).queryUpgradeStatus();
  }

  /**
   * Querying upgrade status is admin-only: {@link OzoneManager#queryUpgradeStatus()} must reject a
   * non-admin caller with PERMISSION_DENIED before contacting SCM.
   */
  @Test
  public void testQueryUpgradeStatusRequiresAdmin() throws IOException {
    OzoneManager ozoneManager = Mockito.mock(OzoneManager.class);
    Mockito.when(ozoneManager.queryUpgradeStatus()).thenCallRealMethod();
    Mockito.doCallRealMethod().when(ozoneManager).checkAdminUserPrivilege(Mockito.anyString());
    Mockito.when(ozoneManager.isAdminAuthorizationEnabled()).thenReturn(true);
    Mockito.when(ozoneManager.isAdmin(any())).thenReturn(false);

    // The admin check runs before the SCM block client is dereferenced (which is null on the mock),
    // so a PERMISSION_DENIED here also confirms the query never reaches SCM.
    OMException ex = Assertions.assertThrows(OMException.class, ozoneManager::queryUpgradeStatus);
    Assertions.assertEquals(OMException.ResultCodes.PERMISSION_DENIED, ex.getResult());
  }

  @Test
  public void testSnapshotDiffRoutingUsesCorrectServerMethodBasedOnOptionalFlags()
      throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager ozoneManager = handler.getOzoneManager();

    OMVersionManager lvm = Mockito.mock(OMVersionManager.class);
    Mockito.when(lvm.isAllowed(any(ComponentVersion.class))).thenReturn(true);
    Mockito.when(ozoneManager.getVersionManager()).thenReturn(lvm);

    Mockito.when(ozoneManager.snapshotDiff(Mockito.anyString(), Mockito.anyString(),
            Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
            Mockito.anyInt(), Mockito.anyBoolean(), Mockito.anyBoolean()))
        .thenReturn(new SnapshotDiffResponse(null, SnapshotDiffResponse.JobStatus.IN_PROGRESS, 123L));

    Mockito.when(ozoneManager.snapshotDiff(Mockito.anyString(), Mockito.anyString(),
            Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
            Mockito.anyInt()))
        .thenReturn(new SnapshotDiffResponse(null, SnapshotDiffResponse.JobStatus.NOT_FOUND, 0L));

    OzoneManagerProtocolProtos.SnapshotDiffRequest.Builder commonReqBuilder =
        OzoneManagerProtocolProtos.SnapshotDiffRequest.newBuilder()
            .setVolumeName("vol")
            .setBucketName("buck")
            .setFromSnapshot("s1")
            .setToSnapshot("s2")
            .setToken("t")
            .setPageSize(10);

    // Legacy request: presence of these fields is the backwards-compat signal.
    OzoneManagerProtocolProtos.SnapshotDiffRequest legacySnapshotDiffRequest =
        commonReqBuilder.clone()
            .setForceFullDiff(false)
            .setDisableNativeDiff(false)
            .build();

    OzoneManagerProtocolProtos.OMRequest request =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.SnapshotDiff)
            .setClientId("client")
            .setSnapshotDiffRequest(legacySnapshotDiffRequest)
            .build();

    OzoneManagerProtocolProtos.OMResponse response =
        handler.handleReadRequest(request);

    Mockito.verify(ozoneManager).snapshotDiff("vol", "buck", "s1", "s2", "t",
        10, false, false);
    Mockito.verify(ozoneManager, Mockito.never()).snapshotDiff(Mockito.anyString(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt());

    Assertions.assertTrue(response.hasSnapshotDiffResponse());
    Assertions.assertEquals(
        OzoneManagerProtocolProtos.SnapshotDiffResponse.JobStatusProto.IN_PROGRESS,
        response.getSnapshotDiffResponse().getJobStatus());
    Assertions.assertEquals(123L, response.getSnapshotDiffResponse().getWaitTimeInMs());

    Mockito.clearInvocations(ozoneManager);

    // Report-only request: do NOT set forceFullDiff/disableNativeDiff.
    OzoneManagerProtocolProtos.SnapshotDiffRequest reportOnlySnapshotDiffRequest =
        commonReqBuilder.clone().build();
    OzoneManagerProtocolProtos.OMRequest reportOnlyRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.SnapshotDiff)
            .setClientId("client")
            .setSnapshotDiffRequest(reportOnlySnapshotDiffRequest)
            .build();

    OzoneManagerProtocolProtos.OMResponse reportOnlyResponse =
        handler.handleReadRequest(reportOnlyRequest);

    Mockito.verify(ozoneManager).snapshotDiff("vol", "buck", "s1", "s2", "t", 10);
    Mockito.verify(ozoneManager, Mockito.never()).snapshotDiff(Mockito.anyString(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyBoolean(), Mockito.anyBoolean());

    Assertions.assertTrue(reportOnlyResponse.hasSnapshotDiffResponse());
    Assertions.assertEquals(
        OzoneManagerProtocolProtos.SnapshotDiffResponse.JobStatusProto.NOT_FOUND,
        reportOnlyResponse.getSnapshotDiffResponse().getJobStatus());
    Assertions.assertEquals(0L, reportOnlyResponse.getSnapshotDiffResponse().getWaitTimeInMs());
  }

  @Test
  public void testSnapshotDiffHandlerSerializesSubStatusAndProgressIntoProto() throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager ozoneManager = handler.getOzoneManager();

    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    Mockito.when(ozoneManager.getVersionManager()).thenReturn(versionManager);

    SnapshotDiffResponse diffResponse =
        new SnapshotDiffResponse(null, SnapshotDiffResponse.JobStatus.IN_PROGRESS, 60000L);
    diffResponse.setSubStatus(SnapshotDiffResponse.SubStatus.OBJECT_ID_MAP_GEN_FSO_DIR);
    diffResponse.setProgressPercent(50.0);
    Mockito.when(ozoneManager.snapshotDiff(Mockito.anyString(), Mockito.anyString(),
            Mockito.anyString(), Mockito.anyString(), Mockito.anyString(), Mockito.anyInt()))
        .thenReturn(diffResponse);

    OzoneManagerProtocolProtos.OMRequest request =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.SnapshotDiff)
            .setClientId("client")
            .setSnapshotDiffRequest(OzoneManagerProtocolProtos.SnapshotDiffRequest.newBuilder()
                .setVolumeName("vol").setBucketName("buck")
                .setFromSnapshot("s1").setToSnapshot("s2")
                .setToken("t").setPageSize(10))
            .build();

    OzoneManagerProtocolProtos.SnapshotDiffResponse proto =
        handler.handleReadRequest(request).getSnapshotDiffResponse();
    Assertions.assertTrue(proto.hasSubStatus());
    Assertions.assertEquals(
        OzoneManagerProtocolProtos.SnapshotDiffResponse.SubStatus.OBJECT_ID_MAP_GEN_FSO_DIR,
        proto.getSubStatus());
    Assertions.assertEquals(50.0, proto.getProgressPercent(), 1e-9);
  }

  @Test
  public void testSnapshotDiffHandlerOmitsSubStatusFromProtoWhenNull() throws IOException {
    OzoneManagerRequestHandler handler = getRequestHandler(10);
    OzoneManager ozoneManager = handler.getOzoneManager();

    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    Mockito.when(ozoneManager.getVersionManager()).thenReturn(versionManager);

    Mockito.when(ozoneManager.snapshotDiff(Mockito.anyString(), Mockito.anyString(),
            Mockito.anyString(), Mockito.anyString(), Mockito.anyString(), Mockito.anyInt()))
        .thenReturn(new SnapshotDiffResponse(null, SnapshotDiffResponse.JobStatus.IN_PROGRESS, 60000L));

    OzoneManagerProtocolProtos.OMRequest request =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(OzoneManagerProtocolProtos.Type.SnapshotDiff)
            .setClientId("client")
            .setSnapshotDiffRequest(OzoneManagerProtocolProtos.SnapshotDiffRequest.newBuilder()
                .setVolumeName("vol").setBucketName("buck")
                .setFromSnapshot("s1").setToSnapshot("s2")
                .setToken("t").setPageSize(10))
            .build();

    OzoneManagerProtocolProtos.SnapshotDiffResponse proto =
        handler.handleReadRequest(request).getSnapshotDiffResponse();
    Assertions.assertFalse(proto.hasSubStatus());
    Assertions.assertFalse(proto.hasProgressPercent());
  }
}
