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

package org.apache.hadoop.ozone.om.protocolPB;

import static org.apache.ozone.test.MetricsAsserts.getDoubleGauge;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.conf.OMClientConfig;
import org.apache.hadoop.ozone.om.OmClientMetrics;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketDeletedBytes;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.LifecycleAbortInfo;
import org.apache.hadoop.ozone.om.helpers.OmDeleteKeys;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyEntry;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.AllocateBlockResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateFileResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateKeyResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetBucketDeletedBytesResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetObjectTaggingResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyLocation;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.MultipartInfoInitiateResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.StartQuotaRepairRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.StartQuotaRepairResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class TestOzoneManagerProtocolClientSideTranslatorPB {

  private final OmTransport omTransport = mock(OmTransport.class);
  private final OzoneManagerProtocolClientSideTranslatorPB pb = new OzoneManagerProtocolClientSideTranslatorPB(
      omTransport, "test-client-id");
  private static final OmDeleteKeys DELETE_KEYS = new OmDeleteKeys("vol", "bucket", Arrays.asList("key1", "key2"));

  @Test
  void recordsLatencyForErrorResponse() throws Exception {
    when(omTransport.submitRequest(any()))
        .thenReturn(serviceListResponse().toBuilder().setStatus(Status.KEY_NOT_FOUND).build());
    try (OmClientMetrics.Handle handle = attachMetrics(pb)) {
      assertThatThrownBy(pb::getServiceList).isInstanceOf(OMException.class);
      assertThat(getLongCounter("ServiceListLatencyNsNumOps", getMetrics(handle.metrics()))).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @MethodSource("transportFailures")
  void recordsLatencyAndPreservesTransportFailure(Exception failure) throws Exception {
    when(omTransport.submitRequest(any())).thenThrow(failure);
    try (OmClientMetrics.Handle handle = attachMetrics(pb)) {
      assertThatThrownBy(pb::getServiceList).isSameAs(failure);
      assertThat(getLongCounter("ServiceListLatencyNsNumOps", getMetrics(handle.metrics()))).isEqualTo(1);
    }
  }

  private static Stream<Exception> transportFailures() {
    return Stream.of(new IOException("transport failed"), new IllegalStateException("transport closed"));
  }

  @Test
  void recordsTransportDurationInNanosecondsAfterCompletion() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicLong transportNanos = new AtomicLong();
    when(omTransport.submitRequest(any())).thenAnswer(invocation -> {
      long start = Time.monotonicNowNanos();
      entered.countDown();
      assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
      transportNanos.set(Time.monotonicNowNanos() - start);
      return serviceListResponse();
    });
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (OmClientMetrics.Handle handle = attachMetrics(pb)) {
      Future<?> request = executor.submit(pb::getServiceList);
      assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
      verify(getMetrics(handle.metrics()), never()).addCounter(any(MetricsInfo.class), anyLong());
      release.countDown();
      request.get(10, TimeUnit.SECONDS);
      MetricsRecordBuilder snapshot = getMetrics(handle.metrics());
      assertThat(getLongCounter("ServiceListLatencyNsNumOps", snapshot)).isEqualTo(1);
      assertThat(getDoubleGauge("ServiceListLatencyNsAvgTime", snapshot)).isGreaterThanOrEqualTo(transportNanos.get());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void safeModeRetriesOutsideTransportAreSeparateSamples() throws Exception {
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(Type.CreateKey, Status.SCM_IN_SAFE_MODE), successResponse(Type.CreateKey));
    OzoneManagerProtocolClientSideTranslatorPB client = retryingClient();
    try (OmClientMetrics.Handle handle = attachMetrics(client)) {
      client.openKey(keyArgs());
      assertThat(getLongCounter("CreateKeyLatencyNsNumOps", getMetrics(handle.metrics()))).isEqualTo(2);
    }
  }

  @Test
  void validationBeforeTransportIsNotRecorded() throws Exception {
    pb.setS3AuthCheck(true);
    try (OmClientMetrics.Handle handle = attachMetrics(pb)) {
      assertThatThrownBy(pb::getServiceList).isInstanceOf(IllegalArgumentException.class);
      verifyNoInteractions(omTransport);
      verify(getMetrics(handle.metrics()), never()).addCounter(any(MetricsInfo.class), anyLong());
    }
  }

  private static OmClientMetrics.Handle attachMetrics(OzoneManagerProtocolClientSideTranslatorPB client) {
    OMClientConfig clientConfig = new OMClientConfig();
    clientConfig.setMetricsPercentilesIntervals("");
    OmClientMetrics.Handle handle = OmClientMetrics.acquireHandle(clientConfig);
    client.setOmClientMetrics(handle.metrics());
    return handle;
  }

  private static OMResponse serviceListResponse() {
    return OMResponse.newBuilder().setCmdType(Type.ServiceList).setStatus(Status.OK)
        .setServiceListResponse(ServiceListResponse.getDefaultInstance()).build();
  }

  @ParameterizedTest
  @EnumSource(value = Type.class, names = {"CreateKey", "CreateFile", "AllocateBlock"})
  void retriesMissingPipelineAllocationForEachClientOperation(Type operation) throws Exception {
    OzoneManagerProtocolClientSideTranslatorPB client = retryingClient();
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(operation, Status.KEY_ALLOCATION_ERROR), successResponse(operation));

    invokeBlockAllocation(client, operation);

    ArgumentCaptor<OMRequest> requests = ArgumentCaptor.forClass(OMRequest.class);
    verify(omTransport, times(2)).submitRequest(requests.capture());
    assertThat(requests.getAllValues().get(0)).isEqualTo(requests.getAllValues().get(1));
    assertThat(requests.getValue().getCmdType()).isEqualTo(operation);
  }

  @Test
  void stopsRetryingMissingPipelineAndPreservesLastError() throws Exception {
    Type operation = Type.CreateKey;
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(operation, Status.KEY_ALLOCATION_ERROR));

    OMException error;
    try (GenericTestUtils.SystemErrCapturer capture = new GenericTestUtils.SystemErrCapturer()) {
      error = assertThrows(OMException.class, () -> retryingClient().openKey(keyArgs()));
      assertThat(capture.getOutput())
          .contains("KEY_ALLOCATION_ERROR", "2 retries left", "1 retries left")
          .doesNotContain("0 retries left");
    }

    assertThat(error.getResult()).isEqualTo(ResultCodes.KEY_ALLOCATION_ERROR);
    assertThat(error).hasMessage("allocation failed");
    verify(omTransport, times(3)).submitRequest(any(OMRequest.class));
  }

  @ParameterizedTest
  @EnumSource(value = Status.class, names = {"INTERNAL_ERROR", "INVALID_REQUEST"})
  void doesNotRetryUnrelatedErrors(Status status) throws Exception {
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(Type.CreateKey, status));

    OMException error = assertThrows(OMException.class,
        () -> retryingClient().openKey(keyArgs()));

    assertThat(error.getResult()).isEqualTo(ResultCodes.valueOf(status.name()));
    verify(omTransport).submitRequest(any(OMRequest.class));
  }

  @Test
  void stillRetriesScmSafeMode() throws Exception {
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(Type.CreateKey, Status.SCM_IN_SAFE_MODE), successResponse(Type.CreateKey));

    try (GenericTestUtils.SystemErrCapturer capture = new GenericTestUtils.SystemErrCapturer()) {
      retryingClient().openKey(keyArgs());
      assertThat(capture.getOutput()).contains("SCM_IN_SAFE_MODE", "retrying");
    }

    verify(omTransport, times(2)).submitRequest(any(OMRequest.class));
  }

  @Test
  void interruptedRetryRestoresInterruptFlagAndPreservesError() throws Exception {
    when(omTransport.submitRequest(any(OMRequest.class)))
        .thenReturn(errorResponse(Type.CreateKey, Status.KEY_ALLOCATION_ERROR));

    Thread.currentThread().interrupt();
    try {
      OMException error = assertThrows(OMException.class,
          () -> retryingClient().openKey(keyArgs()));
      assertThat(error.getResult()).isEqualTo(ResultCodes.KEY_ALLOCATION_ERROR);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      verify(omTransport).submitRequest(any(OMRequest.class));
    } finally {
      Thread.interrupted();
    }
  }

  private OzoneManagerProtocolClientSideTranslatorPB retryingClient() {
    return new OzoneManagerProtocolClientSideTranslatorPB(omTransport, "test-client-id", 2, 0);
  }

  private static OmKeyArgs keyArgs() {
    return new OmKeyArgs.Builder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName("key")
        .setDataSize(1)
        .setOwnerName("owner")
        .build();
  }

  private static OMResponse errorResponse(Type operation, Status status) {
    return OMResponse.newBuilder()
        .setCmdType(operation)
        .setStatus(status)
        .setSuccess(false)
        .setMessage("allocation failed")
        .build();
  }

  private static OMResponse successResponse(Type operation) {
    KeyInfo keyInfo = KeyInfo.newBuilder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName("key")
        .setDataSize(1)
        .setType(HddsProtos.ReplicationType.RATIS)
        .setFactor(HddsProtos.ReplicationFactor.ONE)
        .setCreationTime(1)
        .setModificationTime(1)
        .build();
    OMResponse.Builder response = OMResponse.newBuilder()
        .setCmdType(operation)
        .setStatus(Status.OK);
    switch (operation) {
    case CreateKey:
      response.setCreateKeyResponse(CreateKeyResponse.newBuilder().setKeyInfo(keyInfo).setID(1).setOpenVersion(0));
      break;
    case CreateFile:
      response.setCreateFileResponse(CreateFileResponse.newBuilder().setKeyInfo(keyInfo).setID(1).setOpenVersion(0));
      break;
    case AllocateBlock:
      HddsProtos.BlockID blockId = HddsProtos.BlockID.newBuilder()
          .setContainerBlockID(HddsProtos.ContainerBlockID.newBuilder().setContainerID(1).setLocalID(1))
          .build();
      response.setAllocateBlockResponse(AllocateBlockResponse.newBuilder()
          .setKeyLocation(KeyLocation.newBuilder().setBlockID(blockId).setLength(1).setOffset(0)));
      break;
    default:
      throw new IllegalArgumentException("Unexpected operation " + operation);
    }
    return response.build();
  }

  private static void invokeBlockAllocation(OzoneManagerProtocolClientSideTranslatorPB client, Type operation)
      throws IOException {
    switch (operation) {
    case CreateKey:
      client.openKey(keyArgs());
      break;
    case CreateFile:
      client.createFile(keyArgs(), false, false);
      break;
    case AllocateBlock:
      client.allocateBlock(keyArgs(), 1, new ExcludeList());
      break;
    default:
      throw new IllegalArgumentException("Unexpected operation " + operation);
    }
  }

  @Test
  void testStartQuotaRepair() throws IOException {
    StartQuotaRepairResponse response = StartQuotaRepairResponse.newBuilder().build();
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.StartQuotaRepair)
            .setStatus(Status.OK)
            .setStartQuotaRepairResponse(response)
            .build());

    ArgumentCaptor<OMRequest> captor = ArgumentCaptor.forClass(OMRequest.class);

    pb.startQuotaRepair(Collections.emptyList());

    verify(omTransport).submitRequest(captor.capture());

    OMRequest request = captor.getValue();
    assertThat(request.getCmdType()).isEqualTo(Type.StartQuotaRepair);

    StartQuotaRepairRequest startQuotaRepairRequest = request.getStartQuotaRepairRequest();
    assertThat(startQuotaRepairRequest.getBucketsList()).isEmpty();
  }

  @Test
  void testStartQuotaRepairWithSpecifiedBuckets() throws IOException {
    StartQuotaRepairResponse response = StartQuotaRepairResponse.newBuilder().build();
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.StartQuotaRepair)
            .setStatus(Status.OK)
            .setStartQuotaRepairResponse(response)
            .build());

    ArgumentCaptor<OMRequest> captor = ArgumentCaptor.forClass(OMRequest.class);

    List<String> buckets = Collections.singletonList("Bucket1");

    pb.startQuotaRepair(buckets);

    verify(omTransport).submitRequest(captor.capture());

    OMRequest request = captor.getValue();
    assertThat(request.getCmdType()).isEqualTo(Type.StartQuotaRepair);

    StartQuotaRepairRequest startQuotaRepairRequest = request.getStartQuotaRepairRequest();
    assertThat(startQuotaRepairRequest.getBucketsList()).isEqualTo(buckets);
  }

  @Test
  void testStartQuotaRepairWithNullBuckets() {
    assertThatThrownBy(() -> pb.startQuotaRepair(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("buckets == null");
    verifyNoInteractions(omTransport);
  }

  @Test
  void submitRequestAddsThreadLocalReadConsistencyHint() throws Exception {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");

    client.setThreadLocalReadConsistency(ReadConsistency.LOCAL_LEASE);

    client.getServiceList();

    assertThat(transport.getLastRequest().hasReadConsistencyHint()).isTrue();
    assertThat(transport.getLastRequest()
        .getReadConsistencyHint()
        .getReadConsistency())
        .isEqualTo(ReadConsistency.LOCAL_LEASE.toProto());
  }

  @Test
  void submitRequestAddsThreadLocalLocalLeaseContext() throws Exception {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");

    client.setThreadLocalReadConsistency(ReadConsistency.LOCAL_LEASE, 10L, 100L);

    client.getServiceList();

    assertThat(transport.getLastRequest().hasReadConsistencyHint()).isTrue();
    assertThat(transport.getLastRequest()
        .getReadConsistencyHint()
        .getReadConsistency())
        .isEqualTo(ReadConsistency.LOCAL_LEASE.toProto());
    assertThat(transport.getLastRequest()
        .getReadConsistencyHint()
        .hasLocalLeaseContext())
        .isTrue();
    assertThat(transport.getLastRequest()
        .getReadConsistencyHint()
        .getLocalLeaseContext()
        .getLogLimit())
        .isEqualTo(10L);
    assertThat(transport.getLastRequest()
        .getReadConsistencyHint()
        .getLocalLeaseContext()
        .getLeaseTimeMs())
        .isEqualTo(100L);
  }

  @Test
  void submitRequestOmitsReadConsistencyHintByDefault() throws Exception {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");

    client.getServiceList();

    assertThat(transport.getLastRequest().hasReadConsistencyHint()).isFalse();
  }

  @Test
  void getS3VolumeContextUsesLeaderOnlyWithS3Authentication()
      throws Exception {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");
    client.setThreadLocalS3Auth(new S3Auth("string-to-sign", "signature",
        "access-id", "user-principal"));
    client.setThreadLocalReadConsistency(ReadConsistency.LOCAL_LEASE);

    client.getS3VolumeContext();

    assertThat(transport.getLastRequest().getReadConsistencyHint()
        .getReadConsistency())
        .isEqualTo(ReadConsistency.LINEARIZABLE_LEADER_ONLY.toProto());
  }

  @Test
  void getObjectTaggingSendsS3ContextFlag() throws IOException {
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.GetObjectTagging)
            .setStatus(Status.OK)
            .setGetObjectTaggingResponse(GetObjectTaggingResponse.newBuilder())
            .build());

    ArgumentCaptor<OMRequest> captor = ArgumentCaptor.forClass(OMRequest.class);
    pb.getObjectTagging(new OmKeyArgs.Builder()
        .setVolumeName(null)
        .setBucketName("bucket")
        .setKeyName("key")
        .setAssumeS3Context(true)
        .build());

    verify(omTransport).submitRequest(captor.capture());
    assertThat(captor.getValue().getAssumeS3Context()).isTrue();
  }

  @Test
  void abortMultipartUploadSetsS3Context() throws IOException {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("s3v")
        .setBucketName("bucket")
        .setKeyName("key")
        .setMultipartUploadID("upload-id")
        .build();

    client.abortMultipartUpload(keyArgs, true);

    assertThat(transport.getLastRequest().getCmdType()).isEqualTo(Type.AbortMultiPartUpload);
    assertThat(transport.getLastRequest().getAssumeS3Context()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void deleteKeySetsS3Context(boolean assumeS3Context) throws IOException {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("s3v")
        .setBucketName("bucket")
        .setKeyName("key")
        .setAssumeS3Context(assumeS3Context)
        .setExpectedETag("etag")
        .build();

    client.deleteKey(keyArgs);

    OMRequest request = transport.getLastRequest();
    assertThat(request.getCmdType()).isEqualTo(Type.DeleteKey);
    assertThat(request.getAssumeS3Context()).isEqualTo(assumeS3Context);
    assertThat(request.hasAssumeS3Context()).isEqualTo(assumeS3Context);
    assertThat(request.getDeleteKeyRequest().getKeyArgs().getExpectedETag()).isEqualTo("etag");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void deleteObjectTaggingSetsS3Context(boolean assumeS3Context) throws IOException {
    CapturingTransport transport = new CapturingTransport();
    OzoneManagerProtocolClientSideTranslatorPB client =
        new OzoneManagerProtocolClientSideTranslatorPB(transport, "client-id");
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName("s3v")
        .setBucketName("bucket")
        .setKeyName("key")
        .setAssumeS3Context(assumeS3Context)
        .build();

    client.deleteObjectTagging(keyArgs);

    OMRequest request = transport.getLastRequest();
    assertThat(request.getCmdType()).isEqualTo(Type.DeleteObjectTagging);
    assertThat(request.getAssumeS3Context()).isEqualTo(assumeS3Context);
    assertThat(request.hasAssumeS3Context()).isEqualTo(assumeS3Context);
    assertThat(request.getDeleteObjectTaggingRequest().getKeyArgs().getKeyName()).isEqualTo("key");
  }

  @Test
  void testQuietDeleteKeysThrowsWhenWholeBatchFails() throws IOException {
    // Whole-batch failure at OM: non-OK status, DeleteKeysResponse has status=false and no per-key errors.
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.DeleteKeys)
            .setStatus(Status.BUCKET_NOT_FOUND)
            .setSuccess(false)
            .setMessage("Bucket not found")
            .setDeleteKeysResponse(DeleteKeysResponse.newBuilder().setStatus(false))
            .build());

    OMException e = assertThrows(OMException.class, () -> pb.deleteKeys(DELETE_KEYS, true));

    assertThat(e.getResult()).isEqualTo(ResultCodes.BUCKET_NOT_FOUND);
    assertThat(e).hasMessage("Bucket not found");
  }

  @Test
  void testQuietDeleteKeysReturnsPerKeyErrorsOnPartialDelete() throws IOException {
    DeleteKeyError keyError = DeleteKeyError.newBuilder()
        .setKey("key2")
        .setErrorCode(ResultCodes.ACCESS_DENIED.name())
        .setErrorMsg("ACL check failed")
        .build();
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.DeleteKeys)
            .setStatus(Status.PARTIAL_DELETE)
            .setSuccess(false)
            .setDeleteKeysResponse(DeleteKeysResponse.newBuilder().setStatus(false).addErrors(keyError))
            .build());

    Map<String, ErrorInfo> errors = pb.deleteKeys(DELETE_KEYS, true);

    assertThat(errors).hasSize(1).containsKey("key2");
    assertThat(errors.get("key2").getCode()).isEqualTo(ResultCodes.ACCESS_DENIED.name());
    assertThat(errors.get("key2").getMessage()).isEqualTo("ACL check failed");
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 2})
  void testDeleteKeysRejectsErrorForWrongEntry(int index) throws IOException {
    List<OmKeyEntry> entries = Arrays.asList(new OmKeyEntry("key1", null), new OmKeyEntry("key2", null));
    DeleteKeyError error = DeleteKeyError.newBuilder().setKey("key2").setIndex(index)
        .setErrorCode(ResultCodes.ETAG_MISMATCH.name()).build();
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder().setCmdType(Type.DeleteKeys).setStatus(Status.PARTIAL_DELETE).setSuccess(false)
            .setDeleteKeysResponse(DeleteKeysResponse.newBuilder().setStatus(false).addErrors(error)).build());

    assertThatThrownBy(() -> pb.deleteKeyEntries("vol", "bucket", entries, true, false))
        .isInstanceOf(IOException.class).hasMessageContaining("Invalid DeleteKeys error index");
  }

  @Test
  void testQuietDeleteKeysReturnsEmptyMapOnSuccess() throws IOException {
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.DeleteKeys)
            .setStatus(Status.OK)
            .setSuccess(true)
            .setDeleteKeysResponse(DeleteKeysResponse.newBuilder().setStatus(true))
            .build());

    assertThat(pb.deleteKeys(DELETE_KEYS, true)).isEmpty();
  }

  @Test
  void testGetBucketDeletedBytesFromOlderOmWithoutPurgeableBytesSplit() throws IOException {
    // Older OM does not set purgeableKeyBytes / purgeableDirBytes in the response.
    GetBucketDeletedBytesResponse response = GetBucketDeletedBytesResponse.newBuilder()
        .setSnapshotTrappedBytes(100L)
        .setPurgeableBytes(200L)
        .setSnapshotTrappedKeys(1L)
        .setPurgeableKeys(2L)
        .setSnapshotTrappedDirs(3L)
        .setPurgeableDirs(4L)
        .build();
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        OMResponse.newBuilder()
            .setCmdType(Type.GetBucketDeletedBytes)
            .setStatus(Status.OK)
            .setGetBucketDeletedBytesResponse(response)
            .build());

    BucketDeletedBytes bytes = pb.getBucketDeletedBytes("/vol/bucket");

    assertThat(bytes.getSnapshotTrappedBytes()).isEqualTo(100L);
    assertThat(bytes.getPurgeableBytes()).isEqualTo(200L);
    assertThat(bytes.getSnapshotTrappedKeys()).isEqualTo(1L);
    assertThat(bytes.getPurgeableKeys()).isEqualTo(2L);
    assertThat(bytes.getSnapshotTrappedDirs()).isEqualTo(3L);
    assertThat(bytes.getPurgeableDirs()).isEqualTo(4L);
    assertThat(bytes.getPurgeableKeyBytes()).isEqualTo(-1L);
    assertThat(bytes.getPurgeableDirBytes()).isEqualTo(-1L);
  }

  @Test
  void testInitiateMultipartUploadLifecycleAbortInfo() throws IOException {
    LifecycleAbortInfo abortInfo = new LifecycleAbortInfo(Instant.parse("2026-12-03T01:26:16Z"), "abort-7d");
    MultipartInfoInitiateResponse.Builder response = MultipartInfoInitiateResponse.newBuilder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName("key")
        .setMultipartUploadID("upload-id");
    OMResponse.Builder omResponse = OMResponse.newBuilder()
        .setCmdType(Type.InitiateMultiPartUpload)
        .setStatus(Status.OK)
        .setSuccess(true);
    when(omTransport.submitRequest(any(OMRequest.class))).thenReturn(
        omResponse.setInitiateMultiPartUploadResponse(response).build(),
        omResponse.setInitiateMultiPartUploadResponse(response.setLifecycleAbort(abortInfo.getProtobuf())).build());

    // OM does not set the field when no rule applies, and an older OM never sets it.
    assertThat(pb.initiateMultipartUpload(keyArgs()).getLifecycleAbortInfo()).isNull();

    LifecycleAbortInfo fromResponse = pb.initiateMultipartUpload(keyArgs()).getLifecycleAbortInfo();
    assertThat(fromResponse.getAbortTime()).isEqualTo(abortInfo.getAbortTime());
    assertThat(fromResponse.getRuleId()).isEqualTo(abortInfo.getRuleId());
  }

  private static final class CapturingTransport implements OmTransport {
    private OMRequest lastRequest;

    @Override
    public OMResponse submitRequest(OMRequest payload) {
      lastRequest = payload;
      return OMResponse.newBuilder()
          .setCmdType(payload.getCmdType())
          .setStatus(Status.OK)
          .setSuccess(true)
          .setServiceListResponse(ServiceListResponse.newBuilder())
          .build();
    }

    @Override
    public Text getDelegationTokenService() {
      return new Text();
    }

    @Override
    public void close() throws IOException {
    }

    private OMRequest getLastRequest() {
      return lastRequest;
    }
  }

}
