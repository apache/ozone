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

package org.apache.hadoop.ozone.client.rpc;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_ELASTIC_BYTE_BUFFER_POOL_MAX_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL_DEFAULT;
import static org.apache.hadoop.ozone.client.rpc.RpcClient.getByteBufferPoolMaxSize;
import static org.apache.hadoop.ozone.client.rpc.RpcClient.getOmVersion;
import static org.apache.hadoop.ozone.client.rpc.RpcClient.validateOmVersion;
import static org.apache.ozone.test.MetricsAsserts.assertQuantileGauges;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.storage.BlockExtendedInputStream;
import org.apache.hadoop.hdds.scm.storage.BlockLocationInfo;
import org.apache.hadoop.hdds.scm.storage.TestClientThreadShutdown;
import org.apache.hadoop.hdds.utils.SlidingWindow.MonotonicClock;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.MockOmTransport;
import org.apache.hadoop.ozone.client.MockXceiverClientFactory;
import org.apache.hadoop.ozone.client.OzoneMultipartUploadPartListParts;
import org.apache.hadoop.ozone.client.io.BlockInputStreamFactory;
import org.apache.hadoop.ozone.client.io.BoundedElasticByteBufferPool;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.conf.OMClientConfig;
import org.apache.hadoop.ozone.om.OmClientMetrics;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.KeyInfoWithVolumeContext;
import org.apache.hadoop.ozone.om.helpers.LifecycleAbortInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyEntry;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.helpers.ServiceInfo;
import org.apache.hadoop.ozone.om.helpers.ServiceInfoEx;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerClientProtocol;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateKeyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyArgsOrBuilder;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeyError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteKeysResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.MockClock;
import org.apache.ratis.util.function.CheckedFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.slf4j.event.Level;

/**
 * Run RPC Client tests.
 */
public class TestRpcClient {
  @Test
  void ratisWriteDoesNotPreventJvmShutdown(@TempDir Path tempDir) throws Exception {
    TestClientThreadShutdown.assertExitsWithoutClosingClient(
        tempDir.resolve("ratis-write.log"), RatisWriteClient.class, "RATIS_WRITE");
  }

  /** Child JVM for the HDDS-10564 regression test, using the actual RpcClient write executor. */
  public static final class RatisWriteClient {
    public static void main(String[] args) throws Exception {
      RpcClient client = createRpcClient();
      @SuppressWarnings("unchecked")
      Supplier<ExecutorService> executor =
          (Supplier<ExecutorService>) FieldUtils.readField(client, "writeExecutor", true);
      TestClientThreadShutdown.writeRatisBlock(executor.get());
    }
  }

  private enum ValidateOmVersionTestCases {
    NULL_EXPECTED_NO_OM(
        null, // Expected version
        null, // First OM Version
        null, // Second OM Version
        true), // Should validation pass
    NULL_EXPECTED_ONE_OM(
        null,
        OzoneManagerVersion.SOFTWARE_VERSION,
        null,
        true),
    NULL_EXPECTED_TWO_OM(
        null,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        true),
    NULL_EXPECTED_ONE_DEFAULT_ONE_CURRENT_OM(
        null,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        true
    ),
    NULL_EXPECTED_ONE_CURRENT_ONE_FUTURE_OM(
        null,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true
    ),
    NULL_EXPECTED_TWO_FUTURE_OM(
        null,
        OzoneManagerVersion.UNKNOWN_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true
    ),

    DEFAULT_EXPECTED_NO_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        null,
        null,
        true),
    DEFAULT_EXPECTED_ONE_DEFAULT_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        null,
        true),
    DEFAULT_EXPECTED_ONE_CURRENT_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        null,
        true),
    DEFAULT_EXPECTED_ONE_FUTURE_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        null,
        true),
    DEFAULT_EXPECTED_TWO_DEFAULT_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        true),
    DEFAULT_EXPECTED_TWO_CURRENT_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        true),
    DEFAULT_EXPECTED_TWO_FUTURE_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true),
    DEFAULT_EXPECTED_ONE_DEFAULT_ONE_CURRENT_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        true),
    DEFAULT_EXPECTED_ONE_DEFAULT_ONE_FUTURE_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true),
    DEFAULT_EXPECTED_ONE_CURRENT_ONE_FUTURE_OM(
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true),

    CURRENT_EXPECTED_NO_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        null,
        null,
        false),
    CURRENT_EXPECTED_ONE_DEFAULT_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        null,
        false),
    CURRENT_EXPECTED_ONE_CURRENT_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        null,
        true),
    CURRENT_EXPECTED_ONE_FUTURE_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        null,
        true),
    CURRENT_EXPECTED_TWO_DEFAULT_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        false),
    CURRENT_EXPECTED_TWO_CURRENT_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        true),
    CURRENT_EXPECTED_TWO_FUTURE_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true),
    CURRENT_EXPECTED_ONE_DEFAULT_ONE_CURRENT_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        false),
    CURRENT_EXPECTED_ONE_DEFAULT_ONE_FUTURE_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.DEFAULT_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        false),
    CURRENT_EXPECTED_ONE_CURRENT_ONE_FUTURE_OM(
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.SOFTWARE_VERSION,
        OzoneManagerVersion.UNKNOWN_VERSION,
        true),

    // An intermediate expected version is supported only by OMs at or above that version.
    INTERMEDIATE_EXPECTED_ONE_OLDER_OM(
        OzoneManagerVersion.HBASE_SUPPORT,
        OzoneManagerVersion.ATOMIC_REWRITE_KEY,
        null,
        false),
    INTERMEDIATE_EXPECTED_ONE_EXACT_OM(
        OzoneManagerVersion.HBASE_SUPPORT,
        OzoneManagerVersion.HBASE_SUPPORT,
        null,
        true),
    INTERMEDIATE_EXPECTED_ONE_NEWER_OM(
        OzoneManagerVersion.HBASE_SUPPORT,
        OzoneManagerVersion.LIGHTWEIGHT_LIST_STATUS,
        null,
        true),
    INTERMEDIATE_EXPECTED_ONE_NEWER_ONE_OLDER_OM(
        OzoneManagerVersion.HBASE_SUPPORT,
        OzoneManagerVersion.LIGHTWEIGHT_LIST_STATUS,
        OzoneManagerVersion.ATOMIC_REWRITE_KEY,
        false),
    INTERMEDIATE_EXPECTED_TWO_NEWER_OM(
        OzoneManagerVersion.HBASE_SUPPORT,
        OzoneManagerVersion.LIGHTWEIGHT_LIST_STATUS,
        OzoneManagerVersion.S3_OBJECT_TAGGING_API,
        true);

    private final OzoneManagerVersion expectedVersion;
    private final OzoneManagerVersion om1Version;
    private final OzoneManagerVersion om2Version;
    private final boolean validation;

    ValidateOmVersionTestCases(
        OzoneManagerVersion expectedVersion,
        OzoneManagerVersion om1Version,
        OzoneManagerVersion om2Version,
        boolean validation) {
      this.expectedVersion = expectedVersion;
      this.om1Version = om1Version;
      this.om2Version = om2Version;
      this.validation = validation;
    }
  }

  @ParameterizedTest
  @EnumSource(ValidateOmVersionTestCases.class)
  public void testValidateOmVersion(ValidateOmVersionTestCases testCase) {
    List<ServiceInfo> serviceInfoList = new LinkedList<>();
    ServiceInfo.Builder b1 = new ServiceInfo.Builder();
    ServiceInfo.Builder b2 = new ServiceInfo.Builder();
    b1.setNodeType(HddsProtos.NodeType.OM).setHostname("localhost");
    b2.setNodeType(HddsProtos.NodeType.OM).setHostname("localhost");
    if (testCase.om1Version != null) {
      b1.setOmVersion(testCase.om1Version);
      serviceInfoList.add(b1.build());
    }
    if (testCase.om2Version != null) {
      b2.setOmVersion(testCase.om2Version);
      serviceInfoList.add(b2.build());
    }
    assertEquals(testCase.validation,
        validateOmVersion(testCase.expectedVersion, serviceInfoList),
        "Running test " + testCase);
  }

  @Test
  public void testUnknownVersionShouldNotBeAnExpectedVersion() {
    assertThrows(
        IllegalArgumentException.class,
        () -> validateOmVersion(OzoneManagerVersion.UNKNOWN_VERSION, null));
  }

  @Test
  public void testValidateOmVersionFailsWhenNoOmPresent() {
    // At least one OM must be present. An empty list should fail validation.
    assertFalse(validateOmVersion(OzoneManagerVersion.SOFTWARE_VERSION, Collections.emptyList()));
  }

  @Test
  public void testGetOmVersionWithNoOmDefaultsToSoftwareVersion() {
    // Default software version should be returned if OM list is empty.
    assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, getOmVersion(serviceInfoEx()));
  }

  @Test
  public void testGetOmVersionReturnsSingleOmVersion() {
    assertEquals(OzoneManagerVersion.HBASE_SUPPORT, getOmVersion(serviceInfoEx(om(OzoneManagerVersion.HBASE_SUPPORT))));
  }

  @Test
  public void testGetOmVersionReturnsMinimumAcrossOms() {
    // The lowest version among all OMs is returned, regardless of ordering.
    assertEquals(OzoneManagerVersion.HBASE_SUPPORT, // version 7
        getOmVersion(serviceInfoEx(
            om(OzoneManagerVersion.LIGHTWEIGHT_LIST_STATUS), // version 8
            om(OzoneManagerVersion.HBASE_SUPPORT)))); // version 7
    assertEquals(OzoneManagerVersion.DEFAULT_VERSION, // version 0
        getOmVersion(serviceInfoEx(
            om(OzoneManagerVersion.DEFAULT_VERSION), // version 0
            om(OzoneManagerVersion.SOFTWARE_VERSION)))); // largest concrete version.
  }

  @Test
  public void testGetOmVersionWithFutureOM() {
    // A future (unknown) OM version must never be returned as the version to use, even if it is the only one present.
    // The client's latest known OM version should be used in this case, which should still be less than the future
    // versions.
    assertEquals(OzoneManagerVersion.SOFTWARE_VERSION,
        getOmVersion(serviceInfoEx(
            om(OzoneManagerVersion.UNKNOWN_VERSION),
            om(OzoneManagerVersion.SOFTWARE_VERSION))));
    assertEquals(OzoneManagerVersion.SOFTWARE_VERSION,
        getOmVersion(serviceInfoEx(
            om(OzoneManagerVersion.UNKNOWN_VERSION),
            om(OzoneManagerVersion.UNKNOWN_VERSION))));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOmVersionRefreshesOnDemandAfterExpiry(boolean customInterval) throws Exception {
    OzoneConfiguration config = new OzoneConfiguration();
    if (customInterval) {
      config.set(OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL, "37s");
    }
    long interval = config.getTimeDuration(
        OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL, OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL_DEFAULT,
        TimeUnit.MILLISECONDS);
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, config, clock);
    try {
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(interval - 1);
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      assertEquals(1, transport.serviceInfoCalls.get());

      clock.fastForward(1);
      // Idle clients do not poll, even when their cached version has expired.
      assertEquals(1, transport.serviceInfoCalls.get());
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals(2, transport.serviceInfoCalls.get());
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOmVersionRefreshFailureRetainsVersionAndThrottlesRetries(boolean unchecked) throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, new OzoneConfiguration(), clock);
    try {
      transport.failRefresh = true;
      transport.uncheckedFailure = unchecked;
      clock.fastForward(omVersionRefreshInterval());
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      assertEquals(2, transport.serviceInfoCalls.get());

      transport.failRefresh = false;
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(omVersionRefreshInterval());
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals(3, transport.serviceInfoCalls.get());
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOmVersionRefreshWithoutOmRetainsVersion(boolean nonOmService) throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, new OzoneConfiguration(), clock);
    try {
      transport.services = nonOmService
          ? Collections.singletonList(ServiceInfo.newBuilder().setNodeType(HddsProtos.NodeType.SCM)
              .setHostname("scm").build()) : Collections.emptyList();
      clock.fastForward(omVersionRefreshInterval());
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      assertEquals(OzoneManagerVersion.DEFAULT_VERSION, client.getOmVersion());
      assertEquals(2, transport.serviceInfoCalls.get());
      transport.services = null;
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(omVersionRefreshInterval());
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals(3, transport.serviceInfoCalls.get());
    } finally {
      client.close();
    }
  }

  @Test
  void testFeatureCheckDiscoversFinalizedOmVersion() throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, new OzoneConfiguration(), clock);
    try {
      IOException unsupported = assertThrows(IOException.class,
          () -> client.getObjectTagging("volume", "bucket", "key"));
      assertThat(unsupported).hasMessageContaining("does not support S3 object tagging API");
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(omVersionRefreshInterval());
      IOException reachedOm = assertThrows(IOException.class,
          () -> client.getObjectTagging("volume", "bucket", "key"));
      assertThat(reachedOm).hasMessage("Reached OM after version check");
      assertEquals(2, transport.serviceInfoCalls.get());
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testObjectTaggingDiscoversS3VolumeContextResolution(boolean s3AuthCheck) throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    transport.version = OzoneManagerVersion.S3_OBJECT_TAGGING_API;
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(S3Auth.S3_AUTH_CHECK, s3AuthCheck);
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, conf, clock);
    try {
      assertThrows(IOException.class, () -> client.getObjectTagging("volume", "bucket", "key"));
      assertFalse(transport.lastObjectTaggingRequest.getAssumeS3Context());

      transport.version = OzoneManagerVersion.S3_VOLUME_CONTEXT_RESOLUTION;
      clock.fastForward(omVersionRefreshInterval());
      IOException reachedOm = assertThrows(IOException.class,
          () -> client.getObjectTagging(s3AuthCheck ? null : "volume", "bucket", "key"));
      assertThat(reachedOm).hasMessage("Reached OM after version check");
      assertEquals(s3AuthCheck, transport.lastObjectTaggingRequest.getAssumeS3Context());
      assertEquals(2, transport.serviceInfoCalls.get());
    } finally {
      client.close();
    }
  }

  @Test
  void testConcurrentOmVersionReadersShareRefresh() throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, new OzoneConfiguration(), clock);
    ExecutorService executor = Executors.newFixedThreadPool(8);
    transport.refreshStarted = new CountDownLatch(1);
    transport.releaseRefresh = new CountDownLatch(1);
    try {
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(omVersionRefreshInterval());
      Future<OzoneManagerVersion> refresh = executor.submit(() -> client.getOmVersion());
      assertTrue(transport.refreshStarted.await(10, TimeUnit.SECONDS));
      List<Future<OzoneManagerVersion>> versions = new ArrayList<>();
      for (int i = 0; i < 7; i++) {
        versions.add(executor.submit(() -> client.getOmVersion()));
      }
      // Other readers must return the cached version while the refresh is still in flight.
      for (Future<OzoneManagerVersion> version : versions) {
        assertEquals(OzoneManagerVersion.DEFAULT_VERSION, version.get(5, TimeUnit.SECONDS));
      }
      assertEquals(2, transport.serviceInfoCalls.get());
      transport.releaseRefresh.countDown();
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, refresh.get(10, TimeUnit.SECONDS));
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals(2, transport.serviceInfoCalls.get());
    } finally {
      transport.releaseRefresh.countDown();
      executor.shutdownNow();
      client.close();
    }
  }

  @Test
  void testOmVersionRefreshUsesCallingThreadsS3Auth() throws Exception {
    VersionedOmTransport transport = new VersionedOmTransport();
    MockClock clock = MockClock.newInstance();
    RpcClient client = createRpcClient(transport, new OzoneConfiguration(), clock);
    try {
      client.setThreadLocalS3Auth(new S3Auth("stringToSign", "signature", "alice", "alice"));
      transport.version = OzoneManagerVersion.SOFTWARE_VERSION;
      clock.fastForward(omVersionRefreshInterval());
      assertEquals(OzoneManagerVersion.SOFTWARE_VERSION, client.getOmVersion());
      assertEquals("alice", transport.lastServiceInfoRequest.getS3Authentication().getAccessId());
      assertEquals("signature", transport.lastServiceInfoRequest.getS3Authentication().getSignature());
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  private static final class VersionedOmTransport extends MockOmTransport {
    private OzoneManagerVersion version = OzoneManagerVersion.DEFAULT_VERSION;
    private final AtomicInteger serviceInfoCalls = new AtomicInteger();
    private CountDownLatch refreshStarted;
    private CountDownLatch releaseRefresh;
    private boolean failRefresh;
    private boolean uncheckedFailure;
    private List<ServiceInfo> services;
    private OMRequest lastServiceInfoRequest;
    private OMRequest lastObjectTaggingRequest;
    private DeleteKeyError.Builder deleteError;

    @Override
    public OMResponse submitRequest(OMRequest request) throws IOException {
      if (request.getCmdType() == Type.ServiceList) {
        int calls = serviceInfoCalls.incrementAndGet();
        if (calls == 2 && refreshStarted != null) {
          refreshStarted.countDown();
          try {
            if (!releaseRefresh.await(10, TimeUnit.SECONDS)) {
              throw new IOException("Timed out waiting to release OM version refresh");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting to release OM version refresh", e);
          }
        }
        lastServiceInfoRequest = request;
        if (failRefresh) {
          if (uncheckedFailure) {
            throw new IllegalStateException("Service info temporarily unavailable");
          }
          throw new IOException("Service info temporarily unavailable");
        }
        ServiceListResponse.Builder response = ServiceListResponse.newBuilder();
        for (ServiceInfo service : services == null ? Collections.singletonList(om(version)) : services) {
          response.addServiceInfo(service.getProtobuf());
        }
        return super.submitRequest(request).toBuilder()
            .setServiceListResponse(response)
            .build();
      }
      if (request.getCmdType() == Type.GetObjectTagging) {
        lastObjectTaggingRequest = request;
        throw new IOException("Reached OM after version check");
      }
      if (request.getCmdType() == Type.DeleteKeys && deleteError != null) {
        return OMResponse.newBuilder().setCmdType(Type.DeleteKeys).setStatus(Status.PARTIAL_DELETE).setSuccess(false)
            .setDeleteKeysResponse(DeleteKeysResponse.newBuilder().setStatus(false).addErrors(deleteError)).build();
      }
      return super.submitRequest(request);
    }
  }

  @Test
  void testByteBufferPoolDefaultMaxSizeIsInBytes() {
    long maxPoolSize = getByteBufferPoolMaxSize(new OzoneConfiguration());
    assertEquals(16L * 1024 * 1024 * 1024, maxPoolSize);

    BoundedElasticByteBufferPool pool = new BoundedElasticByteBufferPool(maxPoolSize);
    ByteBuffer buffer = ByteBuffer.allocate(1024 * 1024);
    pool.putBuffer(buffer);
    assertEquals(buffer.capacity(), pool.getCurrentPoolSize());
    assertSame(buffer, pool.getBuffer(false, buffer.capacity()));
  }

  @Test
  void testByteBufferPoolConfiguredMaxSize() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_CLIENT_ELASTIC_BYTE_BUFFER_POOL_MAX_SIZE, "1MB");
    assertEquals(1024 * 1024, getByteBufferPoolMaxSize(conf));
  }

  @Test
  public void testCloseTwiceDoesNotWarn() throws IOException {
    RpcClient rpcClient = createRpcClient();
    GenericTestUtils.setLogLevel(RpcClient.class, Level.DEBUG);
    LogCapturer logs = LogCapturer.captureLogs(RpcClient.class);
    logs.clearOutput();

    try {
      assertDoesNotThrow(() -> {
        rpcClient.close();
        rpcClient.close();
      });

      assertThat(logs.getOutput())
          .doesNotContain("WARN")
          .doesNotContain("This metrics class is not used.");
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  void omMetricsSurviveOtherClientCloseAndTransportCloseFailure() throws Exception {
    OmTransport transport = spy(new MockOmTransport());
    doThrow(new IOException("close failed")).when(transport).close();
    OmClientMetrics metrics;
    RpcClient first = createRpcClient(transport);
    RpcClient second = null;
    try {
      second = createRpcClient(new MockOmTransport());
      try (OmClientMetrics.Handle observer = OmClientMetrics.acquireHandle(new OMClientConfig())) {
        metrics = observer.metrics();
      }
      // Constructor ServiceList calls precede metrics acquisition.
      first.getOzoneManagerClient().getServiceInfo();
      assertThat(getLongCounter("ServiceListLatencyNsNumOps", getMetrics(metrics))).isEqualTo(1);
      first.close();
      assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isSameAs(metrics);
      second.getOzoneManagerClient().getServiceInfo();
      assertThat(getLongCounter("ServiceListLatencyNsNumOps", getMetrics(metrics))).isEqualTo(2);
    } finally {
      first.close();
      if (second != null) {
        second.close();
      }
    }
    assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isNull();
  }

  @Test
  void omMetricsUseClientPercentileIntervals() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    OMClientConfig omClientConfig = conf.getObject(OMClientConfig.class);
    omClientConfig.setMetricsPercentilesIntervals("300");
    conf.setFromObject(omClientConfig);
    RpcClient client = createRpcClient(new MockOmTransport(), conf);
    try (OmClientMetrics.Handle observer = OmClientMetrics.acquireHandle(new OMClientConfig())) {
      client.getOzoneManagerClient().getServiceInfo();
      assertQuantileGauges("ServiceListLatencyNs300s", getMetrics(observer.metrics()), "Time");
    } finally {
      client.close();
    }
  }

  @Test
  void failedClientInitializationDoesNotRetainOmMetrics() throws Exception {
    OmTransport unavailable = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        throw new IOException("OM unavailable during initialization");
      }
    };
    try (OmClientMetrics.Handle observer = OmClientMetrics.acquireHandle(new OMClientConfig())) {
      assertThatThrownBy(() -> createRpcClient(unavailable))
          .isInstanceOf(IOException.class).hasMessage("OM unavailable during initialization");
      assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isSameAs(observer.metrics());
    }
    assertThat(DefaultMetricsSystem.instance().getSource(OmClientMetrics.SOURCE_NAME)).isNull();
  }

  @ParameterizedTest
  @CsvSource({"invalid/volume, bucket1, INVALID_VOLUME_NAME", "volume1, invalid/bucket, INVALID_BUCKET_NAME"})
  public void testListMultipartUploadsValidatesNames(String volume, String bucket, ResultCodes expected)
      throws Exception {
    RpcClient client = createRpcClient();
    try {
      OMException error = assertThrows(OMException.class,
          () -> client.listMultipartUploads(volume, bucket, null, null, null, 10));
      assertThat(error.getResult()).isEqualTo(expected);
    } finally {
      client.close();
    }
  }

  /**
   * S3 Gateway serves all users with one RpcClient. A request from bob on another thread must not change the owner
   * of the key that alice creates.
   */
  @Test
  public void testKeyOwnerComesFromS3AuthOfCallingThread() throws Exception {
    List<String> owners = new ArrayList<>();
    RpcClient client = createRpcClient(new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.CreateKey) {
          owners.add(request.getCreateKeyRequest().getKeyArgs().getOwnerName());
        }
        return super.submitRequest(request);
      }
    });
    try {
      client.createVolume("vol1");
      client.createBucket("vol1", "bucket1");
      client.setThreadLocalS3Auth(new S3Auth("stringToSign", "signature", "alice", "alice"));
      Thread otherRequest = new Thread(
          () -> client.setThreadLocalS3Auth(new S3Auth("stringToSign", "signature", "bob", "bob")));
      otherRequest.start();
      otherRequest.join();

      ReplicationConfig replication = RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE);
      client.createKey("vol1", "bucket1", "key1", 0, replication, Collections.emptyMap()).close();
      assertThat(owners).containsExactly("alice");
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  static Stream<Arguments> multipartContextCases() {
    return Arrays.stream(OzoneManagerVersion.values())
        .flatMap(version -> Stream.of(
            Arguments.of(version, true, null),
            Arguments.of(version, true, "explicit-volume"),
            Arguments.of(version, false, null),
            Arguments.of(version, false, "explicit-volume")));
  }

  @ParameterizedTest
  @MethodSource("multipartContextCases")
  void testMultipartListingS3Context(OzoneManagerVersion version, boolean s3Client, String volumeName)
      throws Exception {
    List<OMRequest> requests = new ArrayList<>();
    LifecycleAbortInfo abortInfo = new LifecycleAbortInfo(Instant.parse("2026-12-03T01:26:16Z"), "abort-7d");
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          OMResponse response = super.submitRequest(request);
          return response.toBuilder().setServiceListResponse(response.getServiceListResponse().toBuilder()
              .clearServiceInfo().addServiceInfo(om(version).getProtobuf())).build();
        }
        requests.add(request);
        OMResponse.Builder response = OMResponse.newBuilder()
            .setCmdType(request.getCmdType()).setSuccess(true).setStatus(Status.OK);
        if (request.getCmdType() == Type.ListMultipartUploads) {
          return response.setListMultipartUploadsResponse(
              OzoneManagerProtocolProtos.ListMultipartUploadsResponse.newBuilder()).build();
        }
        if (request.getCmdType() == Type.ListMultiPartUploadParts) {
          return response.setListMultipartUploadPartsResponse(
              OzoneManagerProtocolProtos.MultipartUploadListPartsResponse.newBuilder()
                  .setType(HddsProtos.ReplicationType.RATIS).setFactor(HddsProtos.ReplicationFactor.ONE)
                  .setLifecycleAbort(abortInfo.getProtobuf())).build();
        }
        throw new IOException("Unexpected request: " + request.getCmdType());
      }
    };
    OzoneConfiguration config = new OzoneConfiguration();
    config.setBoolean(S3Auth.S3_AUTH_CHECK, s3Client);
    RpcClient client = spy(createRpcClient(transport, config));
    try {
      boolean assumeContext = volumeName == null
          && OzoneManagerVersion.S3_VOLUME_CONTEXT_RESOLUTION.isSupportedBy(version);
      if (volumeName == null && !assumeContext) {
        assertThrows(NullPointerException.class,
            () -> client.listMultipartUploads(null, "bucket", "prefix/", "previous", "previous-upload", 2));
        assertThrows(NullPointerException.class, () -> client.listParts(null, "bucket", "key", "upload-id", 3, 2));
        assertThat(requests).isEmpty();
        verify(client, never()).getS3VolumeContext();
        return;
      }
      String expectedVolume = assumeContext ? "s3v" : volumeName;

      assertThat(client.listMultipartUploads(volumeName, "bucket", "prefix/", "previous", "previous-upload", 2)
          .getUploads()).isEmpty();
      OzoneMultipartUploadPartListParts listedParts = client.listParts(volumeName, "bucket", "key", "upload-id", 3, 2);
      assertThat(listedParts.getPartInfoList()).isEmpty();
      assertEquals(abortInfo.getAbortTime(), listedParts.getLifecycleAbortInfo().getAbortTime());
      assertEquals(abortInfo.getRuleId(), listedParts.getLifecycleAbortInfo().getRuleId());

      assertThat(requests).hasSize(2);
      for (OMRequest request : requests) {
        assertEquals(assumeContext, request.getAssumeS3Context());
      }
      OzoneManagerProtocolProtos.ListMultipartUploadsRequest uploads = requests.get(0).getListMultipartUploadsRequest();
      assertEquals(expectedVolume, uploads.getVolume());
      assertEquals("bucket", uploads.getBucket());
      assertEquals("prefix/", uploads.getPrefix());
      assertEquals("previous", uploads.getKeyMarker());
      assertEquals("previous-upload", uploads.getUploadIdMarker());
      assertEquals(2, uploads.getMaxUploads());
      assertEquals(OzoneManagerVersion.S3_LIST_MULTIPART_UPLOADS_PAGINATION.isSupportedBy(version),
          uploads.getWithPagination());
      OzoneManagerProtocolProtos.MultipartUploadListPartsRequest parts =
          requests.get(1).getListMultipartUploadPartsRequest();
      assertEquals(expectedVolume, parts.getVolume());
      assertEquals("bucket", parts.getBucket());
      assertEquals("key", parts.getKey());
      assertEquals("upload-id", parts.getUploadID());
      assertEquals(3, parts.getPartNumbermarker());
      assertEquals(2, parts.getMaxParts());
      verify(client, never()).getS3VolumeContext();
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @MethodSource("multipartContextCases")
  void testAbortMultipartUploadS3Context(OzoneManagerVersion version, boolean s3Client, String volumeName)
      throws Exception {
    List<OMRequest> requests = new ArrayList<>();
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          OMResponse response = super.submitRequest(request);
          return response.toBuilder().setServiceListResponse(response.getServiceListResponse().toBuilder()
              .clearServiceInfo().addServiceInfo(om(version).getProtobuf())).build();
        }
        requests.add(request);
        return OMResponse.newBuilder().setCmdType(request.getCmdType()).setSuccess(true).setStatus(Status.OK).build();
      }
    };
    OzoneConfiguration config = new OzoneConfiguration();
    config.setBoolean(S3Auth.S3_AUTH_CHECK, s3Client);
    RpcClient client = spy(createRpcClient(transport, config));
    try {
      boolean assumeContext = volumeName == null
          && OzoneManagerVersion.S3_VOLUME_CONTEXT_RESOLUTION.isSupportedBy(version);
      if (volumeName == null && !assumeContext) {
        assertThrows(NullPointerException.class, () -> client.abortMultipartUpload(null, "bucket", "key", "upload-id"));
        assertThat(requests).isEmpty();
        verify(client, never()).getS3VolumeContext();
        return;
      }
      client.abortMultipartUpload(volumeName, "bucket", "key", "upload-id");

      assertThat(requests).hasSize(1);
      OMRequest request = requests.get(0);
      assertEquals(Type.AbortMultiPartUpload, request.getCmdType());
      assertEquals(assumeContext, request.getAssumeS3Context());
      KeyArgs args = request.getAbortMultiPartUploadRequest().getKeyArgs();
      assertEquals(assumeContext ? "s3v" : volumeName, args.getVolumeName());
      assertEquals("bucket", args.getBucketName());
      assertEquals("key", args.getKeyName());
      assertEquals("upload-id", args.getMultipartUploadID());
      verify(client, never()).getS3VolumeContext();
    } finally {
      client.close();
    }
  }

  @Test
  void testCompletedPartPositionsWithLegacyOm() throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      List<OmKeyLocationInfo> blocks = Arrays.asList(
          new OmKeyLocationInfo.Builder().setPartNumber(0).setLength(1).build(),
          new OmKeyLocationInfo.Builder().setPartNumber(2).setLength(10).build(),
          new OmKeyLocationInfo.Builder().setPartNumber(2).setLength(20).build(),
          new OmKeyLocationInfo.Builder().setPartNumber(5).setLength(40).build());
      OmKeyInfo key = new OmKeyInfo.Builder().setVolumeName("s3v").setBucketName("bucket").setKeyName("key")
          .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
          .setOmKeyLocationInfos(Collections.singletonList(new OmKeyLocationInfoGroup(0, blocks, true))).build();
      when(om.getKeyInfo(any(OmKeyArgs.class), eq(true))).thenAnswer(invocation ->
          KeyInfoWithVolumeContext.newBuilder().setKeyInfo(key.copyObject()).build());

      assertThat(client.headS3ObjectAttributes("bucket", "key").getCompletedMultipartPartSizes())
          .containsOnlyKeys(1, 2).containsEntry(1, 30L).containsEntry(2, 40L);
      assertEquals(30L, client.headS3Object("bucket", "key", 1).getDataSize());
      assertEquals(40L, client.headS3Object("bucket", "key", 2).getDataSize());
      OMException ex = assertThrows(OMException.class, () -> client.headS3Object("bucket", "key", 5));
      assertEquals(ResultCodes.INVALID_PART, ex.getResult());
    } finally {
      client.close();
    }
  }

  @Test
  void testAbortMultipartUploadValidatesArguments() throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);

      OMException invalidVolume = assertThrows(OMException.class,
          () -> client.abortMultipartUpload("invalid/volume", "bucket", "key", "upload-id"));
      assertEquals(ResultCodes.INVALID_VOLUME_NAME, invalidVolume.getResult());
      OMException invalidBucket = assertThrows(OMException.class,
          () -> client.abortMultipartUpload("volume", "invalid/bucket", "key", "upload-id"));
      assertEquals(ResultCodes.INVALID_BUCKET_NAME, invalidBucket.getResult());
      assertThrows(NullPointerException.class,
          () -> client.abortMultipartUpload("volume", "bucket", null, "upload-id"));
      assertThrows(NullPointerException.class, () -> client.abortMultipartUpload("volume", "bucket", "key", null));
      verifyNoInteractions(om);
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class,
      names = {"LIST_STATUS_REJECTS_OBS", "S3_VOLUME_CONTEXT_RESOLUTION", "S3_IF_NONE_MATCH_ETAG"})
  void testDeleteKeyWithNullVolume(OzoneManagerVersion version) throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "omVersion", version, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);

      if (OzoneManagerVersion.S3_VOLUME_CONTEXT_RESOLUTION.isSupportedBy(version)) {
        client.deleteKey(null, "bucket", "key", false, "etag");

        ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
        verify(om).deleteKey(args.capture());
        assertThat(args.getValue().getVolumeName()).isEqualTo("s3v");
        assertThat(args.getValue().getBucketName()).isEqualTo("bucket");
        assertThat(args.getValue().getKeyName()).isEqualTo("key");
        assertThat(args.getValue().isAssumeS3Context()).isTrue();
        assertThat(args.getValue().getExpectedETag()).isEqualTo("etag");
        assertThat(args.getValue().isRecursive()).isFalse();
      } else {
        assertThrows(NullPointerException.class, () -> client.deleteKey(null, "bucket", "key", false));
        verifyNoInteractions(om);
      }
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3v", "tenant-volume"})
  void testDeleteKeyPreservesExplicitVolume(String volumeName) throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);

      client.deleteKey(volumeName, "bucket", "key", true, "etag");

      ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
      verify(om).deleteKey(args.capture());
      assertThat(args.getValue().getVolumeName()).isEqualTo(volumeName);
      assertThat(args.getValue().isAssumeS3Context()).isFalse();
      assertThat(args.getValue().isRecursive()).isTrue();
      assertThat(args.getValue().getExpectedETag()).isEqualTo("etag");
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class,
      names = {"LIST_STATUS_REJECTS_OBS", "S3_VOLUME_CONTEXT_RESOLUTION", "GET_KEY_INFO_REJECTS_OBS"})
  void testObjectTaggingWithNullVolume(OzoneManagerVersion version) throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "omVersion", version, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);

      if (OzoneManagerVersion.S3_VOLUME_CONTEXT_RESOLUTION.isSupportedBy(version)) {
        client.getObjectTagging(null, "bucket", "key");
        client.deleteObjectTagging(null, "bucket", "key");

        ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
        verify(om).getObjectTagging(args.capture());
        assertThat(args.getValue().isAssumeS3Context()).isTrue();
        verify(om).deleteObjectTagging(args.capture());
        assertThat(args.getValue().isAssumeS3Context()).isTrue();
        assertThat(args.getValue().getVolumeName()).isEqualTo("s3v");
      } else {
        // An older OM would ignore assumeS3Context and look up the key in the default S3 volume.
        assertThrows(NullPointerException.class, () -> client.getObjectTagging(null, "bucket", "key"));
        assertThrows(NullPointerException.class, () -> client.deleteObjectTagging(null, "bucket", "key"));
        verifyNoInteractions(om);
      }
    } finally {
      client.close();
    }
  }

  @Test
  void testDeleteObjectTaggingPreservesExplicitVolume() throws Exception {
    RpcClient client = createRpcClient();
    try {
      OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);

      client.deleteObjectTagging("s3v", "bucket", "key");

      ArgumentCaptor<OmKeyArgs> args = ArgumentCaptor.forClass(OmKeyArgs.class);
      verify(om).deleteObjectTagging(args.capture());
      assertThat(args.getValue().getVolumeName()).isEqualTo("s3v");
      assertThat(args.getValue().isAssumeS3Context()).isFalse();
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, mode = EnumSource.Mode.EXCLUDE, names = "UNKNOWN_VERSION")
  public void testCreateKeyIfNotExistsRequiresSupportedOmVersion(OzoneManagerVersion version) throws IOException {
    checkCreateKeyIfNotExistsOmVersion(version, false);
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, mode = EnumSource.Mode.EXCLUDE, names = "UNKNOWN_VERSION")
  public void testCreateStreamKeyIfNotExistsRequiresSupportedOmVersion(OzoneManagerVersion version) throws IOException {
    checkCreateKeyIfNotExistsOmVersion(version, true);
  }

  private static void checkCreateKeyIfNotExistsOmVersion(OzoneManagerVersion version, boolean streaming)
      throws IOException {
    AtomicInteger createKeyRequests = new AtomicInteger();
    IOException requestSent = new IOException("CreateKey request sent");
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          OMResponse response = super.submitRequest(request);
          return response.toBuilder().setServiceListResponse(response.getServiceListResponse().toBuilder()
              .clearServiceInfo().addServiceInfo(om(version).getProtobuf())).build();
        }
        if (request.getCmdType() == Type.CreateKey) {
          createKeyRequests.incrementAndGet();
          assertThat(request.getCreateKeyRequest().getKeyArgs().hasExpectedDataGeneration()).isTrue();
          assertEquals(OzoneConsts.EXPECTED_GEN_CREATE_IF_ABSENT,
              request.getCreateKeyRequest().getKeyArgs().getExpectedDataGeneration());
          throw requestSent;
        }
        return super.submitRequest(request);
      }
    };
    RpcClient client = createRpcClient(transport);
    try {
      IOException error = assertThrows(IOException.class, () -> {
        if (streaming) {
          client.createStreamKeyIfNotExists("volume1", "bucket1", "key1", 0,
              RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE),
              Collections.emptyMap(), Collections.emptyMap());
        } else {
          client.createKeyIfNotExists("volume1", "bucket1", "key1", 0,
              RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE),
              Collections.emptyMap(), Collections.emptyMap());
        }
      });
      if (version.serialize() < OzoneManagerVersion.ATOMIC_CREATE_IF_NOT_EXISTS.serialize()) {
        assertEquals("OzoneManager does not support atomic key creation.", error.getMessage());
        assertEquals(0, createKeyRequests.get());
      } else {
        assertSame(requestSent, error);
        assertEquals(1, createKeyRequests.get());
      }
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, names = {
      "ATOMIC_CREATE_IF_NOT_EXISTS", "S3_BUCKET_TAGGING_API", "GET_FILE_STATUS_REJECTS_OBS", "UNKNOWN_VERSION"
  })
  public void testBucketTaggingVersionChecks(OzoneManagerVersion version) throws IOException {
    List<Type> requests = new LinkedList<>();
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) {
        OMResponse.Builder response = OMResponse.newBuilder()
            .setCmdType(request.getCmdType()).setSuccess(true).setStatus(Status.OK);
        if (request.getCmdType() == Type.ServiceList) {
          response.setServiceListResponse(ServiceListResponse.newBuilder().addServiceInfo(om(version).getProtobuf()));
        } else {
          requests.add(request.getCmdType());
        }
        return response.build();
      }
    };
    RpcClient client = createRpcClient(transport);
    try {
      List<Executable> operations = Arrays.asList(
          () -> assertThat(client.getBucketTagging("volume1", "bucket1")).isEmpty(),
          () -> client.putBucketTagging("volume1", "bucket1", Collections.singletonMap("tag", "value")),
          () -> client.deleteBucketTagging("volume1", "bucket1"));
      for (Executable operation : operations) {
        if (version == OzoneManagerVersion.ATOMIC_CREATE_IF_NOT_EXISTS) {
          IOException error = assertThrows(IOException.class, operation);
          assertThat(error).hasMessage("OzoneManager does not support S3 bucket tagging API");
        } else {
          assertDoesNotThrow(operation);
        }
      }
      if (version == OzoneManagerVersion.ATOMIC_CREATE_IF_NOT_EXISTS) {
        assertThat(requests).isEmpty();
      } else {
        assertThat(requests).containsExactly(Type.GetBucketTagging, Type.PutBucketTagging, Type.DeleteBucketTagging);
      }
    } finally {
      client.close();
    }
  }

  private enum KeyWriteOperation {
    CREATE, CREATE_IF_ABSENT, REWRITE_IF_MATCH,
    STREAM, STREAM_IF_ABSENT, STREAM_IF_MATCH,
    MULTIPART, MULTIPART_STREAM
  }

  static Stream<Arguments> derivedKeyPiggybackCases() {
    return Arrays.stream(KeyWriteOperation.values()).flatMap(operation -> Stream.of(
        Arguments.of(operation, OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS.serialize(), true, false),
        Arguments.of(operation, OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS.serialize(), false, false),
        Arguments.of(operation, OzoneManagerVersion.S3_DERIVED_KEY.serialize(), true, true),
        Arguments.of(operation, OzoneManagerVersion.S3_DERIVED_KEY.serialize(), false, false),
        Arguments.of(operation, OzoneManagerVersion.ZDU.serialize(), true, true),
        Arguments.of(operation, OzoneManagerVersion.ZDU.serialize(), false, false),
        Arguments.of(operation, OzoneManagerVersion.SOFTWARE_VERSION.serialize() + 1, true, true),
        Arguments.of(operation, OzoneManagerVersion.SOFTWARE_VERSION.serialize() + 1, false, false)));
  }

  @ParameterizedTest
  @MethodSource("derivedKeyPiggybackCases")
  void testDerivedKeyPiggybackVersionGate(KeyWriteOperation operation, int omVersion,
      boolean requested, boolean expected) throws IOException {
    AtomicReference<CreateKeyRequest> captured = new AtomicReference<>();
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          return super.submitRequest(request).toBuilder()
              .setServiceListResponse(ServiceListResponse.newBuilder()
                  .addServiceInfo(OzoneManagerProtocolProtos.ServiceInfo.newBuilder()
                      .setNodeType(HddsProtos.NodeType.OM).setHostname("new-om")
                      .setOMVersion(OzoneManagerVersion.SOFTWARE_VERSION.serialize()))
                  .addServiceInfo(OzoneManagerProtocolProtos.ServiceInfo.newBuilder()
                      .setNodeType(HddsProtos.NodeType.OM).setHostname("other-om").setOMVersion(omVersion)))
              .build();
        }
        if (request.getCmdType() == Type.CreateKey) {
          captured.set(request.getCreateKeyRequest());
          throw new IOException("Captured CreateKey request");
        }
        return super.submitRequest(request);
      }
    };
    RpcClient client = createRpcClient(transport);
    try {
      ReplicationConfig replication = RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE);
      IOException error = assertThrows(IOException.class, () -> {
        switch (operation) {
        case CREATE:
          client.createKey("volume", "bucket", "key", 0, replication, Collections.emptyMap(), Collections.emptyMap(),
              requested);
          break;
        case CREATE_IF_ABSENT:
          client.createKeyIfNotExists("volume", "bucket", "key", 0, replication, Collections.emptyMap(),
              Collections.emptyMap(), requested);
          break;
        case REWRITE_IF_MATCH:
          client.rewriteKeyIfMatch("volume", "bucket", "key", 0, "etag", replication, Collections.emptyMap(),
              Collections.emptyMap(), requested);
          break;
        case STREAM:
          client.createStreamKey("volume", "bucket", "key", 0, replication, Collections.emptyMap(),
              Collections.emptyMap(), requested);
          break;
        case STREAM_IF_ABSENT:
          client.createStreamKeyIfNotExists("volume", "bucket", "key", 0, replication, Collections.emptyMap(),
              Collections.emptyMap(), requested);
          break;
        case STREAM_IF_MATCH:
          client.rewriteStreamKeyIfMatch("volume", "bucket", "key", 0, "etag", replication, Collections.emptyMap(),
              Collections.emptyMap(), requested);
          break;
        case MULTIPART:
          client.createMultipartKey("volume", "bucket", "key", 0, 1, "upload", requested);
          break;
        case MULTIPART_STREAM:
          client.createMultipartStreamKey("volume", "bucket", "key", 0, 1, "upload", requested);
          break;
        default:
          throw new IllegalArgumentException("Unexpected operation: " + operation);
        }
      });
      assertThat(error).hasMessage("Captured CreateKey request");
      assertThat(captured.get()).isNotNull();
      assertThat(captured.get().getDerivedKeyPiggyBacking()).isEqualTo(expected);
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, mode = EnumSource.Mode.EXCLUDE, names = "UNKNOWN_VERSION")
  public void testIfNoneMatchETagReachesOMOrRejectsOldVersion(OzoneManagerVersion version) throws IOException {
    List<KeyArgs> requests = new ArrayList<>();
    OmTransport transport = new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          return OMResponse.newBuilder().setCmdType(Type.ServiceList)
              .setStatus(org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK)
              .setSuccess(true).setServiceListResponse(ServiceListResponse.newBuilder().addServiceInfo(
                  new ServiceInfo.Builder().setNodeType(HddsProtos.NodeType.OM).setHostname("localhost")
                      .setOmVersion(version).build().getProtobuf())).build();
        }
        if (request.getCmdType() == Type.CreateKey) {
          requests.add(request.getCreateKeyRequest().getKeyArgs());
          throw new IOException("captured");
        }
        if (request.getCmdType() == Type.CompleteMultiPartUpload) {
          requests.add(request.getCompleteMultiPartUploadRequest().getKeyArgs());
          throw new IOException("captured");
        }
        return super.submitRequest(request);
      }
    };
    RpcClient client = createRpcClient(transport);
    try {
      RatisReplicationConfig replication = RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE);
      IOException putError = assertThrows(IOException.class, () -> client.createKeyIfNoneMatch("vol", "bucket", "key",
          1L, "excluded-etag", replication, Collections.emptyMap(), Collections.emptyMap(), false));
      IOException streamError = assertThrows(IOException.class, () -> client.createStreamKeyIfNoneMatch("vol", "bucket",
          "key", 1L, "excluded-etag", replication, Collections.emptyMap(), Collections.emptyMap(), false));
      IOException completeError = assertThrows(IOException.class, () -> client.completeMultipartUpload("vol", "bucket",
          "key", "upload-id", Collections.singletonMap(1, "part-etag"), null, null, "excluded-etag"));
      if (OzoneManagerVersion.S3_IF_NONE_MATCH_ETAG.isSupportedBy(version)) {
        assertEquals("captured", putError.getMessage());
        assertEquals("captured", streamError.getMessage());
        assertEquals("captured", completeError.getMessage());
        assertThat(requests).hasSize(3).allSatisfy(args -> assertEquals("excluded-etag", args.getExcludedETag()));
      } else {
        assertThat(requests).isEmpty();
        assertThat(putError.getMessage()).contains("does not support If-None-Match");
        assertThat(streamError.getMessage()).contains("does not support If-None-Match");
        assertThat(completeError.getMessage()).contains("does not support If-None-Match");
      }
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, names = {"S3_DERIVED_KEY", "CONDITIONAL_DELETE"})
  public void testConditionalDeleteOmVersion(OzoneManagerVersion version) throws IOException {
    List<OMRequest> requests = new ArrayList<>();
    RpcClient client = createConditionalRequestClient(requests, version);
    try {
      for (String etag : Arrays.asList(null, "etag")) {
        requests.clear();
        IOException error = assertThrows(IOException.class,
            () -> client.deleteKey("vol", "bucket", "key", false, etag));
        if (etag == null || OzoneManagerVersion.CONDITIONAL_DELETE.isSupportedBy(version)) {
          assertThat(error).hasMessage("request sent");
          assertThat(requests).hasSize(1);
          KeyArgs args = requests.get(0).getDeleteKeyRequest().getKeyArgs();
          assertThat(args.hasExpectedETag()).isEqualTo(etag != null);
          if (etag != null) {
            assertThat(args.getExpectedETag()).isEqualTo(etag);
          }
        } else {
          assertThat(error).hasMessage("OzoneManager does not support conditional key deletion.");
          assertThat(requests).isEmpty();
        }
      }
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class, names = {"CONDITIONAL_DELETE", "CONDITIONAL_DELETE_KEYS"})
  void testDuplicateDeleteErrorsAcrossOmVersions(OzoneManagerVersion version) throws IOException {
    boolean indexed = version == OzoneManagerVersion.CONDITIONAL_DELETE_KEYS;
    VersionedOmTransport transport = new VersionedOmTransport();
    transport.version = version;
    transport.deleteError = DeleteKeyError.newBuilder().setKey("dup").setErrorCode("ACCESS_DENIED");
    if (indexed) {
      transport.deleteError.setIndex(2);
    }
    RpcClient client = createRpcClient(transport);
    try {
      List<String> names = Arrays.asList("dup", "other", "dup");
      assertThat(client.deleteKeys("vol", "bucket", names, true)).containsOnlyKeys("dup");
      OmKeyEntry dup = new OmKeyEntry("dup", null);
      List<OmKeyEntry> entries = Arrays.asList(dup, new OmKeyEntry("other", null), dup);
      if (!indexed) {
        OMException ex = assertThrows(OMException.class, () -> client.deleteKeyEntries("vol", "bucket", entries, true));
        assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, ex.getResult());
        return;
      }
      assertThat(client.deleteKeyEntries("vol", "bucket", entries, true)).containsOnlyKeys(2);
      transport.deleteError.clearIndex();
      assertThatThrownBy(() -> client.deleteKeyEntries("vol", "bucket", entries, true))
          .isInstanceOf(IOException.class).hasMessageContaining("Invalid DeleteKeys error index");
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"ATOMIC_CREATE_IF_NOT_EXISTS, false", "CONDITIONAL_DELETE, false", "CONDITIONAL_DELETE_KEYS, true",
      "ZDU, true"})
  void testDeleteKeyEntriesOmVersion(OzoneManagerVersion version, boolean supportsEntries) throws IOException {
    List<OMRequest> requests = new ArrayList<>();
    List<String> keys = Arrays.asList("first", "second", "third");
    List<OmKeyEntry> entries = Arrays.asList(
        new OmKeyEntry("first", "etag"),
        new OmKeyEntry("second", null),
        new OmKeyEntry("third", "*"));
    RpcClient client = createConditionalRequestClient(requests, version);
    try {
      assertThrows(IOException.class, () -> client.deleteKeys("vol", "bucket", keys, true));
      assertThat(requests).hasSize(1);
      DeleteKeyArgsOrBuilder plain = requests.get(0).getDeleteKeysRequest().getDeleteKeys();
      if (supportsEntries) {
        assertThat(plain.getKeysList()).isEmpty();
        assertThat(plain.getEntriesList()).extracting(KeyEntry::getKey).containsExactlyElementsOf(keys);
        assertThat(plain.getEntriesList()).noneMatch(KeyEntry::hasExpectedETag);
      } else {
        assertEquals(keys, plain.getKeysList());
        assertThat(plain.getEntriesList()).isEmpty();
      }
      requests.clear();

      IOException error = assertThrows(IOException.class,
          () -> client.deleteKeyEntries("vol", "bucket", entries, true));
      if (!supportsEntries) {
        assertThat(error).hasMessageContaining("does not support conditional batch deletion");
        OMException unsupported = assertThrows(OMException.class,
            () -> client.deleteKeyEntries(null, null, null, true));
        assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION, unsupported.getResult());
        assertThat(requests).isEmpty();
        return;
      }
      assertThat(error).hasMessage("request sent");
      assertThat(requests).hasSize(1);
      DeleteKeyArgsOrBuilder args = requests.get(0).getDeleteKeysRequest().getDeleteKeys();
      assertThat(args.getKeysList()).isEmpty();
      assertThat(args.getEntriesList()).extracting(KeyEntry::getKey).containsExactlyElementsOf(keys);
      assertEquals("etag", args.getEntries(0).getExpectedETag());
      assertFalse(args.getEntries(1).hasExpectedETag());
      assertEquals("*", args.getEntries(2).getExpectedETag());
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @EnumSource(value = OzoneManagerVersion.class,
      names = {"S3_LIST_MULTIPART_UPLOADS_PAGINATION", "ATOMIC_CREATE_IF_NOT_EXISTS"})
  public void testConditionalCompleteMpuOmVersion(OzoneManagerVersion version) throws IOException {
    List<OMRequest> requests = new ArrayList<>();
    RpcClient client = createConditionalRequestClient(requests, version);
    try {
      for (Long generation : Arrays.asList(null, 0L)) {
        for (String etag : Arrays.asList(null, "etag")) {
          requests.clear();
          IOException error = assertThrows(IOException.class, () -> client.completeMultipartUpload(
              "vol", "bucket", "key", "upload", Collections.emptyMap(), generation, etag));
          if ((generation == null && etag == null)
              || OzoneManagerVersion.ATOMIC_CREATE_IF_NOT_EXISTS.isSupportedBy(version)) {
            assertThat(error).hasMessage("request sent");
            assertThat(requests).hasSize(1);
            KeyArgs args = requests.get(0).getCompleteMultiPartUploadRequest().getKeyArgs();
            assertThat(args.hasExpectedETag()).isEqualTo(etag != null);
            assertThat(args.hasExpectedDataGeneration()).isEqualTo(generation != null);
            if (etag != null) {
              assertThat(args.getExpectedETag()).isEqualTo(etag);
            }
            if (generation != null) {
              assertThat(args.getExpectedDataGeneration()).isEqualTo(generation);
            }
          } else {
            assertThat(error).hasMessage("OzoneManager does not support conditional multipart upload completion.");
            assertThat(requests).isEmpty();
          }
        }
      }
    } finally {
      client.close();
    }
  }

  private static RpcClient createConditionalRequestClient(List<OMRequest> requests, OzoneManagerVersion version)
      throws IOException {
    return createRpcClient(new MockOmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest request) throws IOException {
        if (request.getCmdType() == Type.ServiceList) {
          return OMResponse.newBuilder().setCmdType(Type.ServiceList).setStatus(Status.OK).setSuccess(true)
              .setServiceListResponse(ServiceListResponse.newBuilder().addServiceInfo(om(version).getProtobuf()))
              .build();
        }
        if (request.getCmdType() == Type.DeleteKey || request.getCmdType() == Type.DeleteKeys ||
            request.getCmdType() == Type.CompleteMultiPartUpload) {
          requests.add(request);
          throw new IOException("request sent");
        }
        return super.submitRequest(request);
      }
    });
  }

  private static ServiceInfo om(OzoneManagerVersion version) {
    return new ServiceInfo.Builder()
        .setNodeType(HddsProtos.NodeType.OM)
        .setHostname("localhost")
        .setOmVersion(version)
        .build();
  }

  private static ServiceInfoEx serviceInfoEx(ServiceInfo... serviceInfos) {
    return new ServiceInfoEx(Arrays.asList(serviceInfos), null, null);
  }

  private static RpcClient createRpcClient() throws IOException {
    return createRpcClient(new MockOmTransport());
  }

  private static RpcClient createRpcClient(OmTransport transport) throws IOException {
    return createRpcClient(transport, new OzoneConfiguration());
  }

  private static long omVersionRefreshInterval() {
    return new OzoneConfiguration().getTimeDuration(
        OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL, OZONE_CLIENT_OM_VERSION_REFRESH_INTERVAL_DEFAULT,
        TimeUnit.MILLISECONDS);
  }

  private static RpcClient createRpcClient(OmTransport transport, OzoneConfiguration config) throws IOException {
    return createRpcClient(transport, config, new MonotonicClock());
  }

  private static RpcClient createRpcClient(OmTransport transport, OzoneConfiguration config, Clock clock)
      throws IOException {
    return new RpcClient(config, null, clock) {
      @Override
      protected OmTransport createOmTransport(String omServiceId) {
        return transport;
      }

      @Override
      protected XceiverClientFactory createXceiverClientFactory(
          ServiceInfoEx serviceInfo) {
        return new MockXceiverClientFactory();
      }
    };
  }

  /**
   * A task wrapped by withSubmitterContext sees the submitting thread's values of every given thread-local, or none
   * where it has none, and the running thread's own values are restored afterwards, also when the task throws.
   */
  @Test
  public void testWithSubmitterContextPropagatesAndRestores() {
    ThreadLocal<S3Auth> auth = new ThreadLocal<>();
    ThreadLocal<String> hint = new ThreadLocal<>();
    List<ThreadLocal<?>> context = Arrays.asList(auth, hint);
    S3Auth submitterAuth = new S3Auth("stringToSign", "signature", "submitter", "submitterUser");
    S3Auth workerAuth = new S3Auth("stringToSign", "signature", "worker", "workerUser");
    List<List<Object>> seen = new LinkedList<>();
    Runnable observe = () -> seen.add(Arrays.asList(auth.get(), hint.get()));

    auth.set(submitterAuth);
    hint.set("submitterHint");
    Runnable withSubmitter = RpcClient.withSubmitterContext(observe, context);
    hint.remove();
    Runnable withAuthOnly = RpcClient.withSubmitterContext(observe, context);
    auth.remove();
    Runnable withNothing = RpcClient.withSubmitterContext(observe, context);

    // the running thread (a pool worker) holds different values
    auth.set(workerAuth);
    hint.set("workerHint");
    for (Runnable task : Arrays.asList(withSubmitter, withAuthOnly, withNothing)) {
      task.run();
      assertSame(workerAuth, auth.get());
      assertEquals("workerHint", hint.get());
    }
    assertEquals(Arrays.asList(Arrays.asList(submitterAuth, "submitterHint"), Arrays.asList(submitterAuth, null),
        Arrays.asList(null, null)), seen);

    // a running thread without values is left without them
    auth.remove();
    hint.remove();
    withSubmitter.run();
    assertNull(auth.get());
    assertNull(hint.get());

    auth.set(workerAuth);
    hint.set("workerHint");
    Runnable failing = RpcClient.withSubmitterContext(() -> {
      throw new IllegalStateException("task failed");
    }, context);
    assertThrows(IllegalStateException.class, failing::run);
    assertSame(workerAuth, auth.get());
    assertEquals("workerHint", hint.get());
  }

  @Test
  void testGetKeyInfoRetryRestoresCapturedS3Action() throws Exception {
    final RpcClient client = createRpcClient();
    final OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName("key")
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .build();
    final AtomicReference<String> actionSeenByOm = new AtomicReference<>();
    final ThreadLocal<S3Auth> threadLocalS3Auth = mockS3AuthThreadLocal(om);
    final S3Auth s3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    s3Auth.setS3Action("GetObject");
    try {
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      doAnswer(invocation -> {
        actionSeenByOm.set(threadLocalS3Auth.get().getS3Action());
        return keyInfo;
      }).when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      client.setThreadLocalS3Auth(s3Auth);

      final CheckedFunction<OmKeyInfo, OmKeyInfo, IOException> retryFunction = client.getKeyInfoRetryFunction(false);
      s3Auth.setS3Action("PutObject");
      retryFunction.apply(keyInfo);

      assertEquals("GetObject", actionSeenByOm.get());
      assertSame(s3Auth, threadLocalS3Auth.get());
      assertEquals("PutObject", s3Auth.getS3Action());

      doThrow(new IOException("refresh failed"))
          .when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      assertThrows(IOException.class, () -> retryFunction.apply(keyInfo));
      assertSame(s3Auth, threadLocalS3Auth.get());
      assertEquals("PutObject", s3Auth.getS3Action());
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  @Test
  void testGetKeyReadRefreshUsesCapturedS3Action() throws Exception {
    final RpcClient client = createRpcClient();
    final OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
    final BlockID blockID = new BlockID(1, 1);
    final OmKeyLocationInfo blockLocation = new OmKeyLocationInfo.Builder()
        .setBlockID(blockID)
        .setLength(1)
        .build();
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName("key")
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .addOmKeyLocationInfoGroup(new OmKeyLocationInfoGroup(0, Collections.singletonList(blockLocation)))
        .build();
    final List<String> actionsSeenByOm = new ArrayList<>();
    final ThreadLocal<S3Auth> threadLocalS3Auth = mockS3AuthThreadLocal(om);
    final S3Auth s3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    s3Auth.setS3Action("GetObject");
    final AtomicReference<Function<BlockID, BlockLocationInfo>> blockRefreshFunction = new AtomicReference<>();
    final AtomicReference<BlockLocationInfo> refreshedLocation = new AtomicReference<>();
    final BlockExtendedInputStream blockInputStream = mock(BlockExtendedInputStream.class);
    when(blockInputStream.getLength()).thenReturn(1L);
    when(blockInputStream.getRemaining()).thenReturn(1L);
    // Simulate the block stream requesting refreshed locations during a retry.
    doAnswer(invocation -> {
      refreshedLocation.set(blockRefreshFunction.get().apply(blockID));
      final byte[] bytes = invocation.getArgument(0);
      final int offset = invocation.getArgument(1);
      bytes[offset] = 1;
      return 1;
    }).when(blockInputStream).read(ArgumentMatchers.any(byte[].class),
        ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt());
    final BlockInputStreamFactory blockInputStreamFactory =
        (replicationConfig, blockInfo, pipeline, token, xceiverFactory, refreshFunction, config) -> {
          blockRefreshFunction.set(refreshFunction);
          return blockInputStream;
        };

    try {
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      FieldUtils.writeField(client, "blockInputStreamFactory", blockInputStreamFactory, true);
      doAnswer(invocation -> {
        actionsSeenByOm.add(threadLocalS3Auth.get().getS3Action());
        return keyInfo;
      }).when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      client.setThreadLocalS3Auth(s3Auth);

      try (OzoneInputStream inputStream = client.getKey("volume", "bucket", "key")) {
        s3Auth.setS3Action("PutObject");
        assertEquals(1, inputStream.read());
      }

      assertThat(actionsSeenByOm).containsExactly("GetObject", "GetObject");
      assertSame(blockLocation, refreshedLocation.get());
      assertEquals("PutObject", s3Auth.getS3Action());
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  @Test
  void testGetKeyInfoRetryWithoutCapturedS3AuthLeavesCurrentActionUntouched() throws Exception {
    final RpcClient client = createRpcClient();
    final OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName("key")
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .build();
    final AtomicReference<String> actionSeenByOm = new AtomicReference<>();
    final ThreadLocal<S3Auth> threadLocalS3Auth = mockS3AuthThreadLocal(om);
    final S3Auth s3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    s3Auth.setS3Action("PutObject");
    try {
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      doAnswer(invocation -> {
        actionSeenByOm.set(threadLocalS3Auth.get().getS3Action());
        return keyInfo;
      }).when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));

      final CheckedFunction<OmKeyInfo, OmKeyInfo, IOException> retryFunction = client.getKeyInfoRetryFunction(false);
      client.setThreadLocalS3Auth(s3Auth);
      assertSame(keyInfo, retryFunction.apply(keyInfo));

      verify(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      assertEquals("PutObject", actionSeenByOm.get());
      assertSame(s3Auth, threadLocalS3Auth.get());
      assertEquals("PutObject", s3Auth.getS3Action());
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  @Test
  void testGetKeyInfoRetryWithoutCurrentS3AuthMakesPlainCall() throws Exception {
    final RpcClient client = createRpcClient();
    final OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName("key")
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .build();
    final AtomicReference<S3Auth> authSeenByOm = new AtomicReference<>();
    final ThreadLocal<S3Auth> threadLocalS3Auth = mockS3AuthThreadLocal(om);
    final S3Auth s3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    s3Auth.setS3Action("GetObject");
    try {
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      doAnswer(invocation -> {
        authSeenByOm.set(threadLocalS3Auth.get());
        return keyInfo;
      }).when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      client.setThreadLocalS3Auth(s3Auth);

      final CheckedFunction<OmKeyInfo, OmKeyInfo, IOException> retryFunction = client.getKeyInfoRetryFunction(false);
      client.clearThreadLocalS3Auth();
      assertSame(keyInfo, retryFunction.apply(keyInfo));

      verify(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      assertNull(authSeenByOm.get());
      assertEquals("GetObject", s3Auth.getS3Action());
    } finally {
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  @Test
  void testConcurrentGetKeyInfoRetriesUsePerThreadS3AuthCopies() throws Exception {
    final RpcClient client = createRpcClient();
    final OzoneManagerClientProtocol om = mock(OzoneManagerClientProtocol.class);
    final ThreadLocal<S3Auth> threadLocalS3Auth = mockS3AuthThreadLocal(om);
    final OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("volume")
        .setBucketName("bucket")
        .setKeyName("key")
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.ONE))
        .build();
    final List<String> actionsSeenByOm = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch retriesEnteredOm = new CountDownLatch(2);
    final CountDownLatch releaseOmRequests = new CountDownLatch(1);
    final S3Auth sharedS3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    sharedS3Auth.setS3Action("GetObject");
    final ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
      FieldUtils.writeField(client, "omVersion", OzoneManagerVersion.DEFAULT_VERSION, true);
      FieldUtils.writeField(client, "ozoneManagerClient", om, true);
      doAnswer(invocation -> {
        actionsSeenByOm.add(threadLocalS3Auth.get().getS3Action());
        retriesEnteredOm.countDown();
        if (!releaseOmRequests.await(10, TimeUnit.SECONDS)) {
          throw new IOException("Timed out waiting to release OM retry requests");
        }
        return keyInfo;
      }).when(om).lookupKey(ArgumentMatchers.any(OmKeyArgs.class));
      doAnswer(invocation -> {
        actionsSeenByOm.add(threadLocalS3Auth.get().getS3Action());
        return new S3VolumeContext(null, "user");
      }).when(om).getS3VolumeContext();
      client.setThreadLocalS3Auth(sharedS3Auth);

      final CheckedFunction<OmKeyInfo, OmKeyInfo, IOException> getObjectRetry = client.getKeyInfoRetryFunction(false);
      sharedS3Auth.setS3Action("PutObject");

      final Future<?> firstGetObjectRetry = executor.submit(() -> {
        client.setThreadLocalS3Auth(sharedS3Auth);
        try {
          getObjectRetry.apply(keyInfo);
          assertSame(sharedS3Auth, threadLocalS3Auth.get());
          return null;
        } finally {
          client.clearThreadLocalS3Auth();
        }
      });
      final Future<?> secondGetObjectRetry = executor.submit(() -> {
        client.setThreadLocalS3Auth(sharedS3Auth);
        try {
          getObjectRetry.apply(keyInfo);
          assertSame(sharedS3Auth, threadLocalS3Auth.get());
          return null;
        } finally {
          client.clearThreadLocalS3Auth();
        }
      });
      assertTrue(retriesEnteredOm.await(10, TimeUnit.SECONDS));
      client.getS3VolumeContext();
      assertThat(actionsSeenByOm).containsExactly("GetObject", "GetObject", "PutObject");
      assertEquals("PutObject", sharedS3Auth.getS3Action());
      releaseOmRequests.countDown();
      firstGetObjectRetry.get(10, TimeUnit.SECONDS);
      secondGetObjectRetry.get(10, TimeUnit.SECONDS);
      assertSame(sharedS3Auth, threadLocalS3Auth.get());
      assertEquals("PutObject", sharedS3Auth.getS3Action());
    } finally {
      releaseOmRequests.countDown();
      executor.shutdownNow();
      client.clearThreadLocalS3Auth();
      client.close();
    }
  }

  private static ThreadLocal<S3Auth> mockS3AuthThreadLocal(OzoneManagerClientProtocol om) {
    final ThreadLocal<S3Auth> threadLocalS3Auth = new ThreadLocal<>();
    doAnswer(invocation -> {
      threadLocalS3Auth.set(invocation.getArgument(0));
      return null;
    }).when(om).setThreadLocalS3Auth(ArgumentMatchers.any());
    doAnswer(invocation -> threadLocalS3Auth.get()).when(om).getThreadLocalS3Auth();
    doAnswer(invocation -> {
      threadLocalS3Auth.remove();
      return null;
    }).when(om).clearThreadLocalS3Auth();
    doAnswer(invocation -> threadLocalS3Auth).when(om).getS3CredentialsProvider();
    return threadLocalS3Auth;
  }
}
