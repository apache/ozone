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

import static org.apache.hadoop.ozone.ClientVersion.CURRENT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SERVICE_IDS_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for GrpcOmTransport client.
 */
public class TestS3GrpcOmTransport {
  private final GrpcTestServers grpcServers = new GrpcTestServers();
  private final List<Integer> channelFactoryPorts = new ArrayList<>();

  private static final String LEADER_OM_NODE_ID = "TestOM";
  private static final int BASE_PORT = 19880;

  private final OMResponse omResponse = OMResponse.newBuilder()
      .setSuccess(true)
      .setStatus(org.apache.hadoop.ozone.protocol
          .proto.OzoneManagerProtocolProtos.Status.OK)
      .setLeaderOMNodeId(LEADER_OM_NODE_ID)
      .setCmdType(Type.AllocateBlock)
      .build();

  private final AtomicInteger serverRequestCount = new AtomicInteger();

  private OzoneConfiguration conf;

  private String omServiceId;
  private UserGroupInformation ugi;

  private final ServerCalls.UnaryMethod<OMRequest, OMResponse> serviceImpl = (request, responseObserver) -> {
    serverRequestCount.incrementAndGet();
    responseObserver.onNext(omResponse);
    responseObserver.onCompleted();
  };

  private GrpcOmTransport client;

  @BeforeEach
  public void setUp() throws Exception {
    omServiceId = "";
    conf = new OzoneConfiguration();
    ugi = UserGroupInformation.getCurrentUser();
  }

  @AfterEach
  public void tearDown() throws IOException, InterruptedException {
    try {
      if (client != null) {
        client.close();
      }
    } finally {
      grpcServers.close();
    }
  }

  private GrpcOmTransport createRealClient() throws IOException {
    configureHaOmService("om0");
    conf.setInt(ConfUtils.addKeySuffixes(OZONE_OM_GRPC_PORT_KEY, omServiceId, "om0"), grpcServers.start(serviceImpl));
    return new GrpcOmTransport(conf, ugi, omServiceId);
  }

  @Test
  public void testSubmitRequestToServer() throws Exception {
    ServiceListRequest req = ServiceListRequest.newBuilder().build();

    final OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setServiceListRequest(req)
        .build();

    client = createRealClient();

    final OMResponse resp = client.submitRequest(omRequest);
    assertEquals(resp.getStatus(), org.apache.hadoop.ozone.protocol
        .proto.OzoneManagerProtocolProtos.Status.OK);
    assertEquals(resp.getLeaderOMNodeId(), LEADER_OM_NODE_ID);
  }

  @Test
  public void testGrpcFailoverProxy() throws Exception {
    configureHaOmService("om0", "om1");
    AtomicInteger firstCount = new AtomicInteger();
    AtomicInteger leaderCount = new AtomicInteger();
    client = createClient(
        createNotLeaderNodeChannel(firstCount, new OMNotLeaderException(RaftPeerId.valueOf("om0"))),
        createNodeChannel("om1", leaderCount, new AtomicReference<>()));
    setInitialLeader("om0");

    OMResponse response = client.submitRequest(arbitraryOmRequest());

    assertEquals(org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK, response.getStatus());
    assertEquals("om1", response.getLeaderOMNodeId());
    assertEquals(1, firstCount.get());
    assertEquals(1, leaderCount.get());
  }

  @Test
  public void testGrpcFailoverProxyExhaustRetry() throws Exception {
    configureHaOmService("om0");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 0);
    AtomicInteger requestCount = new AtomicInteger();
    client = createClient(
        createNotLeaderNodeChannel(requestCount, new OMNotLeaderException(RaftPeerId.valueOf("om0"))));

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(OMException.ResultCodes.INTERNAL_ERROR, e.getResult());
    assertEquals(1, requestCount.get());
  }

  @Test
  public void testUnavailableOmGivesTimeout() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 1);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);

    AtomicInteger om0Count = new AtomicInteger();
    AtomicInteger om1Count = new AtomicInteger();
    client = createClient(
        createFailingNodeChannel(om0Count, Status.UNAVAILABLE.asRuntimeException()),
        createFailingNodeChannel(om1Count, Status.UNAVAILABLE.asRuntimeException()));

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(OMException.ResultCodes.TIMEOUT, e.getResult());
    assertEquals(1, om0Count.get());
    assertEquals(1, om1Count.get());
  }

  @Test
  public void testInterruptedRetryWait() throws Exception {
    configureHaOmService("om0");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 2);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10000);
    AtomicInteger requestCount = new AtomicInteger();
    client = createClient(createClientSideFailingChannel(requestCount, Status.UNAVAILABLE));

    FutureTask<Boolean> request = new FutureTask<>(() -> {
      assertThrows(InterruptedIOException.class, () -> client.submitRequest(arbitraryOmRequest()));
      return Thread.currentThread().isInterrupted();
    });
    Thread caller = new Thread(request);
    caller.start();
    try {
      GenericTestUtils.waitFor(
          () -> requestCount.get() > 0 && caller.getState() == Thread.State.TIMED_WAITING, 10, 5000);
    } finally {
      caller.interrupt();
    }
    assertTrue(request.get(5, TimeUnit.SECONDS), "Retry interruption should preserve the interrupt flag");
    assertEquals(1, requestCount.get());
  }

  @Test
  public void testSslHandshakeFailureIsNotRetried() throws Exception {
    configureHaOmService("om0", "om1");

    AtomicInteger requestCount = new AtomicInteger();
    Status failure = Status.UNAVAILABLE.withCause(new SSLHandshakeException("test"));
    client = createClient(
        createClientSideFailingChannel(requestCount, failure),
        createClientSideFailingChannel(requestCount, failure));

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(OMException.ResultCodes.SSL_CONNECTION_FAILURE, e.getResult());
    assertEquals(1, requestCount.get());
  }

  @Test
  public void testGrpcFailoverProxyCalculatesFailoverCountPerRequest() throws Exception {
    final int maxFailoverAttempts = 2;
    configureHaOmService("om0");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, maxFailoverAttempts);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 50);
    AtomicInteger requestCount = new AtomicInteger();
    // Exhaust the first request's retries, then fail once more before succeeding on the second request.
    client = createClient(createChannel(request -> {
      if (requestCount.incrementAndGet() <= maxFailoverAttempts + 2) {
        throw OMGrpcError.toStatusRuntimeException(new OMNotLeaderException(RaftPeerId.valueOf("om0")));
      }
      return newSuccessResponse("om0", request);
    }));

    assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(maxFailoverAttempts + 1, requestCount.get());

    client.submitRequest(arbitraryOmRequest());
    assertEquals(maxFailoverAttempts + 3, requestCount.get());
  }

  @Test
  public void testGrpcFailoverExceedMaxMesgLen() throws Exception {
    ServiceListRequest req = ServiceListRequest.newBuilder().build();

    final OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setServiceListRequest(req)
        .build();

    conf.setInt(OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH, 1);
    client = createRealClient();

    OMException failure = assertThrows(OMException.class, () -> client.submitRequest(omRequest));
    assertEquals(OMException.ResultCodes.INTERNAL_ERROR, failure.getResult());
    StatusRuntimeException cause = assertInstanceOf(StatusRuntimeException.class, failure.getCause());
    assertEquals(Status.Code.RESOURCE_EXHAUSTED, cause.getStatus().getCode());
    assertEquals(1, serverRequestCount.get());
  }

  @Test
  public void testNotLeaderExceptionGoesToSuggestedLeader() throws Exception {
    List<String> configured = Arrays.asList("om0", "om1", "om2");
    configureHaOmService(configured.toArray(new String[0]));
    Channel[] channels = new Channel[configured.size()];
    client = createClient(channels);

    // The provider shuffles the OMs. Skip the next round-robin candidate when suggesting a leader.
    List<String> order = new ArrayList<>(client.getOmFailoverProxyProvider().getOMProxyMap().getNodeIds());
    String initial = order.get(0);
    String suggestedLeader = order.get(2);
    setInitialLeader(initial);

    int initialIndex = configured.indexOf(initial);
    int leaderIndex = configured.indexOf(suggestedLeader);
    AtomicInteger initialCount = new AtomicInteger();
    AtomicInteger skippedCount = new AtomicInteger();
    AtomicInteger leaderRequestCount = new AtomicInteger();
    OMNotLeaderException notLeaderException =
        new OMNotLeaderException(RaftPeerId.valueOf(initial), RaftPeerId.valueOf(suggestedLeader), null);
    channels[initialIndex] = createNotLeaderNodeChannel(initialCount, notLeaderException);
    channels[configured.indexOf(order.get(1))] = createNotLeaderNodeChannel(skippedCount, notLeaderException);
    channels[leaderIndex] = createNodeChannel(suggestedLeader, leaderRequestCount, new AtomicReference<>());
    assertTrue(channelFactoryPorts.isEmpty());

    OMResponse response = client.submitRequest(arbitraryOmRequest());

    assertEquals(Arrays.asList(BASE_PORT + initialIndex, BASE_PORT + leaderIndex), channelFactoryPorts);
    assertEquals(suggestedLeader, response.getLeaderOMNodeId());
    assertEquals(1, initialCount.get());
    assertEquals(0, skippedCount.get());
    assertEquals(1, leaderRequestCount.get());
  }

  @Test
  public void testFollowerReadDoesNotFailoverFromKnownLeader() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, leaderRequest),
        createNodeChannel("om1", followerRequestCount, new AtomicReference<>()));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om0");

    OMRequest request = OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build();

    client.submitRequest(request);

    assertEquals(1, leaderRequestCount.get());
    assertEquals(0, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.LINEARIZABLE_ALLOW_FOLLOWER,
        leaderRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testFollowerReadDoesNotRouteWriteRequestToFollower() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, leaderRequest),
        createNodeChannel("om1", followerRequestCount, new AtomicReference<>()));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om1");

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.CreateVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build());

    assertEquals(1, leaderRequestCount.get());
    assertEquals(0, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.DEFAULT,
        leaderRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testFollowerReadKeepsExistingConsistencyHint() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> followerRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", new AtomicInteger(), new AtomicReference<>()),
        createNodeChannel("om1", followerRequestCount, followerRequest));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om1");

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setReadConsistencyHint(ReadConsistencyHint.newBuilder()
            .setReadConsistency(ReadConsistencyProto.LOCAL_LEASE)
            .build())
        .build());

    assertEquals(1, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.LOCAL_LEASE,
        followerRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testLeaderOnlyReadOverridesDefaultFollowerRead() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, leaderRequest),
        createNodeChannel("om1", followerRequestCount, new AtomicReference<>()));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om1");

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setS3Authentication(S3Authentication.newBuilder()
            .setAccessId("access-id")
            .setSignature("signature")
            .setStringToSign("string-to-sign"))
        .setReadConsistencyHint(ReadConsistencyHint.newBuilder()
            .setReadConsistency(ReadConsistencyProto.LINEARIZABLE_LEADER_ONLY))
        .build());

    assertEquals(1, leaderRequestCount.get());
    assertEquals(0, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.LINEARIZABLE_LEADER_ONLY,
        leaderRequest.get().getReadConsistencyHint().getReadConsistency());

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setReadConsistencyHint(ReadConsistencyHint.newBuilder()
            .setReadConsistency(ReadConsistencyProto.LINEARIZABLE_ALLOW_FOLLOWER))
        .build());

    assertEquals(1, followerRequestCount.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testLocalLeaseReadAvoidsKnownLeader(boolean explicitHint) throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    if (!explicitHint) {
      conf.set(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "LOCAL_LEASE");
    }
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> followerRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, new AtomicReference<>()),
        createNodeChannel("om1", followerRequestCount, followerRequest));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om0");

    OMRequest.Builder request = OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setS3Authentication(S3Authentication.newBuilder()
            .setAccessId("access-id")
            .setSignature("signature")
            .setStringToSign("string-to-sign")
            .setSessionToken("session-token"));
    if (explicitHint) {
      request.setReadConsistencyHint(ReadConsistencyHint.newBuilder()
          .setReadConsistency(ReadConsistencyProto.LOCAL_LEASE));
    }
    client.submitRequest(request.build());

    assertEquals(0, leaderRequestCount.get());
    assertEquals(1, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.LOCAL_LEASE, followerRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testExplicitFollowerReadWhenDisabledByDefault() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, false);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();
    AtomicReference<OMRequest> followerRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, leaderRequest),
        createNodeChannel("om1", followerRequestCount, followerRequest));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om1");

    OMRequest request = OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build();
    client.submitRequest(request);

    assertEquals(1, leaderRequestCount.get());
    assertEquals(0, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.DEFAULT,
        leaderRequest.get().getReadConsistencyHint().getReadConsistency());

    client.submitRequest(request.toBuilder()
        .setReadConsistencyHint(ReadConsistencyHint.newBuilder()
            .setReadConsistency(ReadConsistencyProto.LOCAL_LEASE))
        .build());

    assertEquals(1, followerRequestCount.get());
    assertEquals(ReadConsistencyProto.LOCAL_LEASE,
        followerRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testFollowerReadFallsBackToLeaderOnNotLeaderException() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = createClient(
        createNodeChannel("om0", leaderRequestCount, leaderRequest),
        createNotLeaderNodeChannel(followerRequestCount, new OMNotLeaderException(RaftPeerId.valueOf("om1"))));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om1");

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build());

    assertEquals(1, followerRequestCount.get());
    assertEquals(1, leaderRequestCount.get());
    assertEquals(ReadConsistencyProto.DEFAULT,
        leaderRequest.get().getReadConsistencyHint().getReadConsistency());
  }

  @Test
  public void testNotReadyLeaderIsRetriedOnSameOm() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);

    List<OMRequest> leaderRequests = new CopyOnWriteArrayList<>();
    AtomicInteger otherRequestCount = new AtomicInteger();

    client = createClient(
        createNotReadyLeaderNodeChannel("om0", 2, leaderRequests),
        createNodeChannel("om1", otherRequestCount, new AtomicReference<>()));
    setInitialLeader("om0");

    OMResponse response = client.submitRequest(arbitraryOmRequest());

    assertEquals("om0", response.getLeaderOMNodeId());
    assertEquals(3, leaderRequests.size());
    assertEquals(0, otherRequestCount.get());
  }

  @Test
  public void testFollowerReadOnNotReadyLeaderIsRetried() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);

    List<OMRequest> leaderRequests = new CopyOnWriteArrayList<>();
    AtomicInteger otherRequestCount = new AtomicInteger();

    client = createClient(
        createNotReadyLeaderNodeChannel("om0", 2, leaderRequests),
        createNodeChannel("om1", otherRequestCount, new AtomicReference<>()));
    setInitialLeader("om0");
    client.getOmFollowerReadFailoverProxyProvider().changeInitialProxyForTest("om0");

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build());

    assertEquals(3, leaderRequests.size());
    assertEquals(0, otherRequestCount.get());
    for (OMRequest request : leaderRequests) {
      assertEquals(ReadConsistencyProto.LINEARIZABLE_ALLOW_FOLLOWER,
          request.getReadConsistencyHint().getReadConsistency());
    }
  }

  @Test
  public void testFollowerReadRejectsInvalidFollowerReadConsistency() {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    conf.set(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "DEFAULT");
    configureHaOmService("om0", "om1");

    assertThrows(IllegalStateException.class,
        () -> new GrpcOmTransport(conf, ugi, omServiceId));
  }

  @Test
  public void testFollowerReadRejectsInvalidLeaderReadConsistency() {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    conf.set(OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY,
        "LINEARIZABLE_ALLOW_FOLLOWER");
    configureHaOmService("om0", "om1");

    assertThrows(IllegalStateException.class,
        () -> new GrpcOmTransport(conf, ugi, omServiceId));
  }

  private void configureHaOmService(String... nodeIds) {
    omServiceId = "om-service-test";
    conf.set(OZONE_OM_SERVICE_IDS_KEY, omServiceId);
    conf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, omServiceId),
        String.join(",", nodeIds));
    for (int i = 0; i < nodeIds.length; i++) {
      conf.set(ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, omServiceId,
          nodeIds[i]), "localhost");
      conf.setInt(ConfUtils.addKeySuffixes(OZONE_OM_GRPC_PORT_KEY, omServiceId,
          nodeIds[i]), BASE_PORT + i);
    }
  }

  private void setInitialLeader(String nodeId) {
    client.getOmFailoverProxyProvider().setNextOmProxy(nodeId);
    client.getOmFailoverProxyProvider().performFailover(null);
  }

  private GrpcOmTransport createClient(Channel... channels) throws IOException {
    return new GrpcOmTransport(conf, ugi, omServiceId) {
      @Override
      Channel createChannel(InetSocketAddress address) {
        channelFactoryPorts.add(address.getPort());
        return channels[address.getPort() - BASE_PORT];
      }
    };
  }

  private static Channel createNodeChannel(String nodeId, AtomicInteger requestCount,
      AtomicReference<OMRequest> lastRequest) {
    return createChannel(request -> {
      requestCount.incrementAndGet();
      lastRequest.set(request);
      return newSuccessResponse(nodeId, request);
    });
  }

  /** An OM leader that is not ready for its first {@code notReadyCount} requests. */
  private static Channel createNotReadyLeaderNodeChannel(String nodeId, int notReadyCount, List<OMRequest> requests) {
    return createChannel(request -> {
      requests.add(request);
      if (requests.size() <= notReadyCount) {
        throw OMGrpcError.toStatusRuntimeException(new OMLeaderNotReadyException(nodeId + " is not ready"));
      }
      return newSuccessResponse(nodeId, request);
    });
  }

  private static OMResponse newSuccessResponse(String nodeId, OMRequest request) {
    return OMResponse.newBuilder()
        .setSuccess(true)
        .setStatus(org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK)
        .setLeaderOMNodeId(nodeId)
        .setCmdType(request.getCmdType())
        .build();
  }

  private static Channel createNotLeaderNodeChannel(AtomicInteger requestCount,
      OMNotLeaderException notLeaderException) {
    return createFailingNodeChannel(requestCount, OMGrpcError.toStatusRuntimeException(notLeaderException));
  }

  private static Channel createFailingNodeChannel(AtomicInteger requestCount, StatusRuntimeException failure) {
    return createChannel(request -> {
      requestCount.incrementAndGet();
      throw failure;
    });
  }

  /** A channel failing client-side with {@code status}, preserving its Java cause (e.g. TLS handshake failure). */
  private static Channel createClientSideFailingChannel(AtomicInteger requestCount, Status status) {
    return createFailingNodeChannel(requestCount, status.asRuntimeException());
  }

  private static Channel createChannel(Function<OMRequest, OMResponse> handler) {
    return new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        return new ClientCall<ReqT, RespT>() {
          private Listener<RespT> listener;

          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            listener = responseListener;
          }

          @Override
          public void request(int numMessages) {
          }

          @Override
          public void cancel(String message, Throwable cause) {
          }

          @Override
          public void halfClose() {
          }

          @Override
          @SuppressWarnings("unchecked")
          public void sendMessage(ReqT message) {
            final OMResponse response;
            try {
              response = handler.apply((OMRequest) message);
            } catch (StatusRuntimeException e) {
              listener.onClose(e.getStatus(), e.getTrailers() != null ? e.getTrailers() : new Metadata());
              return;
            }
            listener.onMessage((RespT) response);
            listener.onClose(Status.OK, new Metadata());
          }
        };
      }

      @Override
      public String authority() {
        return "test";
      }
    };
  }

  private static OMRequest arbitraryOmRequest() {
    ServiceListRequest req = ServiceListRequest.newBuilder().build();
    return OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setServiceListRequest(req)
        .build();
  }
}
