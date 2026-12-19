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
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SERVICE_IDS_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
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
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests for GrpcOmTransport client.
 */
public class TestS3GrpcOmTransport {
  private final GrpcTestServers grpcServers = new GrpcTestServers();

  private static final Logger LOG =
      LoggerFactory.getLogger(TestS3GrpcOmTransport.class);

  private static final String LEADER_OM_NODE_ID = "TestOM";

  private final OMResponse omResponse = OMResponse.newBuilder()
      .setSuccess(true)
      .setStatus(org.apache.hadoop.ozone.protocol
          .proto.OzoneManagerProtocolProtos.Status.OK)
      .setLeaderOMNodeId(LEADER_OM_NODE_ID)
      .setCmdType(Type.AllocateBlock)
      .build();

  private boolean doFailover = false;
  private boolean completeFailover = true;
  private int failoverCount;

  private OzoneConfiguration conf;

  private String omServiceId;
  private UserGroupInformation ugi;
  private ManagedChannel channel;

  private int serverPort;

  private final ServerCalls.UnaryMethod<OMRequest, OMResponse> serviceImpl = (request, responseObserver) -> {
    try {
      if (doFailover) {
        if (completeFailover) {
          doFailover = false;
        }
        failoverCount++;
        throw createNotLeaderException();
      } else {
        responseObserver.onNext(omResponse);
        responseObserver.onCompleted();
      }
    } catch (Throwable e) {
      responseObserver.onError(OMGrpcError.toStatusRuntimeException(e.getCause()));
    }
  };

  private GrpcOmTransport client;

  private ServiceException createNotLeaderException() {
    RaftPeerId raftPeerId = RaftPeerId.getRaftPeerId("testNodeId");

    OMNotLeaderException notLeaderException =
        new OMNotLeaderException(raftPeerId);
    LOG.debug(notLeaderException.getMessage());
    return new ServiceException(notLeaderException);
  }

  @BeforeEach
  public void setUp() throws Exception {
    failoverCount = 0;
    serverPort = grpcServers.start(serviceImpl);
    channel = grpcServers.connect(NettyChannelBuilder.forAddress("localhost", serverPort));

    omServiceId = "";
    conf = new OzoneConfiguration();
    ugi = UserGroupInformation.getCurrentUser();
    doFailover = false;
  }

  @AfterEach
  public void tearDown() throws InterruptedException {
    grpcServers.close();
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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient(channel);

    final OMResponse resp = client.submitRequest(omRequest);
    assertEquals(resp.getStatus(), org.apache.hadoop.ozone.protocol
        .proto.OzoneManagerProtocolProtos.Status.OK);
    assertEquals(resp.getLeaderOMNodeId(), LEADER_OM_NODE_ID);
  }

  @Test
  public void testGrpcFailoverProxy() throws Exception {
    ServiceListRequest req = ServiceListRequest.newBuilder().build();

    final OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setServiceListRequest(req)
        .build();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient(channel);

    doFailover = true;
    // first invocation generates a NotALeaderException
    // failover is performed and request is internally retried
    // second invocation request to server succeeds
    final OMResponse resp = client.submitRequest(omRequest);
    assertEquals(resp.getStatus(), org.apache.hadoop.ozone.protocol
        .proto.OzoneManagerProtocolProtos.Status.OK);
    assertEquals(resp.getLeaderOMNodeId(), LEADER_OM_NODE_ID);
  }

  @Test
  public void testGrpcFailoverProxyExhaustRetry() throws Exception {
    final int expectedFailoverCount = 1;
    ServiceListRequest req = ServiceListRequest.newBuilder().build();

    final OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.ServiceList)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .setServiceListRequest(req)
        .build();

    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 0);
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient(channel);

    doFailover = true;
    // first invocation generates a NotALeaderException
    // failover is performed and request is internally retried
    // OMFailoverProvider returns Fail retry due to #attempts >
    // max failovers

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(omRequest));
    assertEquals(OMException.ResultCodes.INTERNAL_ERROR, e.getResult());
    assertEquals(expectedFailoverCount, failoverCount);
  }

  @Test
  public void testUnavailableOmGivesTimeout() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 1);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);

    AtomicInteger requestCount = new AtomicInteger();
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createFailingNodeChannel(requestCount, Status.UNAVAILABLE.asRuntimeException()));
    client.startClient("om1", createFailingNodeChannel(requestCount, Status.UNAVAILABLE.asRuntimeException()));

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(OMException.ResultCodes.TIMEOUT, e.getResult());
    assertEquals(2, requestCount.get());
  }

  @Test
  public void testInterruptedRetryWait() throws Exception {
    configureHaOmService("om0");
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 2);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10000);
    AtomicInteger requestCount = new AtomicInteger();
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createClientSideFailingChannel(requestCount, Status.UNAVAILABLE));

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
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createClientSideFailingChannel(requestCount, failure));
    client.startClient("om1", createClientSideFailingChannel(requestCount, failure));

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(OMException.ResultCodes.SSL_CONNECTION_FAILURE, e.getResult());
    assertEquals(1, requestCount.get());
  }

  @Test
  public void testGrpcFailoverProxyCalculatesFailoverCountPerRequest() throws Exception {
    final int maxFailoverAttempts = 2;
    final int expectedRequest2FailoverAttemptsCount = 1;
    doFailover = true;
    completeFailover = false;
    conf.setInt(OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, maxFailoverAttempts);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 50);
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient(channel);

    assertThrows(Exception.class, () -> client.submitRequest(arbitraryOmRequest()));
    assertEquals(maxFailoverAttempts + 1, failoverCount);

    failoverCount = 0;
    completeFailover = true;
    //No exception this time
    client.submitRequest(arbitraryOmRequest());

    assertEquals(expectedRequest2FailoverAttemptsCount, failoverCount);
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
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    int maxSize = conf.getInt(OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH,
        OZONE_OM_GRPC_MAXIMUM_RESPONSE_LENGTH_DEFAULT);
    channel = grpcServers.connect(NettyChannelBuilder.forAddress("localhost", serverPort)
        .maxInboundMessageSize(maxSize));
    client.startClient(channel);

    // The response is longer than the 1-byte limit, causing a
    // RESOURCE_EXHAUSTED exception from the client channel.
    // This exception should cause failover to NOT retry,
    // rather to fail.
    assertThrows(Exception.class, () -> client.submitRequest(omRequest));
    assertEquals(0, failoverCount);
  }

  @Test
  public void testNotLeaderExceptionGoesToSuggestedLeader() throws Exception {
    configureHaOmService("om0", "om1", "om2");

    AtomicInteger notLeaderCount = new AtomicInteger();
    AtomicInteger leaderRequestCount = new AtomicInteger();
    OMNotLeaderException notLeaderException =
        new OMNotLeaderException(RaftPeerId.valueOf("om0"), RaftPeerId.valueOf("om2"), null);

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNotLeaderNodeChannel(notLeaderCount, notLeaderException));
    client.startClient("om1", createNotLeaderNodeChannel(notLeaderCount, notLeaderException));
    client.startClient("om2", createNodeChannel("om2", leaderRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(arbitraryOmRequest());

    assertEquals(1, notLeaderCount.get());
    assertEquals(1, leaderRequestCount.get());
  }

  @Test
  public void testFollowerReadDoesNotFailoverFromKnownLeader() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, leaderRequest));
    client.startClient("om1", createNodeChannel("om1",
        followerRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om0");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, leaderRequest));
    client.startClient("om1", createNodeChannel("om1",
        followerRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        new AtomicInteger(), new AtomicReference<>()));
    client.startClient("om1", createNodeChannel("om1",
        followerRequestCount, followerRequest));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, leaderRequest));
    client.startClient("om1", createNodeChannel("om1",
        followerRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, new AtomicReference<>()));
    client.startClient("om1", createNodeChannel("om1", followerRequestCount, followerRequest));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om0");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, leaderRequest));
    client.startClient("om1", createNodeChannel("om1",
        followerRequestCount, followerRequest));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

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

  @ParameterizedTest
  @CsvSource({"LINEARIZABLE_ALLOW_FOLLOWER, false", "LOCAL_LEASE, false", "LOCAL_LEASE, true"})
  public void testFollowerReadFallsBackToLeaderOnNotLeaderException(ReadConsistency consistency, boolean explicitHint)
      throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);
    if (!explicitHint) {
      conf.setEnum(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, consistency);
    }
    configureHaOmService("om0", "om1");

    List<OMRequest> leaderRequests = new CopyOnWriteArrayList<>();
    AtomicInteger followerRequestCount = new AtomicInteger();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNotReadyLeaderNodeChannel("om0", 1, leaderRequests));
    client.startClient("om1", createNotLeaderNodeChannel(followerRequestCount,
        new OMNotLeaderException(RaftPeerId.valueOf("om1"))));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

    OMRequest request = OMRequest.newBuilder().setCmdType(Type.ListVolume).setVersion(CURRENT.serialize())
        .setClientId("test").build();
    ReadConsistencyHint hint = consistency.getHint();
    if (explicitHint) {
      hint = hint.toBuilder().setLocalLeaseContext(ReadConsistencyHint.LocalLeaseContext.newBuilder()
          .setLogLimit(10).setLeaseTimeMs(100)).build();
    }
    client.submitRequest(explicitHint ? request.toBuilder().setReadConsistencyHint(hint).build() : request);

    assertEquals(1, followerRequestCount.get());
    assertEquals(2, leaderRequests.size());
    assertEquals(hint, leaderRequests.get(0).getReadConsistencyHint());
    assertEquals(hint, leaderRequests.get(1).getReadConsistencyHint());

    client.submitRequest(request);
    assertEquals(1, followerRequestCount.get());
    assertEquals(3, leaderRequests.size());
    assertEquals(ReadConsistency.DEFAULT.getHint(), leaderRequests.get(2).getReadConsistencyHint());
  }

  @Test
  public void testNotReadyLeaderIsRetriedOnSameOm() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);

    List<OMRequest> leaderRequests = new CopyOnWriteArrayList<>();
    AtomicInteger otherRequestCount = new AtomicInteger();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNotReadyLeaderNodeChannel("om0", 2, leaderRequests));
    client.startClient("om1", createNodeChannel("om1", otherRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");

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

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNotReadyLeaderNodeChannel("om0", 2, leaderRequests));
    client.startClient("om1", createNodeChannel("om1", otherRequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om0");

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
          nodeIds[i]), 19880 + i);
    }
  }

  private ManagedChannel createNodeChannel(String nodeId,
      AtomicInteger requestCount, AtomicReference<OMRequest> lastRequest)
      throws IOException {
    return grpcServers.startAndConnect((request, responseObserver) -> {
      requestCount.incrementAndGet();
      lastRequest.set(request);
      responseObserver.onNext(newSuccessResponse(nodeId, request));
      responseObserver.onCompleted();
    });
  }

  /** An OM leader that is not ready for its first {@code notReadyCount} requests. */
  private ManagedChannel createNotReadyLeaderNodeChannel(String nodeId, int notReadyCount,
      List<OMRequest> requests) throws IOException {
    return grpcServers.startAndConnect((request, responseObserver) -> {
      requests.add(request);
      if (requests.size() <= notReadyCount) {
        responseObserver.onError(OMGrpcError.toStatusRuntimeException(
            new OMLeaderNotReadyException(nodeId + " is not ready")));
        return;
      }
      responseObserver.onNext(newSuccessResponse(nodeId, request));
      responseObserver.onCompleted();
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

  private ManagedChannel createNotLeaderNodeChannel(AtomicInteger requestCount,
      OMNotLeaderException notLeaderException) throws IOException {
    return createFailingNodeChannel(requestCount, OMGrpcError.toStatusRuntimeException(notLeaderException));
  }

  private ManagedChannel createFailingNodeChannel(AtomicInteger requestCount, StatusRuntimeException failure)
      throws IOException {
    return grpcServers.startAndConnect((request, responseObserver) -> {
      requestCount.incrementAndGet();
      responseObserver.onError(failure);
    });
  }

  /** A channel failing client-side with {@code status}, preserving its Java cause (e.g. TLS handshake failure). */
  private static Channel createClientSideFailingChannel(AtomicInteger requestCount, Status status) {
    return new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        return new ClientCall<ReqT, RespT>() {
          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            requestCount.incrementAndGet();
            responseListener.onClose(status, new Metadata());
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
          public void sendMessage(ReqT message) {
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
