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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.NoRouteToHostException;
import java.net.ServerSocket;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.ipc_.ClientId;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdServerInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServiceListResponse;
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
import org.junit.jupiter.params.provider.MethodSource;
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

  private static final int CLIENT_RETRY_ID = OzoneManagerVersion.GRPC_CLIENT_RETRY_ID.serialize();
  private static final StatusRuntimeException CONNECTION_LOST =
      Status.UNAVAILABLE.withDescription("connection lost").asRuntimeException();

  private final AtomicInteger om0RequestCount = new AtomicInteger();
  private final AtomicInteger om1RequestCount = new AtomicInteger();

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
    if (client != null) {
      client.shutdown();
    }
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
    // S3 Gateway may return the message to the S3 client, so it must not be the gRPC error.
    assertNull(e.getMessage());
    assertInstanceOf(StatusRuntimeException.class, e.getCause());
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

  @Test
  public void testFollowerReadFallsBackToLeaderOnNotLeaderException() throws Exception {
    conf.setBoolean(OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    configureHaOmService("om0", "om1");

    AtomicInteger leaderRequestCount = new AtomicInteger();
    AtomicInteger followerRequestCount = new AtomicInteger();
    AtomicReference<OMRequest> leaderRequest = new AtomicReference<>();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNodeChannel("om0",
        leaderRequestCount, leaderRequest));
    client.startClient("om1", createNotLeaderNodeChannel(followerRequestCount,
        new OMNotLeaderException(RaftPeerId.valueOf("om1"))));
    client.changeLeaderProxyForTest("om0");
    client.changeFollowerReadInitialProxy("om1");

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

  @Test
  public void testRetrySendsSameClientIdAndCallId() throws Exception {
    configureHaOmService("om0", "om1");
    List<String> calls = new CopyOnWriteArrayList<>();
    List<byte[]> clientIds = new CopyOnWriteArrayList<>();
    OMNotLeaderException notLeaderException =
        new OMNotLeaderException(RaftPeerId.valueOf("om0"), RaftPeerId.valueOf("om1"), null);

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", startCallIdChannel((request, responseObserver) -> {
      recordCall("om0", calls, clientIds);
      responseObserver.onError(OMGrpcError.toStatusRuntimeException(notLeaderException));
    }));
    client.startClient("om1", startCallIdChannel((request, responseObserver) -> {
      recordCall("om1", calls, clientIds);
      responseObserver.onNext(newSuccessResponse("om1", request));
      responseObserver.onCompleted();
    }));
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(writeRequest());
    client.submitRequest(writeRequest());

    // The resend keeps the call ID, and the second request gets a new call ID from the same client ID.
    assertEquals(Arrays.asList("om0 1", "om1 1", "om1 2"), calls);
    for (byte[] clientId : clientIds) {
      assertEquals(ClientId.BYTE_LENGTH, clientId.length);
      assertArrayEquals(clientIds.get(0), clientId);
    }
  }

  @Test
  public void testTransportsSendDifferentClientIds() throws Exception {
    List<byte[]> clientIds = new CopyOnWriteArrayList<>();
    ServerCalls.UnaryMethod<OMRequest, OMResponse> handler = (request, responseObserver) -> {
      recordCall("om0", new CopyOnWriteArrayList<>(), clientIds);
      responseObserver.onNext(newSuccessResponse("om0", request));
      responseObserver.onCompleted();
    };
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient(startCallIdChannel(handler));
    GrpcOmTransport otherClient = new GrpcOmTransport(conf, ugi, omServiceId);
    try {
      otherClient.startClient(startCallIdChannel(handler));

      client.submitRequest(writeRequest());
      otherClient.submitRequest(writeRequest());
    } finally {
      otherClient.shutdown();
    }

    assertEquals(2, clientIds.size());
    assertEquals(ClientId.BYTE_LENGTH, clientIds.get(0).length);
    assertEquals(ClientId.BYTE_LENGTH, clientIds.get(1).length);
    assertFalse(Arrays.equals(clientIds.get(0), clientIds.get(1)));
  }

  /** Checks the channels made by the transport, not by a test, send the client ID and call ID. */
  @Test
  public void testStartedChannelSendsClientIdAndCallId() throws Exception {
    List<String> calls = new CopyOnWriteArrayList<>();
    List<byte[]> clientIds = new CopyOnWriteArrayList<>();
    int port = grpcServers.start((request, responseObserver) -> {
      recordCall("om0", calls, clientIds);
      responseObserver.onNext(newSuccessResponse("om0", request));
      responseObserver.onCompleted();
    }, new ClientCallIdServerInterceptor());
    conf.set(OZONE_OM_ADDRESS_KEY, "localhost");
    conf.setInt(OZONE_OM_GRPC_PORT_KEY, port);
    client = new GrpcOmTransport(conf, ugi, omServiceId);

    client.submitRequest(writeRequest());

    assertEquals(Collections.singletonList("om0 1"), calls);
    assertEquals(ClientId.BYTE_LENGTH, clientIds.get(0).length);
  }

  @Test
  public void testReadIsResentBeforeOmSupportsClientRetryId() throws Exception {
    startOmsWithOm0Failing(CONNECTION_LOST, Collections.emptyList());

    client.submitRequest(OMRequest.newBuilder()
        .setCmdType(Type.ListVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build());

    assertEquals(1, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());
  }

  /** Errors after which OM may have run the request. */
  private static Stream<StatusRuntimeException> errorsAfterRequestMayHaveRun() {
    return Stream.of(
        CONNECTION_LOST,
        Status.DEADLINE_EXCEEDED.asRuntimeException(),
        Status.INTERNAL.asRuntimeException(),
        Status.INTERNAL.withDescription("failed").asRuntimeException(),
        OMGrpcError.toStatusRuntimeException(new IOException("failed")),
        // Only an INTERNAL error can come from an OM before HDDS-17462.
        Status.UNKNOWN.withDescription(new IOException(new OMNotLeaderException(RaftPeerId.valueOf("om0")))
            .getMessage()).asRuntimeException());
  }

  @ParameterizedTest
  @MethodSource("errorsAfterRequestMayHaveRun")
  public void testWriteIsNotResentBeforeOmSupportsClientRetryId(StatusRuntimeException error) throws Exception {
    startOmsWithOm0Failing(error, Collections.emptyList());

    assertThrows(OMException.class, () -> client.submitRequest(writeRequest()));

    assertEquals(1, om0RequestCount.get());
    assertEquals(0, om1RequestCount.get());
  }

  @Test
  public void testNextRequestGoesToNextOmAfterWriteIsNotResent() throws Exception {
    startOmsWithOm0Failing(CONNECTION_LOST, Collections.emptyList());
    assertThrows(OMException.class, () -> client.submitRequest(writeRequest()));

    client.submitRequest(writeRequest());

    assertEquals(1, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());
  }

  /** An OM before HDDS-17462 describes its error as "class name: message", which is the only way to tell not leader. */
  @Test
  public void testWriteIsResentOnNotLeaderOfOldOmBeforeOmSupportsClientRetryId() throws Exception {
    OMNotLeaderException notLeaderException = new OMNotLeaderException(RaftPeerId.valueOf("om0"));
    startOmsWithOm0Failing(Status.INTERNAL.withDescription(new IOException(notLeaderException).getMessage())
        .asRuntimeException(), Collections.emptyList());

    client.submitRequest(writeRequest());

    assertEquals(1, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());
  }

  /** A gRPC error described as "text: text" is not taken for an error of an OM before HDDS-17462. */
  @Test
  public void testGrpcErrorWithColonIsNotOldOmError() throws Exception {
    String description = "RST_STREAM closed stream. HTTP/2 error code: INTERNAL_ERROR";
    startOmsWithOm0Failing(Status.INTERNAL.withDescription(description).asRuntimeException(), Collections.emptyList());

    OMException e = assertThrows(OMException.class, () -> client.submitRequest(writeRequest()));

    assertInstanceOf(StatusRuntimeException.class, e.getCause());
    assertEquals(1, om0RequestCount.get());
    assertEquals(0, om1RequestCount.get());
  }

  /** OM versions of a ServiceList, null for an OM that sends no version, in which not every OM supports it. */
  private static Stream<List<Integer>> omVersionsWithoutClientRetryId() {
    return Stream.of(
        Collections.emptyList(),
        Arrays.asList(OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize(), CLIENT_RETRY_ID),
        Arrays.asList(null, CLIENT_RETRY_ID));
  }

  @ParameterizedTest
  @MethodSource("omVersionsWithoutClientRetryId")
  public void testWriteIsNotResentWhenNotEveryOmSupportsClientRetryId(List<Integer> omVersions) throws Exception {
    startOmsWithOm0Failing(CONNECTION_LOST, omVersions);
    client.submitRequest(arbitraryOmRequest());

    assertThrows(OMException.class, () -> client.submitRequest(writeRequest()));

    assertEquals(1, om0RequestCount.get());
    assertEquals(0, om1RequestCount.get());
  }

  /** OM versions of a ServiceList, in which every OM supports it, including one of a version unknown to the client. */
  private static Stream<List<Integer>> omVersionsWithClientRetryId() {
    return Stream.of(
        Arrays.asList(CLIENT_RETRY_ID, CLIENT_RETRY_ID),
        Arrays.asList(CLIENT_RETRY_ID, CLIENT_RETRY_ID + 1000));
  }

  @ParameterizedTest
  @MethodSource("omVersionsWithClientRetryId")
  public void testWriteIsResentWhenEveryOmSupportsClientRetryId(List<Integer> omVersions) throws Exception {
    startOmsWithOm0Failing(CONNECTION_LOST, omVersions);
    client.submitRequest(arbitraryOmRequest());

    client.submitRequest(writeRequest());

    assertEquals(1, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());
  }

  @Test
  public void testReplyOtherThanServiceListKeepsWhetherOmSupportsClientRetryId() throws Exception {
    startOmsWithOm0Failing(CONNECTION_LOST, Arrays.asList(CLIENT_RETRY_ID, CLIENT_RETRY_ID));
    client.submitRequest(arbitraryOmRequest());
    // Resent to om1, whose CreateVolume reply does not list the OMs.
    client.submitRequest(writeRequest());
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(writeRequest());

    assertEquals(2, om0RequestCount.get());
    assertEquals(2, om1RequestCount.get());
  }

  @Test
  public void testWriteIsNotResentAfterAnOmNoLongerSupportsClientRetryId() throws Exception {
    List<Integer> omVersions = new CopyOnWriteArrayList<>(Arrays.asList(CLIENT_RETRY_ID, CLIENT_RETRY_ID));
    startOmsWithOm0Failing(CONNECTION_LOST, omVersions);
    client.submitRequest(arbitraryOmRequest());
    client.submitRequest(writeRequest());
    assertEquals(1, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());

    omVersions.set(0, OzoneManagerVersion.RENAME_KEY_REJECTS_NON_FSO.serialize());
    client.changeLeaderProxyForTest("om0");
    client.submitRequest(arbitraryOmRequest());

    assertThrows(OMException.class, () -> client.submitRequest(writeRequest()));
    assertEquals(2, om0RequestCount.get());
    assertEquals(1, om1RequestCount.get());
  }

  @Test
  public void testWriteIsResentOnNotReadyLeaderBeforeOmSupportsClientRetryId() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);
    List<OMRequest> leaderRequests = new CopyOnWriteArrayList<>();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createNotReadyLeaderNodeChannel("om0", 1, leaderRequests));
    client.startClient("om1", createNodeChannel("om1", om1RequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(writeRequest());

    assertEquals(2, leaderRequests.size());
    assertEquals(0, om1RequestCount.get());
  }

  @ParameterizedTest
  @ValueSource(classes = {NoRouteToHostException.class, UnknownHostException.class})
  public void testWriteIsResentWhenOmCannotBeFound(Class<? extends IOException> errorClass) throws Exception {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);
    IOException cause = errorClass.getConstructor(String.class).newInstance("om0");

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", createClientSideFailingChannel(new AtomicInteger(), Status.UNAVAILABLE.withCause(cause)));
    client.startClient("om1", createNodeChannel("om1", om1RequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(writeRequest());

    assertEquals(1, om1RequestCount.get());
  }

  @Test
  public void testWriteIsResentWhenOmCannotBeReached() throws Exception {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    List<String> calls = new CopyOnWriteArrayList<>();

    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", grpcServers.connect(NettyChannelBuilder.forAddress("localhost", closedPort)
        .intercept(new ClientCallIdClientInterceptor())));
    client.startClient("om1", startCallIdChannel((request, responseObserver) -> {
      recordCall("om1", calls, new CopyOnWriteArrayList<>());
      responseObserver.onNext(newSuccessResponse("om1", request));
      responseObserver.onCompleted();
    }));
    client.changeLeaderProxyForTest("om0");

    client.submitRequest(writeRequest());

    assertEquals(Collections.singletonList("om1 1"), calls);
  }

  /** @return a channel that sends the client ID and call ID to a server for {@code handler} that reads them. */
  private ManagedChannel startCallIdChannel(ServerCalls.UnaryMethod<OMRequest, OMResponse> handler)
      throws IOException {
    int port = grpcServers.start(handler, new ClientCallIdServerInterceptor());
    return grpcServers.connect(NettyChannelBuilder.forAddress("localhost", port)
        .intercept(new ClientCallIdClientInterceptor()));
  }

  private static void recordCall(String nodeId, List<String> calls, List<byte[]> clientIds) {
    calls.add(nodeId + " " + GrpcClientConstants.CALL_ID_CTX_KEY.get());
    clientIds.add(GrpcClientConstants.CLIENT_ID_CTX_KEY.get());
  }

  /**
   * Starts om0 as the leader, which lists OMs of {@code omVersions} and fails any other request with {@code error},
   * and om1, which runs any request.
   */
  private void startOmsWithOm0Failing(StatusRuntimeException error, List<Integer> omVersions) throws IOException {
    configureHaOmService("om0", "om1");
    conf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 10);
    client = new GrpcOmTransport(conf, ugi, omServiceId);
    client.startClient("om0", startCallIdChannel((request, responseObserver) -> {
      if (request.getCmdType() == Type.ServiceList) {
        responseObserver.onNext(newServiceListResponse(omVersions));
        responseObserver.onCompleted();
        return;
      }
      om0RequestCount.incrementAndGet();
      responseObserver.onError(error);
    }));
    client.startClient("om1", createNodeChannel("om1", om1RequestCount, new AtomicReference<>()));
    client.changeLeaderProxyForTest("om0");
  }

  private static OMResponse newServiceListResponse(List<Integer> omVersions) {
    // SCM has no OM version, so only the OMs must decide whether every OM supports a version.
    ServiceListResponse.Builder serviceList = ServiceListResponse.newBuilder()
        .addServiceInfo(ServiceInfo.newBuilder().setNodeType(HddsProtos.NodeType.SCM).setHostname("localhost"));
    for (Integer omVersion : omVersions) {
      ServiceInfo.Builder serviceInfo = ServiceInfo.newBuilder()
          .setNodeType(HddsProtos.NodeType.OM)
          .setHostname("localhost");
      if (omVersion != null) {
        serviceInfo.setOMVersion(omVersion);
      }
      serviceList.addServiceInfo(serviceInfo);
    }
    return OMResponse.newBuilder()
        .setSuccess(true)
        .setStatus(org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK)
        .setCmdType(Type.ServiceList)
        .setServiceListResponse(serviceList)
        .build();
  }

  private static OMRequest writeRequest() {
    return OMRequest.newBuilder()
        .setCmdType(Type.CreateVolume)
        .setVersion(CURRENT.serialize())
        .setClientId("test")
        .build();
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
