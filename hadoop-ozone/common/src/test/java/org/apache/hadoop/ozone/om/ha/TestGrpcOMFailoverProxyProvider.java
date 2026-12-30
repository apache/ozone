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

package org.apache.hadoop.ozone.om.ha;

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.ServiceException;
import com.google.protobuf.UnknownFieldSet;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseLeaderUnknownException;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseReadException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMGrpcErrorProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link GrpcOMFailoverProxyProvider} with {@link OMFollowerReadFailoverProxyProvider}.
 */
public class TestGrpcOMFailoverProxyProvider {
  private static final String OM_SERVICE_ID = "om-service-test1";
  private static final int BASE_PORT = 19880;
  private static final OMLocalLeaseReadException LOCAL_LEASE_REJECTION =
      new OMLocalLeaseReadException("follower rejected the LOCAL_LEASE read", "om3");

  private final OzoneConfiguration conf = new OzoneConfiguration();
  private OMFollowerReadFailoverProxyProvider provider;
  /** The OM nodes in the order used for follower read. */
  private List<String> nodeIds;
  /** The leader OM, which is the last node used for follower read. */
  private String leaderNodeId;

  /** The failure that an OM node returns for its next request. An OM node without a failure serves the request. */
  private final Map<String, StatusRuntimeException> failures = new HashMap<>();
  /** The requests sent to each OM node. */
  private final Map<String, List<OMRequest>> nodeRequests = new HashMap<>();

  @BeforeEach
  void setUp() throws IOException {
    conf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, OM_SERVICE_ID), "om1,om2,om3");
    for (int i = 1; i <= 3; i++) {
      conf.set(ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY, OM_SERVICE_ID, "om" + i), "localhost");
      conf.setInt(ConfUtils.addKeySuffixes(OZONE_OM_GRPC_PORT_KEY, OM_SERVICE_ID, "om" + i), BASE_PORT + i);
    }
    final GrpcOMFailoverProxyProvider leaderProxy = new GrpcOMFailoverProxyProvider(
        conf, UserGroupInformation.getCurrentUser(), OM_SERVICE_ID,
        address -> newNodeChannel("om" + (address.getPort() - BASE_PORT)));
    nodeIds = new ArrayList<>(leaderProxy.getOMProxyMap().getNodeIds());
    for (String nodeId : nodeIds) {
      nodeRequests.put(nodeId, new ArrayList<>());
    }
    leaderNodeId = nodeIds.get(2);
    leaderProxy.setNextOmProxy(leaderNodeId);
    leaderProxy.performFailover(null);
    provider = new OMFollowerReadFailoverProxyProvider(leaderProxy,
        ReadConsistency.LINEARIZABLE_ALLOW_FOLLOWER, ReadConsistency.DEFAULT, true);
  }

  /**
   * The provider creates a channel on the first proxy lookup for an OM and reuses it on subsequent lookups.
   * When the cached OM address changes, the provider shuts down the old channel and creates a replacement on demand.
   * Closing the provider terminates existing channels and prevents new channels from being created.
   */
  @Test
  void testChannelLifecycle() throws IOException {
    List<ManagedChannel> channels = new ArrayList<>();
    GrpcOMFailoverProxyProvider leaderProxy = new GrpcOMFailoverProxyProvider(
        conf, UserGroupInformation.getCurrentUser(), OM_SERVICE_ID, address -> {
          ManagedChannel channel = NettyChannelBuilder.forAddress(address).usePlaintext().build();
          channels.add(channel);
          return channel;
        });
    try {
      assertTrue(channels.isEmpty());
      OMProxyInfo<OzoneManagerProtocolPB> current = leaderProxy.getProxy();
      leaderProxy.getProxy();
      assertEquals(1, channels.size());

      current.setCachedAddressForTest(new InetSocketAddress("127.0.0.99", current.getAddress().getPort()));
      assertTrue(current.refreshAddressIfChanged());
      assertTrue(channels.get(0).isShutdown());
      leaderProxy.getProxy();
      assertEquals(2, channels.size());
      assertFalse(channels.get(1).isShutdown());
    } finally {
      leaderProxy.close();
    }
    assertTrue(channels.get(1).isTerminated());
    leaderProxy.selectNextOmProxy();
    leaderProxy.performFailover(null);
    assertThrows(IllegalStateException.class, leaderProxy::getProxy);
    assertEquals(2, channels.size());
  }

  @Test
  void testReadOnCurrentNode() throws Exception {
    submit(newRequest(Type.ListVolume));

    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(ReadConsistency.LINEARIZABLE_ALLOW_FOLLOWER.getHint(),
        nodeRequests.get(nodeIds.get(0)).get(0).getReadConsistencyHint());
    assertEquals(0, nodeRequests.get(leaderNodeId).size());
  }

  @Test
  void testWriteOnLeader() throws Exception {
    submit(newRequest(Type.CreateVolume));

    assertEquals(1, countNodeRequests());
    assertEquals(1, nodeRequests.get(leaderNodeId).size());
    assertEquals(ReadConsistency.DEFAULT.getHint(), nodeRequests.get(leaderNodeId).get(0).getReadConsistencyHint());
  }

  @ParameterizedTest
  @MethodSource("failuresToTryNextNode")
  void testFailureTriesNextNode(StatusRuntimeException failure) throws Exception {
    failures.put(nodeIds.get(0), failure);

    submit(newRequest(Type.ListVolume));

    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(nodeIds.get(1)).size());
    assertEquals(0, nodeRequests.get(leaderNodeId).size());
    assertEquals(nodeIds.get(1), provider.getCurrentFollowerReadNodeId());
  }

  static Stream<StatusRuntimeException> failuresToTryNextNode() {
    return Stream.of(
        Status.UNAVAILABLE.asRuntimeException(),
        toServerError(new ReadIndexException("read index failed")),
        toServerError(new ReadException("read failed")));
  }

  @Test
  void testFallBackToLeaderWhenAllNodesFail() throws Exception {
    for (String nodeId : nodeIds) {
      failures.put(nodeId, Status.UNAVAILABLE.asRuntimeException());
    }

    submit(newRequest(Type.ListVolume));

    for (String nodeId : nodeIds) {
      assertEquals(ReadConsistency.LINEARIZABLE_ALLOW_FOLLOWER.getHint(),
          nodeRequests.get(nodeId).get(0).getReadConsistencyHint());
    }
    assertEquals(nodeIds.size() + 1, countNodeRequests());
    // The leader gets the leader read consistency, not the follower read consistency.
    assertEquals(ReadConsistency.DEFAULT.getHint(), nodeRequests.get(leaderNodeId).get(1).getReadConsistencyHint());
    assertTrue(provider.isOmServiceSupportsFollowerRead());
  }

  @Test
  void testNotLeaderExceptionDisablesFollowerRead() throws Exception {
    failures.put(nodeIds.get(0), toServerError(new OMNotLeaderException(RaftPeerId.valueOf(nodeIds.get(0)))));

    submit(newRequest(Type.ListVolume));

    assertFalse(provider.isOmServiceSupportsFollowerRead());
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(leaderNodeId).size());

    // The next read goes to the leader directly.
    submit(newRequest(Type.ListVolume));
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(2, nodeRequests.get(leaderNodeId).size());
  }

  @Test
  void testLeaderNotReadyExceptionIsThrown() {
    failures.put(nodeIds.get(0), toServerError(new OMLeaderNotReadyException("leader is not ready")));

    final ServiceException e = assertThrows(ServiceException.class, () -> submit(newRequest(Type.ListVolume)));
    assertInstanceOf(OMLeaderNotReadyException.class, e.getCause());
    assertEquals(1, countNodeRequests());
    assertEquals(nodeIds.get(0), provider.getCurrentFollowerReadNodeId());
    assertTrue(provider.isOmServiceSupportsFollowerRead());
  }

  @Test
  void testLocalLeaseRejectionFallsBackToLeader() throws Exception {
    failures.put(nodeIds.get(0), toServerError(LOCAL_LEASE_REJECTION));

    submit(newRequest(Type.ListVolume).toBuilder().setReadConsistencyHint(ReadConsistency.LOCAL_LEASE.getHint())
        .build());

    assertTrue(provider.isOmServiceSupportsFollowerRead());
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(leaderNodeId).size());
    assertEquals(nodeIds.get(1), provider.getCurrentFollowerReadNodeId());

    // A read without a hint is still sent to a follower with the follower read consistency.
    submit(newRequest(Type.ListVolume));
    assertEquals(1, nodeRequests.get(nodeIds.get(1)).size());
    assertEquals(ReadConsistency.LINEARIZABLE_ALLOW_FOLLOWER.getHint(),
        nodeRequests.get(nodeIds.get(1)).get(0).getReadConsistencyHint());
    assertEquals(1, nodeRequests.get(leaderNodeId).size());
  }

  @Test
  void testLocalLeaseRejectionWithUnknownLeaderTriesNextNode() throws Exception {
    failures.put(nodeIds.get(0), toServerError(new OMLocalLeaseLeaderUnknownException("leader is unknown")));

    submit(newRequest(Type.ListVolume).toBuilder().setReadConsistencyHint(ReadConsistency.LOCAL_LEASE.getHint())
        .build());

    assertTrue(provider.isOmServiceSupportsFollowerRead());
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(nodeIds.get(1)).size());
    assertEquals(0, nodeRequests.get(leaderNodeId).size());
    assertEquals(nodeIds.get(1), provider.getCurrentFollowerReadNodeId());
  }

  @Test
  void testLocalLeaseRejectionFailsOverToSuggestedLeader() throws Exception {
    // The current node is the last one, so a failover without the suggested leader would try the first one.
    final String suggestedLeader = nodeIds.get(1);
    final OMFailoverProxyProviderBase<OzoneManagerProtocolPB> leaderProxy = provider.getLeaderProxy();
    failures.put(leaderNodeId, toServerError(new OMLocalLeaseReadException("lease check failed", suggestedLeader)));
    final ServiceException e = assertThrows(ServiceException.class,
        () -> leaderProxy.getProxy().getProxy().submitRequest(null, newRequest(Type.ListVolume)));

    final RetryPolicy.RetryAction action = leaderProxy.getRetryPolicy(10).shouldRetry(e, 0, 0, true);

    assertEquals(RetryPolicy.RetryAction.RetryDecision.FAILOVER_AND_RETRY, action.action);
    assertEquals(suggestedLeader, leaderProxy.getNextProxyOMNodeId());
  }

  /** A client older than the OM does not know the error, e.g. a local lease rejection, during a rolling upgrade. */
  @Test
  void testErrorUnknownToOldClientTriesNextNode() throws Exception {
    final StatusRuntimeException failure = newErrorUnknownToClient();
    assertEquals(OMGrpcError.Kind.INTERNAL, OMGrpcError.fromStatusRuntimeException(failure).getKind());
    failures.put(nodeIds.get(0), failure);

    submit(newRequest(Type.ListVolume).toBuilder().setReadConsistencyHint(ReadConsistency.LOCAL_LEASE.getHint())
        .build());

    assertTrue(provider.isOmServiceSupportsFollowerRead());
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(nodeIds.get(1)).size());
    assertEquals(0, nodeRequests.get(leaderNodeId).size());
  }

  @Test
  void testLocalLeaseRejectionWithLocalLeaseDefault() throws Exception {
    provider = new OMFollowerReadFailoverProxyProvider(provider.getLeaderProxy(),
        ReadConsistency.LOCAL_LEASE, ReadConsistency.DEFAULT, true);
    failures.put(nodeIds.get(0), toServerError(LOCAL_LEASE_REJECTION));

    // A read without a hint is sent with the LOCAL_LEASE default.
    submit(newRequest(Type.ListVolume));

    assertTrue(provider.isOmServiceSupportsFollowerRead());
    assertEquals(ReadConsistency.LOCAL_LEASE.getHint(),
        nodeRequests.get(nodeIds.get(0)).get(0).getReadConsistencyHint());
    assertEquals(1, nodeRequests.get(leaderNodeId).size());
    assertEquals(nodeIds.get(1), provider.getCurrentFollowerReadNodeId());
  }

  @ParameterizedTest
  @EnumSource(value = Status.Code.class, names = {"RESOURCE_EXHAUSTED", "DATA_LOSS"})
  void testFailureWithoutFailoverIsThrown(Status.Code code) {
    failures.put(nodeIds.get(0), Status.fromCode(code).asRuntimeException());

    final ServiceException e = assertThrows(ServiceException.class, () -> submit(newRequest(Type.ListVolume)));
    assertEquals(code, assertInstanceOf(StatusRuntimeException.class, e.getCause()).getStatus().getCode());
    assertEquals(1, countNodeRequests());
    assertEquals(nodeIds.get(0), provider.getCurrentFollowerReadNodeId());
  }

  @Test
  void testSslHandshakeFailureIsThrownAndNextReadUsesNextNode() throws Exception {
    failures.put(nodeIds.get(0), Status.UNAVAILABLE.withCause(new SSLHandshakeException("test")).asRuntimeException());

    final ServiceException e = assertThrows(ServiceException.class, () -> submit(newRequest(Type.ListVolume)));
    assertEquals(OMException.ResultCodes.SSL_CONNECTION_FAILURE,
        assertInstanceOf(OMException.class, e.getCause()).getResult());
    assertEquals(1, countNodeRequests());

    submit(newRequest(Type.ListVolume));
    assertEquals(1, nodeRequests.get(nodeIds.get(0)).size());
    assertEquals(1, nodeRequests.get(nodeIds.get(1)).size());
  }

  private void submit(OMRequest request) throws ServiceException {
    provider.getProxy().proxy.submitRequest(null, request);
  }

  /** A gRPC channel stub for a single OM node that records requests and returns any configured failure. */
  private Channel newNodeChannel(String nodeId) {
    return new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        return new ClientCall<ReqT, RespT>() {
          private Listener<RespT> responseListener;

          @Override
          public void start(Listener<RespT> listener, Metadata headers) {
            this.responseListener = listener;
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
            OMRequest request = (OMRequest) message;
            nodeRequests.get(nodeId).add(request);
            StatusRuntimeException failure = failures.remove(nodeId);
            if (failure != null) {
              Metadata trailers = failure.getTrailers() != null ? failure.getTrailers() : new Metadata();
              responseListener.onClose(failure.getStatus(), trailers);
              return;
            }
            responseListener.onMessage((RespT) newResponse(request));
            responseListener.onClose(Status.OK, new Metadata());
          }
        };
      }

      @Override
      public String authority() {
        return nodeId;
      }
    };
  }

  private int countNodeRequests() {
    return nodeRequests.values().stream().mapToInt(List::size).sum();
  }

  /** The error that the OM gRPC server returns for an exception, see OzoneManagerServiceGrpc. */
  private static StatusRuntimeException toServerError(IOException e) {
    return OMGrpcError.toStatusRuntimeException(e);
  }

  /** An OM error with a field that the client does not know in the error oneof. */
  private static StatusRuntimeException newErrorUnknownToClient() {
    final UnknownFieldSet unknownError = UnknownFieldSet.newBuilder()
        .addField(1000, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.EMPTY).build())
        .build();
    final Metadata trailers = new Metadata();
    trailers.put(Metadata.Key.of("om-grpc-error-bin", Metadata.BINARY_BYTE_MARSHALLER),
        OMGrpcErrorProto.newBuilder().setUnknownFields(unknownError).build().toByteArray());
    return Status.INTERNAL.withDescription("unknown error").asRuntimeException(trailers);
  }

  private static OMRequest newRequest(Type cmdType) {
    return OMRequest.newBuilder()
        .setCmdType(cmdType)
        .setClientId("test")
        .build();
  }

  private static OMResponse newResponse(OMRequest request) {
    return OMResponse.newBuilder()
        .setCmdType(request.getCmdType())
        .setStatus(org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK)
        .build();
  }
}
