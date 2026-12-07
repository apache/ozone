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

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.UUID.randomUUID;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmMultipartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadCompleteList;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolClientSideTranslatorPB;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientAddressClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OzoneManagerServiceGrpcBinding;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateVolumeRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.VolumeInfo;
import org.apache.hadoop.ozone.util.UUIDUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.thirdparty.io.grpc.CallOptions;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ClientCall;
import org.apache.ratis.thirdparty.io.grpc.ClientInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.ForwardingClientCall;
import org.apache.ratis.thirdparty.io.grpc.ForwardingClientCallListener;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Test that OM finds a write that is resent over gRPC with the same client ID and call ID in its retry cache,
 * like a write that S3 Gateway resends after a lost reply or a failover.
 */
public class TestOzoneManagerHAGrpcRetryCache extends AbstractOzoneManagerHATest {

  private final Map<String, ManagedChannel> channels = new HashMap<>();

  @BeforeAll
  public static void init() throws Exception {
    initCluster(false, conf -> conf.setBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, true));
  }

  @AfterEach
  public void closeChannels() {
    channels.values().forEach(ManagedChannel::shutdownNow);
    channels.clear();
  }

  @Test
  public void testCreateVolumeIsNotRunAgain() throws Exception {
    byte[] clientId = UUIDUtil.randomUUIDBytes();
    OMRequest request = createVolumeRequest();
    OzoneManager leader = getCluster().waitForLeaderOM();

    assertEquals(Status.OK, submit(leader, request, clientId, 1).getStatus());
    assertEquals(Status.OK, submit(leader, request, clientId, 1).getStatus());
    // The same client ID with another call ID is a new request, so OM runs it.
    assertEquals(Status.VOLUME_ALREADY_EXISTS, submit(leader, request, clientId, 2).getStatus());
  }

  @Test
  public void testCreateVolumeIsNotRunAgainAfterLeaderChange() throws Exception {
    byte[] clientId = UUIDUtil.randomUUIDBytes();
    OMRequest request = createVolumeRequest();
    OzoneManager oldLeader = getCluster().waitForLeaderOM();
    assertEquals(Status.OK, submit(oldLeader, request, clientId, 1).getStatus());

    OzoneManager newLeader = getCluster().transferOMLeadershipToAnotherNode(oldLeader);
    assertNotEquals(oldLeader.getOMNodeId(), newLeader.getOMNodeId());

    assertEquals(Status.OK, submit(newLeader, request, clientId, 1).getStatus());
    assertEquals(Status.VOLUME_ALREADY_EXISTS, submit(newLeader, request, clientId, 2).getStatus());
  }

  @Test
  public void testCommitKeyIsNotRunAgain() throws Exception {
    OzoneBucket bucket = setupBucket();
    String keyName = "key" + randomUUID();
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName(bucket.getVolumeName())
        .setBucketName(bucket.getName())
        .setKeyName(keyName)
        .setOwnerName(UserGroupInformation.getCurrentUser().getShortUserName())
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setLocationInfoList(Collections.emptyList())
        .build();
    OzoneManagerProtocolClientSideTranslatorPB omClient = resendingClient();

    // Without the retry cache, the resent CreateKey would open another key and the resent CommitKey would fail
    // with KEY_NOT_FOUND, as the open key was removed by the first one.
    OpenKeySession session = omClient.openKey(keyArgs);
    omClient.commitKey(keyArgs, session.getId());

    assertEquals(0, bucket.getKey(keyName).getDataSize());
  }

  @Test
  public void testCompleteMultipartUploadIsNotRunAgain() throws Exception {
    OzoneBucket bucket = setupBucket();
    String keyName = "key" + randomUUID();
    OmMultipartInfo multipartInfo = bucket.initiateMultipartUpload(keyName);
    byte[] data = "data".getBytes(UTF_8);
    String eTag;
    try (OzoneOutputStream out = bucket.createMultipartKey(keyName, data.length, 1, multipartInfo.getUploadID())) {
      out.getMetadata().put(OzoneConsts.ETAG, DigestUtils.md5Hex(data));
      out.write(data);
      out.close();
      eTag = out.getCommitUploadPartInfo().getETag();
    }
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName(bucket.getVolumeName())
        .setBucketName(bucket.getName())
        .setKeyName(keyName)
        .setMultipartUploadID(multipartInfo.getUploadID())
        .setOwnerName(UserGroupInformation.getCurrentUser().getShortUserName())
        .build();

    // Without the retry cache, the resent request would fail with NO_SUCH_MULTIPART_UPLOAD_ERROR.
    resendingClient().completeMultipartUpload(keyArgs,
        new OmMultipartUploadCompleteList(Collections.singletonMap(1, eTag)));

    assertEquals(data.length, bucket.getKey(keyName).getDataSize());
  }

  @Test
  public void testCommitKeyWithLostReplyIsNotRunAgainByGrpcOmTransport() throws Exception {
    OzoneBucket bucket = setupBucket();
    String keyName = "key" + randomUUID();
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.set(OZONE_OM_TRANSPORT_CLASS, GrpcOmTransportFactory.class.getName());
    clientConf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 100);
    OzoneManager leader = getCluster().waitForLeaderOM();
    LoseCommitKeyReply loseCommitKeyReply = new LoseCommitKeyReply();
    ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", grpcPort(leader))
        .usePlaintext()
        .intercept(new ClientAddressClientInterceptor(), new ClientCallIdClientInterceptor(), loseCommitKeyReply)
        .build();
    try (OzoneClient client = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf)) {
      OmTestUtil.getGrpcOmTransport(client.getObjectStore()).startClient(leader.getOMNodeId(), channel);

      // GrpcOmTransport resends CommitKey after its reply is lost. Without the retry cache, the resent CommitKey
      // would fail with KEY_NOT_FOUND, as the open key was removed by the first one.
      client.getObjectStore().getVolume(bucket.getVolumeName()).getBucket(bucket.getName())
          .createKey(keyName, 0).close();
    } finally {
      channel.shutdownNow();
    }

    assertEquals(1, loseCommitKeyReply.lostReplies.get());
    assertEquals(0, bucket.getKey(keyName).getDataSize());
  }

  private static OMRequest createVolumeRequest() throws IOException {
    String userName = UserGroupInformation.getCurrentUser().getShortUserName();
    return OMRequest.newBuilder()
        .setCmdType(Type.CreateVolume)
        .setClientId(randomUUID().toString())
        .setCreateVolumeRequest(CreateVolumeRequest.newBuilder()
            .setVolumeInfo(VolumeInfo.newBuilder()
                .setVolume("vol" + randomUUID())
                .setOwnerName(userName)
                .setAdminName(userName)))
        .build();
  }

  /** @return a client that sends every request to the leader twice, with the same client ID and call ID. */
  private OzoneManagerProtocolClientSideTranslatorPB resendingClient() throws Exception {
    byte[] clientId = UUIDUtil.randomUUIDBytes();
    AtomicInteger callIdCounter = new AtomicInteger();
    OzoneManager leader = getCluster().waitForLeaderOM();
    OmTransport transport = new OmTransport() {
      @Override
      public OMResponse submitRequest(OMRequest payload) throws IOException {
        int callId = callIdCounter.incrementAndGet();
        OMResponse first = submit(leader, payload, clientId, callId);
        OMResponse resent = submit(leader, payload, clientId, callId);
        assertEquals(Status.OK, first.getStatus(), first::toString);
        // OM returns the reply of the first request from its retry cache, so the resent reply is the same.
        assertEquals(first, resent);
        return resent;
      }

      @Override
      public Text getDelegationTokenService() {
        return null;
      }

      @Override
      public void close() {
      }
    };
    return new OzoneManagerProtocolClientSideTranslatorPB(transport, randomUUID().toString());
  }

  private OMResponse submit(OzoneManager om, OMRequest request, byte[] clientId, int callId) {
    ManagedChannel channel = channels.computeIfAbsent(om.getOMNodeId(), nodeId ->
        NettyChannelBuilder.forAddress("localhost", grpcPort(om))
            .usePlaintext()
            .intercept(new ClientCallIdClientInterceptor())
            .build());
    Context context = Context.current()
        .withValue(GrpcClientConstants.CLIENT_ID_CTX_KEY, clientId)
        .withValue(GrpcClientConstants.CALL_ID_CTX_KEY, callId);
    Context previous = context.attach();
    try {
      return OzoneManagerServiceGrpcBinding.submitRequest(channel, request);
    } finally {
      context.detach(previous);
    }
  }

  private int grpcPort(OzoneManager om) {
    return om.getConfiguration().getInt(
        ConfUtils.addKeySuffixes(OMConfigKeys.OZONE_OM_GRPC_PORT_KEY, getOmServiceId(), om.getOMNodeId()), 0);
  }

  /** Loses the reply of the first CommitKey that OM ran, like a connection that breaks before the reply arrives. */
  private static final class LoseCommitKeyReply implements ClientInterceptor {
    private static final org.apache.ratis.thirdparty.io.grpc.Status REPLY_LOST =
        org.apache.ratis.thirdparty.io.grpc.Status.UNAVAILABLE.withDescription("reply lost");

    private final AtomicInteger lostReplies = new AtomicInteger();

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method,
        CallOptions callOptions, Channel next) {
      return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
        @Override
        public void start(Listener<RespT> listener, Metadata headers) {
          super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(listener) {
            private boolean lost;

            @Override
            public void onMessage(RespT message) {
              OMResponse response = (OMResponse) message;
              if (response.getCmdType() == Type.CommitKey && response.getStatus() == Status.OK
                  && lostReplies.compareAndSet(0, 1)) {
                lost = true;
                return;
              }
              super.onMessage(message);
            }

            @Override
            public void onClose(org.apache.ratis.thirdparty.io.grpc.Status status, Metadata trailers) {
              super.onClose(lost ? REPLY_LOST : status, trailers);
            }
          }, headers);
        }
      };
    }
  }
}
