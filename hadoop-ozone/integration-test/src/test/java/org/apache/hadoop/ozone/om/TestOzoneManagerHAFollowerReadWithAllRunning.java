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
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_READ_BLACKLIST_USERS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.DIRECTORY_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.FILE_ALREADY_EXISTS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_A_FILE;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PARTIAL_DELETE;
import static org.apache.ozone.test.OzoneTestBase.uniqueObjectName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.PrivilegedExceptionAction;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.StorageType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneTestUtils;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.VolumeArgs;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFollowerReadFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMProxyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmMultipartInfo;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadCompleteList;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransport;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.Hadoop3OmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolClientSideTranslatorPB;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientAddressClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.ClientCallIdClientInterceptor;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OzoneManagerServiceGrpcBinding;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateVolumeRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ListVolumeRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ListVolumeRequest.Scope;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.VolumeInfo;
import org.apache.hadoop.ozone.protocolPB.OzoneManagerProtocolServerSideTranslatorPB;
import org.apache.hadoop.ozone.util.UUIDUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.tag.Flaky;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Ozone Manager HA follower read tests where all OMs are running throughout all tests.
 * @see TestOzoneManagerHAFollowerReadWithAllRunning
 */
public class TestOzoneManagerHAFollowerReadWithAllRunning extends OzoneManagerHAFollowerReadTests {

  private final Map<String, ManagedChannel> channels = new HashMap<>();

  @Test
  void testOMFollowerReadProxyProviderInitialization() {
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore());

    List<OMProxyInfo<OzoneManagerProtocolPB>> omProxies =
        followerReadFailoverProxyProvider.getOMProxies();

    assertEquals(getNumOfOMs(), omProxies.size());

    for (int i = 0; i < getNumOfOMs(); i++) {
      OzoneManager om = getCluster().getOzoneManager(i);
      InetSocketAddress omRpcServerAddr = om.getOmRpcServerAddr();
      boolean omClientProxyExists = false;
      for (OMProxyInfo<OzoneManagerProtocolPB> omProxyInfo : omProxies) {
        if (omProxyInfo.getAddress().equals(omRpcServerAddr)) {
          omClientProxyExists = true;
          break;
        }
      }
      assertTrue(omClientProxyExists,
          () -> "No Client Proxy for node " + om.getOMNodeId());
    }
  }

  private static Stream<Class<? extends OmTransportFactory>> followerReadTransportClasses() {
    return Stream.<Class<? extends OmTransportFactory>>of(
        Hadoop3OmTransportFactory.class,
        GrpcOmTransportFactory.class);
  }

  @ParameterizedTest
  @MethodSource("followerReadTransportClasses")
  void testFollowerReadTargetsFollower(Class<? extends OmTransportFactory> omTransportClass) throws Exception {
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    clientConf.set(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "LOCAL_LEASE");
    clientConf.set(OZONE_OM_TRANSPORT_CLASS, omTransportClass.getName());
    String leaderOMNodeId = getCluster().getOMLeader().getOMNodeId();
    OzoneManager followerOM = null;
    for (OzoneManager om : getCluster().getOzoneManagersList()) {
      if (!om.getOMNodeId().equals(leaderOMNodeId)) {
        followerOM = om;
        break;
      }
    }
    assertNotNull(followerOM);

    OzoneClient ozoneClient = null;
    try {
      ozoneClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf);
      ObjectStore objectStore = ozoneClient.getObjectStore();
      changeFollowerReadInitialProxy(objectStore, omTransportClass, leaderOMNodeId, followerOM.getOMNodeId());
      long previousLocalLeaseSuccess = followerOM.getMetrics().getNumFollowerReadLocalLeaseSuccess();

      objectStore.listVolumes("");

      long currentLocalLeaseSuccess = followerOM.getMetrics().getNumFollowerReadLocalLeaseSuccess();
      assertThat(currentLocalLeaseSuccess).isGreaterThan(previousLocalLeaseSuccess);
    } finally {
      IOUtils.closeQuietly(ozoneClient);
    }
  }

  private void changeFollowerReadInitialProxy(ObjectStore objectStore,
      Class<? extends OmTransportFactory> omTransportClass, String leaderOMNodeId, String followerOMNodeId)
      throws Exception {
    if (Hadoop3OmTransportFactory.class.equals(omTransportClass)) {
      HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
          OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore);
      followerReadFailoverProxyProvider.changeInitialProxyForTest(followerOMNodeId);
      return;
    }

    if (GrpcOmTransportFactory.class.equals(omTransportClass)) {
      GrpcOmTransport grpcOmTransport = OmTestUtil.getGrpcOmTransport(objectStore);
      grpcOmTransport.changeLeaderProxyForTest(leaderOMNodeId);
      grpcOmTransport.changeFollowerReadInitialProxy(followerOMNodeId);
      return;
    }

    throw new IllegalArgumentException("Unsupported OM transport class " + omTransportClass);
  }

  /**
   * Choose a follower to send the request, the returned exception should
   * include the suggested leader node.
   */
  @Test
  public void testFailoverWithSuggestedLeader() throws Exception {
    HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> omFailoverProxyProvider =
        OmTestUtil.getFailoverProxyProvider(getObjectStore());

    // Make sure All OMs are ready.
    createVolumeTest(true);

    String leaderOMNodeId = null;
    OzoneManager followerOM = null;
    for (OzoneManager om: getCluster().getOzoneManagersList()) {
      if (om.isLeaderReady()) {
        leaderOMNodeId = om.getOMNodeId();
      } else if (followerOM == null) {
        followerOM = om;
      }
    }
    assertNotNull(followerOM);
    assertNotNull(leaderOMNodeId);
    String leaderOMAddress = ((OMProxyInfo)
        omFailoverProxyProvider.getOMProxyMap().get(leaderOMNodeId))
        .getAddress().getAddress().toString();
    assertSame(OzoneManagerRatisServer.RaftServerStatus.NOT_LEADER,
        followerOM.getOmRatisServer().getLeaderStatus());

    CreateVolumeRequest.Builder req =
        CreateVolumeRequest.newBuilder();
    VolumeInfo volumeInfo = VolumeInfo.newBuilder()
        .setVolume("testvolume")
        .setAdminName("admin")
        .setOwnerName("admin")
        .build();
    req.setVolumeInfo(volumeInfo);

    OzoneManagerProtocolProtos.OMRequest writeRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(Type.CreateVolume)
            .setCreateVolumeRequest(req)
            .setVersion(ClientVersion.CURRENT.serialize())
            .setClientId(randomUUID().toString())
            .build();

    OzoneManagerProtocolServerSideTranslatorPB omServerProtocol =
        followerOM.getOmServerProtocol();
    ServiceException ex = assertThrows(ServiceException.class,
        () -> omServerProtocol.submitRequest(null, writeRequest));
    assertThat(ex).hasCauseInstanceOf(OMNotLeaderException.class)
        .hasMessageEndingWith("Suggested leader is OM:" + leaderOMNodeId + "[" + leaderOMAddress + "].");
  }

  /**
   * Test strong read-after-write consistency across clients. This means that
   * after a single client has finished writing, another client should be able
   * to immediately see the changes.
   */
  @Test
  @Flaky("HDDS-14741")
  void testLinearizableReadConsistency() throws Exception {
    // Setup another client
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    OzoneClient anotherClient = null;
    try {
      anotherClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf);
      ObjectStore anotherObjectStore = anotherClient.getObjectStore();

      // Ensure that the proxy provider of the two clients are not shared
      assertNotSame(
          OmTestUtil.getFailoverProxyProvider(getObjectStore()),
          OmTestUtil.getFailoverProxyProvider(anotherObjectStore));
      HadoopRpcOMFollowerReadFailoverProxyProvider otherClientFollowerReadProxyProvider =
          OmTestUtil.getFollowerReadFailoverProxyProvider(anotherObjectStore);
      assertNotSame(
          OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore()),
          otherClientFollowerReadProxyProvider);
      String initialProxyOmNodeId = otherClientFollowerReadProxyProvider.getCurrentProxy().getNodeId();

      // Setup the bucket and create a key with the default client
      OzoneBucket ozoneBucket = setupBucket();
      String key = createKey(ozoneBucket);

      // Immediately read using another client, this might or might
      // not be sent to the leader. Regardless, the other client should be
      // able to see the read immediately.
      OzoneKey keyReadFromAnotherClient = anotherObjectStore.getClientProxy().headObject(
          ozoneBucket.getVolumeName(), ozoneBucket.getName(), key);
      assertEquals(key, keyReadFromAnotherClient.getName());

      // Create a more keys
      for (int i = 0; i < 100; i++) {
        createKey(ozoneBucket);
      }

      List<OzoneKey> ozoneKeys = anotherObjectStore.getClientProxy().listKeys(
          ozoneBucket.getVolumeName(), ozoneBucket.getName(),
          null, null, 1000);
      assertEquals(101, ozoneKeys.size());
      // Since the OM node is normal, it should not failover
      assertEquals(initialProxyOmNodeId, otherClientFollowerReadProxyProvider.getCurrentProxy().getNodeId());
    } finally {
      IOUtils.closeQuietly(anotherClient);
    }
  }

  @Test
  void testRemoteUserPreservedForLinearizableRead() throws Exception {
    OzoneBucket bucket = setupBucket();
    String key = createKey(bucket);
    String deniedUserName = uniqueObjectName("denied-user");
    UserGroupInformation deniedUser = UserGroupInformation.createRemoteUser(deniedUserName);
    OzoneManager followerOM = getCluster().getOzoneManagersList().stream()
        .filter(om -> !om.isLeaderReady())
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("No follower OM available"));

    for (OzoneManager om : getCluster().getOzoneManagersList()) {
      om.getReconfigurationHandler().reconfigureProperty(OZONE_READ_BLACKLIST_USERS, deniedUserName);
    }

    try {
      long previousLinearizableRead = followerOM.getMetrics().getNumLinearizableRead();
      OMException exception = deniedUser.doAs((PrivilegedExceptionAction<OMException>) () -> {
        OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
        clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
        clientConf.set(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "LINEARIZABLE_ALLOW_FOLLOWER");
        clientConf.set(OZONE_OM_TRANSPORT_CLASS, Hadoop3OmTransportFactory.class.getName());
        try (OzoneClient deniedClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf)) {
          ObjectStore deniedObjectStore = deniedClient.getObjectStore();
          changeFollowerReadInitialProxy(deniedObjectStore, Hadoop3OmTransportFactory.class,
              getCluster().getOMLeader().getOMNodeId(), followerOM.getOMNodeId());
          return assertThrows(OMException.class, () -> deniedObjectStore.getClientProxy().headObject(
              bucket.getVolumeName(), bucket.getName(), key));
        }
      });

      assertEquals(OMException.ResultCodes.PERMISSION_DENIED, exception.getResult());
      assertThat(followerOM.getMetrics().getNumLinearizableRead()).isGreaterThan(previousLinearizableRead);
    } finally {
      for (OzoneManager om : getCluster().getOzoneManagersList()) {
        om.getReconfigurationHandler().reconfigureProperty(OZONE_READ_BLACKLIST_USERS, "");
      }
    }
  }

  @Test
  void testFileOperationsWithRecursive() throws Exception {
    OzoneBucket ozoneBucket = setupBucket();

    String data = "random data";

    // one level key name
    testCreateFile(ozoneBucket, randomUUID().toString(), data, true, false);

    // multi level key name
    String keyName = "dir1/dir2/dir3/file1";
    testCreateFile(ozoneBucket, keyName, data, true, false);

    String newData = "random data random data";

    // multi level key name with overwrite set.
    testCreateFile(ozoneBucket, keyName, newData, true, true);

    OMException ex = assertThrows(OMException.class,
        () -> testCreateFile(ozoneBucket, keyName, "any", true, false));
    assertEquals(FILE_ALREADY_EXISTS, ex.getResult());

    // Try now with a file name which is same as a directory.
    String dir = "folder/folder2";
    ozoneBucket.createDirectory(dir);
    ex = assertThrows(OMException.class,
        () -> testCreateFile(ozoneBucket, dir, "any", true, false));
    assertEquals(NOT_A_FILE, ex.getResult());
  }

  @Test
  void testKeysDelete() throws Exception {
    OzoneBucket ozoneBucket = setupBucket();
    String data = "random data";
    String keyName1 = "dir/file1";
    String keyName2 = "dir/file2";
    String keyName3 = "dir/file3";
    String keyName4 = "dir/file4";
    List<String> keyList1 = new ArrayList<>();
    keyList1.add(keyName2);
    keyList1.add(keyName3);

    testCreateFile(ozoneBucket, keyName1, data, true, false);
    testCreateFile(ozoneBucket, keyName2, data, true, false);
    testCreateFile(ozoneBucket, keyName3, data, true, false);
    testCreateFile(ozoneBucket, keyName4, data, true, false);

    // Delete keyName1 use deleteKey api.
    ozoneBucket.deleteKey(keyName1);

    // Delete keyName2 and keyName3 in keyList1 using the deleteKeys api.
    ozoneBucket.deleteKeys(keyList1);

    // In keyList2 keyName3 was previously deleted and KeyName4 exists .
    List<String> keyList2 = new ArrayList<>();
    keyList2.add(keyName3);
    keyList2.add(keyName4);

    // Because keyName3 has been deleted, there should be a KEY_NOT_FOUND
    // exception. In this case, we test for deletion failure.
    OMException ex = assertThrows(OMException.class,
        () -> ozoneBucket.deleteKeys(keyList2));
    // The expected exception PARTIAL_DELETE, as if not able to delete, we
    // return error codee PARTIAL_DElETE.
    assertEquals(PARTIAL_DELETE, ex.getResult());
  }

  @Test
  void testFileOperationsWithNonRecursive() throws Exception {
    OzoneBucket ozoneBucket = setupBucket();

    String data = "random data";

    // one level key name
    testCreateFile(ozoneBucket, randomUUID().toString(), data, false, false);

    // multi level key name
    String keyName = "dir1/dir2/dir3/file1";

    // Should fail, as this is non-recursive and no parent directories exist
    try {
      testCreateFile(ozoneBucket, keyName, data, false, false);
    } catch (OMException ex) {
      assertEquals(DIRECTORY_NOT_FOUND, ex.getResult());
    }

    // create directory, now this should pass.
    ozoneBucket.createDirectory("dir1/dir2/dir3");
    testCreateFile(ozoneBucket, keyName, data, false, false);
    data = "random data random data";

    // multi level key name with overwrite set.
    testCreateFile(ozoneBucket, keyName, data, false, true);

    OMException ex = assertThrows(OMException.class,
        () -> testCreateFile(ozoneBucket, keyName, "any", false, false));
    assertEquals(FILE_ALREADY_EXISTS, ex.getResult());

    // Try now with a file which already exists under the path
    ozoneBucket.createDirectory("folder1/folder2/folder3/folder4");

    testCreateFile(ozoneBucket, "folder1/folder2/folder3/folder4/file1", data,
        false, false);

    testCreateFile(ozoneBucket, "folder1/folder2/folder3/file1", data, false,
        false);

    // Try now with a file under path already. This should fail.
    String dir = "folder/folder2";
    ozoneBucket.createDirectory(dir);
    ex = assertThrows(OMException.class,
        () -> testCreateFile(ozoneBucket, dir, "any", false, false)
    );
    assertEquals(NOT_A_FILE, ex.getResult());
  }

  private OzoneVolume createAndCheckVolume(String volumeName)
      throws Exception {
    String userName = "user" + RandomStringUtils.secure().nextNumeric(5);
    String adminName = "admin" + RandomStringUtils.secure().nextNumeric(5);
    VolumeArgs createVolumeArgs = VolumeArgs.newBuilder()
        .setOwner(userName)
        .setAdmin(adminName)
        .build();

    ObjectStore objectStore = getObjectStore();
    objectStore.createVolume(volumeName, createVolumeArgs);

    OzoneVolume retVolume = objectStore.getVolume(volumeName);

    assertEquals(volumeName, retVolume.getName());
    assertEquals(userName, retVolume.getOwner());
    assertEquals(adminName, retVolume.getAdmin());

    return retVolume;
  }

  @Test
  public void testAllVolumeOperations() throws Exception {
    String volumeName = uniqueObjectName("volume");

    createAndCheckVolume(volumeName);

    ObjectStore objectStore = getObjectStore();
    objectStore.deleteVolume(volumeName);

    OzoneTestUtils.expectOmException(OMException.ResultCodes.VOLUME_NOT_FOUND,
        () -> objectStore.getVolume(volumeName));

    OzoneTestUtils.expectOmException(OMException.ResultCodes.VOLUME_NOT_FOUND,
        () -> objectStore.deleteVolume(volumeName));
  }

  @Test
  public void testAllBucketOperations() throws Exception {
    String volumeName = uniqueObjectName("volume");
    String bucketName = uniqueObjectName("bucket");

    OzoneVolume retVolume = createAndCheckVolume(volumeName);

    BucketArgs bucketArgs =
        BucketArgs.newBuilder().setStorageType(StorageType.DISK)
            .setVersioning(true).build();


    retVolume.createBucket(bucketName, bucketArgs);


    OzoneBucket ozoneBucket = retVolume.getBucket(bucketName);

    assertEquals(volumeName, ozoneBucket.getVolumeName());
    assertEquals(bucketName, ozoneBucket.getName());
    assertTrue(ozoneBucket.getVersioning());
    assertEquals(StorageType.DISK, ozoneBucket.getStorageType());
    assertFalse(ozoneBucket.getCreationTime().isAfter(Instant.now()));


    // Change versioning to false
    ozoneBucket.setVersioning(false);

    ozoneBucket = retVolume.getBucket(bucketName);
    assertFalse(ozoneBucket.getVersioning());

    retVolume.deleteBucket(bucketName);

    OzoneTestUtils.expectOmException(OMException.ResultCodes.BUCKET_NOT_FOUND,
        () -> retVolume.deleteBucket(bucketName));
  }

  @Test
  void testOMResponseLeaderOmNodeId() throws Exception {
    HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> omFailoverProxyProvider =
        OmTestUtil.getFailoverProxyProvider(getObjectStore());
    HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
        OmTestUtil.getFollowerReadFailoverProxyProvider(getObjectStore());

    // Make sure All OMs are ready
    createVolumeTest(true);

    // The OMFailoverProxyProvider will point to the current leader OM node.
    String leaderOMNodeId = omFailoverProxyProvider.getCurrentProxyOMNodeId();
    String initialNextProxyOmNodeId = omFailoverProxyProvider.getNextProxyOMNodeId();
    OzoneManager followerOM = null;
    for (OzoneManager om: getCluster().getOzoneManagersList()) {
      if (!om.isLeaderReady()) {
        followerOM = om;
        break;
      }
    }
    assertNotNull(followerOM);
    assertSame(OzoneManagerRatisServer.RaftServerStatus.NOT_LEADER,
        followerOM.getOmRatisServer().getLeaderStatus());


    ListVolumeRequest req =
        ListVolumeRequest.newBuilder()
            .setScope(Scope.VOLUMES_BY_USER)
            .build();

    OzoneManagerProtocolProtos.OMRequest readRequest =
        OzoneManagerProtocolProtos.OMRequest.newBuilder()
            .setCmdType(Type.ListVolume)
            .setListVolumeRequest(req)
            .setVersion(ClientVersion.CURRENT.serialize())
            .setClientId(randomUUID().toString())
            .build();

    OmTransport omTransport = ((OzoneManagerProtocolClientSideTranslatorPB)
        getObjectStore().getClientProxy().getOzoneManagerClient()).getTransport();
    followerReadFailoverProxyProvider.changeInitialProxyForTest(followerOM.getOMNodeId());
    OMResponse omResponse = omTransport.submitRequest(readRequest);

    // The returned OM response should be the same as the actual leader OM node ID
    assertEquals(leaderOMNodeId, omResponse.getLeaderOMNodeId());
    // There should not be any change in the leader proxy's next proxy OM node ID
    assertEquals(initialNextProxyOmNodeId, omFailoverProxyProvider.getNextProxyOMNodeId());
  }

  @Test
  void testClientWithFollowerReadDisabled() throws Exception {
    // Setup a client with follower read disabled
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, false);
    OzoneClient leaderOnlyClient = null;
    try {
      // This will trigger getServiceId so the client should point to the leader
      leaderOnlyClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf);
      ObjectStore leaderOnlyObjectStore = leaderOnlyClient.getObjectStore();
      // FollowerReadProxyProvider is the unified proxy provider regardless of whether follower
      // read is enabled or not
      assertNotNull(OmTestUtil.getFollowerReadFailoverProxyProvider(leaderOnlyObjectStore));
      HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> leaderProxyProvider =
          OmTestUtil.getFailoverProxyProvider(leaderOnlyObjectStore);

      // The OMFailoverProxyProvider will point to the current leader OM node.
      OzoneManager currentLeader = getCluster().getOMLeader();
      assertNotNull(currentLeader);
      String leaderOMNodeId = currentLeader.getOMNodeId();

      assertNotNull(leaderOMNodeId);
      assertEquals(leaderOMNodeId, leaderProxyProvider.getCurrentProxyOMNodeId());

      // Try to transfer leadership
      List<OzoneManager> originalOMs = getCluster().getOzoneManagersList();
      OzoneManager newLeader = getCluster().transferOMLeadershipToAnotherNode(currentLeader);
      assertNotEquals(currentLeader.getOMNodeId(), newLeader.getOMNodeId());
      assertEquals(originalOMs, getCluster().getOzoneManagersList());
      for (int i = 0; i < originalOMs.size(); i++) {
        assertSame(originalOMs.get(i), getCluster().getOzoneManager(i));
      }

      // Do some reads and ensure that the client will failover to the new leader
      leaderOnlyObjectStore.getS3Volume();
      assertEquals(newLeader.getOMNodeId(), leaderProxyProvider.getCurrentProxyOMNodeId());
    } finally {
      IOUtils.closeQuietly(leaderOnlyClient);
    }

  }

  @Test
  void testClientWithLinearizableLeaderRead() throws Exception {
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, false);
    clientConf.set(OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY, "LINEARIZABLE_LEADER_ONLY");

    OzoneClient ozoneClient = null;
    try {
      ozoneClient = OzoneClientFactory.getRpcClient(clientConf);
      ObjectStore objectStore = ozoneClient.getObjectStore();
      HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> leaderFailoverProxyProvider =
          OmTestUtil.getFailoverProxyProvider(objectStore);
      OzoneManager leaderOM = getCluster().getOMLeader();
      long previousLinearizableRead = leaderOM.getMetrics().getNumLinearizableRead();

      // Trigger linearizable leader read
      objectStore.listVolumes("");

      // Get the leader OM node ID
      String leaderOMNodeId = leaderFailoverProxyProvider.getCurrentProxyOMNodeId();

      assertEquals(leaderOM.getOMNodeId(), leaderOMNodeId);
      leaderOM.getMetrics().getNumLinearizableRead();
      long currentLinearizableRead = leaderOM.getMetrics().getNumLinearizableRead();
      assertThat(currentLinearizableRead).isGreaterThan(previousLinearizableRead);
    } finally {
      IOUtils.closeQuietly(ozoneClient);
    }
  }

  @Test
  void testClientWithLocalLeaseEnabled() throws Exception {
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    clientConf.set(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "LOCAL_LEASE");
    OzoneClient ozoneClient = null;
    try {
      ozoneClient = OzoneClientFactory.getRpcClient(clientConf);
      ObjectStore objectStore = ozoneClient.getObjectStore();
      HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
          OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore);
      assertNotNull(followerReadFailoverProxyProvider);
      assertTrue(followerReadFailoverProxyProvider.isOmServiceSupportsFollowerRead());

      Map<String, Long> previousLocalLeaseSuccess = new HashMap<>();
      for (OzoneManager om : getCluster().getOzoneManagersList()) {
        previousLocalLeaseSuccess.put(om.getOMNodeId(), om.getMetrics().getNumFollowerReadLocalLeaseSuccess());
      }

      objectStore.listVolumes("");
      OMProxyInfo<OzoneManagerProtocolPB> lastProxy =
          (OMProxyInfo<OzoneManagerProtocolPB>) followerReadFailoverProxyProvider.getLastProxy();
      assertNotNull(lastProxy);
      OzoneManager ozoneManager = getCluster().getOzoneManager(lastProxy.getNodeId());
      assertNotNull(ozoneManager);
      long currentLocalLeaseSuccess = ozoneManager.getMetrics().getNumFollowerReadLocalLeaseSuccess();
      assertThat(currentLocalLeaseSuccess).isGreaterThan(previousLocalLeaseSuccess.get(lastProxy.getNodeId()));
    } finally {
      IOUtils.closeQuietly(ozoneClient);
    }
  }

  @Test
  void testAllowLeaderSkipLinearizableRead() throws Exception {
    OzoneManager leaderOM = getCluster().getOMLeader();
    OzoneConfiguration oldConf = leaderOM.getConfiguration();
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    OzoneClient ozoneClient = null;
    try {
      ozoneClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf);
      ObjectStore objectStore = ozoneClient.getObjectStore();
      HadoopRpcOMFollowerReadFailoverProxyProvider followerReadFailoverProxyProvider =
          OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore);

      OzoneConfiguration newConf = new OzoneConfiguration(oldConf);
      newConf.setBoolean("ozone.om.allow.leader.skip.linearizable.read", true);
      leaderOM.setConfiguration(newConf);
      long previousLeaderSkip = leaderOM.getMetrics().getNumLeaderSkipLinearizableRead();
      followerReadFailoverProxyProvider.changeInitialProxyForTest(leaderOM.getOMNodeId());
      objectStore.listVolumes("");
      long currentLeaderSkip = leaderOM.getMetrics().getNumLeaderSkipLinearizableRead();
      assertThat(currentLeaderSkip).isGreaterThan(previousLeaderSkip);

      newConf = new OzoneConfiguration(oldConf);
      newConf.setBoolean("ozone.om.allow.leader.skip.linearizable.read", false);
      leaderOM.setConfiguration(newConf);
      long previousLinearizableRead = leaderOM.getMetrics().getNumLinearizableRead();
      followerReadFailoverProxyProvider.changeInitialProxyForTest(leaderOM.getOMNodeId());
      objectStore.listVolumes("");
      assertEquals(currentLeaderSkip, leaderOM.getMetrics().getNumLeaderSkipLinearizableRead());
      assertThat(leaderOM.getMetrics().getNumLinearizableRead()).isGreaterThan(previousLinearizableRead);
    } finally {
      leaderOM.setConfiguration(oldConf);
      IOUtils.closeQuietly(ozoneClient);
    }
  }

  @Test
  void testAllowFollowerReadLocalLease() throws Exception {
    String leaderOMNodeId = getCluster().getOMLeader().getOMNodeId();
    OzoneManager followerOM = null;
    for (OzoneManager om : getCluster().getOzoneManagersList()) {
      if (!om.getOMNodeId().equals(leaderOMNodeId)) {
        followerOM = om;
        break;
      }
    }
    assertNotNull(followerOM);
    OzoneConfiguration oldConf = followerOM.getConfiguration();
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, true);
    clientConf.set(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY, "LOCAL_LEASE");
    try {
      // All local lease reads should fail since the lease time is negative
      OzoneConfiguration newConf = new OzoneConfiguration(oldConf);
      newConf.setBoolean("ozone.om.follower.read.local.lease.enabled", true);
      newConf.setLong("ozone.om.follower.read.local.lease.time.ms", -1000);
      followerOM.setConfiguration(newConf);
      long previousLocalLeaseSuccess = followerOM.getMetrics().getNumFollowerReadLocalLeaseSuccess();
      long previousLocalLeaseFailTime = followerOM.getMetrics().getNumFollowerReadLocalLeaseFailTime();
      listVolumesFromOM(clientConf, followerOM.getOMNodeId());
      assertEquals(previousLocalLeaseSuccess, followerOM.getMetrics().getNumFollowerReadLocalLeaseSuccess());
      assertThat(followerOM.getMetrics().getNumFollowerReadLocalLeaseFailTime())
          .isGreaterThan(previousLocalLeaseFailTime);

      // Setting the local lease time and log limit to -1 allow infinite lag
      newConf = new OzoneConfiguration(oldConf);
      newConf.setBoolean("ozone.om.follower.read.local.lease.enabled", true);
      newConf.setLong("ozone.om.follower.read.local.lease.time.ms", -1);
      newConf.setLong("ozone.om.follower.read.local.lease.log.limit", -1);
      followerOM.setConfiguration(newConf);
      listVolumesFromOM(clientConf, followerOM.getOMNodeId());
      assertThat(followerOM.getMetrics().getNumFollowerReadLocalLeaseSuccess())
          .isGreaterThan(previousLocalLeaseSuccess);
    } finally {
      followerOM.setConfiguration(oldConf);
    }
  }

  /**
   * Lists volumes with a new client, since a client disables follower read after a local lease failure.
   */
  private void listVolumesFromOM(OzoneConfiguration clientConf, String omNodeId) throws Exception {
    try (OzoneClient ozoneClient = OzoneClientFactory.getRpcClient(getOmServiceId(), clientConf)) {
      ObjectStore objectStore = ozoneClient.getObjectStore();
      OmTestUtil.getFollowerReadFailoverProxyProvider(objectStore).changeInitialProxyForTest(omNodeId);
      objectStore.listVolumes("");
    }
  }

  // The tests below check that OM finds a write that is resent over gRPC with the same client ID and call ID in its
  // retry cache, like a write that S3 Gateway resends after a lost reply or a failover.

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
    OmKeyArgs keyArgs = new OmKeyArgs.Builder()
        .setVolumeName(bucket.getVolumeName())
        .setBucketName(bucket.getName())
        .setKeyName(keyName)
        .setOwnerName(UserGroupInformation.getCurrentUser().getShortUserName())
        .setReplicationConfig(RatisReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setLocationInfoList(Collections.emptyList())
        .build();
    OzoneConfiguration clientConf = new OzoneConfiguration(getConf());
    clientConf.setLong(OzoneConfigKeys.OZONE_CLIENT_WAIT_BETWEEN_RETRIES_MILLIS_KEY, 100);
    OzoneManager leader = getCluster().waitForLeaderOM();
    LoseCommitKeyReply loseCommitKeyReply = new LoseCommitKeyReply();
    ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", grpcPort(leader))
        .usePlaintext()
        .intercept(new ClientAddressClientInterceptor(), new ClientCallIdClientInterceptor(), loseCommitKeyReply)
        .build();
    GrpcOmTransport transport = new GrpcOmTransport(clientConf, UserGroupInformation.getCurrentUser(), getOmServiceId());
    try {
      // The channel of an OM is set only before the transport sends it a request.
      transport.startClient(leader.getOMNodeId(), channel);
      transport.changeLeaderProxyForTest(leader.getOMNodeId());
      OzoneManagerProtocolClientSideTranslatorPB omClient =
          new OzoneManagerProtocolClientSideTranslatorPB(transport, randomUUID().toString());
      // Lets GrpcOmTransport learn that every OM uses the client ID and call ID for its retry cache.
      omClient.getServiceList();

      // GrpcOmTransport resends CommitKey after its reply is lost. Without the retry cache, the resent CommitKey
      // would fail with KEY_NOT_FOUND, as the open key was removed by the first one.
      OpenKeySession session = omClient.openKey(keyArgs);
      omClient.commitKey(keyArgs, session.getId());
    } finally {
      transport.close();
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
