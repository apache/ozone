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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.OzoneConsts.TRANSACTION_INFO_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMStorage;
import org.apache.hadoop.ozone.om.OmConfig;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ha.OMServiceManager;
import org.apache.hadoop.ozone.om.helpers.OMNodeDetails;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.security.OMCertificateClient;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.util.ExitUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test OM Ratis server.
 */
public class TestOzoneManagerRatisServer {
  @TempDir
  private Path folder;

  private OzoneConfiguration conf;
  private OzoneManagerRatisServer omRatisServer;
  private String clientId = UUID.randomUUID().toString();
  private static final long RATIS_RPC_TIMEOUT = 500L;
  private static final String CURRENT_RETRY_CACHE_KEY =
      OMConfigKeys.OZONE_OM_HA_PREFIX + "." + RaftServerConfigKeys.RetryCache.EXPIRY_TIME_KEY;
  private static final String DEPRECATED_RETRY_CACHE_KEY = "ozone.om.ratis.server.retry.cache.timeout";
  private OMMetadataManager omMetadataManager;
  private OzoneManager ozoneManager;
  private OMNodeDetails omNodeDetails;
  private SecurityConfig secConfig;
  private OMCertificateClient certClient;

  @BeforeAll
  public static void setup() {
    ExitUtils.disableSystemExit();
  }
  
  @BeforeEach
  public void init(@TempDir Path metaDirPath) throws Exception {
    conf = new OzoneConfiguration();
    String omID = UUID.randomUUID().toString();
    conf.set(HddsConfigKeys.OZONE_METADATA_DIRS, metaDirPath.toString());
    conf.setTimeDuration(OMConfigKeys.OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY,
        RATIS_RPC_TIMEOUT, TimeUnit.MILLISECONDS);
    int ratisPort = conf.getInt(
        OMConfigKeys.OZONE_OM_RATIS_PORT_KEY,
        OMConfigKeys.OZONE_OM_RATIS_PORT_DEFAULT);
    InetSocketAddress rpcAddress = new InetSocketAddress(
        InetAddress.getLocalHost(), 0);
    omNodeDetails = new OMNodeDetails.Builder()
        .setRpcAddress(rpcAddress)
        .setRatisPort(ratisPort)
        .setOMNodeId(omID)
        .setOMServiceId(OzoneConsts.OM_SERVICE_ID_DEFAULT)
        .build();
    OMStorage omStorage = mock(OMStorage.class);
    when(omStorage.getOmCertSerialId()).thenReturn(null);
    when(omStorage.getClusterID()).thenReturn("test");
    when(omStorage.getOmId()).thenReturn(UUID.randomUUID().toString());
    // Starts a single node Ratis server
    ozoneManager = mock(OzoneManager.class);
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration,
        ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    when(ozoneManager.getTransactionInfo()).thenReturn(TransactionInfo.DEFAULT_VALUE);
    when(ozoneManager.getConfiguration()).thenReturn(conf);
    final OmConfig omConfig = conf.getObject(OmConfig.class);
    when(ozoneManager.getConfig()).thenReturn(omConfig);
    secConfig = new SecurityConfig(conf);
    HddsProtos.OzoneManagerDetailsProto omInfo =
        OzoneManager.getOmDetailsProto(conf, omID);
    certClient =
        new OMCertificateClient(
            secConfig, null, omStorage, omInfo, "", null, null, null);
    omRatisServer = OzoneManagerRatisServer.newOMRatisServer(conf, ozoneManager,
      omNodeDetails, Collections.emptyMap(), secConfig, certClient, false);
    omRatisServer.start();
  }

  @AfterEach
  public void shutdown() throws IOException {
    if (omRatisServer != null) {
      omRatisServer.stop();
    }
    certClient.close();
  }

  /**
   * Start a OM Ratis Server and checks its state.
   */
  @Test
  public void testStartOMRatisServer() throws Exception {
    assertEquals(LifeCycle.State.RUNNING,
        omRatisServer.getServerState(),
        "Ratis Server should be in running state");
  }

  /**
   * RaftPeer.address must preserve the configured host string
   * verbatim -- not a Java-resolved {@code InetSocketAddress} form. When
   * the operator configured a hostname, the hostname must survive into
   * RaftPeer.address so gRPC's {@code DnsNameResolver} can re-resolve it
   * on connection failure (Kubernetes pod restarts). When the operator
   * configured an IP literal, that literal must survive too. The
   * regression this test guards is "{@code createRaftPeer} pre-resolved
   * a hostname into a numeric IP and handed the resolved form to
   * RaftPeer," which would freeze the gRPC channel at that IP for the
   * channel's lifetime.
   */
  @Test
  public void testCreateRaftPeerUsesHostnameAddress() {
    String hostname = "om-2.om.example.svc.cluster.local";
    int rpcPort = 9862;
    int ratisPort = 9872;
    OMNodeDetails peer = new OMNodeDetails.Builder()
        .setOMServiceId("test-service")
        .setOMNodeId("om2")
        .setHostAddress(hostname)
        .setRpcPort(rpcPort)
        .setRatisPort(ratisPort)
        .build();

    org.apache.ratis.protocol.RaftPeer raftPeer =
        OzoneManagerRatisServer.createRaftPeer(peer);
    String addr = raftPeer.getAddress();
    assertEquals(hostname + ":" + ratisPort, addr,
        "RaftPeer address must preserve the configured host string "
            + "verbatim. The configured hostname must survive into "
            + "RaftPeer so gRPC can re-resolve it -- pre-resolving into a "
            + "numeric IP would freeze the channel at that IP for its "
            + "lifetime.");
    // Defensive: the configured hostname must not have been pre-resolved
    // into a numeric IPv4 octet form before reaching RaftPeer.
    String host = addr.substring(0, addr.lastIndexOf(':'));
    assertThat(host).doesNotMatch("^\\d{1,3}(\\.\\d{1,3}){3}$");
  }

  /**
   * A leader's own peer list changes only when a configuration entry is applied and needs local config for the
   * node, so it can miss a member of the Raft group. Removing another member must not drop that member, and the
   * member itself must be removable.
   */
  @Test
  public void testRemoveKeepsMemberMissingFromLocalPeerList(@TempDir Path metaDirPath) throws Exception {
    OMNodeDetails listener1 = peerNode("listener1", 1, true);
    OMNodeDetails listener2 = peerNode("listener2", 2, true);
    startWithPeers(metaDirPath, listener1, listener2);
    omRatisServer.removeRaftPeer(listener2);
    assertThat(omRatisServer.doesPeerExist(listener2.getNodeId())).isFalse();

    omRatisServer.removeOMFromRatisRing(listener1.getNodeId());

    assertThat(raftConfPeerIds(RaftPeerRole.FOLLOWER)).containsExactly(omNodeDetails.getNodeId());
    assertThat(raftConfPeerIds(RaftPeerRole.LISTENER)).containsExactly(listener2.getNodeId());

    omRatisServer.removeOMFromRatisRing(listener2.getNodeId());

    assertThat(raftConfPeerIds(RaftPeerRole.FOLLOWER)).containsExactly(omNodeDetails.getNodeId());
    assertThat(raftConfPeerIds(RaftPeerRole.LISTENER)).isEmpty();
  }

  /**
   * The role in a leader's own peer list comes from its local config and can differ from the role the member has
   * in the Raft group. Removing another member must leave the role as it is in the Raft group.
   */
  @Test
  public void testRemoveKeepsRoleOfOtherMembers(@TempDir Path metaDirPath) throws Exception {
    OMNodeDetails listener1 = peerNode("listener1", 1, true);
    OMNodeDetails listener2 = peerNode("listener2", 2, true);
    startWithPeers(metaDirPath, listener1, listener2);
    omRatisServer.addRaftPeer(peerNode(listener1.getNodeId(), 1, false));

    omRatisServer.removeOMFromRatisRing(listener2.getNodeId());

    assertThat(raftConfPeerIds(RaftPeerRole.FOLLOWER)).containsExactly(omNodeDetails.getNodeId());
    assertThat(raftConfPeerIds(RaftPeerRole.LISTENER)).containsExactly(listener1.getNodeId());
  }

  /**
   * Adding an OM that is already in the Raft group, as when a bootstrap is retried, must keep the other members
   * and their roles, also those that are missing from the leader's own peer list. A new member is not added here
   * because the Raft group would wait for it to catch up and the peers of this test are not running.
   */
  @Test
  public void testAddKeepsMembersMissingFromLocalPeerList(@TempDir Path metaDirPath) throws Exception {
    OMNodeDetails listener1 = peerNode("listener1", 1, true);
    OMNodeDetails listener2 = peerNode("listener2", 2, true);
    startWithPeers(metaDirPath, listener1, listener2);
    omRatisServer.removeRaftPeer(listener1);
    assertThat(omRatisServer.doesPeerExist(listener1.getNodeId())).isFalse();

    omRatisServer.addOMToRatisRing(listener2);

    assertThat(raftConfPeerIds(RaftPeerRole.FOLLOWER)).containsExactly(omNodeDetails.getNodeId());
    assertThat(raftConfPeerIds(RaftPeerRole.LISTENER)).containsExactlyInAnyOrder(
        listener1.getNodeId(), listener2.getNodeId());
  }

  @Test
  public void testRemoveRejectsSelfAndNonMember(@TempDir Path metaDirPath) throws Exception {
    OMNodeDetails listener1 = peerNode("listener1", 1, true);
    startWithPeers(metaDirPath, listener1);
    // Known to the local peer list only, as after a config change that never reached the Raft group.
    omRatisServer.addRaftPeer(peerNode("listener2", 2, true));

    // An empty node id is the protobuf default of a request that does not set it.
    for (String nodeId : new String[] {omNodeDetails.getNodeId(), "listener2", ""}) {
      assertThatThrownBy(() -> omRatisServer.removeOMFromRatisRing(nodeId))
          .isInstanceOf(IOException.class)
          .hasMessage("OM node not present in the OM peer list.");
    }
    assertThat(raftConfPeerIds(RaftPeerRole.FOLLOWER)).containsExactly(omNodeDetails.getNodeId());
    assertThat(raftConfPeerIds(RaftPeerRole.LISTENER)).containsExactly(listener1.getNodeId());
  }

  private static OMNodeDetails peerNode(String nodeId, int ratisPort, boolean isListener) {
    return new OMNodeDetails.Builder()
        .setOMServiceId(OzoneConsts.OM_SERVICE_ID_DEFAULT)
        .setOMNodeId(nodeId)
        .setHostAddress("localhost")
        .setRatisPort(ratisPort)
        .setIsListener(isListener)
        .build();
  }

  /**
   * Replaces the single node Ratis server with one whose group also has the given peers. The peers are not
   * running, so they must be listeners for this OM to become leader on its own.
   */
  private void startWithPeers(Path metaDirPath, OMNodeDetails... peers) throws Exception {
    omRatisServer.stop();
    // Collaborators the state machine notifies when this OM becomes leader.
    when(ozoneManager.getOMServiceManager()).thenReturn(mock(OMServiceManager.class));
    when(ozoneManager.getOmSnapshotManager()).thenReturn(mock(OmSnapshotManager.class));
    AuditMessage auditMessage = mock(AuditMessage.class);
    when(auditMessage.getOp()).thenReturn("LEADER_CHANGE");
    when(ozoneManager.buildAuditMessageForSuccess(any(), any())).thenReturn(auditMessage);
    OzoneConfiguration newConf = new OzoneConfiguration(conf);
    newConf.set(HddsConfigKeys.OZONE_METADATA_DIRS, metaDirPath.toString());
    Map<String, OMNodeDetails> peerNodes = new LinkedHashMap<>();
    for (OMNodeDetails peer : peers) {
      peerNodes.put(peer.getNodeId(), peer);
    }
    omRatisServer = OzoneManagerRatisServer.newOMRatisServer(newConf, ozoneManager,
        omNodeDetails, peerNodes, secConfig, certClient, false);
    omRatisServer.start();
    GenericTestUtils.waitFor(
        () -> omRatisServer.getLeaderStatus() == OzoneManagerRatisServer.RaftServerStatus.LEADER_AND_READY,
        100, 30_000);
  }

  private List<String> raftConfPeerIds(RaftPeerRole role) {
    return omRatisServer.getServerDivision().getRaftConf().getCurrentPeers(role).stream()
        .map(peer -> peer.getId().toString())
        .collect(Collectors.toList());
  }

  @Test
  public void testLoadSnapshotInfoOnStart() throws Exception {
    // Stop the Ratis server and manually update the snapshotInfo.
    omRatisServer.getOmStateMachine().loadSnapshotInfoFromDB();
    omRatisServer.stop();

    SnapshotInfo snapshotInfo =
        omRatisServer.getOmStateMachine().getLatestSnapshot();

    TermIndex newSnapshotIndex = TermIndex.valueOf(
        snapshotInfo.getTerm(), snapshotInfo.getIndex() + 100);

    omMetadataManager.getTransactionInfoTable().put(TRANSACTION_INFO_KEY,
        TransactionInfo.valueOf(newSnapshotIndex));

    // Start new Ratis server. It should pick up and load the new SnapshotInfo
    omRatisServer = OzoneManagerRatisServer.newOMRatisServer(conf, ozoneManager,
        omNodeDetails, Collections.emptyMap(), secConfig, certClient, false);
    omRatisServer.start();
    TermIndex lastAppliedTermIndex =
        omRatisServer.getLastAppliedTermIndex();

    assertEquals(newSnapshotIndex.getIndex(), lastAppliedTermIndex.getIndex());
    assertEquals(newSnapshotIndex.getTerm(), lastAppliedTermIndex.getTerm());
  }

  /**
   * Test that all of {@link OzoneManagerProtocolProtos.Type} enum values are
   * categorized in {@link OmUtils#isReadOnly(OMRequest)}.
   */
  @Test
  public void testIsReadOnlyCapturesAllCmdTypeEnums() throws Exception {
    LogCapturer logCapturer = LogCapturer.captureLogs(OmUtils.class);
    OzoneManagerProtocolProtos.Type[] cmdTypes =
        OzoneManagerProtocolProtos.Type.values();

    for (OzoneManagerProtocolProtos.Type cmdtype : cmdTypes) {
      OMRequest request = OMRequest.newBuilder()
          .setCmdType(cmdtype)
          .setClientId(clientId)
          .build();
      OmUtils.isReadOnly(request);
      assertThat(logCapturer.getOutput())
          .withFailMessage(cmdtype + " is not categorized in OmUtils#isReadyOnly")
          .doesNotContain("CmdType " + cmdtype + " is not categorized as readOnly or not.");
      logCapturer.clearOutput();
    }
  }

  @Test
  public void verifyRaftGroupIdGenerationWithDefaultOmServiceId() throws
      Exception {
    UUID uuid = UUID.nameUUIDFromBytes(OzoneConsts.OM_SERVICE_ID_DEFAULT
        .getBytes(UTF_8));
    RaftGroupId raftGroupId = omRatisServer.getRaftGroup().getGroupId();
    assertEquals(uuid, raftGroupId.getUuid());
    assertEquals(raftGroupId.toByteString().size(), 16);
  }

  @Test
  public void verifyRaftGroupIdGenerationWithCustomOmServiceId(@TempDir Path metaDirPath) throws
      Exception {
    String customOmServiceId = "omSIdCustom123";
    OzoneConfiguration newConf = new OzoneConfiguration();
    String newOmId = UUID.randomUUID().toString();
    newConf.set(HddsConfigKeys.OZONE_METADATA_DIRS, metaDirPath.toString());
    newConf.setTimeDuration(OMConfigKeys.OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY,
        RATIS_RPC_TIMEOUT, TimeUnit.MILLISECONDS);
    int ratisPort = 9873;
    InetSocketAddress rpcAddress = new InetSocketAddress(
        InetAddress.getLocalHost(), 0);
    OMNodeDetails nodeDetails = new OMNodeDetails.Builder()
        .setRpcAddress(rpcAddress)
        .setRatisPort(ratisPort)
        .setOMNodeId(newOmId)
        .setOMServiceId(customOmServiceId)
        .build();
    // Starts a single node Ratis server
    omRatisServer.stop();
    OzoneManagerRatisServer newOmRatisServer = OzoneManagerRatisServer
        .newOMRatisServer(newConf, ozoneManager, nodeDetails,
            Collections.emptyMap(), secConfig, certClient, false);
    newOmRatisServer.start();

    UUID uuid = UUID.nameUUIDFromBytes(customOmServiceId.getBytes(UTF_8));
    RaftGroupId raftGroupId = newOmRatisServer.getRaftGroup().getGroupId();
    assertEquals(uuid, raftGroupId.getUuid());
    assertEquals(raftGroupId.toByteString().size(), 16);
    newOmRatisServer.stop();
  }

  @Test
  public void testRetryCacheExpiryTime(@TempDir Path ratisDir) {
    assertEquals(300_000, retryCacheExpiryMillis(new OzoneConfiguration(), ratisDir));

    OzoneConfiguration currentKeyConf = new OzoneConfiguration();
    currentKeyConf.set(CURRENT_RETRY_CACHE_KEY, "42s");
    assertEquals(42_000, retryCacheExpiryMillis(currentKeyConf, ratisDir));

    // The deprecated key must reach Ratis instead of being silently overwritten, and must warn.
    LogCapturer logCapturer = LogCapturer.captureLogs(OzoneManagerRatisServer.class);
    OzoneConfiguration deprecatedKeyConf = new OzoneConfiguration();
    deprecatedKeyConf.set(DEPRECATED_RETRY_CACHE_KEY, "17s");
    assertEquals(17_000, retryCacheExpiryMillis(deprecatedKeyConf, ratisDir));
    assertThat(logCapturer.getOutput()).contains(deprecationWarning(17_000));

    // A value without a unit suffix keeps the milliseconds the deprecated key was always read with,
    // instead of falling back to the seconds Ratis would assume. The warning must name that resolved
    // value, so copying it to the current key does not silently reinterpret it as seconds.
    logCapturer.clearOutput();
    OzoneConfiguration bareValueConf = new OzoneConfiguration();
    bareValueConf.set(DEPRECATED_RETRY_CACHE_KEY, "600000");
    assertEquals(600_000, retryCacheExpiryMillis(bareValueConf, ratisDir));
    assertThat(logCapturer.getOutput()).contains(deprecationWarning(600_000));

    // An explicitly set current key wins over the deprecated one, which is then reported as ignored.
    logCapturer.clearOutput();
    OzoneConfiguration bothKeysConf = new OzoneConfiguration();
    bothKeysConf.set(CURRENT_RETRY_CACHE_KEY, "42s");
    bothKeysConf.set(DEPRECATED_RETRY_CACHE_KEY, "17s");
    assertEquals(42_000, retryCacheExpiryMillis(bothKeysConf, ratisDir));
    assertThat(logCapturer.getOutput()).contains(DEPRECATED_RETRY_CACHE_KEY + " is deprecated and ignored, because "
        + CURRENT_RETRY_CACHE_KEY + " is set.");
  }

  private static String deprecationWarning(long expectedMillis) {
    return DEPRECATED_RETRY_CACHE_KEY + " is deprecated. Instead, use " + CURRENT_RETRY_CACHE_KEY + " = "
        + TimeDuration.valueOf(expectedMillis, TimeUnit.MILLISECONDS) + ".";
  }

  private static long retryCacheExpiryMillis(OzoneConfiguration conf, Path ratisDir) {
    RaftProperties properties = OzoneManagerRatisServer.newRaftProperties(conf, 9872, ratisDir.toString());
    return RaftServerConfigKeys.RetryCache.expiryTime(properties).toLong(TimeUnit.MILLISECONDS);
  }
}
