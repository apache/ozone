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

package org.apache.hadoop.ozone;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_GRPC_TLS_ENABLED;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SECRET_KEY_EXPIRY_DURATION;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_X509_CA_ROTATION_ACK_TIMEOUT;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_X509_CA_ROTATION_CHECK_INTERNAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_X509_DEFAULT_DURATION;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_X509_GRACE_DURATION_TOKEN_CHECKS_ENABLED;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_X509_RENEW_GRACE_DURATION;
import static org.apache.hadoop.hdds.HddsConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.hdds.scm.ScmConfig.ConfigStrings.HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfig.ConfigStrings.HDDS_SCM_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_CLIENT_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_GRPC_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_RATIS_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_SECURITY_SERVICE_PORT_KEY;
import static org.apache.hadoop.hdds.security.x509.exception.CertificateException.ErrorCode.ROLLBACK_ERROR;
import static org.apache.hadoop.hdds.utils.HddsServerUtil.getScmSecurityClient;
import static org.apache.hadoop.hdds.utils.HddsServerUtil.getValidInetsForCurrentHost;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ADMINISTRATORS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ADMINISTRATORS_WILDCARD;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConsts.SCM_DUMMY_SERVICE_ID;
import static org.apache.hadoop.ozone.OzoneConsts.SCM_SUB_CA;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NODES_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.USER_MISMATCH;
import static org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod.KERBEROS;
import static org.apache.ozone.test.GenericTestUtils.PortAllocator.getFreePort;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.slf4j.event.Level.INFO;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyPair;
import java.security.PrivilegedExceptionAction;
import java.security.cert.CertificateExpiredException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMSecurityProtocolProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMSecurityProtocolProtos.SCMGetCertResponseProto;
import org.apache.hadoop.hdds.protocolPB.SCMSecurityProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdds.protocolPB.SecretKeyProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdds.protocolPB.SecretKeyProtocolScmPB;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.ScmInfo;
import org.apache.hadoop.hdds.scm.client.ScmTopologyClient;
import org.apache.hadoop.hdds.scm.protocol.ScmBlockLocationProtocol;
import org.apache.hadoop.hdds.scm.protocol.StorageContainerLocationInternalInterface;
import org.apache.hadoop.hdds.scm.proxy.SecretKeyProtocolFailoverProxyProvider;
import org.apache.hadoop.hdds.scm.server.SCMStorageConfig;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.exception.SCMSecurityException;
import org.apache.hadoop.hdds.security.symmetric.ManagedSecretKey;
import org.apache.hadoop.hdds.security.x509.certificate.authority.CAType;
import org.apache.hadoop.hdds.security.x509.certificate.authority.DefaultApprover;
import org.apache.hadoop.hdds.security.x509.certificate.authority.profile.DefaultProfile;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClientTestImpl;
import org.apache.hadoop.hdds.security.x509.certificate.client.DefaultCertificateClient;
import org.apache.hadoop.hdds.security.x509.certificate.utils.CertificateCodec;
import org.apache.hadoop.hdds.security.x509.certificate.utils.CertificateSignRequest;
import org.apache.hadoop.hdds.security.x509.certificate.utils.SelfSignedCertificate;
import org.apache.hadoop.hdds.security.x509.exception.CertificateException;
import org.apache.hadoop.hdds.security.x509.keys.HDDSKeyGenerator;
import org.apache.hadoop.hdds.security.x509.keys.KeyStorage;
import org.apache.hadoop.hdds.utils.HAUtils;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ipc_.Client;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.common.Storage;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMStorage;
import org.apache.hadoop.ozone.om.OmTestUtil;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ScmBlockLocationTestingClient;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.ha.HadoopRpcOMFailoverProxyProvider;
import org.apache.hadoop.ozone.om.ha.OMProxyInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3SecretValue;
import org.apache.hadoop.ozone.om.helpers.ServiceInfoEx;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransport;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OmTransportFactory;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolClientSideTranslatorPB;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.security.OMCertificateClient;
import org.apache.hadoop.ozone.security.OzoneTokenIdentifier;
import org.apache.hadoop.ozone.security.SecretKeyTestClient;
import org.apache.hadoop.security.KerberosAuthException;
import org.apache.hadoop.security.SaslRpcServer.AuthMethod;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.client.AuthenticationException;
import org.apache.hadoop.security.ssl.KeyStoreTestUtil;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.ExitUtil;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.apache.ozone.test.KerberosTests;
import org.apache.ozone.test.tag.Flaky;
import org.apache.ozone.test.tag.Unhealthy;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.util.ExitUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class to for security enabled Ozone cluster.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestSecureOzoneCluster extends KerberosTests {

  private static final String COMPONENT = "om";
  private static final String OM_CERT_SERIAL_ID = "9879877970576";
  private static final String CANNOT_AUTHENTICATE_MESSAGE = "Client cannot authenticate via:[KERBEROS]";
  private static final Logger LOG = LoggerFactory
      .getLogger(TestSecureOzoneCluster.class);
  private static final int CERT_GRACE_TIME_MS = 10 * 1000; // 10s
  private static final int DELEGATION_TOKEN_MAX_TIME_MS = 9 * 1000; // 9s

  @TempDir
  private File tempDir;
  private OzoneConfiguration conf;
  private StorageContainerManager scm;
  private ScmBlockLocationProtocol scmBlockClient;
  private OzoneManager om;
  private HddsProtos.OzoneManagerDetailsProto omInfo;
  private String clusterId;
  private String scmId;
  private String omId;
  private OzoneManagerProtocolClientSideTranslatorPB omClient;
  private KeyPair keyPair;
  private Path omMetaDirPath;

  @Override
  protected void setSecureConfig() throws IOException {
    configureSecurityBasics();
    String host = InetAddress.getLocalHost().getCanonicalHostName().toLowerCase();
    String hostAndRealm = host + "@" + getRealm();
    configureSeparateServicePrincipals(hostAndRealm);
    configureSpnegoPrincipal(hostAndRealm);
    createTestUserCredentials();
  }

  @BeforeAll
  void setupKdc() throws Exception {
    ExitUtils.disableSystemExit();
    DefaultMetricsSystem.setMiniClusterMode(true);
    initKerberos();
  }

  @AfterAll
  void tearDownKdc() {
    stopMiniKdc();
  }

  @BeforeEach
  void init() {
    try {
      conf = new OzoneConfiguration(getConf());

      conf.setInt(OZONE_SCM_CLIENT_PORT_KEY, getFreePort());
      conf.setInt(OZONE_SCM_DATANODE_PORT_KEY, getFreePort());
      conf.setInt(OZONE_SCM_BLOCK_CLIENT_PORT_KEY, getFreePort());
      conf.setInt(OZONE_SCM_SECURITY_SERVICE_PORT_KEY, getFreePort());
      conf.setInt(OZONE_SCM_RATIS_PORT_KEY, getFreePort());
      conf.setInt(OZONE_SCM_GRPC_PORT_KEY, getFreePort());
      conf.set(OZONE_OM_ADDRESS_KEY,
          InetAddress.getLocalHost().getCanonicalHostName() + ":" + getFreePort());

      final String path = tempDir.getAbsolutePath();
      omMetaDirPath = Paths.get(path, "om-meta");
      conf.set(OZONE_METADATA_DIRS, omMetaDirPath.toString());

      conf.set(HDDS_X509_CA_ROTATION_CHECK_INTERNAL,
          Duration.ofMillis(CERT_GRACE_TIME_MS - 1000).toString());
      conf.set(HDDS_X509_RENEW_GRACE_DURATION,
          Duration.ofMillis(CERT_GRACE_TIME_MS).toString());
      conf.setBoolean(HDDS_X509_GRACE_DURATION_TOKEN_CHECKS_ENABLED, false);
      conf.set(HDDS_X509_CA_ROTATION_ACK_TIMEOUT,
          Duration.ofMillis(CERT_GRACE_TIME_MS - 1000).toString());
      conf.setLong(OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY,
          DELEGATION_TOKEN_MAX_TIME_MS);

      clusterId = UUID.randomUUID().toString();
      scmId = UUID.randomUUID().toString();
      omId = UUID.randomUUID().toString();
      scmBlockClient = new ScmBlockLocationTestingClient(null, null, 0);

      generateKeyPair();
      omInfo = OzoneManager.getOmDetailsProto(conf, omId);
    } catch (Exception e) {
      LOG.error("Failed to initialize TestSecureOzoneCluster", e);
    }
  }

  @AfterEach
  void stop() throws Exception {
    try {
      if (scm != null) {
        scm.stop();
        scm.join();
      }
    } catch (Exception e) {
      LOG.error("Failed to stop TestSecureOzoneCluster", e);
    } finally {
      IOUtils.closeQuietly(om);
      IOUtils.closeQuietly(omClient);
      scm = null;
      om = null;
      omClient = null;
    }
  }

  /**
   * Exercises a secure SCM and OM sharing a single SCM instance to avoid paying
   * the SCM startup cost twice. Covers SCM startup and cert trust chain, SCM
   * security/admin access control, and secure OM initialization (the
   * delegation-token/secret-key config-validation failure, the login success
   * case, the Kerberos failure case, and re-initialization of an
   * already-initialized OM).
   */
  @Test
  void testSecureScmAndOmStartupAndAccessControl() throws Exception {
    initSCM();
    scm = HddsTestUtils.getScmSimple(conf);
    scm.start();

    // SCM startup and access control.
    assertScmExposesClusterInfoAndTrustChain();
    assertScmSecurityProtocolAllowsKerberosUser();
    assertScmSecurityProtocolRejectsNonKerberosUser();
    assertScmIssuesCertificateOnlyToServiceUserOfRole();
    assertScmAdminProtocolDeniesNonAdminUser();
    assertScmAdminProtocolRejectsNonKerberosUser();
    assertScmSecretKeyRotationRequiresAdmin();
    assertScmSecurityProtocolRequiresAdminForScmRoleCertificate();

    // Secure OM initialization against the shared SCM.
    assertSecureOmInitFailsWithInvalidTokenAndSecretKeyConfig();
    assertSecureOmInitSucceeds();
    assertSecureOmInitFailsWithNonExistentPrincipal();
    assertSecureOmInitWhenAlreadyInitialized();
  }

  /** SCM starts up and exposes its cluster info and cert trust chain. */
  private void assertScmExposesClusterInfoAndTrustChain() throws IOException {
    ScmInfo scmInfo = scm.getClientProtocolServer().getScmInfo();
    assertEquals(clusterId, scmInfo.getClusterId());
    assertEquals(scmId, scmInfo.getScmId());
    assertEquals(2, scm.getScmCertificateClient().getTrustChain().size());
  }

  /** SCM security protocol - user with Kerberos credentials succeeds. */
  private void assertScmSecurityProtocolAllowsKerberosUser() throws Exception {
    UserGroupInformation ugi =
        UserGroupInformation.loginUserFromKeytabAndReturnUGI(
            getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    ugi.setAuthenticationMethod(KERBEROS);
    try (SCMSecurityProtocolClientSideTranslatorPB securityClient =
        getScmSecurityClient(conf, ugi)) {
      assertNotNull(securityClient);
      String caCert = securityClient.getCACertificate();
      assertNotNull(caCert);
      // Get some random certificate, used serial id 100 which will be
      // unavailable as our serial id is time stamp. Serial id 1 is root CA,
      // and it is persisted in DB.
      SCMSecurityException securityException = assertThrows(
          SCMSecurityException.class,
          () -> securityClient.getCertificate("100"));
      assertThat(securityException)
          .hasMessageContaining("Certificate not found");
    }
  }

  /** SCM security protocol - user without Kerberos credentials fails. */
  private void assertScmSecurityProtocolRejectsNonKerberosUser() throws Exception {
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("test");
    ugi.setAuthenticationMethod(AuthMethod.TOKEN);
    try (SCMSecurityProtocolClientSideTranslatorPB securityClient =
        getScmSecurityClient(conf, ugi)) {
      IOException ioException = assertThrows(IOException.class,
          securityClient::getCACertificate);
      assertThat(ioException).hasMessageContaining(CANNOT_AUTHENTICATE_MESSAGE);
      ioException = assertThrows(IOException.class,
          () -> securityClient.getCertificate("1"));
      assertThat(ioException).hasMessageContaining(CANNOT_AUTHENTICATE_MESSAGE);
    }
  }

  /** SCM security protocol - a certificate is only issued to the service user of the requested role. */
  private void assertScmIssuesCertificateOnlyToServiceUserOfRole() throws Exception {
    String csr = newCsr(false);
    HddsProtos.ScmNodeDetailsProto scmInfo = HddsProtos.ScmNodeDetailsProto.newBuilder()
        .setClusterId(clusterId).setHostName("localhost").setScmNodeId(scmId).build();

    UserGroupInformation testUser = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    try (SCMSecurityProtocolClientSideTranslatorPB securityClient = getScmSecurityClient(conf, testUser)) {
      assertThatThrownBy(() -> securityClient.getOMCertificate(omInfo, csr))
          .hasMessageContaining("is not allowed to request a OM certificate");
      assertThatThrownBy(() -> securityClient.getDataNodeCertificate(
          MockDatanodeDetails.randomDatanodeDetails().getProtoBufMessage(), csr))
          .hasMessageContaining("is not allowed to request a DATANODE certificate");
      // SCM role certificates are refused to non admins before the service user check.
      assertThatThrownBy(() -> securityClient.getSCMCertificate(scmInfo, csr)).hasMessageContaining("Access denied");
      assertThatThrownBy(() -> securityClient.getCertificate(HddsProtos.NodeDetailsProto.newBuilder()
          .setUuid(omId).setClusterId(clusterId).setHostName("localhost").setNodeType(HddsProtos.NodeType.RECON)
          .build(), csr))
          .hasMessageContaining("is not allowed to request a RECON certificate");
    }

    UserGroupInformation omUser = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        conf.get(OZONE_OM_KERBEROS_PRINCIPAL_KEY), conf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY));
    try (SCMSecurityProtocolClientSideTranslatorPB securityClient = getScmSecurityClient(conf, omUser)) {
      // OM gets a certificate for itself, but not one that can sign other certificates.
      String caCsr = newCsr(true);
      assertThatThrownBy(() -> securityClient.getOMCertificate(omInfo, caCsr))
          .hasMessageContaining("Failed to verify the CSR");
      assertThat(securityClient.getOMCertificate(omInfo, csr)).isNotEmpty();
      // The service user of one role does not get a certificate of another role.
      assertThatThrownBy(() -> securityClient.getDataNodeCertificate(
          MockDatanodeDetails.randomDatanodeDetails().getProtoBufMessage(), csr))
          .hasMessageContaining("is not allowed to request a DATANODE certificate");
    }
  }

  private String newCsr(boolean ca) throws Exception {
    CertificateSignRequest.Builder csrBuilder = new CertificateSignRequest.Builder()
        .setKey(keyPair)
        .setConfiguration(new SecurityConfig(conf))
        .setScmID(scmId)
        .setClusterID(clusterId)
        .setSubject("test")
        .setCA(ca)
        .setDigitalSignature(true)
        .setDigitalEncryption(true);
    addIpAndDnsDataToBuilder(csrBuilder);
    return csrBuilder.build().toEncodedFormat();
  }

  /** SCM admin protocol - authenticated non-admin user is denied. */
  private void assertScmAdminProtocolDeniesNonAdminUser() throws IOException {
    UserGroupInformation ugi = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    StorageContainerLocationInternalInterface scmRpcClient =
        HAUtils.getScmContainerClient(conf, ugi);
    IOException adminException = assertThrows(IOException.class,
        scmRpcClient::forceExitSafeMode);
    assertThat(adminException).hasMessageContaining("Access denied");
  }

  /** SCM security protocol - SCM role certificates require SCM admin access, through either signing RPC. */
  private void assertScmSecurityProtocolRequiresAdminForScmRoleCertificate() throws Exception {
    UserGroupInformation ugi = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    String csr = new CertificateSignRequest.Builder().setKey(keyPair).setConfiguration(new SecurityConfig(conf))
        .setScmID(scmId).setClusterID(clusterId).setSubject("scm-host").setDigitalSignature(true)
        .build().toEncodedFormat();
    HddsProtos.ScmNodeDetailsProto scmDetails = HddsProtos.ScmNodeDetailsProto.newBuilder().setClusterId(clusterId)
        .setHostName("scm-host").setScmNodeId("scm-node").build();
    HddsProtos.NodeDetailsProto scmNode = HddsProtos.NodeDetailsProto.newBuilder().setClusterId(clusterId)
        .setHostName("scm-host").setUuid(UUID.randomUUID().toString()).setNodeType(HddsProtos.NodeType.SCM).build();
    try (SCMSecurityProtocolClientSideTranslatorPB securityClient = getScmSecurityClient(conf, ugi)) {
      IOException denied = assertThrows(IOException.class, () -> securityClient.getSCMCertificate(scmDetails, csr));
      assertThat(denied).hasMessageContaining("Access denied");
      denied = assertThrows(IOException.class, () -> securityClient.getCertificate(scmNode, csr));
      assertThat(denied).hasMessageContaining("Access denied");
    }
  }

  /** SCM admin protocol - user without Kerberos credentials fails. */
  private void assertScmAdminProtocolRejectsNonKerberosUser() throws IOException {
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("test");
    ugi.setAuthenticationMethod(AuthMethod.TOKEN);
    StorageContainerLocationInternalInterface scmRpcClient =
        HAUtils.getScmContainerClient(conf, ugi);
    IOException adminException = assertThrows(IOException.class,
        scmRpcClient::forceExitSafeMode);
    assertThat(adminException)
        .hasMessageContaining(CANNOT_AUTHENTICATE_MESSAGE);
  }

  /** SCM secret key protocol - rotation requires SCM admin access. */
  private void assertScmSecretKeyRotationRequiresAdmin() throws Exception {
    GenericTestUtils.waitFor(() -> scm.getSecretKeyManager().isInitialized(), 100, 10_000);
    UserGroupInformation testUser = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    UUID currentKeyId = scm.getSecretKeyManager().getCurrentSecretKey().getId();
    try (SecretKeyProtocolClientSideTranslatorPB secretKeyClient = getSecretKeyClientForScm(testUser)) {
      for (boolean force : new boolean[]{false, true}) {
        IOException denied = assertThrows(IOException.class, () -> secretKeyClient.checkAndRotate(force));
        assertThat(denied).hasMessageContaining("Access denied");
        assertEquals(currentKeyId, scm.getSecretKeyManager().getCurrentSecretKey().getId());
      }
    }

    UserGroupInformation scmUser = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        conf.get(HDDS_SCM_KERBEROS_PRINCIPAL_KEY), conf.get(HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY));
    try (SecretKeyProtocolClientSideTranslatorPB secretKeyClient = getSecretKeyClientForScm(scmUser)) {
      assertThat(secretKeyClient.checkAndRotate(true)).isTrue();
      assertNotEquals(currentKeyId, scm.getSecretKeyManager().getCurrentSecretKey().getId());
    }
  }

  private SecretKeyProtocolClientSideTranslatorPB getSecretKeyClientForScm(UserGroupInformation ugi) {
    return new SecretKeyProtocolClientSideTranslatorPB(
        new SecretKeyProtocolFailoverProxyProvider<>(conf, ugi, SecretKeyProtocolScmPB.class),
        SecretKeyProtocolScmPB.class);
  }

  /**
   * Secure OM initialization fails when the delegation token and secret key
   * configuration don't meet requirement.
   */
  private void assertSecureOmInitFailsWithInvalidTokenAndSecretKeyConfig() {
    conf.setTimeDuration(HDDS_SECRET_KEY_EXPIRY_DURATION, 7, TimeUnit.DAYS);
    conf.setTimeDuration(OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY, 7, TimeUnit.DAYS);
    IllegalArgumentException exception = assertThrows(
        IllegalArgumentException.class, () -> setupOm(conf));
    assertThat(exception.getMessage()).contains("Secret key expiry duration hdds.secret.key.expiry.duration "  +
        "should be greater than value of (ozone.manager.delegation.token.max-lifetime + " +
        "ozone.manager.delegation.remover.scan.interval + hdds.secret.key.rotate.duration");
    // Restore valid durations so the remaining cases can start OM.
    conf.unset(HDDS_SECRET_KEY_EXPIRY_DURATION);
    conf.setLong(OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY, DELEGATION_TOKEN_MAX_TIME_MS);
  }

  /** Secure OM initialization succeeds. */
  private void assertSecureOmInitSucceeds() throws Exception {
    LogCapturer logs = LogCapturer.captureLogs(OzoneManager.class);
    GenericTestUtils.setLogLevel(OzoneManager.class, INFO);
    setupOm(conf);
    assertThrows(Exception.class, om::start);
    assertThat(logs.getOutput()).contains("Ozone Manager login successful");
    logs.clearOutput();
    stopOm();
  }

  /**
   * Secure OM initialization fails at Kerberos login for a non-existent
   * principal. Storage is already initialized by
   * {@link #assertSecureOmInitSucceeds()}, and createOm with a non-existent
   * principal fails at Kerberos login before any storage check or RPC bind, so
   * no additional setup is required.
   */
  private void assertSecureOmInitFailsWithNonExistentPrincipal() {
    conf.set(OZONE_OM_KERBEROS_PRINCIPAL_KEY,
        "non-existent-user@EXAMPLE.com");
    testCommonKerberosFailures(() -> OzoneManager.createOm(conf));
  }

  /**
   * Secure OM can be re-initialized when it is already initialized.
   * The failure cases above left a non-existent principal and an invalid auth
   * method on conf; restore the valid values before re-initializing. A fresh
   * RPC port is also required: {@link #assertSecureOmInitSucceeds()}'s start()
   * failed before starting the RPC server, so its listener selector loop never
   * ran and stop() cannot release the bound port.
   */
  private void assertSecureOmInitWhenAlreadyInitialized() throws Exception {
    conf.set(HADOOP_SECURITY_AUTHENTICATION, "kerberos");
    conf.set(OZONE_OM_KERBEROS_PRINCIPAL_KEY,
        getConf().get(OZONE_OM_KERBEROS_PRINCIPAL_KEY));
    conf.set(OZONE_OM_ADDRESS_KEY,
        InetAddress.getLocalHost().getCanonicalHostName() + ":" + getFreePort());
    LogCapturer omLogs = LogCapturer.captureLogs(OMCertificateClient.class);
    omLogs.clearOutput();
    conf.setBoolean(OZONE_SECURITY_ENABLED_KEY, false);
    OMStorage omStore = new OMStorage(conf);
    initializeOmStorage(omStore);
    OzoneManager.setTestSecureOmFlag(true);
    om = OzoneManager.createOm(conf);

    assertNull(om.getCertificateClient());
    String logOutput = omLogs.getOutput();
    assertThat(logOutput)
        .doesNotContain("Init response: GETCERT");
    assertThat(logOutput)
        .doesNotContain("Successfully stored SCM signed certificate");

    stopOm();

    conf.setBoolean(OZONE_SECURITY_ENABLED_KEY, true);
    conf.setBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, true);
    conf.set(OZONE_OM_ADDRESS_KEY,
        InetAddress.getLocalHost().getCanonicalHostName() + ":" + getFreePort());

    OzoneManager.omInit(conf);
    om = OzoneManager.createOm(conf);

    assertNotNull(om.getCertificateClient());
    assertNotNull(om.getCertificateClient().getPublicKey());
    assertNotNull(om.getCertificateClient().getPrivateKey());
    assertNotNull(om.getCertificateClient().getCertificate());
    assertThat(omLogs.getOutput())
        .contains("Init response: GETCERT")
        .contains("Successfully stored OM signed certificate");
    X509Certificate certificate = om.getCertificateClient().getCertificate();
    validateCertificate(certificate);
  }

  private void initSCM() throws IOException {
    Path scmPath = new File(tempDir, "scm-meta").toPath();
    Files.createDirectories(scmPath);
    conf.set(OZONE_METADATA_DIRS, scmPath.toString());

    // Use scmInit to properly initialize SCM with all required directories
    StorageContainerManager.scmInit(conf, clusterId);
    SCMStorageConfig scmStore = new SCMStorageConfig(conf);
    scmId = scmStore.getScmId();

    /*
     * As all these processes run inside the same JVM, there are issues around
     * the Hadoop UGI if different processes run with different principals.
     * In this test, the OM has to contact the SCM to download certs. SCM runs
     * as scm/host@REALM, but the OM logs in as om/host@REALM, and then the test
     * fails, and the OM is unable to contact the SCM due to kerberos login
     * issues. To work around that, have the OM run as the same principal as the
     * SCM, and then the test passes.
     *
     */
    conf.set(HDDS_SCM_KERBEROS_PRINCIPAL_KEY,
        conf.get(OZONE_OM_KERBEROS_PRINCIPAL_KEY));
    conf.set(HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY,
        conf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY));
  }

  @Test
  void testSecureScmStartupFailure() throws Exception {
    initSCM();
    conf.set(HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY, "");
    conf.set(HADOOP_SECURITY_AUTHENTICATION, "kerberos");

    IOException ioException = assertThrows(IOException.class,
        () -> HddsTestUtils.getScmSimple(conf));
    assertThat(ioException)
        .hasMessageContaining("Running in secure mode, but config doesn't have a keytab");

    conf.set(HDDS_SCM_KERBEROS_PRINCIPAL_KEY,
        "scm/_HOST@EXAMPLE.com");
    conf.set(HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY,
        "/etc/security/keytabs/scm.keytab");

    testCommonKerberosFailures(
        () -> HddsTestUtils.getScmSimple(conf));

  }

  private void testCommonKerberosFailures(Callable<?> test) {
    KerberosAuthException kerberosAuthException = assertThrows(
        KerberosAuthException.class, test::call);
    assertThat(kerberosAuthException)
        .hasMessageContaining("failure to login: for principal:");

    String invalidValue = "OAuth2";
    conf.set(HADOOP_SECURITY_AUTHENTICATION, invalidValue);
    IllegalArgumentException argumentException =
        assertThrows(IllegalArgumentException.class, test::call);
    assertThat(argumentException)
        .hasMessageContaining("Invalid attribute value for " + HADOOP_SECURITY_AUTHENTICATION + " of " + invalidValue);

    conf.set(HADOOP_SECURITY_AUTHENTICATION, "KERBEROS_SSL");
    AuthenticationException authException = assertThrows(
        AuthenticationException.class,
        test::call);
    assertThat(authException)
        .hasMessageContaining("KERBEROS_SSL authentication method not");
  }

  @Test
  void testAccessControlExceptionOnClient() throws Exception {
    initSCM();
    // Create a secure SCM instance as om client will connect to it
    scm = HddsTestUtils.getScmSimple(conf);
    scm.start();

    setupOm(conf);
    om.setCertClient(new CertificateClientTestImpl(conf));
    om.setScmTopologyClient(new ScmTopologyClient(scmBlockClient));
    om.start();

    // positive case (happy-path)
    UserGroupInformation ugi =
        UserGroupInformation.loginUserFromKeytabAndReturnUGI(
            getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    ugi.setAuthenticationMethod(KERBEROS);
    OzoneManagerProtocolClientSideTranslatorPB secureClient =
        new OzoneManagerProtocolClientSideTranslatorPB(
            OmTransportFactory.create(conf, ugi, null),
            ClientId.randomId().toString());
    secureClient.createVolume(
        new OmVolumeArgs.Builder().setVolume("vol1")
            .setOwnerName("owner1")
            .setAdminName("admin")
            .build());

    // negative (an unauthenticated client gets rejected)
    ugi = UserGroupInformation.createUserForTesting(
        "testuser1", new String[] {"test"});

    OzoneManagerProtocolClientSideTranslatorPB unsecureClient =
        new OzoneManagerProtocolClientSideTranslatorPB(
            OmTransportFactory.create(conf, ugi, null),
            ClientId.randomId().toString());
    String exMessage = "org.apache.hadoop.security.AccessControlException: " +
        "Client cannot authenticate via:[TOKEN, KERBEROS]";
    LogCapturer logs = LogCapturer.captureLogs(Client.class);
    IOException ioException = assertThrows(IOException.class,
        () -> unsecureClient.listAllVolumes(null, null, 0));
    assertThat(ioException).hasMessageContaining(exMessage);
    assertEquals(1, StringUtils.countMatches(logs.getOutput(), exMessage),
        "There should be no retry on AccessControlException");
  }

  private void generateKeyPair() throws Exception {
    SecurityConfig securityConfig = new SecurityConfig(conf);
    HDDSKeyGenerator keyGenerator = new HDDSKeyGenerator(securityConfig);
    keyPair = keyGenerator.generateKey();
    KeyStorage keyStorage = new KeyStorage(securityConfig, COMPONENT);
    keyStorage.storeKeyPair(keyPair);
  }

  private void setupOm(OzoneConfiguration config) throws Exception {
    OMStorage omStore = new OMStorage(config);
    if (omStore.getState() != Storage.StorageState.INITIALIZED) {
      omStore.setClusterId(clusterId);
      omStore.setOmCertSerialId(OM_CERT_SERIAL_ID);
      // writes the version file properties
      omStore.initialize();
    }
    OzoneManager.setTestSecureOmFlag(true);
    om = OzoneManager.createOm(config);
  }

  private void stopOm() {
    if (om != null) {
      if (om.stop()) {
        om.join();
      }
      om = null;
    }
  }

  @Test
  @Flaky("HDDS-9349")
  void testGetSetRevokeS3Secret() throws Exception {
    initSCM();
    scm = HddsTestUtils.getScmSimple(conf);
    scm.start();

    // Setup secure OM for start
    setupOm(conf);
    // Start OM
    om.setCertClient(new CertificateClientTestImpl(conf));
    om.setScmTopologyClient(new ScmTopologyClient(scmBlockClient));
    om.start();
    UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
    String username = ugi.getUserName();

    // Get first OM client which will authenticate via Kerberos
    omClient = new OzoneManagerProtocolClientSideTranslatorPB(
        OmTransportFactory.create(conf, ugi, null),
        RandomStringUtils.secure().nextAscii(5));

    // Creates a secret since it does not exist
    S3SecretValue attempt1 = omClient.getS3Secret(username);

    // A second getS3Secret on the same username should throw exception
    OMException omEx = assertThrows(OMException.class,
        () -> omClient.getS3Secret(username));
    assertEquals(OMException.ResultCodes.S3_SECRET_ALREADY_EXISTS,
        omEx.getResult());

    // Revoke the existing secret
    omClient.revokeS3Secret(username);

    // Set secret should fail since the accessId is revoked
    final String secretKeySet = "somesecret1";
    omEx = assertThrows(OMException.class,
        () -> omClient.setS3Secret(username, secretKeySet));
    assertEquals(OMException.ResultCodes.ACCESS_ID_NOT_FOUND,
        omEx.getResult());

    // Get a new secret
    S3SecretValue attempt3 = omClient.getS3Secret(username);

    // secret should differ because it has been revoked previously
    assertNotEquals(attempt3.getAwsSecret(), attempt1.getAwsSecret());

    // accessKey is still the same because it is derived from username
    assertEquals(attempt3.getAwsAccessKey(), attempt1.getAwsAccessKey());

    // Admin can set secret for any user
    S3SecretValue attempt4 = omClient.setS3Secret(username, secretKeySet);
    assertEquals(secretKeySet, attempt4.getAwsSecret());

    // A second getS3Secret on the same username should throw exception
    omEx = assertThrows(OMException.class,
        () -> omClient.getS3Secret(username));
    assertEquals(OMException.ResultCodes.S3_SECRET_ALREADY_EXISTS,
        omEx.getResult());

    // Clean up
    omClient.revokeS3Secret(username);

    // Admin can get and revoke other users' secrets
    // omClient's ugi is current user, which is added as an OM admin
    omClient.getS3Secret("HADOOP/ALICE");
    omClient.revokeS3Secret("HADOOP/ALICE");

    // testUser is not an admin
    final UserGroupInformation ugiNonAdmin =
        UserGroupInformation.loginUserFromKeytabAndReturnUGI(
            getTestUserPrincipal(), getTestUserKeytab().getCanonicalPath());
    final OzoneManagerProtocolClientSideTranslatorPB omClientNonAdmin =
        new OzoneManagerProtocolClientSideTranslatorPB(
        OmTransportFactory.create(conf, ugiNonAdmin, null),
        RandomStringUtils.secure().nextAscii(5));

    OMException omException = assertThrows(OMException.class,
        () -> omClientNonAdmin.getS3Secret("HADOOP/JOHN"));
    assertSame(USER_MISMATCH, omException.getResult());
    omException = assertThrows(OMException.class,
        () -> omClientNonAdmin.revokeS3Secret("HADOOP/DOE"));
    assertSame(USER_MISMATCH, omException.getResult());
  }

  /**
   * Test functionality to get SCM signed certificate for OM.
   */
  @Test
  void testSecureOmGetsScmSignedCertificate() throws Exception {
    LogCapturer omLogs =
        LogCapturer.captureLogs(OMCertificateClient.class);
    omLogs.clearOutput();
    initSCM();
    scm = HddsTestUtils.getScmSimple(conf);
    scm.start();

    OMStorage omStore = new OMStorage(conf);
    initializeOmStorage(omStore);
    OzoneManager.setTestSecureOmFlag(true);
    om = OzoneManager.createOm(conf);

    assertNotNull(om.getCertificateClient());
    assertNotNull(om.getCertificateClient().getPublicKey());
    assertNotNull(om.getCertificateClient().getPrivateKey());
    assertNotNull(om.getCertificateClient().getCertificate());
    assertEquals(3, om.getCertificateClient().getTrustChain().size());
    assertThat(omLogs.getOutput())
        .contains("Init response: GETCERT")
        .contains("Successfully stored OM signed certificate");
    X509Certificate certificate = om.getCertificateClient().getCertificate();
    validateCertificate(certificate);
    String pemEncodedCACert =
        scm.getSecurityProtocolServer().getCACertificate();
    X509Certificate caCert =
        CertificateCodec.getX509Certificate(pemEncodedCACert);
    X509Certificate caCertStored = om.getCertificateClient()
        .getCertificate(caCert.getSerialNumber().toString());
    assertEquals(caCert, caCertStored);
  }

  /**
   * Test successful certificate rotation.
   */
  @Test
  void testCertificateRotation() throws Exception {
    OMStorage omStorage = new OMStorage(conf);
    omStorage.setClusterId(clusterId);
    omStorage.setOmId(omId);
    OzoneManager.setTestSecureOmFlag(true);

    SecurityConfig securityConfig = new SecurityConfig(conf);

    // save first cert
    final int certificateLifetime = 20; // seconds
    KeyStorage keyStorage = new KeyStorage(securityConfig, "om");
    X509Certificate cert = generateSelfSignedX509Cert(securityConfig,
        keyStorage.readKeyPair(), null, Duration.ofSeconds(certificateLifetime));
    String certId = cert.getSerialNumber().toString();
    omStorage.setOmCertSerialId(certId);
    omStorage.forceInitialize();
    CertificateCodec certCodec = new CertificateCodec(securityConfig, "om");
    certCodec.writeCertificate(cert);
    String caCertFileName = CAType.ROOT.getFileNamePrefix() + cert.getSerialNumber().toString() + ".crt";
    certCodec.writeCertificate(cert, caCertFileName);

    // first renewed cert
    X509Certificate newCert =
        generateSelfSignedX509Cert(securityConfig, null,
            ZonedDateTime.now().plus(securityConfig.getRenewalGracePeriod()),
            Duration.ofSeconds(certificateLifetime));
    String pemCert = CertificateCodec.getPEMEncodedString(newCert);
    SCMGetCertResponseProto responseProto =
        SCMGetCertResponseProto.newBuilder()
            .setResponseCode(SCMSecurityProtocolProtos
                .SCMGetCertResponseProto.ResponseCode.success)
            .setX509Certificate(pemCert)
            .setX509CACertificate(pemCert)
            .build();
    SCMSecurityProtocolClientSideTranslatorPB scmClient =
        mock(SCMSecurityProtocolClientSideTranslatorPB.class);
    when(scmClient.getOMCertChain(any(), anyString()))
        .thenReturn(responseProto);

    try (OMCertificateClient client = new OMCertificateClient(
        securityConfig, scmClient, omStorage, omInfo, "", scmId, null, null)) {
      client.init();

      // create Ozone Manager instance, it will start the monitor task
      conf.set(OZONE_SCM_CLIENT_ADDRESS_KEY, "localhost");
      om = OzoneManager.createOm(conf);
      om.setScmTopologyClient(new ScmTopologyClient(scmBlockClient));
      om.setCertClient(client);

      // check after renew, client will have the new cert ID
      String id1 = newCert.getSerialNumber().toString();
      GenericTestUtils.waitFor(() ->
              id1.equals(client.getCertificate().getSerialNumber().toString()),
          1000, certificateLifetime * 1000);

      // test the second time certificate rotation
      // second renewed cert
      newCert = generateSelfSignedX509Cert(securityConfig, null, null, Duration.ofSeconds(certificateLifetime));
      pemCert = CertificateCodec.getPEMEncodedString(newCert);
      responseProto = SCMGetCertResponseProto.newBuilder()
          .setResponseCode(SCMSecurityProtocolProtos
              .SCMGetCertResponseProto.ResponseCode.success)
          .setX509Certificate(pemCert)
          .setX509CACertificate(pemCert)
          .build();
      when(scmClient.getOMCertChain(any(), anyString()))
          .thenReturn(responseProto);
      String id2 = newCert.getSerialNumber().toString();

      // check after renew, client will have the new cert ID
      GenericTestUtils.waitFor(() ->
              id2.equals(client.getCertificate().getSerialNumber().toString()),
          1000, certificateLifetime * 1000);
    }
  }

  /**
   * Test unexpected SCMGetCertResponseProto returned from SCM.
   */
  @Test
  void testCertificateRotationRecoverableFailure() throws Exception {
    LogCapturer omLogs = LogCapturer.captureLogs(OMCertificateClient.class);
    OMStorage omStorage = new OMStorage(conf);
    omStorage.setClusterId(clusterId);
    omStorage.setOmId(omId);
    OzoneManager.setTestSecureOmFlag(true);

    SecurityConfig securityConfig = new SecurityConfig(conf);
    CertificateCodec certCodec = new CertificateCodec(securityConfig, "om");

    // save first cert
    final int certificateLifetime = 20; // seconds
    KeyStorage keyStorage = new KeyStorage(securityConfig, "om");
    X509Certificate certHolder = generateSelfSignedX509Cert(securityConfig,
        keyStorage.readKeyPair(), null, Duration.ofSeconds(certificateLifetime));
    String certId = certHolder.getSerialNumber().toString();
    certCodec.writeCertificate(certHolder);
    omStorage.setOmCertSerialId(certId);
    omStorage.forceInitialize();

    // prepare a mocked scmClient to certificate signing
    SCMSecurityProtocolClientSideTranslatorPB scmClient =
        mock(SCMSecurityProtocolClientSideTranslatorPB.class);

    Duration gracePeriod = securityConfig.getRenewalGracePeriod();
    X509Certificate newCertHolder = generateSelfSignedX509Cert(
        securityConfig, null,
        ZonedDateTime.now().plus(gracePeriod),
        Duration.ofSeconds(certificateLifetime));
    String pemCert = CertificateCodec.getPEMEncodedString(newCertHolder);
    // provide an invalid SCMGetCertResponseProto. Without
    // setX509CACertificate(pemCert), signAndStoreCert will throw exception.
    SCMSecurityProtocolProtos.SCMGetCertResponseProto responseProto =
        SCMSecurityProtocolProtos.SCMGetCertResponseProto
            .newBuilder().setResponseCode(SCMSecurityProtocolProtos
                .SCMGetCertResponseProto.ResponseCode.success)
            .setX509Certificate(pemCert)
            .build();
    when(scmClient.getOMCertChain(any(), anyString()))
        .thenReturn(responseProto);

    try (OMCertificateClient client =
        new OMCertificateClient(
            securityConfig, scmClient, omStorage, omInfo, "", scmId, null, null)
    ) {
      client.init();


      // check that new cert ID should not equal to current cert ID
      String certId1 = newCertHolder.getSerialNumber().toString();
      assertNotEquals(certId1,
          client.getCertificate().getSerialNumber().toString());

      // certificate failed to renew, client still hold the old expired cert.
      Thread.sleep(certificateLifetime * 1000);
      assertEquals(certId,
          client.getCertificate().getSerialNumber().toString());
      assertThrows(CertificateExpiredException.class,
          () -> client.getCertificate().checkValidity());
      assertThat(omLogs.getOutput())
          .contains("Error while signing and storing SCM signed certificate.");

      // provide a new valid SCMGetCertResponseProto
      newCertHolder = generateSelfSignedX509Cert(securityConfig, null, null,
          Duration.ofSeconds(certificateLifetime));
      pemCert = CertificateCodec.getPEMEncodedString(newCertHolder);
      responseProto = SCMSecurityProtocolProtos.SCMGetCertResponseProto
          .newBuilder().setResponseCode(SCMSecurityProtocolProtos
              .SCMGetCertResponseProto.ResponseCode.success)
          .setX509Certificate(pemCert)
          .setX509CACertificate(pemCert)
          .build();
      when(scmClient.getOMCertChain(any(), anyString()))
          .thenReturn(responseProto);
      String certId2 = newCertHolder.getSerialNumber().toString();

      // check after renew, client will have the new cert ID
      GenericTestUtils.waitFor(() -> {
        String newCertId = client.getCertificate().getSerialNumber().toString();
        return newCertId.equals(certId2);
      }, 1000, certificateLifetime * 1000);
    }
  }

  /**
   * Test the directory rollback failure case.
   */
  @Test
  void testCertificateRotationUnRecoverableFailure() throws Exception {
    ExitUtils.disableSystemExit();
    ExitUtil.disableSystemExit();
    LogCapturer certClientLogs = LogCapturer.captureLogs(OMCertificateClient.class);
    LogCapturer exitUtilLog = LogCapturer.captureLogs(ExitUtil.class);

    OMStorage omStorage = new OMStorage(conf);
    omStorage.setClusterId(clusterId);
    omStorage.setOmId(omId);
    OzoneManager.setTestSecureOmFlag(true);

    SecurityConfig securityConfig = new SecurityConfig(conf);
    CertificateCodec certCodec = new CertificateCodec(securityConfig, "om");
    try (OMCertificateClient client =
             new OMCertificateClient(securityConfig, null, omStorage, omInfo, "", scmId, null, null)
    ) {
      client.init();

      // save first cert
      final int certificateLifetime = 20; // seconds
      KeyPair newKeyPair = new KeyPair(client.getPublicKey(), client.getPrivateKey());
      X509Certificate newCert =
          generateSelfSignedX509Cert(securityConfig, newKeyPair, null, Duration.ofSeconds(certificateLifetime));
      String certId = newCert.getSerialNumber().toString();
      certCodec.writeCertificate(newCert);
      omStorage.setOmCertSerialId(certId);
      omStorage.forceInitialize();

      // create Ozone Manager instance, it will start the monitor task
      conf.set(OZONE_SCM_CLIENT_ADDRESS_KEY, "localhost");
      om = OzoneManager.createOm(conf);
      om.getCertificateClient().close();
      om.setScmTopologyClient(new ScmTopologyClient(scmBlockClient));

      OMCertificateClient mockClient = new OMCertificateClient(securityConfig, null, omStorage, omInfo,
          om.getOMServiceId(), scmId, null, om::terminateOM) {

        @Override
        public Duration timeBeforeExpiryGracePeriod(X509Certificate certificate) {
          return Duration.ZERO;
        }

        @Override
        public String renewAndStoreKeyAndCertificate(boolean force) throws CertificateException {
          throw new CertificateException("renewAndStoreKeyAndCert failed", ROLLBACK_ERROR);
        }
      };
      om.setCertClient(mockClient);

      // check error message during renew
      GenericTestUtils.waitFor(() ->
              certClientLogs.getOutput().contains("Failed to rollback key and cert after an unsuccessful renew try."),
          1000, certificateLifetime * 1000);

      GenericTestUtils.waitFor(() -> exitUtilLog.getOutput().contains("Exiting with status 1: ExitException"),
          100, 5000);
    }
  }

  /**
   * Tests delegation token renewal after a secret key rotation.
   */
  @Test
  void testDelegationTokenRenewCrossSecretKeyRotation() throws Exception {
    initSCM();
    scm = HddsTestUtils.getScmSimple(conf);
    scm.start();

    // Setup secure OM for start.
    final int certLifetime = 40 * 1000; // 40s
    OzoneConfiguration newConf = new OzoneConfiguration(conf);
    newConf.set(HDDS_X509_DEFAULT_DURATION,
        Duration.ofMillis(certLifetime).toString());
    newConf.set(HDDS_X509_RENEW_GRACE_DURATION,
        Duration.ofMillis(certLifetime - 15 * 1000).toString());
    newConf.setLong(OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY,
        certLifetime - 20 * 1000);

    setupOm(newConf);
    OzoneManager.setTestSecureOmFlag(true);

    CertificateClientTestImpl certClient =
        new CertificateClientTestImpl(newConf, true);
    // Start OM
    om.setCertClient(certClient);
    om.setScmTopologyClient(new ScmTopologyClient(scmBlockClient));
    SecretKeyTestClient secretKeyClient = new SecretKeyTestClient();
    ManagedSecretKey secretKey1 = secretKeyClient.getCurrentSecretKey();
    om.setSecretKeyClient(secretKeyClient);
    om.start();
    GenericTestUtils.waitFor(() -> om.isLeaderReady(), 100, 10000);

    UserGroupInformation ugi = UserGroupInformation.getCurrentUser();

    // Get first OM client which will authenticate via Kerberos
    omClient = new OzoneManagerProtocolClientSideTranslatorPB(
        OmTransportFactory.create(newConf, ugi, null),
        RandomStringUtils.secure().nextAscii(5));

    // Since client is already connected get a delegation token
    Token<OzoneTokenIdentifier> token1 = omClient.getDelegationToken(
        new Text("om"));

    // Check if token is of right kind and renewer is running om instance
    assertNotNull(token1);
    assertEquals("OzoneToken", token1.getKind().toString());
    assertEquals(SecurityUtil.buildTokenService(
        om.getNodeDetails().getRpcAddress()).toString(),
        token1.getService().toString());
    assertEquals(secretKey1.getId().toString(), token1.decodeIdentifier().getSecretKeyId());

    // Renew delegation token
    long expiryTime = omClient.renewDelegationToken(token1);
    assertThat(expiryTime).isGreaterThan(0);

    // Rotate secret key
    secretKeyClient.rotate();
    ManagedSecretKey secretKey2 = secretKeyClient.getCurrentSecretKey();
    assertNotEquals(secretKey1.getId(), secretKey2.getId());
    // Get a new delegation token
    Token<OzoneTokenIdentifier> token2 = omClient.getDelegationToken(
        new Text("om"));
    assertEquals(secretKey2.getId().toString(), token2.decodeIdentifier().getSecretKeyId());

    // Because old secret key is still valid, so renew old token will succeed
    expiryTime = omClient.renewDelegationToken(token1);
    assertThat(expiryTime)
        .isGreaterThan(0)
        .isLessThan(secretKey2.getExpiryTime().toEpochMilli());
  }

  /**
   * 1. A Kerberos client knows only the leader and gets a delegation token.
   *    A token-only client, also configured with only that OM, authenticates while it is still the leader.
   * 2. Transfer leadership to an OM unknown to either client.
   * 3. The token client's existing connection reaches the old leader, now a follower. The follower returns
   *    OMNotLeaderException after the already completed authentication, and the client refreshes the OM list
   *    and the token service. The retried call authenticates to the new leader with the same token.
   * 4. The Kerberos client refreshes the OM list and authenticates to the new leader.
   * 5. The token issued before the refresh can be renewed, and a token issued after it covers every OM.
   * 6. A new token-only client, configured with only the old leader (now a follower) and holding the token
   *    issued after the refresh, authenticates to that follower, refreshes the OM list, and reaches the leader.
   */
  @Test
  void testDelegationTokenAfterOmListRefresh() throws Exception {
    final String omServiceId = "om-service-secure-refresh";
    OzoneConfiguration haConf = new OzoneConfiguration(getConf());
    // SCM, OM and datanodes run in the same JVM, so they must log in as the same principal.
    haConf.set(HDDS_SCM_KERBEROS_PRINCIPAL_KEY, haConf.get(OZONE_OM_KERBEROS_PRINCIPAL_KEY));
    haConf.set(HDDS_SCM_KERBEROS_KEYTAB_FILE_KEY, haConf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY));
    haConf.set(HDDS_DATANODE_KERBEROS_PRINCIPAL_KEY, haConf.get(OZONE_OM_KERBEROS_PRINCIPAL_KEY));
    haConf.set(HDDS_DATANODE_KERBEROS_KEYTAB_FILE_KEY, haConf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY));
    haConf.set(OZONE_ADMINISTRATORS, OZONE_ADMINISTRATORS_WILDCARD);
    haConf.setInt(OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 5);
    // Keep the token client's authenticated RPC connection open across the leadership transfer.
    // The default idle timeout drops it, and a new connection is rejected by the follower during SASL.
    haConf.setInt(IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 120000);

    OzoneManager.setTestSecureOmFlag(true);
    try (MiniOzoneHAClusterImpl cluster = MiniOzoneCluster.newHABuilder(haConf)
        .setSCMServiceId(SCM_DUMMY_SERVICE_ID)
        .setOMServiceId(omServiceId)
        .setNumOfOzoneManagers(3)
        .build()) {
      cluster.waitForClusterToBeReady();
      OzoneManager oldOM = cluster.getOMLeader();
      Set<String> allOMNodeIds = new HashSet<>();
      String newLeaderId = null;
      for (OzoneManager ozoneManager : cluster.getOzoneManagersList()) {
        allOMNodeIds.add(ozoneManager.getOMNodeId());
        if (newLeaderId == null && ozoneManager != oldOM) {
          newLeaderId = ozoneManager.getOMNodeId();
        }
      }
      // Both clients know only the current leader.
      OzoneConfiguration clientConf = new OzoneConfiguration(cluster.getConf());
      clientConf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, omServiceId), oldOM.getOMNodeId());
      Text renewer = new Text(UserGroupInformation.getCurrentUser().getShortUserName());

      try (OzoneClient client = OzoneClientFactory.getRpcClient(omServiceId, clientConf)) {
        ObjectStore store = client.getObjectStore();
        store.createVolume("vol1");
        Token<OzoneTokenIdentifier> tokenBeforeRefresh = store.getDelegationToken(renewer);
        Token<OzoneTokenIdentifier> secondTokenBeforeRefresh = store.getDelegationToken(renewer);
        assertNotNull(tokenBeforeRefresh);
        assertNotNull(secondTokenBeforeRefresh);
        String oldOMService = tokenBeforeRefresh.getService().toString();
        assertEquals(oldOMService, secondTokenBeforeRefresh.getService().toString());

        // Authenticate while oldOM is still the leader, so this connection stays authenticated
        // after leadership moves.
        String tokenOwner = UserGroupInformation.getCurrentUser().getUserName();
        UserGroupInformation tokenUser = UserGroupInformation.createRemoteUser("tokenUser");
        tokenUser.addToken(tokenBeforeRefresh);
        tokenUser.setAuthenticationMethod(AuthMethod.TOKEN);
        LogCapturer auditLogs = LogCapturer.captureLogs(Server.AUDITLOG);
        GenericTestUtils.setLogLevel(Server.class, INFO);
        OzoneClient tokenClient = tokenUser.doAs((PrivilegedExceptionAction<OzoneClient>) () ->
            OzoneClientFactory.getRpcClient(omServiceId, clientConf));
        try {
          ObjectStore tokenStore = tokenClient.getObjectStore();
          assertNotNull(tokenStore.getVolume("vol1"));
          assertThat(auditLogs.getOutput()).contains("Auth successful for " + tokenOwner + " (auth:TOKEN)");
          HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> tokenProvider =
              OmTestUtil.getFailoverProxyProvider(tokenStore);
          assertEquals(1, tokenProvider.getOMProxyMap().getNodeIds().size());
          assertTrue(tokenProvider.getOMProxyMap().getNodeIds().contains(oldOM.getOMNodeId()));

          final String newLeader = newLeaderId;
          store.getClientProxy().getOzoneManagerClient().transferLeadership(newLeader);
          GenericTestUtils.waitFor(() -> {
            try {
              return newLeader.equals(cluster.getOMLeader().getOMNodeId())
                  && newLeader.equals(String.valueOf(oldOM.getOmRatisServer().getLeaderId()));
            } catch (Exception e) {
              return false;
            }
          }, 100, 30000);

          // The existing connection is still authenticated. The follower returns OMNotLeaderException,
          // the client refreshes the OM list and the token service, then authenticates to the new leader.
          assertEquals(1, tokenProvider.getOMProxyMap().getNodeIds().size());
          tokenStore.createVolume("vol3");
          assertEquals(allOMNodeIds, tokenProvider.getOMProxyMap().getNodeIds());
          assertEquals(newLeader, tokenProvider.getCurrentProxyOMNodeId());
          for (OMProxyInfo<OzoneManagerProtocolPB> info : tokenProvider.getOMProxies()) {
            assertThat(tokenBeforeRefresh.getService().toString())
                .contains(info.getDelegationTokenService().toString());
          }

          // The Kerberos client has not refreshed yet, createVolume will refresh the OM List
          HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> provider =
              OmTestUtil.getFailoverProxyProvider(store);
          assertEquals(1, provider.getOMProxyMap().getNodeIds().size());
          assertTrue(provider.getOMProxyMap().getNodeIds().contains(oldOM.getOMNodeId()));
          store.createVolume("vol2");
          assertEquals(allOMNodeIds, provider.getOMProxyMap().getNodeIds());
          assertEquals(newLeader, provider.getCurrentProxyOMNodeId());

          assertThat(store.renewDelegationToken(tokenBeforeRefresh)).isGreaterThan(0);
          Token<OzoneTokenIdentifier> token = store.getDelegationToken(renewer);
          assertNotNull(token);
          for (OMProxyInfo<OzoneManagerProtocolPB> info : provider.getOMProxies()) {
            assertThat(token.getService().toString()).contains(info.getDelegationTokenService().toString());
          }

          // A new client knows only the old leader, authenticates to the oldOM which now
          // is a follower. The token above already contains that OM's address.
          OzoneTokenIdentifier followerTokenId = token.decodeIdentifier();
          GenericTestUtils.waitFor(() -> {
            try {
              oldOM.getDelegationTokenMgr().retrievePassword(followerTokenId);
              return true;
            } catch (Exception e) {
              return false;
            }
          }, 100, 10000);
          OzoneConfiguration followerConf = new OzoneConfiguration(cluster.getConf());
          followerConf.set(ConfUtils.addKeySuffixes(OZONE_OM_NODES_KEY, omServiceId), oldOM.getOMNodeId());
          UserGroupInformation followerTokenUser =
              UserGroupInformation.createRemoteUser("followerTokenUser");
          followerTokenUser.addToken(secondTokenBeforeRefresh);
          followerTokenUser.setAuthenticationMethod(AuthMethod.TOKEN);

          int tokenAuthsBefore = StringUtils.countMatches(auditLogs.getOutput(),
              "Auth successful for " + tokenOwner + " (auth:TOKEN)");
          followerTokenUser.doAs((PrivilegedExceptionAction<Void>) () -> {
            try (OzoneClient followerClient =
                     OzoneClientFactory.getRpcClient(omServiceId, followerConf)) {
              ObjectStore followerStore = followerClient.getObjectStore();
              HadoopRpcOMFailoverProxyProvider<OzoneManagerProtocolPB> followerProvider =
                  OmTestUtil.getFailoverProxyProvider(followerStore);
              assertEquals(1, followerProvider.getOMProxyMap().getNodeIds().size());
              assertTrue(followerProvider.getOMProxyMap().getNodeIds().contains(oldOM.getOMNodeId()));
              followerStore.createVolume("vol4");
              assertNotNull(followerStore.getVolume("vol1"));
              assertEquals(allOMNodeIds, followerProvider.getOMProxyMap().getNodeIds());
              assertEquals(newLeader, followerProvider.getCurrentProxyOMNodeId());
            }
            return null;
          });
          assertThat(StringUtils.countMatches(auditLogs.getOutput(),
              "Auth successful for " + tokenOwner + " (auth:TOKEN)")).isGreaterThan(tokenAuthsBefore);
        } finally {
          tokenClient.close();
        }
      }
    } finally {
      OzoneManager.setTestSecureOmFlag(false);
    }
  }

  /**
   * Test functionality to get SCM signed certificate for OM.
   */
  @Test
  @Unhealthy("HDDS-8764")
  void testOMGrpcServerCertificateRenew() throws Exception {
    initSCM();
    try {
      OzoneManager.setTestSecureOmFlag(false);
      scm = HddsTestUtils.getScmSimple(conf);
      scm.start();

      conf.set(OZONE_METADATA_DIRS, omMetaDirPath.toString());
      int certLifetime = 30; // second
      conf.set(HDDS_X509_DEFAULT_DURATION,
          Duration.ofSeconds(certLifetime).toString());
      conf.setInt(OZONE_CLIENT_FAILOVER_MAX_ATTEMPTS_KEY, 2);

      // initialize OmStorage, save om Cert and CA Certs to disk
      OMStorage omStore = new OMStorage(conf);
      omStore.setClusterId(clusterId);
      omStore.setOmId(omId);

      // Prepare the certificates for OM before OM start
      SecurityConfig securityConfig = new SecurityConfig(conf);
      CertificateClient scmCertClient = scm.getScmCertificateClient();
      CertificateCodec certCodec = new CertificateCodec(securityConfig, "om");
      X509Certificate scmCert = scmCertClient.getCertificate();
      X509Certificate rootCert = scmCertClient.getCACertificate();
      X509Certificate cert = signX509Cert(securityConfig, keyPair, new KeyPair(scmCertClient.getPublicKey(),
          scmCertClient.getPrivateKey()), scmCert, "om_cert", clusterId);
      String certId = cert.getSerialNumber().toString();
      certCodec.writeCertificate(cert);
      certCodec.writeCertificate(scmCert, String.format(DefaultCertificateClient.CERT_FILE_NAME_FORMAT,
          CAType.SUBORDINATE.getFileNamePrefix() + scmCert.getSerialNumber().toString()));
      certCodec.writeCertificate(scmCertClient.getCACertificate(),
          String.format(DefaultCertificateClient.CERT_FILE_NAME_FORMAT,
              CAType.ROOT.getFileNamePrefix() + rootCert.getSerialNumber().toString()));
      omStore.setOmCertSerialId(certId);
      omStore.initialize();

      conf.setBoolean(HDDS_GRPC_TLS_ENABLED, true);
      conf.setBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, true);
      conf.setBoolean(HddsConfigKeys.HDDS_GRPC_TLS_TEST_CERT, true);
      UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
      // In this process, SCM has already logged in using Kerberos. So pass a
      // specific UGI to DefaultCertificateClient and OzoneManager to avoid
      // conflict with SCM.
      OzoneManager.setUgi(ugi);
      om = OzoneManager.createOm(conf);
      om.start();

      CertificateClient omCertClient = om.getCertificateClient();
      X509Certificate omCert = omCertClient.getCertificate();
      X509Certificate caCert = omCertClient.getRootCACertificate();
      X509Certificate rootCaCert = omCertClient.getRootCACertificate();
      List<X509Certificate> certList = new ArrayList<>();
      certList.add(caCert);
      certList.add(rootCaCert);
      // set certificates in GrpcOmTransport
      GrpcOmTransport.setCaCerts(certList);

      GenericTestUtils.waitFor(() -> om.isLeaderReady(), 500, 10000);
      String transportCls = GrpcOmTransportFactory.class.getName();
      conf.set(OZONE_OM_TRANSPORT_CLASS, transportCls);
      try (OzoneClient client = OzoneClientFactory.getRpcClient(conf)) {

        ServiceInfoEx serviceInfoEx = client.getObjectStore()
            .getClientProxy().getOzoneManagerClient().getServiceInfo();
        assertEquals(CertificateCodec.getPEMEncodedString(caCert), serviceInfoEx.getCaCertificate());

        // Wait for OM certificate to renewed
        GenericTestUtils.waitFor(() ->
                !omCert.getSerialNumber().toString().equals(
                    omCertClient.getCertificate().getSerialNumber().toString()),
            500, certLifetime * 1000);

        // rerun the command using old client, it should succeed
        serviceInfoEx = client.getObjectStore()
            .getClientProxy().getOzoneManagerClient().getServiceInfo();
        assertEquals(CertificateCodec.getPEMEncodedString(caCert), serviceInfoEx.getCaCertificate());
      }

      // get new client, it should succeed.
      OzoneClient client1 = OzoneClientFactory.getRpcClient(conf);
      client1.close();


      // Wait for old OM certificate to expire
      GenericTestUtils.waitFor(() -> omCert.getNotAfter().before(new Date()),
          500, certLifetime * 1000);
      // get new client, it should succeed too.
      OzoneClient client2 = OzoneClientFactory.getRpcClient(conf);
      client2.close();
    } finally {
      OzoneManager.setUgi(null);
      GrpcOmTransport.setCaCerts(null);
    }
  }

  void validateCertificate(X509Certificate cert) throws Exception {
    Matcher m = Pattern.compile(".*CN=([^,]*).*").matcher(cert.getIssuerDN().getName());
    String cn = "";
    if (m.matches()) {
      cn = m.group(1);
    }
    // Subject name should be om login user in real world but in this test
    // UGI has scm user context.
    assertThat(cn).isEqualTo(SCM_SUB_CA + "@localhost");

    LocalDate today = ZonedDateTime.now().toLocalDate();

    // Make sure the end date is honored.
    assertThat(cert.getNotAfter())
        .isAfter(java.sql.Date.valueOf(today.plus(1, ChronoUnit.DAYS)))
        .isBefore(java.sql.Date.valueOf(today.plus(400, ChronoUnit.DAYS)));

    assertThat(cert.getSubjectDN().toString()).contains(scmId);
    assertThat(cert.getSubjectDN().toString()).contains(clusterId);

    assertThat(cert.getIssuerDN().toString()).contains(scmId);
    assertThat(cert.getIssuerDN().toString()).contains(clusterId);

    // Verify that certificate matches the public key.
    assertEquals(cert.getPublicKey(), om.getCertificateClient().getPublicKey());
  }

  private void initializeOmStorage(OMStorage omStorage) throws IOException {
    if (omStorage.getState() == Storage.StorageState.INITIALIZED) {
      return;
    }
    omStorage.setClusterId(clusterId);
    omStorage.setOmId(omId);
    // Initialize ozone certificate client if security is enabled.
    if (OzoneSecurityUtil.isSecurityEnabled(conf)) {
      OzoneManager.initializeSecurity(conf, omStorage, scmId);
    }
    omStorage.initialize();
  }

  private static X509Certificate generateSelfSignedX509Cert(
      SecurityConfig conf, KeyPair keyPair, ZonedDateTime startDate,
      Duration certLifetime) throws Exception {
    if (keyPair == null) {
      keyPair = KeyStoreTestUtil.generateKeyPair("RSA");
    }
    ZonedDateTime start = startDate == null ? ZonedDateTime.now() : startDate;
    ZonedDateTime end = start.plus(certLifetime);
    return SelfSignedCertificate.newBuilder()
        .setBeginDate(start)
        .setEndDate(end)
        .setClusterID("cluster")
        .setKey(keyPair)
        .setSubject("localhost")
        .setConfiguration(conf)
        .setScmID("test")
        .build();
  }

  private static X509Certificate signX509Cert(
      SecurityConfig conf, KeyPair keyPair, KeyPair rootKeyPair,
      X509Certificate rootCert, String subject, String clusterId
  ) throws Exception {
    // Generate normal certificate, signed by RootCA certificate
    DefaultApprover approver = new DefaultApprover(new DefaultProfile(), conf);

    CertificateSignRequest.Builder csrBuilder =
        new CertificateSignRequest.Builder();
    // Get host name.
    csrBuilder.setKey(keyPair)
        .setConfiguration(conf)
        .setScmID("test")
        .setClusterID(clusterId)
        .setSubject(subject)
        .setDigitalSignature(true)
        .setDigitalEncryption(true);

    addIpAndDnsDataToBuilder(csrBuilder);
    ZonedDateTime start = ZonedDateTime.now();
    Duration certDuration = conf.getDefaultCertDuration();
    //TODO: generateCSR!
    return approver.sign(conf, rootKeyPair.getPrivate(), rootCert,
            Date.from(start.toInstant()),
            Date.from(start.plus(certDuration).toInstant()),
            csrBuilder.build().generateCSR(), "test", clusterId,
            String.valueOf(System.nanoTime()));
  }

  private static void addIpAndDnsDataToBuilder(
      CertificateSignRequest.Builder csrBuilder) throws IOException {
    // Add all valid ips.
    List<InetAddress> inetAddresses = getValidInetsForCurrentHost();
    csrBuilder.addInetAddresses(inetAddresses);
  }
}
