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

package org.apache.hadoop.hdds.utils;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NODES_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_SERVICE_IDS_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Collections;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocolPB.SCMSecurityProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdds.security.x509.certificate.utils.CertificateCodec;
import org.apache.hadoop.security.ssl.KeyStoreTestUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedStatic;

/**
 * Tests for {@link HAUtils}.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TestHAUtils {

  private final OzoneConfiguration conf = new OzoneConfiguration();
  private final SCMSecurityProtocolClientSideTranslatorPB scm = mock(SCMSecurityProtocolClientSideTranslatorPB.class);

  @BeforeEach
  void setup() {
    conf.set(OZONE_SCM_SERVICE_IDS_KEY, "scmservice");
    conf.set(OZONE_SCM_NODES_KEY + ".scmservice", "scm1,scm2,scm3");
  }

  @Test
  void buildCAX509ListWithFewerCertificatesThanSCMNodes() throws Exception {
    X509Certificate cert = KeyStoreTestUtil.generateCertificate(
        "CN=scm1", KeyStoreTestUtil.generateKeyPair("RSA"), 1, "SHA256withRSA");
    when(scm.listCACertificate()).thenReturn(Collections.singletonList(CertificateCodec.getPEMEncodedString(cert)));

    try (MockedStatic<HddsServerUtil> util = mockStatic(HddsServerUtil.class)) {
      util.when(() -> HddsServerUtil.getScmSecurityClient(conf)).thenReturn(scm);
      assertEquals(Collections.singletonList(cert), HAUtils.buildCAX509List(conf));
    }
  }

  @Test
  void buildCAX509ListFailsOnError() throws Exception {
    IOException failure = new IOException("SCM is not reachable");
    when(scm.listCACertificate()).thenThrow(failure);

    try (MockedStatic<HddsServerUtil> util = mockStatic(HddsServerUtil.class)) {
      util.when(() -> HddsServerUtil.getScmSecurityClient(conf)).thenReturn(scm);
      assertSame(failure, assertThrows(IOException.class, () -> HAUtils.buildCAX509List(conf)));
    }
  }
}
