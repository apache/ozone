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

package org.apache.hadoop.ozone.repair.scm.cert;

import static org.apache.hadoop.hdds.HddsConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.ozone.OzoneConsts.SCM_SUB_CA_PREFIX;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigInteger;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.utils.SelfSignedCertificate;
import org.apache.hadoop.hdds.security.x509.keys.HDDSKeyGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests how {@link RecoverSCMCertificate} finds the sub-CA certificate of this SCM by host name.
 */
public class TestRecoverSCMCertificate {

  @Test
  public void testGetSubCertificate(@TempDir Path metaDir) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_METADATA_DIRS, metaDir.toString());
    SecurityConfig securityConfig = new SecurityConfig(conf);
    String shortHost = "scm1.example.com";
    String longHost = "ozone-scm-0.ozone-scm-headless.ozone-namespace.svc.cluster.local";
    X509Certificate shortCert = certificate(securityConfig, SCM_SUB_CA_PREFIX + shortHost, 1);
    // The CN of this certificate is shortened, so it no longer contains the host name.
    X509Certificate longCert = certificate(securityConfig, SCM_SUB_CA_PREFIX + longHost, 2);
    Map<BigInteger, X509Certificate> allCerts = new HashMap<>();
    allCerts.put(shortCert.getSerialNumber(), shortCert);
    allCerts.put(longCert.getSerialNumber(), longCert);

    assertSame(shortCert, RecoverSCMCertificate.getSubCertificate(allCerts, shortHost));
    assertSame(longCert, RecoverSCMCertificate.getSubCertificate(allCerts, longHost));
    assertThrows(Exception.class, () -> RecoverSCMCertificate.getSubCertificate(allCerts, "scm2.example.com"));
  }

  private static X509Certificate certificate(SecurityConfig securityConfig, String subject, long serial)
      throws Exception {
    ZonedDateTime now = ZonedDateTime.now();
    return SelfSignedCertificate.newBuilder()
        .setBeginDate(now)
        .setEndDate(now.plusDays(1))
        .setClusterID(UUID.randomUUID().toString())
        .setScmID(UUID.randomUUID().toString())
        .setSubject(subject)
        .setKey(new HDDSKeyGenerator(securityConfig).generateKey())
        .setConfiguration(securityConfig)
        .makeCA(BigInteger.valueOf(serial))
        .build();
  }
}
