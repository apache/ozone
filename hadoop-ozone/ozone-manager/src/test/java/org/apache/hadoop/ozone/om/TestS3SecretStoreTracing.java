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

import static org.apache.hadoop.ozone.om.s3.S3SecretStoreConfigurationKeys.S3_SECRET_STORAGE_TYPE;

import java.io.File;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.tracing.TestSpanCollector;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ozone.om.helpers.S3SecretValue;
import org.apache.hadoop.ozone.om.s3.S3SecretStoreProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests tracing of the S3 secret store of the Ozone Manager.
 */
public class TestS3SecretStoreTracing {

  @Test
  public void testSecretStoreFromProviderIsTraced(@TempDir File folder) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    ServerUtils.setOzoneMetaDirPath(conf, folder.toString());
    conf.setClass(S3_SECRET_STORAGE_TYPE, FakeSecretStoreProvider.class, S3SecretStoreProvider.class);

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      OmTestManagers omTestManagers = new OmTestManagers(conf);
      try {
        TracingUtil.executeInNewSpan("request",
            () -> omTestManagers.getOzoneManager().getS3SecretManager().getSecret("user1"));

        collector.assertParent("FakeSecretStore.getSecret", "request");
      } finally {
        omTestManagers.getOzoneManager().stop();
      }
    }
  }

  @Test
  public void testDefaultSecretStoreIsNotTraced(@TempDir File folder) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    ServerUtils.setOzoneMetaDirPath(conf, folder.toString());

    try (TestSpanCollector collector = TestSpanCollector.install("om")) {
      OmTestManagers omTestManagers = new OmTestManagers(conf);
      try {
        TracingUtil.executeInNewSpan("request",
            () -> omTestManagers.getOzoneManager().getS3SecretManager().getSecret("user1"));

        collector.assertNoSpan("OmMetadataManagerImpl.getSecret");
      } finally {
        omTestManagers.getOzoneManager().stop();
      }
    }
  }

  /** Provides a store like a remote one, such as Vault. */
  public static class FakeSecretStoreProvider implements S3SecretStoreProvider {
    @Override
    public S3SecretStore get(Configuration conf) {
      return new FakeSecretStore();
    }
  }

  private static class FakeSecretStore implements S3SecretStore {
    @Override
    public void storeSecret(String kerberosId, S3SecretValue secret) {
    }

    @Override
    public S3SecretValue getSecret(String kerberosID) {
      return S3SecretValue.of(kerberosID, "secret");
    }

    @Override
    public void revokeSecret(String kerberosId) {
    }

    @Override
    public S3Batcher batcher() {
      return null;
    }
  }
}
