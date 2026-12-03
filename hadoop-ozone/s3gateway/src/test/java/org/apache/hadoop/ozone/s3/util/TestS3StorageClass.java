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

package org.apache.hadoop.ozone.s3.util;

import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_STORAGE_CLASS_DEEP_ARCHIVE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_STORAGE_CLASS_GLACIER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_STORAGE_CLASS_REDUCED_REDUNDANCY;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_STORAGE_CLASS_STANDARD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_STORAGE_CLASS_STANDARD_IA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.OzoneStoragePolicy;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.client.StoragePolicy;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests the S3 storage class mapping to Ozone replication and storage policy. */
class TestS3StorageClass {

  private static final ReplicationConfig RATIS_ONE =
      RatisReplicationConfig.getInstance(ReplicationFactor.ONE);
  private static final ReplicationConfig RATIS_THREE =
      RatisReplicationConfig.getInstance(ReplicationFactor.THREE);
  private static final ReplicationConfig STANDALONE_ONE =
      StandaloneReplicationConfig.getInstance(ReplicationFactor.ONE);
  // STANDALONE with three replicas still reports REDUCED_REDUNDANCY, which only the replication
  // type check catches; the single-replica check does not.
  private static final ReplicationConfig STANDALONE_THREE =
      StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE);
  private static final ReplicationConfig EC_3_2 = new ECReplicationConfig(3, 2);
  private static final ReplicationConfig EC_6_3 = new ECReplicationConfig(6, 3);

  private static final List<ReplicationConfig> REPLICATIONS = Arrays.asList(
      RATIS_ONE, RATIS_THREE, STANDALONE_ONE, STANDALONE_THREE, EC_3_2,
      new ECReplicationConfig(4, 2), EC_6_3,
      new ECReplicationConfig(9, 3));

  /** Every storage policy, plus null for keys written before storage policy support. */
  private static final List<StoragePolicy> POLICIES = Arrays.asList(
      null, OzoneStoragePolicy.HOT, OzoneStoragePolicy.WARM, OzoneStoragePolicy.COLD);

  @Test
  void testFromS3StorageClass() {
    assertEquals(S3StorageClass.REDUCED_REDUNDANCY,
        S3StorageClass.fromS3StorageClass(S3_STORAGE_CLASS_REDUCED_REDUNDANCY));
    assertEquals(S3StorageClass.STANDARD,
        S3StorageClass.fromS3StorageClass(S3_STORAGE_CLASS_STANDARD));
    assertEquals(S3StorageClass.STANDARD_IA,
        S3StorageClass.fromS3StorageClass(S3_STORAGE_CLASS_STANDARD_IA));
    assertEquals(S3StorageClass.GLACIER,
        S3StorageClass.fromS3StorageClass(S3_STORAGE_CLASS_GLACIER));
    assertEquals(S3StorageClass.DEEP_ARCHIVE, S3StorageClass.fromS3StorageClass("DEEP_ARCHIVE"));
    assertEquals("DEEP_ARCHIVE", S3StorageClass.DEEP_ARCHIVE.getS3StorageClass());
    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClass.fromS3StorageClass("standard"));
    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClass.fromS3StorageClass("INVALID"));
    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClass.fromS3StorageClass(null));
  }

  @Test
  void testFromS3StorageClassTrimsWhitespace() {
    for (S3StorageClass storageClass : S3StorageClass.values()) {
      String value = storageClass.getS3StorageClass();
      for (String input : Arrays.asList(" " + value, value + " ", "\t " + value + " \t")) {
        assertEquals(storageClass, S3StorageClass.fromS3StorageClass(input));
      }
    }
  }

  @Test
  void testFromS3StorageClassRejectsCaseMismatchAndBlankValues() {
    for (String input : Arrays.asList("Standard", "standard_ia", "glacier", " standard ", "", " \t ", "STANDARD IA",
        "deep_archive", "Deep_Archive", "GLACIER_DEEP_ARCHIVE")) {
      assertThrows(IllegalArgumentException.class, () -> S3StorageClass.fromS3StorageClass(input));
    }
  }

  /**
   * Keys with no storage policy must report exactly what they reported before storage policy
   * support, so existing objects keep their storage class. Compares against the original
   * replication-only logic, copied here so a change to the production code cannot change both.
   */
  @Test
  void testReverseWithoutPolicyMatchesOriginalMapping() {
    for (ReplicationConfig replication : REPLICATIONS) {
      assertEquals(originalMapping(replication),
          S3StorageClassResolver.toS3StorageClass(replication, null).name(),
          "replication " + replication);
      assertEquals(originalMapping(replication),
          S3StorageType.fromReplicationConfig(replication).name(),
          "deprecated S3StorageType for " + replication);
    }
  }

  /** The reverse mapping describes stored data, so it must give an answer for every combination. */
  @Test
  void testReverseNeverFails() {
    for (ReplicationConfig replication : REPLICATIONS) {
      for (StoragePolicy policy : POLICIES) {
        assertNotNull(S3StorageClassResolver.toS3StorageClass(replication, policy),
            replication + " + " + policy);
      }
    }
    for (StoragePolicy policy : POLICIES) {
      assertEquals(S3StorageClass.STANDARD,
          S3StorageClassResolver.toS3StorageClass(null, policy));
    }
  }

  /** Only COLD changes the class. HOT and WARM leave replication to decide. */
  @Test
  void testReverseOnlyColdChangesTheClass() {
    for (StoragePolicy policy : Arrays.asList(OzoneStoragePolicy.HOT, OzoneStoragePolicy.WARM)) {
      assertEquals(S3StorageClass.STANDARD,
          S3StorageClassResolver.toS3StorageClass(RATIS_THREE, policy));
      assertEquals(S3StorageClass.REDUCED_REDUNDANCY,
          S3StorageClassResolver.toS3StorageClass(RATIS_ONE, policy));
      assertEquals(S3StorageClass.STANDARD_IA,
          S3StorageClassResolver.toS3StorageClass(EC_6_3, policy));
    }

    assertEquals(S3StorageClass.GLACIER,
        S3StorageClassResolver.toS3StorageClass(RATIS_THREE, OzoneStoragePolicy.COLD));
    assertEquals(S3StorageClass.GLACIER,
        S3StorageClassResolver.toS3StorageClass(RATIS_ONE, OzoneStoragePolicy.COLD));
    assertEquals(S3StorageClass.DEEP_ARCHIVE,
        S3StorageClassResolver.toS3StorageClass(EC_6_3, OzoneStoragePolicy.COLD));
    assertEquals(S3StorageClass.REDUCED_REDUNDANCY,
        S3StorageClassResolver.toS3StorageClass(STANDALONE_ONE, OzoneStoragePolicy.COLD));
    assertEquals(S3StorageClass.REDUCED_REDUNDANCY,
        S3StorageClassResolver.toS3StorageClass(STANDALONE_THREE, OzoneStoragePolicy.COLD));
  }

  /** The policy determines the EC class; changing the EC layout does not change it. */
  @Test
  void testReverseIgnoresEcLayout() {
    for (ReplicationConfig replication : REPLICATIONS) {
      if (replication.getReplicationType() == ReplicationType.EC) {
        for (StoragePolicy policy : Arrays.asList(null, OzoneStoragePolicy.HOT, OzoneStoragePolicy.WARM)) {
          assertEquals(S3StorageClass.STANDARD_IA,
              S3StorageClassResolver.toS3StorageClass(replication, policy));
        }
        assertEquals(S3StorageClass.DEEP_ARCHIVE,
            S3StorageClassResolver.toS3StorageClass(replication, OzoneStoragePolicy.COLD));
      }
    }
  }

  @Test
  void testForwardDefaultSpecs() {
    S3StorageClassResolver resolver = new S3StorageClassResolver(new OzoneConfiguration());

    S3StorageClassSpec standard = resolver.toSpec(S3_STORAGE_CLASS_STANDARD);
    assertEquals(ReplicationType.RATIS, standard.getReplicationType());
    assertEquals(ReplicationFactor.THREE, standard.getReplicationFactor());
    assertNull(standard.getStoragePolicy(), "unset by default, so the bucket's policy applies");

    S3StorageClassSpec reduced = resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY);
    assertEquals(ReplicationFactor.ONE, reduced.getReplicationFactor());
    assertNull(reduced.getStoragePolicy());

    S3StorageClassSpec standardIa = resolver.toSpec(S3_STORAGE_CLASS_STANDARD_IA);
    assertEquals(ReplicationType.EC, standardIa.getReplicationType());
    assertNull(standardIa.getReplicationFactor());
    assertNull(standardIa.getStoragePolicy());
    assertEquals(OzoneStoragePolicy.COLD,
        resolver.toSpec(S3_STORAGE_CLASS_GLACIER).getStoragePolicy());

    S3StorageClassSpec deepArchive = resolver.toSpec(S3_STORAGE_CLASS_DEEP_ARCHIVE);
    assertEquals(ReplicationType.EC, deepArchive.getReplicationType());
    assertNull(deepArchive.getReplicationFactor());
    assertEquals(OzoneStoragePolicy.COLD, deepArchive.getStoragePolicy());

    for (String input : Arrays.asList(null, "", " \t ", "INVALID", "standard")) {
      assertThrows(IllegalArgumentException.class, () -> resolver.toSpec(input));
    }
  }

  @Test
  void testForwardConfiguredStoragePolicy() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, "hot");
    conf.set(OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY, " WARM ");
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY, " hot ");
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);

    assertEquals(OzoneStoragePolicy.HOT,
        resolver.toSpec(S3_STORAGE_CLASS_STANDARD).getStoragePolicy());
    assertEquals(OzoneStoragePolicy.WARM, resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY).getStoragePolicy());
    assertEquals(OzoneStoragePolicy.HOT, resolver.toSpec(S3_STORAGE_CLASS_STANDARD_IA).getStoragePolicy());
    assertNull(S3StorageClass.STANDARD_IA.getSpec().getStoragePolicy());
    // The setting applies only to its own class.
    assertEquals(OzoneStoragePolicy.COLD,
        resolver.toSpec(S3_STORAGE_CLASS_GLACIER).getStoragePolicy());
    assertEquals(OzoneStoragePolicy.COLD, resolver.toSpec(S3_STORAGE_CLASS_DEEP_ARCHIVE).getStoragePolicy());
  }

  /** COLD would make these writes report an archive class, so it is rejected. */
  @Test
  void testConstructionRejectsColdAndUnknownPolicy() {
    for (String key : Arrays.asList(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY,
        OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY,
        OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY)) {
      for (String value : Arrays.asList("COLD", " cold ", "LUKEWARM")) {
        OzoneConfiguration conf = new OzoneConfiguration();
        conf.set(key, value);
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
            () -> new S3StorageClassResolver(conf));
        assertTrue(exception.getMessage().contains(key));
        assertTrue(exception.getMessage().contains("Expected HOT, WARM or empty."));
      }
    }
  }

  @Test
  void testForwardReusesPoliciesResolvedAtConstruction() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, "HOT");
    conf.set(OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY, "WARM");
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY, "HOT");
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    S3StorageClassSpec standard = resolver.toSpec(S3_STORAGE_CLASS_STANDARD);
    S3StorageClassSpec reduced = resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY);
    S3StorageClassSpec standardIa = resolver.toSpec(S3_STORAGE_CLASS_STANDARD_IA);

    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, "COLD");
    conf.set(OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY, "INVALID");
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY, "COLD");
    assertSame(standard, resolver.toSpec(S3_STORAGE_CLASS_STANDARD));
    assertSame(reduced, resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY));
    assertSame(standardIa, resolver.toSpec(S3_STORAGE_CLASS_STANDARD_IA));
    assertEquals(OzoneStoragePolicy.HOT, standard.getStoragePolicy());
    assertEquals(OzoneStoragePolicy.WARM, reduced.getStoragePolicy());
    assertEquals(OzoneStoragePolicy.HOT, standardIa.getStoragePolicy());
  }

  /**
   * Without the client replication override, each class round-trips with its configured storage policy.
   */
  @Test
  void testConfiguredPolicyRoundTripsToSameClass() {
    for (String policy : Arrays.asList("", " \t ", "HOT", "WARM")) {
      OzoneConfiguration conf = new OzoneConfiguration();
      conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, policy);
      conf.set(OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY, policy);
      conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY, policy);
      S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
      if (StringUtils.isBlank(policy)) {
        assertNull(resolver.toSpec(S3_STORAGE_CLASS_STANDARD).getStoragePolicy());
        assertNull(resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY).getStoragePolicy());
        assertNull(resolver.toSpec(S3_STORAGE_CLASS_STANDARD_IA).getStoragePolicy());
      }
      for (S3StorageClass storageClass : S3StorageClass.values()) {
        S3StorageClassSpec spec = resolver.toSpec(storageClass.getS3StorageClass());
        ReplicationConfig replication =
            S3StorageClassResolver.toReplicationConfig(spec, null, null);
        assertEquals(storageClass,
            S3StorageClassResolver.toS3StorageClass(replication, spec.getStoragePolicy()),
            storageClass + " with policy setting '" + policy + "'");
      }
    }
  }

  /** EC layout comes from the request header, then the bucket, then defaults to 3-2. */
  @ParameterizedTest
  @EnumSource(value = S3StorageClass.class, names = {"STANDARD_IA", "DEEP_ARCHIVE"})
  void testForwardEcLayoutOrder(S3StorageClass storageClass) {
    S3StorageClassResolver resolver = new S3StorageClassResolver(new OzoneConfiguration());
    S3StorageClassSpec ec = resolver.toSpec(storageClass.getS3StorageClass());

    assertEquals(new ECReplicationConfig("rs-6-3-1024k"),
        S3StorageClassResolver.toReplicationConfig(ec, "rs-6-3-1024k", EC_3_2));
    assertEquals(EC_6_3, S3StorageClassResolver.toReplicationConfig(ec, null, EC_6_3));
    assertEquals(EC_6_3, S3StorageClassResolver.toReplicationConfig(ec, "", EC_6_3));
    // A non-EC bucket replication is not used for an EC class.
    assertEquals(EC_3_2, S3StorageClassResolver.toReplicationConfig(ec, null, RATIS_THREE));
    assertEquals(EC_3_2, S3StorageClassResolver.toReplicationConfig(ec, null, null));

    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClassResolver.toReplicationConfig(ec, "INVALID", EC_6_3));
    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClassResolver.toReplicationConfig(ec, "INVALID", null));
  }

  @Test
  void testForwardRatisReplication() {
    S3StorageClassResolver resolver = new S3StorageClassResolver(new OzoneConfiguration());
    // RATIS classes use their own factor and ignore the bucket's replication.
    assertEquals(RATIS_THREE, S3StorageClassResolver.toReplicationConfig(
        resolver.toSpec(S3_STORAGE_CLASS_STANDARD), null, EC_6_3));
    assertEquals(RATIS_ONE, S3StorageClassResolver.toReplicationConfig(
        resolver.toSpec(S3_STORAGE_CLASS_REDUCED_REDUNDANCY), null, null));
  }

  @Test
  void testStandardClientOverrideDisabledByDefault() {
    OzoneConfiguration conf = new OzoneConfiguration();
    for (String setting : Arrays.asList(null, "false")) {
      if (setting != null) {
        conf.set(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, setting);
      }
      S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
      for (ReplicationConfig clientConfig : REPLICATIONS) {
        assertThat(resolver.resolveReplicationConfig(S3_STORAGE_CLASS_STANDARD, "INVALID", clientConfig, EC_6_3))
            .isEqualTo(RATIS_THREE);
      }
    }
  }

  @Test
  void testStandardUsesCompleteClientReplicationWhenEnabled() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, true);
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    for (ReplicationConfig clientConfig : REPLICATIONS) {
      assertThat(resolver.resolveReplicationConfig(S3_STORAGE_CLASS_STANDARD, null, clientConfig, EC_3_2))
          .isEqualTo(clientConfig);
    }

    ReplicationConfig clientConfig = new ECReplicationConfig("rs-6-3-512k");
    for (String header : Arrays.asList("STANDARD", " STANDARD ")) {
      for (String layout : Arrays.asList(null, "", "rs-3-2-1024k", "INVALID")) {
        assertThat(resolver.resolveReplicationConfig(header, layout, clientConfig, EC_3_2)).isEqualTo(clientConfig);
      }
    }
  }

  @Test
  void testStandardWithoutClientReplicationStillUsesRatisThree() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, true);
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    for (ReplicationConfig bucketConfig : Arrays.asList(null, RATIS_ONE, EC_6_3)) {
      assertThat(resolver.resolveReplicationConfig(S3_STORAGE_CLASS_STANDARD, "rs-6-3-512k", null, bucketConfig))
          .isEqualTo(RATIS_THREE);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testClientOverrideDoesNotChangeOtherClasses(boolean enabled) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, enabled);
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    assertThat(resolver.resolveReplicationConfig(S3_STORAGE_CLASS_REDUCED_REDUNDANCY, "INVALID", EC_6_3, EC_3_2))
        .isEqualTo(RATIS_ONE);
    assertThat(resolver.resolveReplicationConfig(S3_STORAGE_CLASS_GLACIER, "INVALID", RATIS_ONE, EC_6_3))
        .isEqualTo(RATIS_THREE);
    for (String storageClass : Arrays.asList(S3_STORAGE_CLASS_STANDARD_IA, S3_STORAGE_CLASS_DEEP_ARCHIVE)) {
      assertThat(resolver.resolveReplicationConfig(storageClass, "rs-6-3-512k", RATIS_ONE, EC_3_2))
          .isEqualTo(new ECReplicationConfig("rs-6-3-512k"));
      assertThat(resolver.resolveReplicationConfig(storageClass, null, RATIS_ONE, EC_6_3)).isEqualTo(EC_6_3);
      assertThat(resolver.resolveReplicationConfig(storageClass, "", EC_3_2, EC_6_3)).isEqualTo(EC_6_3);
      assertThat(resolver.resolveReplicationConfig(storageClass, null, EC_6_3, RATIS_ONE)).isEqualTo(EC_3_2);
      assertThat(resolver.resolveReplicationConfig(storageClass, null, EC_6_3, null)).isEqualTo(EC_3_2);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMissingClassUsesClientThenBucketReplication(boolean enabled) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, enabled);
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    for (String header : Arrays.asList(null, "")) {
      for (String layout : Arrays.asList(null, "INVALID")) {
        assertThat(resolver.resolveReplicationConfig(header, layout, RATIS_ONE, EC_6_3)).isEqualTo(RATIS_ONE);
        assertThat(resolver.resolveReplicationConfig(header, layout, EC_6_3, null)).isEqualTo(EC_6_3);
        assertThat(resolver.resolveReplicationConfig(header, layout, null, EC_6_3)).isEqualTo(EC_6_3);
        assertThat(resolver.resolveReplicationConfig(header, layout, null, null)).isNull();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRequestMappingRejectsInvalidHeaders(boolean enabled) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, enabled);
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
    for (String header : Arrays.asList("INVALID", "standard", " \t ")) {
      OS3Exception exception = assertThrows(OS3Exception.class,
          () -> resolver.resolveReplicationConfig(header, null, EC_6_3, RATIS_ONE));
      assertThat(exception.getCode()).isEqualTo(S3ErrorTable.INVALID_STORAGE_CLASS.getCode());
      assertThat(exception.getHttpCode()).isEqualTo(S3ErrorTable.INVALID_STORAGE_CLASS.getHttpCode());
    }
    for (String storageClass : Arrays.asList(S3_STORAGE_CLASS_STANDARD_IA, S3_STORAGE_CLASS_DEEP_ARCHIVE)) {
      OS3Exception exception = assertThrows(OS3Exception.class,
          () -> resolver.resolveReplicationConfig(storageClass, "INVALID", EC_6_3, EC_3_2));
      assertThat(exception.getCode()).isEqualTo(S3ErrorTable.INVALID_STORAGE_CLASS.getCode());
      assertThat(exception.getHttpCode()).isEqualTo(S3ErrorTable.INVALID_STORAGE_CLASS.getHttpCode());
    }
  }

  @Test
  void testClientOverridePreservesStoragePolicyAndReverseMapping() {
    for (String policy : Arrays.asList("", "HOT", "WARM")) {
      OzoneConfiguration conf = new OzoneConfiguration();
      conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, policy);
      S3StorageClassSpec defaultSpec = new S3StorageClassResolver(conf).toSpec(S3_STORAGE_CLASS_STANDARD);
      conf.setBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, true);
      S3StorageClassResolver resolver = new S3StorageClassResolver(conf);
      S3StorageClassSpec spec = resolver.toSpec(S3_STORAGE_CLASS_STANDARD);
      assertThat(spec).isEqualTo(defaultSpec);

      ReplicationConfig ec = resolver.resolveReplicationConfig(S3_STORAGE_CLASS_STANDARD, null, EC_6_3, RATIS_THREE);
      assertThat(ec).isEqualTo(EC_6_3);
      assertThat(S3StorageClassResolver.toS3StorageClass(ec, spec.getStoragePolicy()))
          .isEqualTo(S3StorageClass.STANDARD_IA);
      ReplicationConfig ratis = resolver.resolveReplicationConfig(S3_STORAGE_CLASS_STANDARD, null, RATIS_ONE, EC_6_3);
      assertThat(ratis).isEqualTo(RATIS_ONE);
      assertThat(S3StorageClassResolver.toS3StorageClass(ratis, spec.getStoragePolicy()))
          .isEqualTo(S3StorageClass.REDUCED_REDUNDANCY);
      assertThat(resolver.toSpec(S3_STORAGE_CLASS_GLACIER).getStoragePolicy()).isEqualTo(OzoneStoragePolicy.COLD);
      assertThat(resolver.toSpec(S3_STORAGE_CLASS_DEEP_ARCHIVE).getStoragePolicy()).isEqualTo(OzoneStoragePolicy.COLD);
    }
  }

  @Test
  void testForwardRejectsMissingReplicationTypeWithBucketDefault() {
    S3StorageClassSpec spec = S3StorageClassSpec.newBuilder()
        .setStoragePolicy(OzoneStoragePolicy.COLD)
        .build();

    for (ReplicationConfig bucketConfig : Arrays.asList(RATIS_THREE, EC_6_3)) {
      assertThrows(IllegalArgumentException.class,
          () -> S3StorageClassResolver.toReplicationConfig(spec, null, bucketConfig));
    }
  }

  @Test
  void testForwardRejectsMissingReplicationTypeWithoutBucketDefault() {
    S3StorageClassSpec spec = S3StorageClassSpec.newBuilder().build();

    assertThrows(IllegalArgumentException.class,
        () -> S3StorageClassResolver.toReplicationConfig(spec, null, null));
  }

  @Test
  void testSpecIsAValue() {
    S3StorageClassSpec a = S3StorageClassSpec.newBuilder()
        .setReplicationType(ReplicationType.RATIS)
        .setReplicationFactor(ReplicationFactor.THREE)
        .build();
    S3StorageClassSpec b = S3StorageClassSpec.newBuilder()
        .setReplicationType(ReplicationType.RATIS)
        .setReplicationFactor(ReplicationFactor.THREE)
        .build();
    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
    // Unset fields stay null rather than taking a default.
    assertNull(S3StorageClassSpec.newBuilder().build().getReplicationType());
  }

  private static S3StorageClassResolver resolverWithClientOverride(String mode) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE, mode);
    return new S3StorageClassResolver(conf);
  }

  @Test
  void testClientOverrideAllowByDefault() {
    S3StorageClassResolver resolver = new S3StorageClassResolver(new OzoneConfiguration());

    ResolvedStorageClass resolved = resolver.resolve(S3_STORAGE_CLASS_GLACIER, null, null, EC_6_3,
        OzoneStoragePolicy.WARM);

    assertEquals(RATIS_THREE, resolved.getReplicationConfig());
    assertEquals(OzoneStoragePolicy.COLD, resolved.getStoragePolicy());
  }

  @ParameterizedTest
  @ValueSource(strings = {"Allow", "IGNORE", " reject "})
  void testClientOverrideIsCaseInsensitive(String mode) {
    resolverWithClientOverride(mode);
  }

  @Test
  void testConstructionRejectsUnknownClientOverride() {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> resolverWithClientOverride("deny"));
    assertThat(e).hasMessageContaining(OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE).hasMessageContaining("deny");
  }

  /** Without the header, every mode gives the same result: client, then bucket replication, and no policy. */
  @ParameterizedTest
  @ValueSource(strings = {"allow", "ignore", "reject"})
  void testClientOverrideWithoutHeader(String mode) {
    S3StorageClassResolver resolver = resolverWithClientOverride(mode);

    for (String header : new String[] {null, ""}) {
      ResolvedStorageClass bucketOnly = resolver.resolve(header, null, null, EC_6_3, OzoneStoragePolicy.WARM);
      assertEquals(EC_6_3, bucketOnly.getReplicationConfig());
      assertNull(bucketOnly.getStoragePolicy());
      assertEquals(RATIS_ONE, resolver.resolve(header, null, RATIS_ONE, EC_6_3, null).getReplicationConfig());
      assertNull(resolver.resolve(header, null, null, null, null).getReplicationConfig());
    }
  }

  /** An unknown class or an invalid EC layout is rejected in every mode. */
  @ParameterizedTest
  @ValueSource(strings = {"allow", "ignore", "reject"})
  void testClientOverrideRejectsInvalidHeaders(String mode) {
    S3StorageClassResolver resolver = resolverWithClientOverride(mode);

    OS3Exception unknown = assertThrows(OS3Exception.class,
        () -> resolver.resolve("random", null, null, EC_6_3, OzoneStoragePolicy.WARM));
    assertEquals(S3ErrorTable.INVALID_STORAGE_CLASS.getCode(), unknown.getCode());
    OS3Exception badLayout = assertThrows(OS3Exception.class,
        () -> resolver.resolve(S3_STORAGE_CLASS_STANDARD_IA, "bad-layout", null, EC_6_3, OzoneStoragePolicy.WARM));
    assertEquals(S3ErrorTable.INVALID_STORAGE_CLASS.getCode(), badLayout.getCode());
  }

  /** In ignore mode a valid header, and the storage-config header with it, have no effect. */
  @Test
  void testClientOverrideIgnore() {
    S3StorageClassResolver resolver = resolverWithClientOverride("ignore");

    ResolvedStorageClass glacier = resolver.resolve(S3_STORAGE_CLASS_GLACIER, null, null, EC_6_3,
        OzoneStoragePolicy.WARM);
    assertEquals(EC_6_3, glacier.getReplicationConfig());
    assertNull(glacier.getStoragePolicy());
    ResolvedStorageClass standardIa = resolver.resolve(S3_STORAGE_CLASS_STANDARD_IA, "rs-3-2-1024k", null,
        RATIS_THREE, OzoneStoragePolicy.WARM);
    assertEquals(RATIS_THREE, standardIa.getReplicationConfig());
    assertNull(standardIa.getStoragePolicy());
    // The gateway's own replication setting still applies, as it does without the header.
    assertEquals(RATIS_ONE, resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, RATIS_ONE, EC_6_3, null)
        .getReplicationConfig());
  }

  /** In reject mode a header that matches the result without it is accepted and keeps its storage policy. */
  @Test
  void testClientOverrideRejectAcceptsMatchingHeader() {
    S3StorageClassResolver resolver = resolverWithClientOverride("reject");

    ResolvedStorageClass standard = resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, null, RATIS_THREE,
        OzoneStoragePolicy.WARM);
    assertEquals(RATIS_THREE, standard.getReplicationConfig());
    assertNull(standard.getStoragePolicy());
    // STANDARD_IA takes the EC bucket's layout, so it matches the bucket.
    assertEquals(EC_6_3, resolver.resolve(S3_STORAGE_CLASS_STANDARD_IA, null, null, EC_6_3, OzoneStoragePolicy.WARM)
        .getReplicationConfig());
    ResolvedStorageClass glacier = resolver.resolve(S3_STORAGE_CLASS_GLACIER, null, null, RATIS_THREE,
        OzoneStoragePolicy.COLD);
    assertEquals(RATIS_THREE, glacier.getReplicationConfig());
    assertEquals(OzoneStoragePolicy.COLD, glacier.getStoragePolicy());
    // Without client or bucket replication the server default is unknown, so replication is not compared.
    assertEquals(RATIS_ONE, resolver.resolve(S3_STORAGE_CLASS_REDUCED_REDUNDANCY, null, null, null,
        OzoneStoragePolicy.WARM).getReplicationConfig());
  }

  /** In reject mode a header that changes the replication or the storage policy fails the write. */
  @Test
  void testClientOverrideRejectsConflicts() {
    S3StorageClassResolver resolver = resolverWithClientOverride("reject");

    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, null, EC_6_3, OzoneStoragePolicy.WARM),
        "replication");
    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_STANDARD_IA, "rs-3-2-1024k", null, EC_6_3,
        OzoneStoragePolicy.WARM), "replication");
    // The gateway's replication setting is what the write gets without the header.
    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, RATIS_ONE, RATIS_THREE, null),
        "replication");
    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_GLACIER, null, null, RATIS_THREE, OzoneStoragePolicy.WARM),
        "storage policy WARM");
    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_GLACIER, null, null, RATIS_THREE, null),
        "no storage policy");
  }

  /** In reject mode a configured class policy must also match the bucket's. */
  @Test
  void testClientOverrideRejectsConfiguredPolicyConflict() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE, "reject");
    conf.set(OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY, "HOT");
    S3StorageClassResolver resolver = new S3StorageClassResolver(conf);

    assertEquals(OzoneStoragePolicy.HOT, resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, null, RATIS_THREE,
        OzoneStoragePolicy.HOT).getStoragePolicy());
    assertConflict(() -> resolver.resolve(S3_STORAGE_CLASS_STANDARD, null, null, RATIS_THREE,
        OzoneStoragePolicy.WARM), "storage policy WARM");
  }

  private static void assertConflict(Executable resolve, String bucketSetting) {
    OS3Exception e = assertThrows(OS3Exception.class, resolve);
    assertEquals(S3ErrorTable.INVALID_STORAGE_CLASS.getCode(), e.getCode());
    assertThat(e.getErrorMessage()).contains("the bucket uses " + bucketSetting);
  }

  /** The replication-only mapping as it was before storage policy support. */
  private static String originalMapping(ReplicationConfig config) {
    if (config.getReplicationType() == ReplicationType.EC) {
      return "STANDARD_IA";
    }
    if (config.getReplicationType() == ReplicationType.STAND_ALONE
        || config.getRequiredNodes() == 1) {
      return "REDUCED_REDUNDANCY";
    }
    return "STANDARD";
  }
}
