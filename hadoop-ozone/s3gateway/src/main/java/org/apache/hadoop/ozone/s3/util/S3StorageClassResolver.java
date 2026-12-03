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

import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_DEFAULT;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE_DEFAULT;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_STORAGE_CLASS;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.Locale;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.OzoneStoragePolicy;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.StoragePolicy;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;

/**
 * Maps between S3 storage class names and Ozone replication and storage policy.
 *
 * <p>The two directions are deliberately not symmetric:
 * <ul>
 *   <li><b>Forward</b> (request header to Ozone) is strict. An unknown name is the client's mistake
 *   and is rejected.</li>
 *   <li><b>Reverse</b> (stored key to response header) never fails. It describes data that already
 *   exists, so every combination of replication and storage policy maps to some class.
 *   Replication decides the class, and only a COLD storage policy changes it.</li>
 * </ul>
 */
public final class S3StorageClassResolver {

  /** EC layout used when neither the request nor the bucket specifies one. */
  private static final ECReplicationConfig DEFAULT_EC_REPLICATION_CONFIG =
      new ECReplicationConfig(3, 2);

  /**
   * Whether a write's storage class header may override the bucket's replication and storage policy, set by
   * {@code ozone.s3g.storage-class.client-override}. An unknown storage class is rejected in every mode.
   */
  public enum ClientOverride {
    /** The header decides replication and storage policy. */
    ALLOW,
    /** The header is validated, then the write is resolved as if it and the storage-config header were absent. */
    IGNORE,
    /** The write is rejected if the header asks for anything other than what it would get without the header. */
    REJECT
  }

  private final S3StorageClassSpec standardSpec;
  private final S3StorageClassSpec reducedRedundancySpec;
  private final S3StorageClassSpec standardIaSpec;
  private final boolean standardUsesClientDefault;
  private final ClientOverride clientOverride;

  /**
   * Resolves gateway storage class settings once, before the gateway accepts requests.
   *
   * @param conf gateway configuration
   * @throws IllegalArgumentException if any configured storage policy or the client override mode is not valid
   */
  public S3StorageClassResolver(ConfigurationSource conf) {
    standardSpec = S3StorageClass.STANDARD.getSpec().withStoragePolicy(
        getConfiguredStoragePolicy(conf, OZONE_S3G_STORAGE_CLASS_STANDARD_STORAGE_POLICY));
    reducedRedundancySpec = S3StorageClass.REDUCED_REDUNDANCY.getSpec().withStoragePolicy(
        getConfiguredStoragePolicy(conf, OZONE_S3G_STORAGE_CLASS_REDUCED_REDUNDANCY_STORAGE_POLICY));
    standardIaSpec = S3StorageClass.STANDARD_IA.getSpec().withStoragePolicy(
        getConfiguredStoragePolicy(conf, OZONE_S3G_STORAGE_CLASS_STANDARD_IA_STORAGE_POLICY));
    standardUsesClientDefault = conf.getBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY,
        OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_DEFAULT);
    clientOverride = getConfiguredClientOverride(conf);
  }

  /**
   * Resolves a write request's storage class header into replication and storage policy, applying the
   * {@link ClientOverride} mode.
   *
   * <p>Without the header, replication comes from client replication, then bucket replication, or null so the server
   * applies its default, and no storage policy is sent, so OM applies the bucket policy or the cluster default.
   * With the header:
   * <ul>
   *   <li>{@link ClientOverride#ALLOW}: replication from {@link #resolveReplicationConfig} and the storage policy
   *   from {@link #toSpec}.</li>
   *   <li>{@link ClientOverride#IGNORE}: the header is validated, then the result is the same as without it.</li>
   *   <li>{@link ClientOverride#REJECT}: as {@code ALLOW}, but the write is rejected if its replication differs from
   *   the replication without the header, when that is known, or if it has a storage policy other than the bucket's,
   *   including on a bucket without one.</li>
   * </ul>
   *
   * @param s3StorageClass the x-amz-storage-class header value, or null
   * @param storageConfigHeader the storage-config header value, or null
   * @param clientReplicationConfig replication from the gateway's ozone.replication settings, or null
   * @param bucketReplicationConfig the bucket's default replication, or null
   * @param bucketStoragePolicy the bucket's storage policy, or null
   * @throws OS3Exception with {@code INVALID_STORAGE_CLASS} if the class is unknown, its EC layout header is invalid,
   *     or, in {@code REJECT} mode, it conflicts with the bucket
   */
  @Nonnull
  public ResolvedStorageClass resolve(@Nullable String s3StorageClass, @Nullable String storageConfigHeader,
      @Nullable ReplicationConfig clientReplicationConfig, @Nullable ReplicationConfig bucketReplicationConfig,
      @Nullable StoragePolicy bucketStoragePolicy) {
    ReplicationConfig replicationWithoutHeader =
        clientReplicationConfig != null ? clientReplicationConfig : bucketReplicationConfig;
    if (StringUtils.isEmpty(s3StorageClass)) {
      return new ResolvedStorageClass(replicationWithoutHeader, null);
    }
    // Validates the class and the storage-config header in every mode.
    ReplicationConfig replicationConfig = resolveReplicationConfig(s3StorageClass, storageConfigHeader,
        clientReplicationConfig, bucketReplicationConfig);
    StoragePolicy storagePolicy = toSpec(s3StorageClass).getStoragePolicy();
    switch (clientOverride) {
    case IGNORE:
      return new ResolvedStorageClass(replicationWithoutHeader, null);
    case REJECT:
      if (replicationWithoutHeader != null && !replicationWithoutHeader.equals(replicationConfig)) {
        throw newConflictError(s3StorageClass, "replication " + replicationConfig,
            "replication " + replicationWithoutHeader);
      }
      if (storagePolicy != null && !storagePolicy.equals(bucketStoragePolicy)) {
        throw newConflictError(s3StorageClass, "storage policy " + policyName(storagePolicy),
            bucketStoragePolicy == null ? "no storage policy" : "storage policy " + policyName(bucketStoragePolicy));
      }
      return new ResolvedStorageClass(replicationConfig, storagePolicy);
    default:
      return new ResolvedStorageClass(replicationConfig, storagePolicy);
    }
  }

  private static String policyName(StoragePolicy storagePolicy) {
    return storagePolicy.getName().toUpperCase(Locale.ROOT);
  }

  private static OS3Exception newConflictError(String s3StorageClass, String requested, String bucketSetting) {
    OS3Exception ex = newError(INVALID_STORAGE_CLASS, s3StorageClass);
    ex.setErrorMessage("Storage class " + s3StorageClass + " requests " + requested + ", but the bucket uses "
        + bucketSetting + ". This gateway does not allow the storage class to override bucket settings.");
    return ex;
  }

  /**
   * Forward mapping: the spec for a write that requests the given storage class.
   *
   * <p>For {@code STANDARD}, {@code REDUCED_REDUNDANCY}, and {@code STANDARD_IA}, the storage policy comes from the
   * class's gateway setting resolved at startup. When the setting is empty, the spec has no storage policy and the
   * write path uses the bucket's policy or the cluster default. Configuration is not read during request lookup.
   * The spec retains the class's replication defaults. Use {@link #resolveReplicationConfig} to also apply the
   * STANDARD client-default replication setting.
   *
   * @param s3StorageClass the {@code x-amz-storage-class} header value
   * @throws IllegalArgumentException if the storage class is null or unknown
   */
  @Nonnull
  public S3StorageClassSpec toSpec(String s3StorageClass) {
    S3StorageClass storageClass = S3StorageClass.fromS3StorageClass(s3StorageClass);
    switch (storageClass) {
    case STANDARD:
      return standardSpec;
    case REDUCED_REDUNDANCY:
      return reducedRedundancySpec;
    case STANDARD_IA:
      return standardIaSpec;
    default:
      return storageClass.getSpec();
    }
  }

  /**
   * Resolves replication for a request, including the STANDARD client-default setting.
   *
   * <p>When the setting is enabled and the request specifies STANDARD, a non-null client replication config is used
   * unchanged, including its EC layout. The storage-config header and bucket replication do not override it.
   * Otherwise, explicit classes use their spec's replication rules. A missing or empty class header uses client
   * replication, then bucket replication, or null so the server can apply its default.
   * For explicit classes, storage policy is resolved separately through {@link #toSpec} and is unaffected.
   *
   * @param s3StorageClass the x-amz-storage-class header value, or null
   * @param storageConfigHeader the storage-config header value, or null
   * @param clientReplicationConfig replication from the gateway's ozone.replication settings, or null
   * @param bucketReplicationConfig the bucket's default replication, or null
   * @return the resolved replication, or null to use the server default
   * @throws OS3Exception with {@code INVALID_STORAGE_CLASS} if the class is unknown or its EC layout header is invalid
   */
  @Nullable
  public ReplicationConfig resolveReplicationConfig(@Nullable String s3StorageClass,
      @Nullable String storageConfigHeader, @Nullable ReplicationConfig clientReplicationConfig,
      @Nullable ReplicationConfig bucketReplicationConfig) {
    try {
      if (StringUtils.isEmpty(s3StorageClass)) {
        return clientReplicationConfig != null ? clientReplicationConfig : bucketReplicationConfig;
      }
      S3StorageClass storageClass = S3StorageClass.fromS3StorageClass(s3StorageClass);
      if (standardUsesClientDefault && storageClass == S3StorageClass.STANDARD && clientReplicationConfig != null) {
        return clientReplicationConfig;
      }
      return toReplicationConfig(toSpec(s3StorageClass), storageConfigHeader, bucketReplicationConfig);
    } catch (IllegalArgumentException e) {
      throw newError(INVALID_STORAGE_CLASS, s3StorageClass, e);
    }
  }

  /**
   * The replication config for a write with the given spec.
   *
   * <p>This conversion does not apply client replication settings. Request handlers should use
   * {@link #resolveReplicationConfig} to honor the STANDARD client-default setting.
   *
   * <p>The spec must supply a supported replication type (RATIS or EC). A missing type is rejected even when a bucket
   * replication config is supplied.
   *
   * <p>For EC, the layout comes from the {@code storage-config} request header, then from the
   * bucket's replication if it is EC, and otherwise defaults to EC 3-2.
   *
   * @param spec the spec from {@link #toSpec}
   * @param storageConfigHeader the {@code storage-config} header value, or null
   * @param bucketReplicationConfig the bucket's default replication, used only for an EC spec, or null
   * @throws IllegalArgumentException if the spec has no supported replication type, or
   *         {@code storageConfigHeader} is not a valid EC layout
   */
  @Nonnull
  static ReplicationConfig toReplicationConfig(S3StorageClassSpec spec,
      @Nullable String storageConfigHeader, @Nullable ReplicationConfig bucketReplicationConfig) {
    ReplicationType type = spec.getReplicationType();
    if (type == ReplicationType.EC) {
      if (StringUtils.isNotEmpty(storageConfigHeader)) {
        return new ECReplicationConfig(storageConfigHeader);
      }
      if (bucketReplicationConfig instanceof ECReplicationConfig) {
        return bucketReplicationConfig;
      }
      return DEFAULT_EC_REPLICATION_CONFIG;
    }
    if (type == ReplicationType.RATIS) {
      return RatisReplicationConfig.getInstance(spec.getReplicationFactor());
    }
    throw new IllegalArgumentException("Storage class spec has no supported replication type: "
        + spec);
  }

  /**
   * Reverse mapping: the storage class to report for a stored key.
   *
   * <p>This never fails. Replication decides the class, and only a COLD storage policy changes it:
   * <pre>
   *   COLD + RATIS                       -&gt; GLACIER
   *   COLD + EC                          -&gt; DEEP_ARCHIVE
   *   otherwise, by replication:
   *     EC                               -&gt; STANDARD_IA
   *     STAND_ALONE, or a single replica -&gt; REDUCED_REDUNDANCY
   *     anything else                    -&gt; STANDARD
   * </pre>
   * A null storage policy, as on keys written before storage policy support, uses replication
   * alone. A null replication reports {@code STANDARD}.
   * The policy is taken from the stored key, not the current gateway configuration. HOT and WARM
   * share the same class for a given replication configuration; COLD has a distinct archive class
   * for RATIS and EC. Changes between EC layouts, such as 3-2 and 6-3, do not change the class.
   *
   * @param replicationConfig the key's replication, or null
   * @param storagePolicy the key's storage policy, or null
   */
  @Nonnull
  public static S3StorageClass toS3StorageClass(@Nullable ReplicationConfig replicationConfig,
      @Nullable StoragePolicy storagePolicy) {
    if (replicationConfig == null) {
      return S3StorageClass.STANDARD;
    }
    if (storagePolicy == OzoneStoragePolicy.COLD) {
      if (replicationConfig.getReplicationType() == ReplicationType.RATIS) {
        return S3StorageClass.GLACIER;
      }
      if (replicationConfig.getReplicationType() == ReplicationType.EC) {
        return S3StorageClass.DEEP_ARCHIVE;
      }
    }
    return fromReplicationConfig(replicationConfig);
  }

  /**
   * The storage class implied by replication alone. This is the mapping used before storage policy
   * support, kept unchanged so keys without a storage policy report the same class as before.
   */
  @Nonnull
  static S3StorageClass fromReplicationConfig(@Nonnull ReplicationConfig replicationConfig) {
    ReplicationType type = replicationConfig.getReplicationType();
    if (type == ReplicationType.EC) {
      return S3StorageClass.STANDARD_IA;
    }
    if (type == ReplicationType.STAND_ALONE || replicationConfig.getRequiredNodes() == 1) {
      return S3StorageClass.REDUCED_REDUNDANCY;
    }
    return S3StorageClass.STANDARD;
  }

  /**
   * Reads {@code ozone.s3g.storage-class.client-override}.
   *
   * @throws IllegalArgumentException if the value is not allow, ignore or reject
   */
  private static ClientOverride getConfiguredClientOverride(ConfigurationSource conf) {
    String value = conf.getTrimmed(OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE,
        OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE_DEFAULT);
    try {
      return ClientOverride.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid value '" + value + "' for " + OZONE_S3G_STORAGE_CLASS_CLIENT_OVERRIDE
          + ". Expected allow, ignore or reject.", e);
    }
  }

  /**
   * Reads a per-class storage policy setting. Empty means no policy.
   *
   * @throws IllegalArgumentException if the value is not HOT or WARM
   */
  @Nullable
  private static StoragePolicy getConfiguredStoragePolicy(ConfigurationSource conf, String key) {
    String value = conf.getTrimmed(key, "");
    if (value.isEmpty()) {
      return null;
    }
    OzoneStoragePolicy policy;
    try {
      policy = OzoneStoragePolicy.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid storage policy '" + value + "' for " + key
          + ". Expected HOT, WARM or empty.", e);
    }
    if (policy == OzoneStoragePolicy.COLD) {
      // COLD would make these writes report an archive class instead of the class they asked for.
      throw new IllegalArgumentException("Storage policy COLD is not allowed for " + key
          + ". Expected HOT, WARM or empty.");
    }
    return policy;
  }
}
