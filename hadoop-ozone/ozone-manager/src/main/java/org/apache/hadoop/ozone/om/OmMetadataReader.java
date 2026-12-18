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

import static org.apache.hadoop.hdds.server.ServerUtils.getRemoteUserName;
import static org.apache.hadoop.hdds.utils.HddsServerUtil.getRemoteUser;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_LISTING_PAGE_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_LISTING_PAGE_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_LISTING_PAGE_SIZE_MAX;
import static org.apache.hadoop.ozone.om.OzoneManager.getS3Auth;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.util.MetricUtil.captureLatencyNs;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.net.InetAddress;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.ipc_.ProtobufRpcEngine;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditAction;
import org.apache.hadoop.ozone.audit.AuditEventStatus;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.Auditor;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BasicOmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.KeyInfoWithVolumeContext;
import org.apache.hadoop.ozone.om.helpers.LifecycleExpirationInfo;
import org.apache.hadoop.ozone.om.helpers.ListKeysLightResult;
import org.apache.hadoop.ozone.om.helpers.ListKeysResult;
import org.apache.hadoop.ozone.om.helpers.OmBucketArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OzoneFSUtils;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.protocolPB.grpc.GrpcClientConstants;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.security.STSTokenIdentifier;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType;
import org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;

/**
 * OM Metadata Reading class for the OM and Snapshot managers.
 *
 * This abstraction manages all the metadata key/acl reading
 * from a rocksDb instance, for both the OM and OM snapshots.
 */
public class OmMetadataReader implements IOmMetadataReader, Auditor {
  /**
   * S3 actions that additionally require other S3 actions to be authorized within the same request.
   * AWS requires both s3:GetObject and s3:GetObjectAttributes for GetObjectAttributes.
   */
  private static final Map<String, List<String>> DEPENDENT_S3_ACTIONS =
      Collections.singletonMap("GetObjectAttributes", Collections.singletonList("GetObject"));

  private final KeyManager keyManager;
  private final PrefixManager prefixManager;
  private final VolumeManager volumeManager;
  private final BucketManager bucketManager;
  private final OzoneManager ozoneManager;
  private final boolean isAclEnabled;
  private final IAccessAuthorizer accessAuthorizer;
  private final OmMetadataReaderMetrics metrics;
  private final Logger log;
  private final AuditLogger audit;
  private final OMPerformanceMetrics perfMetrics;

  public OmMetadataReader(KeyManager keyManager,
                          PrefixManager prefixManager,
                          OzoneManager ozoneManager,
                          Logger log,
                          AuditLogger audit,
                          OmMetadataReaderMetrics omMetadataReaderMetrics,
                          IAccessAuthorizer accessAuthorizer) {
    this.keyManager = keyManager;
    this.bucketManager = ozoneManager.getBucketManager();
    this.volumeManager = ozoneManager.getVolumeManager();
    this.prefixManager = prefixManager;
    this.ozoneManager = ozoneManager;
    this.isAclEnabled = ozoneManager.getAclsEnabled();
    this.log = log;
    this.audit = audit;
    this.metrics = omMetadataReaderMetrics;
    this.perfMetrics = ozoneManager.getPerfMetrics();
    this.accessAuthorizer = accessAuthorizer != null ? accessAuthorizer
        : OzoneAccessAuthorizer.get();
  }

  /**
   * Lookup a key.
   *
   * @param args - attributes of the key.
   * @return OmKeyInfo - the info about the requested key.
   */
  @Override
  public OmKeyInfo lookupKey(OmKeyArgs args) throws IOException {
    long start = Time.monotonicNowNanos();
    ResolvedBucket bucket = captureLatencyNs(
        perfMetrics.getLookupResolveBucketLatencyNs(),
        () -> ozoneManager.resolveBucketLink(args));
    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    OmKeyArgs resolvedArgs = normalizeKeyArgs(bucket.update(args), bucket);

    try {
      if (isAclEnabled) {
        captureLatencyNs(perfMetrics.getLookupAclCheckLatencyNs(),
            () -> checkAcls(ResourceType.KEY, StoreType.OZONE,
                ACLType.READ, bucket,
                resolvedArgs.getKeyName())
        );
      }
      metrics.incNumKeyLookups();
      return keyManager.lookupKey(resolvedArgs, bucket, getClientAddress());
    } catch (Exception ex) {
      metrics.incNumKeyLookupFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.READ_KEY,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(OMAction.READ_KEY,
            auditMap));
      }

      perfMetrics.addLookupLatency(Time.monotonicNowNanos() - start);
    }
  }

  @Override
  public KeyInfoWithVolumeContext getKeyInfo(final OmKeyArgs args,
                                             boolean assumeS3Context)
      throws IOException {
    long start = Time.monotonicNowNanos();

    java.util.Optional<S3VolumeContext> s3VolumeContext =
        java.util.Optional.empty();

    final OmKeyArgs resolvedVolumeArgs;
    if (assumeS3Context) {
      S3VolumeContext context = ozoneManager.getS3VolumeContext(true);
      s3VolumeContext = java.util.Optional.of(context);
      resolvedVolumeArgs = args.toBuilder()
          .setVolumeName(context.getOmVolumeArgs().getVolume())
          .build();
    } else {
      resolvedVolumeArgs = args;
    }

    final ResolvedBucket bucket = captureLatencyNs(
        perfMetrics.getGetKeyInfoResolveBucketLatencyNs(),
        () -> ozoneManager.resolveBucketLink(resolvedVolumeArgs));

    boolean auditSuccess = true;
    OmKeyArgs resolvedArgs =
        normalizeKeyArgs(bucket.update(resolvedVolumeArgs), bucket);

    try {
      if (resolvedArgs.isRequireFileSystemLayout()) {
        validateFileSystemLayout(bucket);
      }
      if (isAclEnabled) {
        captureLatencyNs(perfMetrics.getGetKeyInfoAclCheckLatencyNs(), () ->
            checkAcls(ResourceType.KEY,
                StoreType.OZONE, ACLType.READ,
                bucket, resolvedArgs.getKeyName())
        );
      }

      metrics.incNumGetKeyInfo();
      OmKeyInfo keyInfo = keyManager.getKeyInfo(resolvedArgs, bucket,
              OmMetadataReader.getClientAddress());
      KeyInfoWithVolumeContext.Builder builder = KeyInfoWithVolumeContext
          .newBuilder()
          .setKeyInfo(keyInfo)
          .setBucketLayout(Objects.requireNonNullElse(
              bucket.bucketLayout(), BucketLayout.DEFAULT));
      s3VolumeContext.ifPresent(context -> {
        builder.setVolumeArgs(context.getOmVolumeArgs());
        builder.setUserPrincipal(context.getUserPrincipal());
        builder.setLifecycleExpiration(getLifecycleExpiration(bucket, resolvedArgs.getKeyName(), keyInfo));
      });
      return builder.build();
    } catch (Exception ex) {
      metrics.incNumGetKeyInfoFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.READ_KEY,
          bucket.audit(resolvedVolumeArgs.toAuditMap()), ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(OMAction.READ_KEY,
            bucket.audit(resolvedVolumeArgs.toAuditMap())));
      }
      perfMetrics.addGetKeyInfoLatencyNs(Time.monotonicNowNanos() - start);
    }
  }

  /**
   * Returns when the key expires under the bucket lifecycle configuration, for the S3 x-amz-expiration header.
   * Nothing is returned while the lifecycle service is disabled, since no key would be expired, nor for a key read
   * from a snapshot. A failed lookup only omits the expiration.
   */
  @Nullable
  private LifecycleExpirationInfo getLifecycleExpiration(ResolvedBucket bucket, String keyPath, OmKeyInfo keyInfo) {
    if (keyManager.getMetadataManager() != ozoneManager.getMetadataManager()) {
      return null;
    }
    return getLifecycleExpiration(ozoneManager, bucket.realVolume(), bucket.realBucket(), keyInfo, keyPath, log);
  }

  /**
   * Returns when the key expires under the lifecycle configuration of its bucket, for the S3 x-amz-expiration header.
   * Nothing is returned while the lifecycle service is disabled, since no key would be expired. A failed lookup only
   * omits the expiration.
   *
   * @param volumeName volume of the key, with bucket links already resolved
   * @param bucketName bucket of the key, with bucket links already resolved
   * @param keyPath path include key name and all its parent, except bucket and volume
   */
  @Nullable
  public static LifecycleExpirationInfo getLifecycleExpiration(OzoneManager ozoneManager, String volumeName,
      String bucketName, OmKeyInfo keyInfo, String keyPath, Logger log) {
    if (!ozoneManager.getKeyLifecycleServiceConfig().isEnabled()) {
      return null;
    }
    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();
    try {
      OmLifecycleConfiguration lifecycleConfiguration = metadataManager.getLifecycleConfigurationTable()
          .get(metadataManager.getBucketKey(volumeName, bucketName));
      return lifecycleConfiguration == null ? null : lifecycleConfiguration.getExpiration(keyInfo, keyPath);
    } catch (IOException ex) {
      log.debug("Failed to get lifecycle configuration of bucket {}/{}", volumeName, bucketName, ex);
      return null;
    }
  }

  /**
   * The number of entries listStatus and listStatusLight return at most for a request of {@code numEntries}:
   * capped by {@code ozone.fs.listing.page.size.max} and at least 2.
   */
  public static long listStatusPageSize(ConfigurationSource conf, long numEntries) {
    long maxListingPageSize = conf.getInt(OZONE_FS_LISTING_PAGE_SIZE_MAX, OZONE_FS_LISTING_PAGE_SIZE_DEFAULT);
    return OzoneConfigUtil.limitValue(numEntries, OZONE_FS_LISTING_PAGE_SIZE, OZONE_FS_LISTING_PAGE_SIZE_MAX,
        maxListingPageSize);
  }

  @Override
  public List<OzoneFileStatus> listStatus(OmKeyArgs args, boolean recursive,
      String startKey, long numEntries, boolean allowPartialPrefixes)
      throws IOException {

    long maxListingPageSize = listStatusPageSize(ozoneManager.getConfiguration(), numEntries);

    ResolvedBucket bucket = ozoneManager.resolveBucketLink(args);

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    args = bucket.update(args);

    try {
      if (args.isRequireFileSystemLayout()) {
        validateFileSystemLayout(bucket);
      }
      final String listPrefix;
      if (isAclEnabled) {
        listPrefix = checkListStatusAcls(args, bucket, allowPartialPrefixes, recursive);
      } else {
        listPrefix = null;
      }
      metrics.incNumListStatus();

      // STS + blank keyName: KeyManager paginates from startKey, not listPrefix. Client may pass a stale directory
      // cursor (e.g. startKey dir/a) while listPrefix is dir/foo; dir/a sorts before dir/foo but both list parent dir/.
      // Without clamp: list from dir/a → page might be dir/b, dir/foo1. With clamp: dir/foo → dir/foo1, dir/foo2.
      final String clampedStartKey = getListStatusStartKey(args, bucket, listPrefix, startKey);
      final List<OzoneFileStatus> statuses = keyManager.listStatus(args, recursive, clampedStartKey,
          maxListingPageSize, getClientAddress(), allowPartialPrefixes);
      return filterListStatusByPrefix(statuses, listPrefix);
    } catch (Exception ex) {
      metrics.incNumListStatusFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_STATUS,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(
            OMAction.LIST_STATUS, auditMap));
      }
    }
  }

  @Override
  public List<OzoneFileStatusLight> listStatusLight(OmKeyArgs args,
      boolean recursive, String startKey, long numEntries,
      boolean allowPartialPrefixes) throws IOException {
    long maxListingPageSize = listStatusPageSize(ozoneManager.getConfiguration(), numEntries);

    ResolvedBucket bucket = ozoneManager.resolveBucketLink(args);
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());
    OmKeyArgs resolvedArgs = bucket.update(args);

    try {
      if (resolvedArgs.isRequireFileSystemLayout()) {
        validateFileSystemLayout(bucket);
      }
      final String listPrefix;
      if (isAclEnabled) {
        listPrefix = checkListStatusAcls(resolvedArgs, bucket, allowPartialPrefixes, recursive);
      } else {
        listPrefix = null;
      }
      metrics.incNumListStatus();
      // STS + blank keyName: KeyManager paginates from startKey, not listPrefix. Client may pass a stale directory
      // cursor (e.g. startKey dir/a) while listPrefix is dir/foo; dir/a sorts before dir/foo but both list parent dir/.
      // Without clamp: list from dir/a → page might be dir/b, dir/foo1. With clamp: dir/foo → dir/foo1, dir/foo2.
      final String clampedStartKey = getListStatusStartKey(resolvedArgs, bucket, listPrefix, startKey);
      final List<OzoneFileStatus> ozoneFileStatuses = filterListStatusByPrefix(keyManager.listStatus(
          resolvedArgs, recursive,
          clampedStartKey, maxListingPageSize, getClientAddress(),
          allowPartialPrefixes, false), listPrefix);
      final List<OzoneFileStatusLight> lightStatuses = ozoneFileStatuses.stream()
          .map(OzoneFileStatusLight::fromOzoneFileStatus)
          .collect(Collectors.toList());
      audit.logReadSuccess(buildAuditMessageForSuccess(
          OMAction.LIST_STATUS, auditMap));
      return lightStatuses;
    } catch (Exception ex) {
      metrics.incNumListStatusFails();
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_STATUS,
          auditMap, ex));
      throw ex;
    }
  }
  
  /**
   * Rejects file system reads on a bucket whose link-resolved layout is
   * OBJECT_STORE, so file system clients need no InfoBucket to check it.
   * listStatus, listStatusLight and getKeyInfo call it only when the client
   * asked for it, because they also serve object store callers (S3 shallow key
   * listing, S3 GetObject and HeadObject, readKey).
   */
  private static void validateFileSystemLayout(ResolvedBucket bucket) throws OMException {
    if (bucket.bucketLayout() != null) {
      try {
        OzoneFSUtils.validateBucketLayout(bucket.requestedBucket(), bucket.bucketLayout());
      } catch (IllegalArgumentException e) {
        // Convert to an OMException so it is returned to the client as a
        // normal (non-retryable) RPC response instead of escaping the read
        // handler's IOException catch and triggering a client retry storm.
        throw new OMException(e.getMessage(), ResultCodes.NOT_SUPPORTED_OPERATION);
      }
    }
  }

  @Override
  public OzoneFileStatus getFileStatus(OmKeyArgs args) throws IOException {
    ResolvedBucket bucket = ozoneManager.resolveBucketLink(args);

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    args = bucket.update(args);

    try {
      validateFileSystemLayout(bucket);
      if (isAclEnabled) {
        checkAcls(getResourceType(args), StoreType.OZONE, ACLType.READ, bucket, args.getKeyName());
      }
      metrics.incNumGetFileStatus();
      return keyManager.getFileStatus(args, getClientAddress());
    } catch (Exception ex) {
      metrics.incNumGetFileStatusFails();
      auditSuccess = false;
      audit.logReadFailure(
          buildAuditMessageForFailure(OMAction.GET_FILE_STATUS, auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(
            buildAuditMessageForSuccess(OMAction.GET_FILE_STATUS, auditMap));
      }
    }
  }

  @Override
  public OmKeyInfo lookupFile(OmKeyArgs args) throws IOException {
    ResolvedBucket bucket = ozoneManager.resolveBucketLink(args);

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    args = normalizeKeyArgs(bucket.update(args), bucket);

    try {
      validateFileSystemLayout(bucket);
      if (isAclEnabled) {
        checkAcls(ResourceType.KEY, StoreType.OZONE, ACLType.READ,
            bucket, args.getKeyName());
      }
      metrics.incNumLookupFile();
      return keyManager.lookupFile(args, getClientAddress());
    } catch (Exception ex) {
      metrics.incNumLookupFileFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.LOOKUP_FILE,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(
            OMAction.LOOKUP_FILE, auditMap));
      }
    }
  }

  @Override
  public ListKeysResult listKeys(String volumeName, String bucketName,
      String startKey, String keyPrefix, int maxKeys) throws IOException {
    long startNanos = Time.monotonicNowNanos();
    ResolvedBucket bucket = captureLatencyNs(
        perfMetrics.getListKeysResolveBucketLatencyNs(),
        () -> ozoneManager.resolveBucketLink(
            new VolumeBucket(volumeName, bucketName)));

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit();
    auditMap.put(OzoneConsts.START_KEY, startKey);
    auditMap.put(OzoneConsts.MAX_KEYS, String.valueOf(maxKeys));
    auditMap.put(OzoneConsts.KEY_PREFIX, keyPrefix);

    try {
      if (isAclEnabled) {
        if (isStsS3Request()) {
          // Check with key null to ensure there is LIST permission on the bucket
          captureLatencyNs(
              perfMetrics.getListKeysAclCheckLatencyNs(), () -> checkStsBucketListAcl(bucket));
          // With STS we must check acl on the prefix to be compliant with AWS
          final String aclKey = (keyPrefix == null || keyPrefix.isEmpty()) ? "*" : keyPrefix;
          captureLatencyNs(
              perfMetrics.getListKeysAclCheckLatencyNs(), () -> checkAcls(
                  ResourceType.KEY, StoreType.OZONE, ACLType.READ, bucket.realVolume(), bucket.realBucket(), aclKey));
        } else {
          captureLatencyNs(perfMetrics.getListKeysAclCheckLatencyNs(), () ->
              checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST,
                  bucket.realVolume(), bucket.realBucket(), keyPrefix)
          );
        }
      }
      metrics.incNumKeyLists();
      return keyManager.listKeys(bucket.realVolume(), bucket.realBucket(),
          startKey, keyPrefix, maxKeys);
    } catch (IOException ex) {
      metrics.incNumKeyListFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_KEYS,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_KEYS,
            auditMap));
      }
      perfMetrics.addListKeysLatencyNs(Time.monotonicNowNanos() - startNanos);
    }
  }

  @Override
  public ListKeysLightResult listKeysLight(String volumeName,
                                            String bucketName,
                                            String startKey, String keyPrefix,
                                            int maxKeys) throws IOException {
    ListKeysResult listKeysResult =
        listKeys(volumeName, bucketName, startKey, keyPrefix, maxKeys);
    List<OmKeyInfo> keys = listKeysResult.getKeys();
    List<BasicOmKeyInfo> basicKeysList =
        keys.stream().map(BasicOmKeyInfo::fromOmKeyInfo)
            .collect(Collectors.toList());

    return new ListKeysLightResult(basicKeysList, listKeysResult.isTruncated());
  }

  /**
   * Returns list of ACLs for given Ozone object.
   *
   * @param obj Ozone object.
   * @throws IOException if there is error.
   */
  @Override
  public List<OzoneAcl> getAcl(OzoneObj obj) throws IOException {

    String volumeName = obj.getVolumeName();
    String bucketName = obj.getBucketName();
    String keyName = obj.getKeyName();
    if (obj.getResourceType() == ResourceType.KEY || obj.getResourceType() == ResourceType.PREFIX) {
      ResolvedBucket resolvedBucket = ozoneManager.resolveBucketLink(new VolumeBucket(volumeName, bucketName));
      volumeName = resolvedBucket.realVolume();
      bucketName = resolvedBucket.realBucket();
    }
    boolean auditSuccess = true;

    try {
      if (isAclEnabled) {
        checkAcls(obj.getResourceType(), obj.getStoreType(), ACLType.READ_ACL,
            volumeName, bucketName, keyName);
      }
      metrics.incNumGetAcl();
      switch (obj.getResourceType()) {
      case VOLUME:
        return volumeManager.getAcl(obj);
      case BUCKET:
        return bucketManager.getAcl(obj);
      case KEY:
        return keyManager.getAcl(obj);
      case PREFIX:
        return prefixManager.getAcl(obj);

      default:
        throw new OMException("Unexpected resource type: " +
            obj.getResourceType(), INVALID_REQUEST);
      }
    } catch (Exception ex) {
      auditSuccess = false;
      audit.logReadFailure(
          buildAuditMessageForFailure(OMAction.GET_ACL, obj.toAuditMap(), ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(
            buildAuditMessageForSuccess(OMAction.GET_ACL, obj.toAuditMap()));
      }
    }
  }

  @Override
  public Map<String, String> getObjectTagging(OmKeyArgs args) throws IOException {
    long start = Time.monotonicNowNanos();

    ResolvedBucket bucket = captureLatencyNs(
        perfMetrics.getLookupResolveBucketLatencyNs(),
        () -> ozoneManager.resolveBucketLink(args));

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    OmKeyArgs resolvedArgs = normalizeKeyArgs(bucket.update(args), bucket);

    try {
      if (isAclEnabled) {
        captureLatencyNs(perfMetrics.getGetObjectTaggingAclCheckLatencyNs(),
            () -> checkAcls(ResourceType.KEY, StoreType.OZONE,
                ACLType.READ, bucket,
                resolvedArgs.getKeyName())
        );
      }
      metrics.incNumGetObjectTagging();
      return keyManager.getObjectTagging(resolvedArgs, bucket);
    } catch (Exception ex) {
      metrics.incNumGetObjectTaggingFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(OMAction.GET_OBJECT_TAGGING,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(OMAction.GET_OBJECT_TAGGING,
            auditMap));
      }

      perfMetrics.addGetObjectTaggingLatencyNs(Time.monotonicNowNanos() - start);
    }
  }

  @Override
  public Map<String, String> getBucketTagging(OmBucketArgs args) throws IOException {
    long start = Time.monotonicNowNanos();

    ResolvedBucket bucket = captureLatencyNs(
        perfMetrics.getGetBucketTaggingResolveBucketLatencyNs(),
        () -> ozoneManager.resolveBucketLink(new VolumeBucket(
            args.getVolumeName(), args.getBucketName())));

    boolean auditSuccess = true;
    Map<String, String> auditMap = bucket.audit(args.toAuditMap());

    try {
      if (isAclEnabled) {
        captureLatencyNs(perfMetrics.getGetBucketTaggingAclCheckLatencyNs(),
            () -> checkAcls(ResourceType.BUCKET, StoreType.OZONE,
                ACLType.READ, bucket, null));
      }
      metrics.incNumGetBucketTagging();

      OmBucketInfo info =
          bucketManager.getBucketInfo(bucket.realVolume(), bucket.realBucket());
      return info.getTags();
    } catch (Exception ex) {
      metrics.incNumGetBucketTaggingFails();
      auditSuccess = false;
      audit.logReadFailure(buildAuditMessageForFailure(
          OMAction.GET_BUCKET_TAGGING, auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        audit.logReadSuccess(buildAuditMessageForSuccess(
            OMAction.GET_BUCKET_TAGGING, auditMap));
      }
      perfMetrics.addGetBucketTaggingLatencyNs(Time.monotonicNowNanos() - start);
    }
  }

  /**
   * Normalize the key name on the read args up front, so the ACL check and the
   * key read resolve the SAME key. The read path
   * ({@link KeyManagerImpl#readKeyInfo}) normalizes '.'/'..' path segments before
   * the DB lookup for layouts that use filesystem semantics (FSO, and LEGACY when
   * {@code ozone.om.enable.filesystem.paths} is set). If the ACL check instead ran
   * on the raw name, a request such as {@code a/../k1} would be evaluated against a
   * different (literal) path than the normalized key {@code k1} that the read
   * actually serves. Normalizing here keeps the check and the read in agreement for
   * every authorizer (native and Ranger). Layouts that do not normalize (OBJECT_STORE)
   * are returned unchanged.
   */
  private OmKeyArgs normalizeKeyArgs(OmKeyArgs args, ResolvedBucket bucket)
      throws OMException {
    String keyName = args.getKeyName();
    if (keyName == null || keyName.isEmpty() || bucket.bucketLayout() == null) {
      return args;
    }
    String normalized = OMClientRequest.validateAndNormalizeKey(
        ozoneManager.getEnableFileSystemPaths(), keyName, bucket.bucketLayout());
    if (normalized.equals(keyName)) {
      return args;
    }
    return args.toBuilder().setKeyName(normalized).build();
  }

  /**
   * Checks if current caller has acl permissions.
   *
   * @param resType - Type of ozone resource. Ex volume, bucket.
   * @param store   - Store type. i.e Ozone, S3.
   * @param acl     - type of access to be checked.
   * @param vol     - name of volume
   * @param bucket  - bucket name
   * @param key     - key
   * @throws OMException ResultCodes.PERMISSION_DENIED if permission denied.
   */
  void checkAcls(ResourceType resType, StoreType store,
      ACLType acl, String vol, String bucket, String key)
      throws IOException {
    UserGroupInformation user;
    if (getS3Auth() != null) {
      final String effectiveAccessId = OzoneManager.getS3AuthEffectiveAccessId();
      String principal =
          OzoneAclUtils.accessIdToUserPrincipal(effectiveAccessId);
      user = UserGroupInformation.createRemoteUser(principal);
    } else {
      user = ProtobufRpcEngine.Server.getRemoteUser();
    }

    InetAddress remoteIp = ProtobufRpcEngine.Server.getRemoteIp();
    String volumeOwner = ozoneManager.getVolumeOwner(vol, acl, resType);
    String bucketOwner = ozoneManager.getBucketOwner(vol, bucket, acl, resType);

    OzoneAclUtils.checkAllAcls(this, resType, store, acl,
        vol, bucket, key, volumeOwner, bucketOwner,
        user != null ? user : getRemoteUser(),
        remoteIp != null ? remoteIp :
            ozoneManager.getOmRpcServerAddr().getAddress(),
        remoteIp != null ? remoteIp.getHostName() :
            ozoneManager.getOmRpcServerAddr().getHostName());
  }

  /**
   * Checks if current caller has acl permissions.
   *
   * @param resType - Type of ozone resource. Ex volume, bucket.
   * @param store   - Store type. i.e Ozone, S3.
   * @param acl     - type of access to be checked.
   * @param resolvedBucket - resolved bucket information.
   * @param key     - key
   * @throws OMException ResultCodes.PERMISSION_DENIED if permission denied.
   */
  void checkAcls(ResourceType resType, StoreType store,
      ACLType acl, ResolvedBucket resolvedBucket, String key)
      throws IOException {
    UserGroupInformation user;
    if (getS3Auth() != null) {
      final String effectiveAccessId = OzoneManager.getS3AuthEffectiveAccessId();
      String principal =
          OzoneAclUtils.accessIdToUserPrincipal(effectiveAccessId);
      user = UserGroupInformation.createRemoteUser(principal);
    } else {
      user = ProtobufRpcEngine.Server.getRemoteUser();
    }

    String vol = resolvedBucket.realVolume();
    String bucket = resolvedBucket.realBucket();
    InetAddress remoteIp = ProtobufRpcEngine.Server.getRemoteIp();
    String volumeOwner = ozoneManager.getVolumeOwner(vol, acl, resType);
    String bucketOwner = resolvedBucket.bucketOwner();

    OzoneAclUtils.checkAllAcls(this, resType, store, acl,
        vol, bucket, key, volumeOwner, bucketOwner,
        user != null ? user : getRemoteUser(),
        remoteIp != null ? remoteIp :
            ozoneManager.getOmRpcServerAddr().getAddress(),
        remoteIp != null ? remoteIp.getHostName() :
            ozoneManager.getOmRpcServerAddr().getHostName());
  }

  
  /**
   * CheckAcls for the ozone object.
   *
   * @return true if permission granted, false if permission denied.
   * @throws OMException ResultCodes.PERMISSION_DENIED if permission denied
   *                     and throwOnPermissionDenied set to true.
   */
  @SuppressWarnings("parameternumber")
  public boolean checkAcls(ResourceType resType, StoreType storeType,
      ACLType aclType, String vol, String bucket, String key,
      UserGroupInformation ugi, InetAddress remoteAddress, String hostName,
      boolean throwIfPermissionDenied, String owner)
      throws OMException {
    OzoneObj obj = OzoneObjInfo.Builder.newBuilder()
        .setResType(resType)
        .setStoreType(storeType)
        .setVolumeName(vol)
        .setBucketName(bucket)
        .setKeyName(key).build();
    RequestContext.Builder contextBuilder = RequestContext.newBuilder()
        .setClientUgi(ugi)
        .setIp(remoteAddress)
        .setHost(hostName)
        .setAclType(ACLIdentityType.USER)
        .setAclRights(aclType)
        .setOwnerName(owner);

    return checkAcls(obj, contextBuilder, throwIfPermissionDenied);
  }

  /**
   * CheckAcls for the ozone object.
   *
   * @return true if permission granted, false if permission denied.
   * @throws OMException ResultCodes.PERMISSION_DENIED if permission denied
   *                     and throwOnPermissionDenied set to true.
   */
  public boolean checkAcls(OzoneObj obj, RequestContext.Builder contextBuilder,
      boolean throwIfPermissionDenied) throws OMException {

    maybeAddToContextFromThreadLocal(contextBuilder);
    final RequestContext context = contextBuilder.build();

    if (!captureLatencyNs(perfMetrics::setCheckAccessLatencyNs,
        () -> checkAccessIncludingDependentS3Actions(obj, context))) {
      if (throwIfPermissionDenied) {
        String volumeName = obj.getVolumeName() != null ?
                "Volume:" + obj.getVolumeName() + " " : "";
        String bucketName = obj.getBucketName() != null ?
                "Bucket:" + obj.getBucketName() + " " : "";
        String keyName = obj.getKeyName() != null ?
                "Key:" + obj.getKeyName() : "";
        // For STS tokens, make clear that the user is using an assumed role, otherwise the access denied
        // message could be confusing
        String user = context.getClientUgi().getShortUserName();
        final STSTokenIdentifier stsTokenIdentifier = OzoneManager.getStsTokenIdentifier();
        if (stsTokenIdentifier != null) {
          final StringBuilder builder = new StringBuilder(user)
              .append(" (STS assumed role arn = ")
              .append(stsTokenIdentifier.getRoleArn())
              .append(", tempAccessKeyId = ")
              .append(stsTokenIdentifier.getTempAccessKeyId())
              .append(')');
          user = builder.toString();
        }
        log.warn("User {} doesn't have {} permission to access {} {}{}{}",
            user,
            context.getAclRights(),
            obj.getResourceType(), volumeName, bucketName, keyName);
        throw new OMException(
            "User " + user +
            " doesn't have " + context.getAclRights() +
            " permission to access " + obj.getResourceType() + " " +
            volumeName  + bucketName + keyName, ResultCodes.PERMISSION_DENIED);
      }
      return false;
    } else {
      return true;
    }
  }

  /**
   * Checks access for the S3 action in the context and then for each S3 action it depends on (see
   * {@link #DEPENDENT_S3_ACTIONS}), so a single request does not need a separate RPC per action.
   * Each {@link IAccessAuthorizer#checkAccess} call carries exactly one S3 action.
   * Dependent checks are skipped for the native authorizer because it does not evaluate S3 actions.
   *
   * @return true only if access is granted for the S3 action and all of its dependent S3 actions.
   */
  private boolean checkAccessIncludingDependentS3Actions(OzoneObj obj, RequestContext context)
      throws OMException {
    final Span checkSpan = TracingUtil.createInternalSpan("OmMetadataReader.checkAccess");
    try (Scope ignored = checkSpan.makeCurrent()) {
      if (!accessAuthorizer.checkAccess(obj, context)) {
        return false;
      }
    } catch (Exception e) {
      TracingUtil.recordError(checkSpan, e);
      throw e;
    } finally {
      checkSpan.end();
    }
    final String s3Action = context.getS3Action();
    if (s3Action == null || accessAuthorizer.isNative()) {
      return true;
    }
    final Span span = TracingUtil.createInternalSpan("OmMetadataReader.checkDependentS3Actions");
    try (Scope ignored = span.makeCurrent()) {
      for (String dependentAction : DEPENDENT_S3_ACTIONS.getOrDefault(s3Action, Collections.emptyList())) {
        if (!accessAuthorizer.checkAccess(obj, context.toBuilder().setS3Action(dependentAction).build())) {
          return false;
        }
      }
      return true;
    } catch (Exception e) {
      TracingUtil.recordError(span, e);
      throw e;
    } finally {
      span.end();
    }
  }

  /**
   * Enriches the given {@link RequestContext.Builder} with per-request fields from the Ozone Manager
   * thread locals: the session policy from {@link STSTokenIdentifier} (set on STS requests) and the
   * S3 action from {@link S3Authentication} (set on S3 requests). Either or both may be absent, in
   * which case the corresponding field is left untouched on the builder.
   * <p>
   * The S3 action is always propagated so that authorizers such as Ranger can apply S3 action-based
   * policies. The session policy is only propagated when the S3 STS feature flag is enabled.
   * @param contextBuilder the builder to enrich in-place
   */
  private void maybeAddToContextFromThreadLocal(RequestContext.Builder contextBuilder) {
    final S3Authentication s3Authentication = OzoneManager.getS3Auth();
    if (s3Authentication != null && s3Authentication.hasS3Action() && !s3Authentication.getS3Action().isEmpty()) {
      contextBuilder.setS3Action(s3Authentication.getS3Action());
    }

    if (!ozoneManager.isS3STSEnabled()) {
      return;
    }

    final STSTokenIdentifier stsTokenIdentifier = OzoneManager.getStsTokenIdentifier();
    if (stsTokenIdentifier != null) {
      contextBuilder.setSessionPolicy(stsTokenIdentifier.getSessionPolicy());
    }
  }

  static String getClientAddress() {
    String clientMachine = Server.getRemoteAddress();
    if (clientMachine == null) { //not a RPC client
      String clientIpAddress =
          GrpcClientConstants.CLIENT_IP_ADDRESS_CTX_KEY.get();
      if (clientIpAddress != null) {
        clientMachine = clientIpAddress;
      } else {
        clientMachine = "";
      }
    }
    return clientMachine;
  }

  @Override
  public AuditMessage buildAuditMessageForSuccess(AuditAction op,
      Map<String, String> auditMap) {

    return new AuditMessage.Builder()
        .setUser(getRemoteUserName())
        .atIp(getClientAddress())
        .forOperation(op)
        .withParams(auditMap)
        .withResult(AuditEventStatus.SUCCESS)
        .build();
  }

  @Override
  public AuditMessage buildAuditMessageForFailure(AuditAction op,
      Map<String, String> auditMap, Throwable throwable) {

    return new AuditMessage.Builder()
        .setUser(getRemoteUserName())
        .atIp(getClientAddress())
        .forOperation(op)
        .withParams(auditMap)
        .withResult(AuditEventStatus.FAILURE)
        .withException(throwable)
        .build();
  }

  /**
   * Returns true if OzoneNativeAuthorizer is enabled and false if otherwise.
   *
   * @return if native authorizer is enabled.
   */
  public boolean isNativeAuthorizerEnabled() {
    return accessAuthorizer.isNative();
  }

  private boolean isStsS3Request() {
    return getS3Auth() != null && OzoneManager.getStsTokenIdentifier() != null;
  }

  private String checkListStatusAcls(OmKeyArgs args, ResolvedBucket bucket, boolean allowPartialPrefixes,
      boolean recursive) throws IOException {
    if (isStsS3Request()) {
      final String aclKey = getStsListStatusAclKey(args, recursive);
      checkStsBucketListAcl(bucket);
      checkAcls(
          ResourceType.KEY, StoreType.OZONE, ACLType.READ, bucket.realVolume(), bucket.realBucket(),
          aclKey);
      return getStsListPrefixToConfine(args);
    }

    // Listing the bucket root, or the keys matching a name prefix, also needs LIST on the bucket, as listKeys does.
    if (allowPartialPrefixes || getResourceType(args) == ResourceType.BUCKET) {
      checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST, bucket, args.getKeyName());
    }
    checkAcls(getResourceType(args), StoreType.OZONE, ACLType.READ, bucket, args.getKeyName());
    return null;
  }

  private void checkStsBucketListAcl(ResolvedBucket bucket) throws IOException {
    checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST, bucket.realVolume(), bucket.realBucket(), null);
  }

  private static String getStsListStatusAclKey(OmKeyArgs args, boolean recursive) throws OMException {
    // When listPrefix is set (original S3 ListObjects prefix), authorize READ on that prefix for the whole listing,
    // including FSO traversal where keyName is an internal directory (e.g. userA) under prefix user.
    final String listPrefix = args.getListPrefix();
    final String keyName = args.getKeyName();
    if (StringUtils.isNotBlank(listPrefix)) {
      if (isStsListPathWithinRequestPrefix(keyName, listPrefix) ||
          (!recursive && (StringUtils.isBlank(keyName) ||
              isStsListPathAncestor(keyName, listPrefix)))) {
        return listPrefix;
      }
      throw new OMException(
          "STS listStatus: key path: " + keyName + " does not match authorized list prefix: " + listPrefix,
          ResultCodes.PERMISSION_DENIED);
    }
    if (StringUtils.isNotEmpty(keyName)) {
      return keyName;
    }
    return "*";
  }

  private static String getStsListPrefixToConfine(OmKeyArgs args) {
    final String listPrefix = args.getListPrefix();
    final String keyName = args.getKeyName();
    if (StringUtils.isNotBlank(listPrefix) &&
        (StringUtils.isBlank(keyName) || isStsListPathAncestor(keyName, listPrefix))) {
      return listPrefix;
    }
    return null;
  }

  /**
   * STS-only effective continuation key for {@link KeyManager#listStatus}.
   *
   * <p>FSO listing uses {@code startKey} as a lexicographic cursor. The S3 gateway may pass a
   * cursor from listing the parent directory (e.g. {@code dir/a}) while {@code listPrefix} confines
   * the session to a nested prefix (e.g. {@code dir/foo}). When blank {@code keyName} causes FSO to
   * infer the same directory from {@code startKey} as from {@code listPrefix}'s parent, and
   * {@code startKey} sorts before {@code listPrefix}, clamp to {@code listPrefix} so pagination
   * does not skip keys allowed under the STS prefix.
   *
   * <p>If the cursor implies a different directory than the prefix (e.g. prefix {@code root} and
   * cursor {@code otherDir/file}), {@code startKey} is unchanged.
   *
   * @param listPrefix confinement prefix from {@link #getStsListPrefixToConfine}; null if not STS
   * @return {@code max(startKey, listPrefix)} in the sense above, or {@code startKey} when ACL confinement is off
   */
  private static String getListStatusStartKey(OmKeyArgs args, ResolvedBucket bucket, String listPrefix,
      String startKey) {
    if (listPrefix == null) {
      return startKey;
    }
    final String keyName = args.getKeyName();
    final String listingKeyName;
    // FSO infers the listing directory from startKey when keyName is blank.
    if (bucket.bucketLayout() == BucketLayout.FILE_SYSTEM_OPTIMIZED && StringUtils.isBlank(keyName) &&
        StringUtils.isNotBlank(startKey)) {
      listingKeyName = OzoneFSUtils.getParentDir(startKey);
    } else {
      listingKeyName = keyName;
    }
    final String normalizedKeyName = OzoneFSUtils.removeTrailingSlashIfNeeded(
        StringUtils.defaultString(listingKeyName));
    if (Strings.CS.equals(OzoneFSUtils.getParentDir(listPrefix), normalizedKeyName) &&
        Strings.CS.compare(startKey, listPrefix) < 0) {
      return listPrefix;
    }
    return startKey;
  }

  /**
   * STS-only post-filter: {@link KeyManager#listStatus} lists an FSO directory and may return keys
   * outside the S3 ListObjects prefix (e.g. {@code user/foobar} when prefix is {@code user/foo/}).
   * Drops entries whose key path does not start with {@code listPrefix} (S3 prefix semantics).
   *
   * @param listPrefix from {@link #getStsListPrefixToConfine}; null skips filtering
   */
  private static List<OzoneFileStatus> filterListStatusByPrefix(List<OzoneFileStatus> statuses, String listPrefix) {
    if (listPrefix == null) {
      return statuses;
    }
    return statuses.stream()
        .filter(status -> status.getKeyInfo() != null && isWithinListPrefix(
            status.getKeyInfo().getKeyName(), status.isDirectory(), listPrefix))
        .collect(Collectors.toList());
  }

  // Directories are compared with a trailing slash so prefix "user/foo/" matches dir key "user/foo".
  private static boolean isWithinListPrefix(String keyName, boolean directory, String listPrefix) {
    final String keyPath = directory ? OzoneFSUtils.addTrailingSlashIfNeeded(keyName) : keyName;
    return keyPath.startsWith(listPrefix);
  }

  /**
   * For STS, {@code listPrefix} is the original S3 ListObjects prefix. Internal FSO listing may call
   * {@code listStatus} with {@code keyName} set to a subdirectory (e.g. userA) while the session policy
   * still authorizes only the request prefix (e.g. user). This returns true when {@code keyName} is the
   * prefix itself or a key path under that prefix.
   */
  private static boolean isStsListPathWithinRequestPrefix(String keyName, String listPrefix) {
    if (StringUtils.isBlank(listPrefix) || StringUtils.isBlank(keyName)) {
      return false;
    }
    return keyName.startsWith(listPrefix);
  }

  private static boolean isStsListPathAncestor(String keyName, String listPrefix) {
    return listPrefix.startsWith(OzoneFSUtils.addTrailingSlashIfNeeded(keyName));
  }

  private ResourceType getResourceType(OmKeyArgs args) {
    if (args.getKeyName() == null || args.getKeyName().isEmpty()) {
      return ResourceType.BUCKET;
    }
    return ResourceType.KEY;
  }

}
