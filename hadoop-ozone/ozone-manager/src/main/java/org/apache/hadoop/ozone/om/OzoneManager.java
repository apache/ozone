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
import static java.util.Objects.requireNonNull;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_TRASH_INTERVAL_DEFAULT;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_TRASH_INTERVAL_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_BLOCK_TOKEN_ENABLED;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_BLOCK_TOKEN_ENABLED_DEFAULT;
import static org.apache.hadoop.hdds.HddsUtils.getScmAddressForClients;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NODES_KEY;
import static org.apache.hadoop.hdds.server.ServerUtils.updateRPCListenAddress;
import static org.apache.hadoop.hdds.utils.HAUtils.getScmInfo;
import static org.apache.hadoop.hdds.utils.HddsServerUtil.getRemoteUser;
import static org.apache.hadoop.hdds.utils.HddsServerUtil.getScmSecurityClientWithMaxRetry;
import static org.apache.hadoop.ozone.OmUtils.MAX_TRXN_ID;
import static org.apache.hadoop.ozone.OzoneAcl.AclScope.ACCESS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ACL_ENABLED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ACL_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ADMINISTRATORS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_BLACKLIST_GROUPS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_BLACKLIST_USERS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_KEY_PREALLOCATION_BLOCKS_MAX;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_KEY_PREALLOCATION_BLOCKS_MAX_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_READONLY_ADMINISTRATORS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_READ_BLACKLIST_GROUPS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_READ_BLACKLIST_USERS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConsts.DB_TRANSIENT_MARKER;
import static org.apache.hadoop.ozone.OzoneConsts.DEFAULT_OM_UPDATE_ID;
import static org.apache.hadoop.ozone.OzoneConsts.FINALIZATION_IN_PROGRESS_KEY;
import static org.apache.hadoop.ozone.OzoneConsts.OM_DB_NAME;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.OzoneConsts.OM_METRICS_FILE;
import static org.apache.hadoop.ozone.OzoneConsts.OM_METRICS_TEMP_FILE;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_OM_CHECKPOINT_ESTIMATED_SST_BYTES_HEADER;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_RATIS_SNAPSHOT_DIR;
import static org.apache.hadoop.ozone.OzoneConsts.RPC_PORT;
import static org.apache.hadoop.ozone.OzoneConsts.SCM_CA_CERT_STORAGE_DIR;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_DEFAULT_BUCKET_LAYOUT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_DEFAULT_BUCKET_LAYOUT_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_DIR_DELETING_SERVICE_INTERVAL;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_KEY_DELETING_LIMIT_PER_TASK;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BOOTSTRAP_CHECKPOINT_HEADROOM_RATIO_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BOOTSTRAP_MIN_SPACE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_INITIAL_DELAY_MS_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_INITIAL_DELAY_MS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_INTERVAL_MS_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_INTERVAL_MS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_MAX_RETRIES_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_EDEKCACHELOADER_MAX_RETRIES_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HANDLER_COUNT_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HANDLER_COUNT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_AUTH_TYPE;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KEY_PATH_LOCK_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KEY_PATH_LOCK_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_METRICS_SAVE_INTERVAL;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_METRICS_SAVE_INTERVAL_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NAMESPACE_STRICT_S3;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_NAMESPACE_STRICT_S3_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_READ_THREADPOOL_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_READ_THREADPOOL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GRPC_SERVER_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_TYPE_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SNAPSHOT_SST_FILTERING_SERVICE_INTERVAL;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_THREAD_NUMBER_DIR_DELETION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.BUCKET_NOT_FOUND;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.DETECTED_LOOP_IN_BUCKET_LINKS;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.FEATURE_NOT_ENABLED;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_AUTH_METHOD;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_PATH;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.NOT_SUPPORTED_OPERATION;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.TOKEN_ERROR_OTHER;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.VOLUME_NOT_FOUND;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.VOLUME_LOCK;
import static org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.RaftServerStatus.LEADER_AND_NOT_READY;
import static org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.RaftServerStatus.LEADER_AND_READY;
import static org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer.getRaftGroupIdFromOmServiceId;
import static org.apache.hadoop.ozone.om.s3.S3SecretStoreConfigurationKeys.DEFAULT_SECRET_STORAGE_TYPE;
import static org.apache.hadoop.ozone.om.s3.S3SecretStoreConfigurationKeys.S3_SECRET_STORAGE_TYPE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerInterServiceProtocolProtos.OzoneManagerInterService;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OzoneManagerService;
import static org.apache.hadoop.ozone.upgrade.UpgradeFinalization.FINALIZATION_DONE_MSG;
import static org.apache.hadoop.ozone.upgrade.UpgradeFinalization.FINALIZATION_REQUIRED_MSG;
import static org.apache.hadoop.security.UserGroupInformation.getCurrentUser;
import static org.apache.hadoop.util.ExitUtil.terminate;
import static org.apache.hadoop.util.Time.monotonicNow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.protobuf.BlockingService;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.PrivilegedExceptionAction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.Timer;
import java.util.TimerTask;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.management.ObjectName;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.StorageUnit;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.KeyProviderCryptoExtension;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.SafeModeAction;
import org.apache.hadoop.hdds.ExitManager;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfigValidator;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.ConfigurationException;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.ReconfigurationHandler;
import org.apache.hadoop.hdds.conf.TracingReconfigurationCallback;
import org.apache.hadoop.hdds.protocol.SecretKeyProtocol;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.ReconfigureProtocolProtos.ReconfigureProtocolService;
import org.apache.hadoop.hdds.protocolPB.ReconfigureProtocolOmPB;
import org.apache.hadoop.hdds.protocolPB.ReconfigureProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdds.protocolPB.SCMSecurityProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdds.ratis.RatisHelper;
import org.apache.hadoop.hdds.recon.ReconConfig;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.ScmInfo;
import org.apache.hadoop.hdds.scm.client.HddsClientUtils;
import org.apache.hadoop.hdds.scm.client.ScmTopologyClient;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMNodeInfo;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.protocol.ScmBlockLocationProtocol;
import org.apache.hadoop.hdds.scm.protocol.StorageContainerLocationInternalInterface;
import org.apache.hadoop.hdds.scm.proxy.SCMBlockLocationFailoverProxyProvider;
import org.apache.hadoop.hdds.scm.proxy.SCMContainerLocationFailoverProxyProvider;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.exception.OzoneSecurityException;
import org.apache.hadoop.hdds.security.symmetric.DefaultSecretKeyClient;
import org.apache.hadoop.hdds.security.symmetric.SecretKeyClient;
import org.apache.hadoop.hdds.security.symmetric.SecretKeyConfig;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenSecretManager;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.hdds.server.OzoneAdmins;
import org.apache.hadoop.hdds.server.OzoneBlacklist;
import org.apache.hadoop.hdds.server.ServiceRuntimeInfoImpl;
import org.apache.hadoop.hdds.server.http.RatisDropwizardExports;
import org.apache.hadoop.hdds.tracing.TracingConfig;
import org.apache.hadoop.hdds.utils.FaultInjector;
import org.apache.hadoop.hdds.utils.HAUtils;
import org.apache.hadoop.hdds.utils.HddsServerUtil;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.LegacyHadoopConfigurationSource;
import org.apache.hadoop.hdds.utils.ProtocolMessageMetrics;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.DBCheckpoint;
import org.apache.hadoop.hdds.utils.db.DBUpdatesWrapper;
import org.apache.hadoop.hdds.utils.db.SequenceNumberNotFoundException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.hdds.utils.db.Table.KeyValue;
import org.apache.hadoop.hdds.utils.db.TableIterator;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.hdds.utils.db.managed.ManagedCompactRangeOptions;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ipc_.ProtobufRpcEngine;
import org.apache.hadoop.ipc_.RPC;
import org.apache.hadoop.ipc_.Server;
import org.apache.hadoop.metrics2.util.MBeans;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneFsServerDefaults;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.OzoneSecurityUtil;
import org.apache.hadoop.ozone.audit.AuditAction;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditLoggerType;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.Auditor;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.audit.OMSystemAction;
import org.apache.hadoop.ozone.common.Storage.StorageState;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseLeaderUnknownException;
import org.apache.hadoop.ozone.om.exceptions.OMLocalLeaseReadException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.execution.OMExecutionFlow;
import org.apache.hadoop.ozone.om.ha.OMHAMetrics;
import org.apache.hadoop.ozone.om.ha.OMHANodeDetails;
import org.apache.hadoop.ozone.om.ha.OMServiceManager;
import org.apache.hadoop.ozone.om.helpers.BasicOmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.BucketDeletedBytes;
import org.apache.hadoop.ozone.om.helpers.BucketInfoWithS3Context;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.DBUpdates;
import org.apache.hadoop.ozone.om.helpers.KeyInfoWithVolumeContext;
import org.apache.hadoop.ozone.om.helpers.LeaseKeyInfo;
import org.apache.hadoop.ozone.om.helpers.ListKeysLightResult;
import org.apache.hadoop.ozone.om.helpers.ListKeysResult;
import org.apache.hadoop.ozone.om.helpers.ListOpenFilesResult;
import org.apache.hadoop.ozone.om.helpers.OMNodeDetails;
import org.apache.hadoop.ozone.om.helpers.OmBucketArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmDBAccessIdInfo;
import org.apache.hadoop.ozone.om.helpers.OmDBTenantState;
import org.apache.hadoop.ozone.om.helpers.OmDBUserPrincipalInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadList;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadListParts;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatus;
import org.apache.hadoop.ozone.om.helpers.OzoneFileStatusLight;
import org.apache.hadoop.ozone.om.helpers.S3STSUtils;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.apache.hadoop.ozone.om.helpers.ServiceInfo;
import org.apache.hadoop.ozone.om.helpers.ServiceInfoEx;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.TenantStateList;
import org.apache.hadoop.ozone.om.helpers.TenantUserInfoValue;
import org.apache.hadoop.ozone.om.helpers.TenantUserList;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.lock.OMLockDetails;
import org.apache.hadoop.ozone.om.lock.OzoneLockProvider;
import org.apache.hadoop.ozone.om.protocol.OMConfiguration;
import org.apache.hadoop.ozone.om.protocol.OMInterServiceProtocol;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.om.protocolPB.OMAdminProtocolClientSideImpl;
import org.apache.hadoop.ozone.om.protocolPB.OMAdminProtocolPB;
import org.apache.hadoop.ozone.om.protocolPB.OMInterServiceProtocolClientSideImpl;
import org.apache.hadoop.ozone.om.protocolPB.OMInterServiceProtocolPB;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.om.ratis.OzoneManagerRatisServer;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.ratis_snapshot.OmRatisSnapshotProvider;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OMMultipartUploadUtils;
import org.apache.hadoop.ozone.om.s3.S3SecretCacheProvider;
import org.apache.hadoop.ozone.om.s3.S3SecretStoreProvider;
import org.apache.hadoop.ozone.om.service.CompactDBUtil;
import org.apache.hadoop.ozone.om.service.DirectoryDeletingService;
import org.apache.hadoop.ozone.om.service.KeyLifecycleService;
import org.apache.hadoop.ozone.om.service.KeyLifecycleServiceConfig;
import org.apache.hadoop.ozone.om.service.OMRangerBGSyncService;
import org.apache.hadoop.ozone.om.service.QuotaRepairTask;
import org.apache.hadoop.ozone.om.service.RevokedSTSTokenCleanupService;
import org.apache.hadoop.ozone.om.snapshot.defrag.SnapshotDefragService;
import org.apache.hadoop.ozone.om.snapshot.trapped.BucketDeletedDataCalculator;
import org.apache.hadoop.ozone.om.upgrade.OMLayoutFeature;
import org.apache.hadoop.ozone.om.upgrade.OMUpgradeFinalizeService;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerAdminProtocolProtos.OzoneManagerAdminService;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DBUpdatesRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.EchoRPCResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ExtendedUserAccessIdInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetLifecycleServiceStatusResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.KeyArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRoleInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.QueryUpgradeStatusResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3Authentication;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ServicePort;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.TenantState;
import org.apache.hadoop.ozone.protocolPB.OMAdminProtocolServerSideImpl;
import org.apache.hadoop.ozone.protocolPB.OMInterServiceProtocolServerSideImpl;
import org.apache.hadoop.ozone.protocolPB.OzoneManagerProtocolServerSideTranslatorPB;
import org.apache.hadoop.ozone.security.OMCertificateClient;
import org.apache.hadoop.ozone.security.OzoneDelegationTokenSecretManager;
import org.apache.hadoop.ozone.security.OzoneTokenIdentifier;
import org.apache.hadoop.ozone.security.STSTokenIdentifier;
import org.apache.hadoop.ozone.security.STSTokenSecretManager;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneAuthorizerFactory;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType;
import org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.ozone.snapshot.CancelSnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.ListSnapshotDiffJobResponse;
import org.apache.hadoop.ozone.snapshot.ListSnapshotResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotBucketCount;
import org.apache.hadoop.ozone.snapshot.SnapshotCountResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.SubmitSnapshotDiffResponse;
import org.apache.hadoop.ozone.storage.proto.OzoneManagerStorageProtos.PersistedUserVolumeInfo;
import org.apache.hadoop.ozone.upgrade.UpgradeFinalization.StatusAndMessages;
import org.apache.hadoop.ozone.util.OzoneNetUtils;
import org.apache.hadoop.ozone.util.OzoneVersionInfo;
import org.apache.hadoop.ozone.util.ShutdownHookManager;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.apache.hadoop.security.authentication.client.AuthenticationException;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.KMSUtil;
import org.apache.hadoop.util.Time;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.ExitUtils;
import org.apache.ratis.util.FileUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ozone Manager is the metadata manager of ozone.
 */
@InterfaceAudience.LimitedPrivate({"HDFS", "CBLOCK", "OZONE", "HBASE"})
public final class OzoneManager extends ServiceRuntimeInfoImpl
    implements OzoneManagerProtocol, OMInterServiceProtocol, OMMXBean, Auditor {
  public static final Logger LOG =
      LoggerFactory.getLogger(OzoneManager.class);

  private static final AuditLogger AUDIT = new AuditLogger(
      AuditLoggerType.OMLOGGER);

  private static final AuditLogger SYSTEMAUDIT = new AuditLogger(
      AuditLoggerType.OMSYSTEMLOGGER);

  private static final String AUDIT_PARAM_LEADER_ID = "leaderId";
  private static final String AUDIT_PARAM_TERM = "term";
  private static final String AUDIT_PARAM_LAST_APPLIED_INDEX = "lastAppliedIndex";

  private static final String OM_DAEMON = "om";
  private static final String NO_LEADER_ERROR_MESSAGE =
          "There is no leader among the Ozone Manager servers. If this message " +
                  "persists, the service may be down. Possible cause: only one OM is up, or " +
                  "other OMs are unable to respond to Ratis leader vote messages";

  // This is set for read requests when OMRequest has S3Authentication set,
  // and it is reset when read request is processed.
  private static final ThreadLocal<S3Authentication> S3_AUTH =
      new ThreadLocal<>();

  // STS token (if present)
  private static final ThreadLocal<STSTokenIdentifier> STS_TOKEN = new ThreadLocal<>();

  private static boolean securityEnabled = false;

  private final ReconfigurationHandler reconfigurationHandler;
  private OzoneDelegationTokenSecretManager delegationTokenMgr;
  private STSTokenSecretManager stsTokenSecretManager;
  private OzoneBlockTokenSecretManager blockTokenMgr;
  private CertificateClient certClient;
  private SecretKeyClient secretKeyClient;
  private ScmTopologyClient scmTopologyClient;
  private final Text omRpcAddressTxt;
  private OzoneConfiguration configuration;
  private OmConfig config;
  private KeyLifecycleServiceConfig keyLifecycleServiceConfig;
  private RPC.Server omRpcServer;
  private GrpcOzoneManagerServer omS3gGrpcServer;
  private final InetSocketAddress omRpcAddress;
  private final String omId;
  private final String threadPrefix;
  private ServiceInfoProvider serviceInfo;

  private OMMetadataManager metadataManager;
  private OMMultiTenantManager multiTenantManager;
  private VolumeManager volumeManager;
  private BucketManager bucketManager;
  private KeyManager keyManager;
  private PrefixManagerImpl prefixManager;
  private ExecutorService edekCacheLoader = null;

  /**
   * OM super user / admin list.
   */
  private final String omStarterUser;
  private final OzoneAdmins omAdmins;
  private final OzoneAdmins readOnlyAdmins;
  private final OzoneAdmins s3OzoneAdmins;
  private final OzoneBlacklist omBlacklist;
  private final OzoneBlacklist readBlacklist;
  /** Short name of the Recon service principal, null when Recon is not configured. */
  private final String reconUser;

  private final OMMetrics metrics;
  private final OmSnapshotInternalMetrics omSnapshotIntMetrics;
  private OMHAMetrics omhaMetrics;
  private final ProtocolMessageMetrics<OzoneManagerProtocolProtos.Type>
      omClientProtocolMetrics;
  private final DeletingServiceMetrics omDeletionMetrics;
  private OzoneManagerHttpServer httpServer;
  private final OMStorage omStorage;
  private ObjectName omInfoBeanName;
  private Timer metricsTimer;
  private static final ObjectWriter WRITER =
      new ObjectMapper().writerWithDefaultPrettyPrinter();
  private static final ObjectReader READER =
      new ObjectMapper().readerFor(OmMetricsInfo.class);
  private static final int SHUTDOWN_HOOK_PRIORITY = 30;
  private final File omMetaDir;
  private boolean isAclEnabled;
  private final boolean isSpnegoEnabled;
  private final SecurityConfig secConfig;
  private S3SecretManager s3SecretManager;
  private RevokedSTSTokenCleanupService revokedSTSTokenCleanupService;
  private final boolean isOmGrpcServerEnabled;
  private volatile boolean isOmRpcServerRunning = false;
  private volatile boolean isOmGrpcServerRunning = false;
  private String omComponent;
  private OzoneManagerProtocolServerSideTranslatorPB omServerProtocol;

  private OzoneManagerRatisServer omRatisServer;
  private OMExecutionFlow omExecutionFlow;
  private OmRatisSnapshotProvider omRatisSnapshotProvider;
  private OMNodeDetails omNodeDetails;
  private final Map<String, OMNodeDetails> peerNodesMap;
  private File omRatisSnapshotDir;
  private final AtomicReference<TransactionInfo> omTransactionInfo
      = new AtomicReference<>(TransactionInfo.DEFAULT_VALUE);
  private final Map<String, RatisDropwizardExports> ratisMetricsMap =
      new ConcurrentHashMap<>();
  private List<RatisDropwizardExports.MetricReporter> ratisReporterList = null;

  private KeyProviderCryptoExtension kmsProvider;
  private final OMVersionManager versionManager;
  private OMUpgradeFinalizeService omUpgradeFinalizeService;

  private final ReplicationConfigValidator replicationConfigValidator;

  private int minMultipartUploadPartSize = OzoneConsts.OM_MULTIPART_MIN_SIZE;

  private final ScmClient scmClient;
  private final long scmBlockSize;
  private final int preallocateBlocksMax;
  private final boolean grpcBlockTokenEnabled;
  private final BucketLayout defaultBucketLayout;
  private ReplicationConfig defaultReplicationConfig;

  private final boolean isS3MultiTenancyEnabled;
  private final boolean isStrictS3;
  private final boolean isS3STSEnabled;
  private final int s3StsMinDurationSeconds;
  private ExitManager exitManager;
  /** Test-only hook to fail a checkpoint-install DB backup part way through. */
  private FaultInjector checkpointBackupInjector;

  private boolean isBootstrapping = false;
  private boolean isForcedBootstrapping = false;

  // Test flags
  private static boolean testReloadConfigFlag = false;
  private static boolean testSecureOmFlag = false;
  private static UserGroupInformation testUgi;
  private static boolean testInstallSnapshot = false;

  private final OzoneLockProvider ozoneLockProvider;
  private final OMPerformanceMetrics perfMetrics;
  private final VolumeUtilizationMetrics volumeUtilizationMetrics;
  private final BucketUtilizationMetrics bucketUtilizationMetrics;

  private boolean fsSnapshotEnabled;

  private String omHostName;

  // Used in MiniOzoneCluster testing
  private State omState;
  private Thread emptier;
  private OzoneTrash ozoneTrash;

  private static final int MSECS_PER_MINUTE = 60 * 1000;

  private final boolean isSecurityEnabled;

  private IAccessAuthorizer accessAuthorizer;
  // This metadata reader points to the active filesystem
  private OmMetadataReader omMetadataReader;
  // Wrap active DB metadata reader in UncheckedAutoCloseableSupplier once to avoid
  // instance creation every single time.
  private UncheckedAutoCloseableSupplier<IOmMetadataReader> rcOmMetadataReader;
  private OmSnapshotManager omSnapshotManager;
  private volatile DirectoryDeletingService dirDeletingService;

  private final OMServiceManager serviceManager;

  @SuppressWarnings("methodlength")
  private OzoneManager(OzoneConfiguration conf, StartupOption startupOption)
      throws IOException, AuthenticationException {
    super(OzoneVersionInfo.OZONE_VERSION_INFO);
    Objects.requireNonNull(conf, "conf == null");
    TracingConfig tracingConfig = conf.getObject(TracingConfig.class);
    TracingReconfigurationCallback tracingReconfigurationCallback =
        TracingReconfigurationCallback.init("OzoneManager", tracingConfig);
    // Load HA related configurations
    OMHANodeDetails omhaNodeDetails = OMHANodeDetails.loadOMHAConfig(conf);
    setConfiguration(conf);

    this.isSecurityEnabled = OzoneSecurityUtil.isSecurityEnabled(conf);
    this.peerNodesMap = omhaNodeDetails.getPeerNodesMap();
    this.omNodeDetails = omhaNodeDetails.getLocalNodeDetails();
    omStorage = new OMStorage(conf);
    omStorage.validateOrPersistOmNodeId(omNodeDetails.getNodeId());
    omId = omStorage.getOmId();
    reconfigurationHandler =
        new ReconfigurationHandler("OM", conf, this::checkAdminUserPrivilege)
            .register(config)
            .register(tracingConfig)
            .register(OZONE_ADMINISTRATORS, this::reconfOzoneAdmins)
            .register(OZONE_READONLY_ADMINISTRATORS,
                this::reconfOzoneReadOnlyAdmins)
            .register(OZONE_SNAPSHOT_SST_FILTERING_SERVICE_INTERVAL,
                this::reconfOzoneSnapshotSSTFilteringServiceInterval)
            .register(OZONE_KEY_DELETING_LIMIT_PER_TASK,
                this::reconfOzoneKeyDeletingLimitPerTask)
            .register(OZONE_DIR_DELETING_SERVICE_INTERVAL, this::reconfOzoneDirDeletingServiceInterval)
            .register(OZONE_THREAD_NUMBER_DIR_DELETION, this::reconfOzoneThreadNumberDirDeletion)
            .register(OZONE_BLACKLIST_USERS, this::reconfOzoneBlacklistUsers)
            .register(OZONE_BLACKLIST_GROUPS, this::reconfOzoneBlacklistGroups)
            .register(OZONE_READ_BLACKLIST_USERS, this::reconfOzoneReadBlacklistUsers)
            .register(OZONE_READ_BLACKLIST_GROUPS, this::reconfOzoneReadBlacklistGroups);
    reconfigurationHandler.register(keyLifecycleServiceConfig)
        .registerCompleteCallback(this::reconfKeyLifecycleService);

    // Allow dynamic SCM node/address reconfiguration without restarting OM.
    // Address keys use prefix matching to discover new nodes added after startup.
    String scmServiceId = HddsUtils.getScmServiceId(conf);
    if (scmServiceId != null) {
      reconfigurationHandler
          .registerPrefix(ConfUtils.addKeySuffixes(OZONE_SCM_ADDRESS_KEY, scmServiceId))
          .register(OZONE_SCM_NODES_KEY + "." + scmServiceId, this::reconfScmNodes)
          .registerCompleteCallback(this::reloadScmProxiesOnReconfig);
    }

    reconfigurationHandler.setReconfigurationCompleteCallback(reconfigurationHandler.defaultLoggingCallback());
    reconfigurationHandler.registerCompleteCallback(tracingReconfigurationCallback);

    replicationConfigValidator =
        conf.getObject(ReplicationConfigValidator.class);

    exitManager = new ExitManager();

    // In case of single OM Node Service there will be no OM Node ID
    // specified, set it to value from om storage
    if (this.omNodeDetails.getNodeId() == null) {
      this.omNodeDetails = OMHANodeDetails.getOMNodeDetailsForNonHA(conf,
          omNodeDetails.getServiceId(),
          omStorage.getOmId(), omNodeDetails.getRpcAddress(),
          omNodeDetails.getRatisPort(), omNodeDetails.isRatisListener());
    }
    this.threadPrefix = omNodeDetails.threadNamePrefix();
    loginOMUserIfSecurityEnabled(conf);
    setInstanceVariablesFromConf();

    if (omStorage.getState() != StorageState.INITIALIZED) {
      throw new OMException("OM not initialized, current OM storage state: "
          + omStorage.getState().name() + ". Please ensure 'ozone om --init' "
          + "command is executed to generate all the required metadata to "
          + omStorage.getStorageDir()
          + " once before starting the OM service.",
          ResultCodes.OM_NOT_INITIALIZED);
    }
    omMetaDir = OMStorage.getOmDbDir(configuration);

    if (startupOption == StartupOption.BOOTSTRAP || startupOption == StartupOption.FORCE_BOOTSTRAP) {
      adoptPeerApparentVersionBeforeBootstrap();
    }
    versionManager = new OMVersionManager(omStorage, this);

    this.isSpnegoEnabled = conf.get(OZONE_OM_HTTP_AUTH_TYPE, "simple")
        .equals("kerberos");
    this.isOmGrpcServerEnabled = conf.getBoolean(
        OZONE_OM_S3_GPRC_SERVER_ENABLED,
        OZONE_OM_S3_GRPC_SERVER_ENABLED_DEFAULT);
    this.scmBlockSize = (long) conf.getStorageSize(OZONE_SCM_BLOCK_SIZE,
        OZONE_SCM_BLOCK_SIZE_DEFAULT, StorageUnit.BYTES);
    this.preallocateBlocksMax = conf.getInt(
        OZONE_KEY_PREALLOCATION_BLOCKS_MAX,
        OZONE_KEY_PREALLOCATION_BLOCKS_MAX_DEFAULT);
    this.grpcBlockTokenEnabled = conf.getBoolean(HDDS_BLOCK_TOKEN_ENABLED,
        HDDS_BLOCK_TOKEN_ENABLED_DEFAULT);
    this.isStrictS3 = conf.getBoolean(
        OZONE_OM_NAMESPACE_STRICT_S3,
        OZONE_OM_NAMESPACE_STRICT_S3_DEFAULT);

    String defaultBucketLayoutString =
        configuration.getTrimmed(OZONE_DEFAULT_BUCKET_LAYOUT,
            OZONE_DEFAULT_BUCKET_LAYOUT_DEFAULT);

    boolean bucketLayoutValid = Arrays.stream(BucketLayout.values())
        .anyMatch(layout -> layout.name().equals(defaultBucketLayoutString));
    if (bucketLayoutValid) {
      this.defaultBucketLayout =
          BucketLayout.fromString(defaultBucketLayoutString);

      if (!defaultBucketLayout.isLegacy() &&
          !versionManager.isAllowed(OMLayoutFeature.BUCKET_LAYOUT_SUPPORT)) {
        LOG.warn("{} configured to non-legacy bucket layout {} when Ozone " +
            "Manager is pre-finalized for bucket layout support. Legacy " +
            "buckets will be created by default until Ozone Manager is " +
            "finalized.", OZONE_DEFAULT_BUCKET_LAYOUT, defaultBucketLayout);
      }
    } else {
      throw new ConfigurationException(defaultBucketLayoutString +
          " is not a valid default bucket layout. Supported values are " +
          Arrays.stream(BucketLayout.values())
              .map(Enum::toString).collect(Collectors.joining(", ")));
    }

    // Validates the default server-side replication configs.
    setReplicationFromConfig();
    InetSocketAddress omNodeRpcAddr = omNodeDetails.getRpcAddress();
    // Honor property 'hadoop.security.token.service.use_ip'
    omRpcAddressTxt = new Text(SecurityUtil.buildTokenService(omNodeRpcAddr));

    // Retain SCM proxy providers so OM can dynamically reload nodes/addresses without restarting.
    final SCMContainerLocationFailoverProxyProvider scmContainerProxyProvider =
        new SCMContainerLocationFailoverProxyProvider(configuration, null);
    final StorageContainerLocationInternalInterface scmContainerClient =
        HAUtils.getScmContainerClient(configuration, scmContainerProxyProvider);
    // verifies that the SCM info in the OM Version file is correct.
    final SCMBlockLocationFailoverProxyProvider scmBlockProxyProvider =
        new SCMBlockLocationFailoverProxyProvider(configuration);
    final ScmBlockLocationProtocol scmBlockClient =
        HAUtils.getScmBlockClient(configuration, scmBlockProxyProvider);
    scmTopologyClient = new ScmTopologyClient(scmBlockClient);
    this.scmClient = new ScmClient(scmBlockClient, scmContainerClient,
        scmBlockProxyProvider, scmContainerProxyProvider, configuration);
    this.ozoneLockProvider = new OzoneLockProvider(getKeyPathLockEnabled(),
        getEnableFileSystemPaths());

    if (versionManager.needsFinalization()) {
      long intervalMs = conf.getTimeDuration(OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL,
          OMConfigKeys.OZONE_OM_UPGRADE_FINALIZATION_CHECK_INTERVAL_DEFAULT, TimeUnit.MILLISECONDS);
      omUpgradeFinalizeService = new OMUpgradeFinalizeService(this, versionManager, getScmClient(), intervalMs);
    }

    // For testing purpose only, not hit scm from om as Hadoop UGI can't login
    // two principals in the same JVM.
    ScmInfo scmInfo;
    if (!testSecureOmFlag) {
      scmInfo = getScmInfo(configuration);
      if (!scmInfo.getClusterId().equals(omStorage.getClusterID())) {
        logVersionMismatch(conf, scmInfo);
        throw new OMException("SCM version info mismatch.",
            ResultCodes.SCM_VERSION_MISMATCH_ERROR);
      }
    } else {
      scmInfo = new ScmInfo.Builder().setScmId("test").build();
    }

    RPC.setProtocolEngine(configuration, OzoneManagerProtocolPB.class,
        ProtobufRpcEngine.class);

    secConfig = new SecurityConfig(configuration);
    // Create the KMS Key Provider
    try {
      kmsProvider = createKeyProviderExt(configuration);
    } catch (IOException ioe) {
      kmsProvider = null;
      LOG.error("Fail to create Key Provider");
    }
    if (secConfig.isSecurityEnabled()) {
      omComponent = OM_DAEMON + "-" + omId;
      HddsProtos.OzoneManagerDetailsProto omInfo =
          getOmDetailsProto(conf, omStorage.getOmId());
      if (omStorage.getOmCertSerialId() == null) {
        throw new RuntimeException("OzoneManager started in secure mode but " +
            "doesn't have SCM signed certificate.");
      }
      SCMSecurityProtocolClientSideTranslatorPB scmSecurityClient =
          getScmSecurityClientWithMaxRetry(configuration, getCurrentUser());
      certClient = new OMCertificateClient(secConfig, scmSecurityClient,
          omStorage, omInfo, "",
          scmInfo == null ? null : scmInfo.getScmId(),
          this::saveNewCertId, this::terminateOM);

      SecretKeyProtocol secretKeyProtocol =
          HddsServerUtil.getSecretKeyClientForOm(conf);
      secretKeyClient = DefaultSecretKeyClient.create(
          conf, secretKeyProtocol, omNodeDetails.threadNamePrefix());
    }
    serviceInfo = new ServiceInfoProvider(secConfig, this, certClient,
        testSecureOmFlag);

    if (secConfig.isBlockTokenEnabled()) {
      blockTokenMgr = createBlockTokenSecretManager();
    }

    // Enable S3 multi-tenancy if config keys are set
    this.isS3MultiTenancyEnabled =
        OMMultiTenantManager.checkAndEnableMultiTenancy(this, conf);

    // Enable S3 STS if config key is set
    this.isS3STSEnabled = conf.getBoolean(
        OzoneConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY,
        OzoneConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_DEFAULT);
    // Invalid AssumeRole min duration with STS feature flag off must not break startup
    this.s3StsMinDurationSeconds = isS3STSEnabled ? S3STSUtils.getMinDurationSeconds(conf) :
        S3STSUtils.MIN_DURATION_SECONDS;

    metrics = OMMetrics.create(conf);
    omSnapshotIntMetrics = OmSnapshotInternalMetrics.create(getOMServiceId(),
        getOMNodeId());
    perfMetrics = OMPerformanceMetrics.register();
    omDeletionMetrics = DeletingServiceMetrics.create();
    // Get admin list
    omStarterUser = UserGroupInformation.getCurrentUser().getShortUserName();
    omAdmins = OzoneAdmins.getOzoneAdmins(omStarterUser, conf);
    LOG.info("OM start with adminUsers: {}", omAdmins.getAdminUsernames());
    omBlacklist = OzoneBlacklist.getOzoneBlacklist(conf);
    LOG.info("OM start with blacklist users: {}",
        omBlacklist.getBlacklistUsernames());

    // Get read only admin list
    readOnlyAdmins = OzoneAdmins.getReadonlyAdmins(conf);
    readBlacklist = OzoneBlacklist.getReadonlyBlacklist(conf);

    reconUser = resolveReconUserShortName(conf);

    s3OzoneAdmins = OzoneAdmins.getS3Admins(conf);

    serviceManager = new OMServiceManager();

    instantiateServices(false);

    // Create special volume s3v which is required for S3G.
    addS3GVolumeToDB();

    if (startupOption == StartupOption.BOOTSTRAP) {
      isBootstrapping = true;
    } else if (startupOption == StartupOption.FORCE_BOOTSTRAP) {
      isForcedBootstrapping = true;
    }

    initializeRatisDirs(conf);
    initializeRatisServer(isBootstrapping || isForcedBootstrapping);

    omClientProtocolMetrics = ProtocolMessageMetrics
        .create("OmClientProtocol", "Ozone Manager RPC endpoint",
            OzoneManagerProtocolProtos.Type.class);

    // Start Om Rpc Server.
    omRpcServer = getRpcServer(configuration);
    omRpcAddress = updateRPCListenAddress(configuration,
        OZONE_OM_ADDRESS_KEY, omNodeRpcAddr, omRpcServer);

    // Start S3g Om gRPC Server.
    if (isOmGrpcServerEnabled) {
      omS3gGrpcServer = getOmS3gGrpcServer(configuration);
    }

    // init om execution flow for request
    omExecutionFlow = new OMExecutionFlow(this);

    ShutdownHookManager.get().addShutdownHook(this::saveOmMetrics,
        SHUTDOWN_HOOK_PRIORITY);

    if (isBootstrapping || isForcedBootstrapping) {
      omState = State.BOOTSTRAPPING;
    } else {
      omState = State.INITIALIZED;
    }

    volumeUtilizationMetrics = VolumeUtilizationMetrics.create(metadataManager,
        getOMServiceId(), getOMNodeId());
    bucketUtilizationMetrics = BucketUtilizationMetrics.create(metadataManager);
    omHostName = HddsUtils.getHostName(conf);
  }

  public void initializeEdekCache(OzoneConfiguration conf) {
    int edekCacheLoaderDelay =
        conf.getInt(OZONE_OM_EDEKCACHELOADER_INITIAL_DELAY_MS_KEY, OZONE_OM_EDEKCACHELOADER_INITIAL_DELAY_MS_DEFAULT);
    int edekCacheLoaderInterval =
        conf.getInt(OZONE_OM_EDEKCACHELOADER_INTERVAL_MS_KEY, OZONE_OM_EDEKCACHELOADER_INTERVAL_MS_DEFAULT);
    int edekCacheLoaderMaxRetries =
        conf.getInt(OZONE_OM_EDEKCACHELOADER_MAX_RETRIES_KEY, OZONE_OM_EDEKCACHELOADER_MAX_RETRIES_DEFAULT);
    if (kmsProvider != null) {
      edekCacheLoader = Executors.newSingleThreadExecutor(
          new ThreadFactoryBuilder().setDaemon(true)
              .setNameFormat("Warm Up EDEK Cache Thread #%d")
              .build());
      warmUpEdekCache(edekCacheLoader, edekCacheLoaderDelay, edekCacheLoaderInterval, edekCacheLoaderMaxRetries);
    }
  }

  static class EDEKCacheLoader implements Runnable {
    private final String[] keyNames;
    private final KeyProviderCryptoExtension kp;
    private int initialDelay;
    private int retryInterval;
    private int maxRetries;

    EDEKCacheLoader(final String[] names, final KeyProviderCryptoExtension kp,
        final int delay, final int interval, final int maxRetries) {
      this.keyNames = names;
      this.kp = kp;
      this.initialDelay = delay;
      this.retryInterval = interval;
      this.maxRetries = maxRetries;
    }

    @Override
    public void run() {
      LOG.info("Warming up {} EDEKs: {} (initialDelay={}, "
              + "retryInterval={}, maxRetries={})", keyNames.length, Arrays.asList(keyNames),
          initialDelay, retryInterval, maxRetries);
      try {
        Thread.sleep(initialDelay);
      } catch (InterruptedException ie) {
        LOG.info("EDEKCacheLoader interrupted before warming up.");
        return;
      }

      boolean success = false;
      int retryCount = 0;
      IOException lastSeenIOE = null;
      long warmUpEDEKStartTime = monotonicNow();

      while (!success && retryCount < maxRetries) {
        try {
          kp.warmUpEncryptedKeys(keyNames);
          LOG.info("Successfully warmed up {} EDEKs.", keyNames.length);
          success = true;
        } catch (IOException ioe) {
          lastSeenIOE = ioe;
          LOG.info("Failed to warm up EDEKs.", ioe);
        } catch (Exception e) {
          LOG.error("Cannot warm up EDEKs.", e);
          throw e;
        }

        if (!success) {
          try {
            Thread.sleep(retryInterval);
          } catch (InterruptedException ie) {
            LOG.info("EDEKCacheLoader interrupted during retry.");
            break;
          }
          retryCount++;
        }
      }

      long warmUpEDEKTime = monotonicNow() - warmUpEDEKStartTime;
      LOG.debug("Time taken to load EDEK keys to the cache: {}", warmUpEDEKTime);
      if (!success) {
        LOG.warn("Max retry {} reached, unable to warm up EDEKs.", maxRetries);
        if (lastSeenIOE != null) {
          LOG.warn("Last seen exception:", lastSeenIOE);
        }
      }
    }
  }

  public void warmUpEdekCache(final ExecutorService executor, final int delay, final int interval, int maxRetries) {
    Set<String> keys = new HashSet<>();
    try (TableIterator<String, Table.KeyValue<String, OmBucketInfo>> iterator =
            metadataManager.getBucketTable().iterator()) {
      while (iterator.hasNext()) {
        Table.KeyValue<String, OmBucketInfo> entry = iterator.next();
        if (entry.getValue().getEncryptionKeyInfo() != null) {
          String encKey = entry.getValue().getEncryptionKeyInfo().getKeyName();
          keys.add(encKey);
        }
      }
    } catch (IOException ex) {
      LOG.error("Error while retrieving encryption keys for warming up EDEK cache", ex);
    }
    String[] edeks = new String[keys.size()];
    edeks = keys.toArray(edeks);
    executor.execute(new EDEKCacheLoader(edeks, getKmsProvider(), delay, interval, maxRetries));
  }

  public boolean isStopped() {
    return omState == State.STOPPED;
  }

  /**
   * Set the {@link S3Authentication} for the current rpc handler thread.
   */
  public static void setS3Auth(S3Authentication val) {
    S3_AUTH.set(val);
  }

  /**
   * Returns the {@link S3Authentication} for the current rpc handler thread.
   */
  public static S3Authentication getS3Auth() {
    return S3_AUTH.get();
  }

  /**
   * Set the STS token identifier for the current RPC handler thread.
   */
  public static void setStsTokenIdentifier(STSTokenIdentifier val) {
    STS_TOKEN.set(val);
  }

  /**
   * Get the STS token identifier for the current RPC handler thread.
   */
  public static STSTokenIdentifier getStsTokenIdentifier() {
    return STS_TOKEN.get();
  }

  /**
   * Returns the effective accessId for the current request.  If STS temporary credentials are being used,
   * the access key id will be the original access key id (i.e. the creator of the token).
   */
  public static String getS3AuthEffectiveAccessId() throws OMException {
    final S3Authentication s3Auth = getS3Auth();
    if (s3Auth == null) {
      return null;
    }

    // If session token is present, try to resolve originalAccessKeyId from token
    if (s3Auth.hasSessionToken() && !s3Auth.getSessionToken().isEmpty()) {
      final STSTokenIdentifier stsTokenIdentifier = getStsTokenIdentifier();
      if (stsTokenIdentifier == null) {
        throw new OMException(
            "OMClientRequest has session token but no token identifier in OzoneManager", INVALID_REQUEST);
      }
      final String originalAccessKeyId = stsTokenIdentifier.getOriginalAccessKeyId();
      if (originalAccessKeyId != null && !originalAccessKeyId.isEmpty()) {
        return originalAccessKeyId;
      } else {
        throw new OMException("Invalid STS Token format - could not find originalAccessKeyId", INVALID_REQUEST);
      }
    }
    return s3Auth.getAccessId();
  }

  /** Returns the ThreadName prefix for the current OM. */
  public String getThreadNamePrefix() {
    return threadPrefix;
  }

  /**
   * This method is used to set selected instance variables in this class from
   * the passed in config. This allows these variable to be reset when the OM
   * instance is restarted (normally from a test mini-cluster). Note, not all
   * variables are added here as variables are selectively added as tests
   * require.
   */
  private void setInstanceVariablesFromConf() {
    this.isAclEnabled = configuration.getBoolean(OZONE_ACL_ENABLED,
        OZONE_ACL_ENABLED_DEFAULT);
    LOG.info("Authorization enabled: {}, ACL enabled: {}",
        secConfig != null ? secConfig.isAuthorizationEnabled() : false,
        isAclEnabled);
  }

  /**
   * Constructs OM instance based on the configuration.
   *
   * @param conf OzoneConfiguration
   * @return OM instance
   * @throws IOException AuthenticationException in case OM instance
   *                      creation fails,
   * @throws AuthenticationException
   */
  public static OzoneManager createOm(OzoneConfiguration conf)
      throws IOException, AuthenticationException {
    return new OzoneManager(conf, StartupOption.REGUALR);
  }

  public static OzoneManager createOm(OzoneConfiguration conf,
      StartupOption startupOption) throws IOException, AuthenticationException {
    return new OzoneManager(conf, startupOption);
  }

  private void logVersionMismatch(OzoneConfiguration conf, ScmInfo scmInfo) {
    List<SCMNodeInfo> scmNodeInfoList = SCMNodeInfo.buildNodeInfo(conf);
    StringBuilder scmBlockAddressBuilder = new StringBuilder();
    for (SCMNodeInfo scmNodeInfo : scmNodeInfoList) {
      scmBlockAddressBuilder.append(scmNodeInfo.getBlockClientAddress())
          .append(',');
    }
    String scmBlockAddress = scmBlockAddressBuilder.toString();
    if (!StringUtils.isBlank(scmBlockAddress)) {
      scmBlockAddress = scmBlockAddress.substring(0,
          scmBlockAddress.lastIndexOf(','));
    }
    if (!scmInfo.getClusterId().equals(omStorage.getClusterID())) {
      LOG.error("clusterId from {} is {}, but is {} in {}",
          scmBlockAddress, scmInfo.getClusterId(),
          omStorage.getClusterID(), omStorage.getVersionFile());
    }
  }

  /**
   * Instantiate services which are dependent on the OM DB state.
   * When OM state is reloaded, these services are re-initialized with the
   * new OM state.
   */
  private void instantiateServices(boolean withNewSnapshot) throws IOException {

    OmMetadataManagerImpl metadataManagerImpl =
        new OmMetadataManagerImpl(configuration, this);
    this.metadataManager = metadataManagerImpl;
    versionManager.validateDBVersion(metadataManager.getMetaTable());
    metrics.setFinalizationInProgress(
        metadataManager.getMetaTable().get(FINALIZATION_IN_PROGRESS_KEY) != null);
    LOG.info("S3 Multi-Tenancy is {}",
        isS3MultiTenancyEnabled ? "enabled" : "disabled");
    if (isS3MultiTenancyEnabled) {
      multiTenantManager = new OMMultiTenantManagerImpl(this, configuration);
      OzoneAclUtils.setOMMultiTenantManager(multiTenantManager);
    }

    volumeManager = new VolumeManagerImpl(metadataManager);

    bucketManager = new BucketManagerImpl(this, metadataManager);

    Class<? extends S3SecretStoreProvider> storeProviderClass =
        configuration.getClass(
            S3_SECRET_STORAGE_TYPE,
            DEFAULT_SECRET_STORAGE_TYPE,
            S3SecretStoreProvider.class);
    S3SecretStore store;
    try {
      store = storeProviderClass == DEFAULT_SECRET_STORAGE_TYPE
              ? metadataManagerImpl
              : storeProviderClass
                  .getConstructor().newInstance().get(configuration);
    } catch (Exception e) {
      throw new IOException(e);
    }
    S3SecretCacheProvider secretCacheProvider = S3SecretCacheProvider.IN_MEMORY;

    s3SecretManager = new S3SecretLockedManager(
        new S3SecretManagerImpl(
            store,
            secretCacheProvider.get(configuration)
        ),
        metadataManager.getLock()
    );
    if (secConfig.isSecurityEnabled() || testSecureOmFlag) {
      try {
        delegationTokenMgr = createDelegationTokenSecretManager(configuration);
        stsTokenSecretManager = createSTSTokenSecretManager();
      } catch (IllegalArgumentException e) {
        if (metadataManager != null) {
          // to avoid the unit test leak report failure
          try {
            metadataManager.stop();
          } catch (Exception ex) {
            LOG.warn("Failed to stop metadataManager", e);
          }
        }
        throw e;
      }
    }

    prefixManager = new PrefixManagerImpl(this, metadataManager, true);
    keyManager = new KeyManagerImpl(this, scmClient, configuration,
        perfMetrics);
    // If authorizer is not initialized or the authorizer is Native
    // re-initialize the authorizer, else for non-native authorizer
    // like ranger we can reuse previous value if it is initialized
    if (null == accessAuthorizer || accessAuthorizer.isNative()) {
      accessAuthorizer = OzoneAuthorizerFactory.forOM(this);
    }

    omMetadataReader = new OmMetadataReader(keyManager, prefixManager,
        this, LOG, AUDIT, metrics, accessAuthorizer);
    // Active DB's OmMetadataReader instance does not need to be reference
    // counted, but it still needs to be wrapped to be consistent.
    rcOmMetadataReader = new UncheckedAutoCloseableSupplier<IOmMetadataReader>() {
      @Override
      public IOmMetadataReader get() {
        return omMetadataReader;
      }

      @Override
      public void close() {

      }
    };

    // Reload snapshot feature config flag
    fsSnapshotEnabled = configuration.getBoolean(
        OMConfigKeys.OZONE_FILESYSTEM_SNAPSHOT_ENABLED_KEY,
        OMConfigKeys.OZONE_FILESYSTEM_SNAPSHOT_ENABLED_DEFAULT);
    omSnapshotManager = new OmSnapshotManager(this);

    // Snapshot metrics
    updateActiveSnapshotMetrics();

    if (withNewSnapshot) {
      versionManager.finalizeFromDBIfRequired(metadataManager.getMetaTable());
    }
  }

  /**
   * Return scmClient.
   */
  public ScmClient getScmClient() {
    return scmClient;
  }

  /**
   * Return SecretManager for OM.
   */
  public OzoneBlockTokenSecretManager getBlockTokenSecretManager() {
    return blockTokenMgr;
  }

  /**
   * Return config value of {@link OzoneConfigKeys#OZONE_SCM_BLOCK_SIZE}.
   */
  public long getScmBlockSize() {
    return scmBlockSize;
  }

  /**
   * Return config value of
   * {@link OzoneConfigKeys#OZONE_KEY_PREALLOCATION_BLOCKS_MAX}.
   */
  public int getPreallocateBlocksMax() {
    return preallocateBlocksMax;
  }

  /**
   * Return config value of
   * {@link HddsConfigKeys#HDDS_BLOCK_TOKEN_ENABLED}.
   */
  public boolean isGrpcBlockTokenEnabled() {
    return grpcBlockTokenEnabled;
  }

  /**
   * Returns true if S3 multi-tenancy is enabled; false otherwise.
   */
  public boolean isS3MultiTenancyEnabled() {
    return isS3MultiTenancyEnabled;
  }

  public boolean isStrictS3() {
    return isStrictS3;
  }

  /**
   * Returns true if S3 STS is enabled; false otherwise.
   */
  public boolean isS3STSEnabled() {
    return isS3STSEnabled;
  }

  /**
   * Returns the minimum valid AssumeRole {@code DurationSeconds}, including any test-only override.
   */
  public int getS3StsMinDurationSeconds() {
    return s3StsMinDurationSeconds;
  }

  /**
   * Throws OMException FEATURE_NOT_ENABLED if S3 multi-tenancy is not enabled.
   */
  public void checkS3MultiTenancyEnabled() throws OMException {
    if (isS3MultiTenancyEnabled()) {
      return;
    }

    throw new OMException("S3 multi-tenancy feature is not enabled. Please "
        + "set ozone.om.multitenancy.enabled to true and restart all OMs.",
        FEATURE_NOT_ENABLED);
  }

  /**
   * Throws OMException FEATURE_NOT_ENABLED if S3 STS (AssumeRole) is not enabled.
   */
  public void checkS3STSEnabled() throws OMException {
    if (isS3STSEnabled()) {
      if (getAccessAuthorizer().isNative()) {
        throw new OMException("S3 STS is not enabled for Ozone Native Authorizer", FEATURE_NOT_ENABLED);
      }
      return;
    }

    throw new OMException("S3 STS is not enabled. Please set " + OzoneConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY +
        " to true and restart all OMs.", FEATURE_NOT_ENABLED);
  }

  /**
   * Return config value of {@link OzoneConfigKeys#OZONE_SECURITY_ENABLED_KEY}.
   */
  public boolean isSecurityEnabled() {
    return isSecurityEnabled || testSecureOmFlag;
  }

  public boolean isTestSecureOmFlag() {
    return testSecureOmFlag;
  }

  private KeyProviderCryptoExtension createKeyProviderExt(
      OzoneConfiguration conf) throws IOException {
    KeyProvider keyProvider = KMSUtil.createKeyProvider(conf,
        CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH);
    if (keyProvider == null) {
      return null;
    }
    return KeyProviderCryptoExtension
        .createKeyProviderCryptoExtension(keyProvider);
  }

  @Override
  public void close() throws IOException {
    stop();
  }

  /**
   * Class which schedule saving metrics to a file.
   */
  private final class ScheduleOMMetricsWriteTask extends TimerTask {
    @Override
    public void run() {
      saveOmMetrics();
    }
  }

  private void saveOmMetrics() {
    try {
      File parent = getTempMetricsStorageFile().getParentFile();
      if (!parent.exists()) {
        Files.createDirectories(parent.toPath());
      }
      try (BufferedWriter writer = new BufferedWriter(
          new OutputStreamWriter(Files.newOutputStream(getTempMetricsStorageFile().toPath()), UTF_8))) {
        OmMetricsInfo metricsInfo = new OmMetricsInfo();
        metricsInfo.setNumKeys(metrics.getNumKeys());
        WRITER.writeValue(writer, metricsInfo);
      }

      Files.move(getTempMetricsStorageFile().toPath(),
          getMetricsStorageFile().toPath(), StandardCopyOption
              .ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException ex) {
      LOG.error("Unable to write the om Metrics file", ex);
    }
  }

  /**
   * Returns temporary metrics storage file.
   *
   * @return File
   */
  private File getTempMetricsStorageFile() {
    return new File(omMetaDir, OM_METRICS_TEMP_FILE);
  }

  /**
   * Returns metrics storage file.
   *
   * @return File
   */
  private File getMetricsStorageFile() {
    return new File(omMetaDir, OM_METRICS_FILE);
  }

  private OzoneDelegationTokenSecretManager createDelegationTokenSecretManager(
      OzoneConfiguration conf) throws IOException {
    long tokenRemoverScanInterval =
        conf.getTimeDuration(OMConfigKeys.DELEGATION_REMOVER_SCAN_INTERVAL_KEY,
            OMConfigKeys.DELEGATION_REMOVER_SCAN_INTERVAL_DEFAULT,
            TimeUnit.MILLISECONDS);
    long tokenMaxLifetime =
        conf.getTimeDuration(OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY,
            OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_DEFAULT,
            TimeUnit.MILLISECONDS);
    long tokenRenewInterval =
        conf.getTimeDuration(OMConfigKeys.DELEGATION_TOKEN_RENEW_INTERVAL_KEY,
            OMConfigKeys.DELEGATION_TOKEN_RENEW_INTERVAL_DEFAULT,
            TimeUnit.MILLISECONDS);

    if (versionManager.isAllowed(OMLayoutFeature.DELEGATION_TOKEN_SYMMETRIC_SIGN)) {
      // verify the configuration dependency between dt and secret key
      SecretKeyConfig secretKeyConfig = new SecretKeyConfig(conf, SCM_CA_CERT_STORAGE_DIR);
      long skExpiryDuration = secretKeyConfig.getExpiryDuration().toMillis();
      long skRotationDuration = secretKeyConfig.getRotateDuration().toMillis();
      if ((skRotationDuration + tokenMaxLifetime + tokenRemoverScanInterval) > skExpiryDuration) {
        throw new IllegalArgumentException("Secret key expiry duration " +
            HddsConfigKeys.HDDS_SECRET_KEY_EXPIRY_DURATION +
            " should be greater than value of (" + OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY + " + " +
            OMConfigKeys.DELEGATION_REMOVER_SCAN_INTERVAL_KEY + " + " +
            HddsConfigKeys.HDDS_SECRET_KEY_ROTATE_DURATION);
      }
    } else {
      long certificateGracePeriod = Duration.parse(
          conf.get(HddsConfigKeys.HDDS_X509_RENEW_GRACE_DURATION,
              HddsConfigKeys.HDDS_X509_RENEW_GRACE_DURATION_DEFAULT)).toMillis();
      boolean tokenSanityChecksEnabled = conf.getBoolean(
          HddsConfigKeys.HDDS_X509_GRACE_DURATION_TOKEN_CHECKS_ENABLED,
          HddsConfigKeys.HDDS_X509_GRACE_DURATION_TOKEN_CHECKS_ENABLED_DEFAULT);
      if (tokenSanityChecksEnabled && tokenMaxLifetime > certificateGracePeriod) {
        throw new IllegalArgumentException("Certificate grace period " +
            HddsConfigKeys.HDDS_X509_RENEW_GRACE_DURATION +
            " should be greater than maximum delegation token lifetime " +
            OMConfigKeys.DELEGATION_TOKEN_MAX_LIFETIME_KEY);
      }
    }

    return new OzoneDelegationTokenSecretManager.Builder()
        .setConf(conf)
        .setTokenMaxLifetime(tokenMaxLifetime)
        .setTokenRenewInterval(tokenRenewInterval)
        .setTokenRemoverScanInterval(tokenRemoverScanInterval)
        .setService(omRpcAddressTxt)
        .setOzoneManager(this)
        .setS3SecretManager(s3SecretManager)
        .setCertificateClient(certClient)
        .setSecretKeyClient(secretKeyClient)
        .setOmServiceId(omNodeDetails.getServiceId())
        .build();
  }

  private OzoneBlockTokenSecretManager createBlockTokenSecretManager() {
    long expiryTime = configuration.getTimeDuration(
        HddsConfigKeys.HDDS_BLOCK_TOKEN_EXPIRY_TIME,
        HddsConfigKeys.HDDS_BLOCK_TOKEN_EXPIRY_TIME_DEFAULT,
        TimeUnit.MILLISECONDS);
    return new OzoneBlockTokenSecretManager(expiryTime, secretKeyClient);
  }

  private STSTokenSecretManager createSTSTokenSecretManager() {
    return new STSTokenSecretManager(secretKeyClient);
  }

  private void stopSecretManager() {
    if (secretKeyClient != null) {
      LOG.info("Stopping secret key client.");
      secretKeyClient.stop();
    }

    if (delegationTokenMgr != null) {
      LOG.info("Stopping OM delegation token secret manager.");
      try {
        delegationTokenMgr.stop();
      } catch (IOException e) {
        LOG.error("Failed to stop delegation token manager", e);
      }
    }

    if (stsTokenSecretManager != null) {
      // STS token secret manager doesn't need explicit stop method
      // as it uses the shared secret key client
      LOG.info("Stopping OM STS token secret manager.");
    }
  }

  /**
   * Get the secret key client for this OzoneManager.
   *
   * @return the secret key client
   */
  public SecretKeyClient getSecretKeyClient() {
    return secretKeyClient;
  }

  @Override
  public UUID refetchSecretKey() throws IOException {
    checkAdminUserPrivilege("refetch secret key.");
    try {
      secretKeyClient.refetchSecretKey();
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
    return secretKeyClient.getCurrentSecretKey().getId();
  }

  @VisibleForTesting
  public void startSecretManager() {
    try {
      certClient.assertValidKeysAndCertificate();
    } catch (OzoneSecurityException e) {
      LOG.error("Unable to read key pair for OM.", e);
      throw new UncheckedIOException(e);
    }

    if (secConfig.isSecurityEnabled()) {
      LOG.info("Starting secret key client.");
      try {
        secretKeyClient.start(configuration);
      } catch (IOException e) {
        LOG.error("Unable to initialize secret key.", e);
        throw new UncheckedIOException(e);
      }
    }

    if (delegationTokenMgr != null) {
      try {
        LOG.info("Starting OM delegation token secret manager");
        delegationTokenMgr.start(certClient);
      } catch (IOException e) {
        // Unable to start secret manager.
        LOG.error("Error starting delegation token secret manager.", e);
        throw new UncheckedIOException(e);
      }
    }
  }

  /**
   * For testing purpose only.
   */
  @VisibleForTesting
  public void setCertClient(CertificateClient newClient) throws IOException {
    if (certClient != null) {
      certClient.close();
    }
    certClient = newClient;
    serviceInfo = new ServiceInfoProvider(secConfig, this, certClient);
  }

  /**
   * For testing purpose only. This allows setting up ScmBlockLocationClient
   * without having to fully setup a working cluster.
   */
  @VisibleForTesting
  public void setScmTopologyClient(
      ScmTopologyClient scmTopologyClient) {
    this.scmTopologyClient = scmTopologyClient;
  }

  public NetworkTopology getClusterMap() {
    return requireNonNull(getClusterMapAllowNull(),
        "OM topology cache has not been initialized yet.");
  }

  public NetworkTopology getClusterMapAllowNull() {
    return scmTopologyClient.getClusterMap();
  }

  /**
   * For testing purpose only. This allows testing token in integration test
   * without fully setting up a working secure cluster.
   */
  @VisibleForTesting
  public void setSecretKeyClient(SecretKeyClient secretKeyClient) {
    this.secretKeyClient = secretKeyClient;
    if (blockTokenMgr != null) {
      blockTokenMgr.setSecretKeyClient(secretKeyClient);
    }
    if (delegationTokenMgr != null) {
      delegationTokenMgr.setSecretKeyClient(secretKeyClient);
    }
    if (stsTokenSecretManager != null) {
      stsTokenSecretManager.setSecretKeyClient(secretKeyClient);
    }
  }

  /**
   * Login OM service user if security and Kerberos are enabled.
   */
  private static void loginOMUser(OzoneConfiguration conf)
      throws IOException, AuthenticationException {

    if (SecurityUtil.getAuthenticationMethod(conf).equals(
        AuthenticationMethod.KERBEROS)) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Ozone security is enabled. Attempting login for OM user. "
                + "Principal: {}, keytab: {}", conf.get(
            OZONE_OM_KERBEROS_PRINCIPAL_KEY),
            conf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY));
      }

      UserGroupInformation.setConfiguration(conf);

      InetSocketAddress socAddr = OmUtils.getOmAddress(conf);
      SecurityUtil.login(conf, OZONE_OM_KERBEROS_KEYTAB_FILE_KEY,
          OZONE_OM_KERBEROS_PRINCIPAL_KEY, socAddr.getHostName());
    } else {
      throw new AuthenticationException(SecurityUtil.getAuthenticationMethod(
          conf) + " authentication method not supported. OM user login "
          + "failed.");
    }
    LOG.info("Ozone Manager login successful.");
  }

  /**
   * Creates a new instance of rpc server. If an earlier instance is already
   * running then returns the same.
   */
  private RPC.Server getRpcServer(OzoneConfiguration conf) throws IOException {
    if (isOmRpcServerRunning) {
      return omRpcServer;
    }

    LOG.info("Creating RPC Server");
    InetSocketAddress omNodeRpcAddr = OmUtils.getOmAddress(conf);
    boolean flexibleFqdnResolutionEnabled = conf.getBoolean(
            OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED,
            OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED_DEFAULT);
    if (flexibleFqdnResolutionEnabled && omNodeRpcAddr.getAddress() == null) {
      omNodeRpcAddr =
              OzoneNetUtils.getAddressWithHostNameLocal(omNodeRpcAddr);
    }

    RPC.setProtocolEngine(configuration, OzoneManagerProtocolPB.class,
        ProtobufRpcEngine.class);

    this.omServerProtocol = new OzoneManagerProtocolServerSideTranslatorPB(
        this, omRatisServer, omClientProtocolMetrics);
    BlockingService omService =
        OzoneManagerService.newReflectiveBlockingService(omServerProtocol);

    OMInterServiceProtocolServerSideImpl omInterServerProtocol =
        new OMInterServiceProtocolServerSideImpl(this, omRatisServer);
    BlockingService omInterService =
        OzoneManagerInterService.newReflectiveBlockingService(
            omInterServerProtocol);

    OMAdminProtocolServerSideImpl omMetadataServerProtocol =
        new OMAdminProtocolServerSideImpl(this);
    BlockingService omAdminService =
        OzoneManagerAdminService.newReflectiveBlockingService(
            omMetadataServerProtocol);

    ReconfigureProtocolServerSideTranslatorPB reconfigureServerProtocol
        = new ReconfigureProtocolServerSideTranslatorPB(reconfigurationHandler);
    BlockingService reconfigureService =
        ReconfigureProtocolService.newReflectiveBlockingService(
            reconfigureServerProtocol);

    return startRpcServer(conf, config.getRpcBindAddress(omNodeRpcAddr), omService,
        omInterService, omAdminService, reconfigureService);
  }

  /**
   *
   * @param conf configuration
   * @param addr configured address of RPC server
   * @param clientProtocolService RPC protocol for client communication
   *                              (OzoneManagerProtocolPB impl)
   * @param interOMProtocolService RPC protocol for inter OM communication
   *                               (OMInterServiceProtocolPB impl)
   * @param reconfigureProtocolService RPC protocol for reconfigure
   *    *                              (ReconfigureProtocolPB impl)
   * @return RPC server
   * @throws IOException if there is an I/O error while creating RPC server
   */
  private RPC.Server startRpcServer(OzoneConfiguration conf,
      InetSocketAddress addr, BlockingService clientProtocolService,
      BlockingService interOMProtocolService,
      BlockingService omAdminProtocolService,
      BlockingService reconfigureProtocolService)
      throws IOException {

    final int handlerCount = conf.getInt(OZONE_OM_HANDLER_COUNT_KEY,
        OZONE_OM_HANDLER_COUNT_DEFAULT);
    final int readThreads = conf.getInt(OZONE_OM_READ_THREADPOOL_KEY,
        OZONE_OM_READ_THREADPOOL_DEFAULT);

    RPC.Server rpcServer = new RPC.Builder(conf)
        .setProtocol(OzoneManagerProtocolPB.class)
        .setInstance(clientProtocolService)
        .setBindAddress(addr.getHostString())
        .setPort(addr.getPort())
        .setNumHandlers(handlerCount)
        .setNumReaders(readThreads)
        .setVerbose(false)
        .setSecretManager(delegationTokenMgr)
        .build();

    HddsServerUtil.addPBProtocol(conf, OMInterServiceProtocolPB.class,
        interOMProtocolService, rpcServer);
    HddsServerUtil.addPBProtocol(conf, OMAdminProtocolPB.class,
        omAdminProtocolService, rpcServer);
    HddsServerUtil.addPBProtocol(conf, ReconfigureProtocolOmPB.class,
        reconfigureProtocolService, rpcServer);

    if (conf.getBoolean(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHORIZATION,
        false)) {
      rpcServer.refreshServiceAcl(conf, OMPolicyProvider.getInstance());
    }

    rpcServer.addSuppressedLoggingExceptions(OMNotLeaderException.class,
        OMLeaderNotReadyException.class, OMLocalLeaseReadException.class, OMLocalLeaseLeaderUnknownException.class);

    return rpcServer;
  }

  /**
   * Starts an s3g OmGrpc server.
   *
   * @param conf         configuration
   * @return gRPC server
   * @throws IOException if there is an I/O error while creating RPC server
   */
  private GrpcOzoneManagerServer startGrpcServer(OzoneConfiguration conf) {
    return new GrpcOzoneManagerServer(conf,
        this.omServerProtocol,
        this.delegationTokenMgr,
        this.certClient,
        this.threadPrefix);
  }

  private static boolean isOzoneSecurityEnabled() {
    return securityEnabled;
  }

  /**
   * Logs in the OM user if security is enabled in the configuration.
   *
   * @param conf OzoneConfiguration
   * @throws IOException, AuthenticationException in case login fails.
   */
  private static void loginOMUserIfSecurityEnabled(OzoneConfiguration conf)
      throws IOException, AuthenticationException {
    securityEnabled = OzoneSecurityUtil.isSecurityEnabled(conf);
    if (securityEnabled && testUgi == null) {
      // Checking certificate duration validity by using
      // validateCertificateValidityConfig() in SecurityConfig constructor.
      new SecurityConfig(conf);
      loginOMUser(conf);
    }
  }

  /**
   * Initializes the OM instance.
   *
   * @param conf OzoneConfiguration
   * @return true if OM initialization succeeds, false otherwise
   * @throws IOException in case ozone metadata directory path is not
   *                     accessible
   */
  @VisibleForTesting
  public static boolean omInit(OzoneConfiguration conf) throws IOException,
      AuthenticationException {
    OMHANodeDetails omhaNodeDetails = OMHANodeDetails.loadOMHAConfig(conf);
    String nodeId = omhaNodeDetails.getLocalNodeDetails().getNodeId();
    loginOMUserIfSecurityEnabled(conf);
    OMStorage omStorage = new OMStorage(conf);
    StorageState state = omStorage.getState();
    String scmId;
    try {
      ScmInfo scmInfo = getScmInfo(conf);
      scmId = scmInfo.getScmId();
      if (scmId == null || scmId.isEmpty()) {
        throw new IOException("Invalid SCM ID");
      }
      String clusterId = scmInfo.getClusterId();
      if (clusterId == null || clusterId.isEmpty()) {
        throw new IOException("Invalid Cluster ID");
      }

      if (state != StorageState.INITIALIZED) {
        omStorage.setOmNodeId(nodeId);
        omStorage.setClusterId(clusterId);
        omStorage.initialize();
        System.out.println(
            "OM initialization succeeded.Current cluster id for sd="
                + omStorage.getStorageDir() + ";cid=" + omStorage
                .getClusterID() + ";apparentVersion=" + omStorage
                .getApparentVersion());
      } else {
        System.out.println(
            "OM already initialized.Reusing existing cluster id for sd="
                + omStorage.getStorageDir() + ";cid=" + omStorage
                .getClusterID() + ";apparentVersion=" + omStorage
                .getApparentVersion());
      }
    } catch (IOException ioe) {
      LOG.error("Could not initialize OM version file", ioe);
      return false;
    }

    if (OzoneSecurityUtil.isSecurityEnabled(conf)) {
      LOG.info("OM storage initialized. Initializing security");
      initializeSecurity(conf, omStorage, scmId);
    }
    omStorage.persistCurrentState();
    return true;
  }

  /**
   * Initializes secure OzoneManager.
   */
  @VisibleForTesting
  public static void initializeSecurity(OzoneConfiguration conf,
      OMStorage omStore, String scmId) throws IOException {
    LOG.info("Initializing secure OzoneManager.");

    HddsProtos.OzoneManagerDetailsProto omInfo =
        getOmDetailsProto(conf, omStore.getOmId());

    SCMSecurityProtocolClientSideTranslatorPB scmSecurityClient =
        getScmSecurityClientWithMaxRetry(conf, getCurrentUser());

    OMCertificateClient certClient =
        new OMCertificateClient(
            new SecurityConfig(conf), scmSecurityClient, omStore, omInfo,
            "", scmId,
            certId -> {
              try {
                omStore.setOmCertSerialId(certId);
              } catch (IOException e) {
                LOG.error("Failed to set new certificate ID", e);
                throw new RuntimeException("Failed to set new certificate ID");
              }
            }, null);
    certClient.initWithRecovery();
  }

  private void initializeRatisDirs(OzoneConfiguration conf) throws IOException {
    // Create Ratis storage dir
    String omRatisDirectory =
        OzoneManagerRatisUtils.getOMRatisDirectory(conf);
    if (omRatisDirectory == null || omRatisDirectory.isEmpty()) {
      throw new IllegalArgumentException(HddsConfigKeys.OZONE_METADATA_DIRS +
          " must be defined.");
    }
    OmUtils.createOMDir(omRatisDirectory);

    String omRatisConfigured = conf.get(OMConfigKeys.OZONE_OM_RATIS_STORAGE_DIR);
    String scmRatisConfigured = conf.get(ScmConfigKeys.OZONE_SCM_HA_RATIS_STORAGE_DIR);

    // Only check co-location if BOTH are explicitly configured
    if (!Strings.isNullOrEmpty(omRatisConfigured) &&
        !Strings.isNullOrEmpty(scmRatisConfigured) &&
        omRatisConfigured.equals(scmRatisConfigured)) {
      throw new IOException(
          "Path of " + OMConfigKeys.OZONE_OM_RATIS_STORAGE_DIR + " and "
              + ScmConfigKeys.OZONE_SCM_HA_RATIS_STORAGE_DIR
              + " should not be co located. Please change at least one path.");
    }

    // Create Ratis snapshot dir
    omRatisSnapshotDir = OmUtils.createOMDir(
        OzoneManagerRatisUtils.getOMRatisSnapshotDirectory(conf));

    // Before starting ratis server, check if previous installation has
    // snapshot directory in Ratis storage directory. if yes, move it to
    // new snapshot directory.

    File snapshotDir = new File(omRatisDirectory, OZONE_RATIS_SNAPSHOT_DIR);

    if (snapshotDir.isDirectory()) {
      FileUtils.moveDirectory(snapshotDir.toPath(),
          omRatisSnapshotDir.toPath());
    }

    File omRatisDir = new File(omRatisDirectory);
    String groupIDfromServiceID = RaftGroupId.valueOf(
        getRaftGroupIdFromOmServiceId(getOMServiceId())).getUuid().toString();

    // If a directory exists in ratis storage dir
    // Check the Ratis group Dir is same as the one generated from
    // om service id.

    // This will help to catch if some one has changed service id later on.
    File[] ratisDirFiles = omRatisDir.listFiles();
    if (ratisDirFiles != null) {
      for (File ratisGroupDir : ratisDirFiles) {
        if (ratisGroupDir.isDirectory()) {
          if (!ratisGroupDir.getName().equals(groupIDfromServiceID)) {
            throw new IOException("Ratis group Dir on disk "
                + ratisGroupDir.getName() + " does not match with RaftGroupID"
                + groupIDfromServiceID + " generated from service id "
                + getOMServiceId() + ". Looks like there is a change to " +
                OMConfigKeys.OZONE_OM_SERVICE_IDS_KEY + " value after the " +
                "cluster is setup. Currently change to this value is not " +
                "supported.");
          }
        } else {
          LOG.warn("Unknown file {} exists in ratis storage dir {}."
              + " It is recommended not to share the ratis storage dir.",
              ratisGroupDir, omRatisDir);
        }
      }
    }

    if (peerNodesMap != null && !peerNodesMap.isEmpty()) {
      this.omRatisSnapshotProvider = new OmRatisSnapshotProvider(
          configuration, omRatisSnapshotDir, peerNodesMap);
    }
  }

  /**
   * Builds a message for logging startup information about an RPC server.
   *
   * @param description RPC server description
   * @param addr        RPC server listening address
   * @return server startup message
   */
  private static String buildRpcServerStartMessage(String description,
      InetSocketAddress addr) {
    return addr != null
        ? String.format("%s is listening at %s", description, addr)
        : String.format("%s not started", description);
  }

  @VisibleForTesting
  public KeyManager getKeyManager() {
    return keyManager;
  }

  @VisibleForTesting
  public OMStorage getOmStorage() {
    return omStorage;
  }

  @VisibleForTesting
  public OzoneManagerRatisServer getOmRatisServer() {
    return omRatisServer;
  }

  @VisibleForTesting
  public OmRatisSnapshotProvider getOmSnapshotProvider() {
    return omRatisSnapshotProvider;
  }

  @VisibleForTesting
  public InetSocketAddress getOmRpcServerAddr() {
    return omRpcAddress;
  }

  @VisibleForTesting
  public LifeCycle.State getOmRatisServerState() {
    if (omRatisServer == null) {
      return null;
    } else {
      return omRatisServer.getServerState();
    }
  }

  @VisibleForTesting
  public KeyProviderCryptoExtension getKmsProvider() {
    return kmsProvider;
  }

  public PrefixManager getPrefixManager() {
    return prefixManager;
  }

  public VolumeManager getVolumeManager() {
    return volumeManager;
  }

  public BucketManager getBucketManager() {
    return bucketManager;
  }

  public IAccessAuthorizer getAccessAuthorizer() {
    return accessAuthorizer;
  }

  /**
   * Get metadata manager.
   *
   * @return metadata manager.
   */
  public OMMetadataManager getMetadataManager() {
    return metadataManager;
  }

  public S3SecretManager getS3SecretManager() {
    return s3SecretManager;
  }

  /**
   * Get snapshot manager.
   *
   * @return Om snapshot manager.
   */
  public OmSnapshotManager getOmSnapshotManager() {
    return omSnapshotManager;
  }

  /**
   * Compute deleted bytes split for a bucket.
   *
   * @return stats containing snapshot-trapped bytes and purgeable bytes.
   */
  public BucketDeletedDataCalculator.BucketDeletedBytesStats
      calculateDeletedBytesForBucket(String volume, String bucket)
      throws IOException {
    return new BucketDeletedDataCalculator(this).calculate(volume, bucket);
  }

  /**
   * Compute deleted bytes split for a bucket path in {@code volume/bucket}
   * format.
   */
  public BucketDeletedDataCalculator.BucketDeletedBytesStats
      calculateDeletedBytesForBucket(String bucketPath)
      throws IOException {
    String[] tokens = bucketPath.split("/", 2);
    if (tokens.length != 2 || tokens[0].isEmpty() || tokens[1].isEmpty()) {
      throw new OMException("bucketPath must be in volume/bucket format: " + bucketPath, INVALID_PATH);
    }
    ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(tokens[0], tokens[1]));
    return calculateDeletedBytesForBucket(resolvedBucket.realVolume(), resolvedBucket.realBucket());
  }

  @Override
  public BucketDeletedBytes getBucketDeletedBytes(String bucketPath)
      throws IOException {
    checkAdminUserPrivilege("get bucket deleted bytes.");
    BucketDeletedDataCalculator.BucketDeletedBytesStats stats =
        calculateDeletedBytesForBucket(bucketPath);
    return BucketDeletedBytes.newBuilder()
        .setSnapshotTrappedBytes(stats.getSnapshotTrappedBytes())
        .setPurgeableBytes(stats.getPurgeableBytes())
        .setSnapshotTrappedKeys(stats.getSnapshotTrappedKeys())
        .setPurgeableKeys(stats.getPurgeableKeys())
        .setSnapshotTrappedDirs(stats.getSnapshotTrappedDirs())
        .setPurgeableDirs(stats.getPurgeableDirs())
        .setPurgeableKeyBytes(stats.getPurgeableKeyBytes())
        .setPurgeableDirBytes(stats.getPurgeableDirBytes())
        .build();
  }

  /**
   * Get metadata manager.
   *
   * @return metadata manager.
   */
  public OMMultiTenantManager getMultiTenantManager() {
    return multiTenantManager;
  }

  public OzoneBlockTokenSecretManager getBlockTokenMgr() {
    return blockTokenMgr;
  }

  public OzoneManagerProtocolServerSideTranslatorPB getOmServerProtocol() {
    return omServerProtocol;
  }

  public OMMetrics getMetrics() {
    return metrics;
  }

  public OmSnapshotInternalMetrics getOmSnapshotIntMetrics() {
    return omSnapshotIntMetrics;
  }

  public OMPerformanceMetrics getPerfMetrics() {
    return perfMetrics;
  }

  public DeletingServiceMetrics getDeletionMetrics() {
    return omDeletionMetrics;
  }

  public OzoneTrash getOzoneTrash() {
    return ozoneTrash;
  }

  /**
   * Start service.
   */
  public void start() throws IOException {
    Map<String, String> auditMap = new HashMap();
    auditMap.put("OmState", omState.name());
    if (omState == State.BOOTSTRAPPING) {
      if (isBootstrapping) {
        auditMap.put("Bootstrap", "normal");
        // Check that all OM configs have been updated with the new OM info.
        checkConfigBeforeBootstrap();
      } else if (isForcedBootstrapping) {
        auditMap.put("Bootstrap", "force");
        LOG.warn("Skipped checking whether existing OM configs have been " +
            "updated with this OM information as force bootstrap is called.");
      }
    }

    omClientProtocolMetrics.register();
    HddsServerUtil.initializeMetrics(configuration, "OzoneManager");

    LOG.info(buildRpcServerStartMessage("OzoneManager RPC server",
        omRpcAddress));

    // If the OM stopped during a snapshot install after the DB was replaced, the VERSION file is behind the DB,
    // and the finalization included in the snapshot is not in the Raft log to be replayed.
    versionManager.finalizeFromDBIfRequired(metadataManager.getMetaTable());

    metadataManager.start(configuration);

    startSecretManagerIfNecessary();
    // Start Ratis services
    if (omRatisServer != null) {
      omhaMetrics = OMHAMetrics.create(getOMServiceId(), getOMNodeId(), omRatisServer);
      omRatisServer.start();
    }

    metrics.setNumVolumes(metadataManager
        .countEstimatedRowsInTable(metadataManager.getVolumeTable()));
    metrics.setNumBuckets(metadataManager
        .countEstimatedRowsInTable(metadataManager.getBucketTable()));

    if (getMetricsStorageFile().exists()) {
      OmMetricsInfo metricsInfo = READER.readValue(getMetricsStorageFile());
      metrics.setNumKeys(metricsInfo.getNumKeys());
    }

    // FSO(FILE_SYSTEM_OPTIMIZED)
    metrics.setNumDirs(metadataManager
        .countEstimatedRowsInTable(metadataManager.getDirectoryTable()));
    metrics.setNumFiles(metadataManager
        .countEstimatedRowsInTable(metadataManager.getFileTable()));

    // Schedule save metrics
    long period = configuration.getTimeDuration(OZONE_OM_METRICS_SAVE_INTERVAL,
        OZONE_OM_METRICS_SAVE_INTERVAL_DEFAULT, TimeUnit.MILLISECONDS);
    ScheduleOMMetricsWriteTask scheduleOMMetricsWriteTask = new ScheduleOMMetricsWriteTask();
    metricsTimer = new Timer();
    metricsTimer.schedule(scheduleOMMetricsWriteTask, 0, period);

    LOG.info("Starting OmSnapshotDirectoryMetrics");

    metrics.startSnapshotDirectoryMetrics(configuration, getMetadataManager());

    try {
      scmTopologyClient.start(configuration);
    } catch (IOException ex) {
      LOG.error("Unable to initialize network topology schema file. ", ex);
      throw new UncheckedIOException(ex);
    }

    keyManager.start(configuration);

    final long stsTokenCleanupInterval = configuration.getTimeDuration(
        OMConfigKeys.OZONE_OM_STS_TOKEN_CLEANUP_SERVICE_INTERVAL,
        OMConfigKeys.OZONE_OM_STS_TOKEN_CLEANUP_SERVICE_INTERVAL_DEFAULT,
        TimeUnit.MILLISECONDS);
    final long stsTokenCleanupTimeout = configuration.getTimeDuration(
        OMConfigKeys.OZONE_OM_STS_TOKEN_CLEANUP_SERVICE_TIMEOUT,
        OMConfigKeys.OZONE_OM_STS_TOKEN_CLEANUP_SERVICE_TIMEOUT_DEFAULT,
        TimeUnit.MILLISECONDS);
    revokedSTSTokenCleanupService = new RevokedSTSTokenCleanupService(
        stsTokenCleanupInterval, TimeUnit.MILLISECONDS, stsTokenCleanupTimeout, this);
    revokedSTSTokenCleanupService.start();

    try {
      httpServer = new OzoneManagerHttpServer(configuration, this);
      httpServer.start();
    } catch (Exception ex) {
      // Allow OM to start as Http Server failure is not fatal.
      LOG.error("OM HttpServer failed to start.", ex);
    }

    omRpcServer.start();
    isOmRpcServerRunning = true;

    startTrashEmptier(configuration);
    if (isOmGrpcServerEnabled) {
      omS3gGrpcServer.start();
      isOmGrpcServerRunning = true;
    }
    registerMXBean();

    setStartTime();

    if (omState == State.BOOTSTRAPPING) {
      bootstrap(omNodeDetails);
    }

    if (omUpgradeFinalizeService != null) {
      omUpgradeFinalizeService.start();
    }

    omState = State.RUNNING;
    auditMap.put("NewOmState", omState.name());
    SYSTEMAUDIT.logWriteSuccess(buildAuditMessageForSuccess(OMSystemAction.STARTUP, auditMap));
  }

  /**
   * Restarts the service. This method re-initializes the rpc server.
   */
  public void restart() throws IOException {
    Map<String, String> auditMap = new HashMap();
    auditMap.put("OmState", omState.name());
    auditMap.put("Trigger", "restart");
    setInstanceVariablesFromConf();

    LOG.info(buildRpcServerStartMessage("OzoneManager RPC server",
        omRpcAddress));

    HddsServerUtil.initializeMetrics(configuration, "OzoneManager");
    omSnapshotIntMetrics.register();

    instantiateServices(false);

    metadataManager.start(configuration);
    keyManager.start(configuration);
    startSecretManagerIfNecessary();

    // Set metrics and start metrics back ground thread
    metrics.setNumVolumes(metadataManager.countRowsInTable(metadataManager
        .getVolumeTable()));
    metrics.setNumBuckets(metadataManager.countRowsInTable(metadataManager
        .getBucketTable()));

    if (getMetricsStorageFile().exists()) {
      OmMetricsInfo metricsInfo = READER.readValue(getMetricsStorageFile());
      metrics.setNumKeys(metricsInfo.getNumKeys());
    }

    // FSO(FILE_SYSTEM_OPTIMIZED)
    metrics.setNumDirs(metadataManager
        .countEstimatedRowsInTable(metadataManager.getDirectoryTable()));
    metrics.setNumFiles(metadataManager
        .countEstimatedRowsInTable(metadataManager.getFileTable()));

    // Schedule save metrics
    long period = configuration.getTimeDuration(OZONE_OM_METRICS_SAVE_INTERVAL,
        OZONE_OM_METRICS_SAVE_INTERVAL_DEFAULT, TimeUnit.MILLISECONDS);
    ScheduleOMMetricsWriteTask scheduleOMMetricsWriteTask = new ScheduleOMMetricsWriteTask();
    metricsTimer = new Timer();
    metricsTimer.schedule(scheduleOMMetricsWriteTask, 0, period);

    // Restart snapshot directory metrics updates
    metrics.stopSnapshotDirectoryMetrics();
    metrics.startSnapshotDirectoryMetrics(configuration, getMetadataManager());

    initializeRatisServer(false);
    // If the OM stopped during a snapshot install after the DB was replaced, the VERSION file is behind the DB,
    // and the finalization included in the snapshot is not in the Raft log to be replayed.
    // Ratis must be initialized first so that upgrade actions (e.g. quota repair) can check leader status.
    versionManager.finalizeFromDBIfRequired(metadataManager.getMetaTable());
    if (omRatisServer != null) {
      omhaMetrics = OMHAMetrics.create(getOMServiceId(), getOMNodeId(), omRatisServer);
      omRatisServer.start();
    }

    omRpcServer = getRpcServer(configuration);
    if (isOmGrpcServerEnabled) {
      omS3gGrpcServer = getOmS3gGrpcServer(configuration);
    }
    try {
      httpServer = new OzoneManagerHttpServer(configuration, this);
      httpServer.start();
    } catch (Exception ex) {
      // Allow OM to start as Http Server failure is not fatal.
      LOG.error("OM HttpServer failed to start.", ex);
    }
    omRpcServer.start();
    isOmRpcServerRunning = true;

    startTrashEmptier(configuration);
    registerMXBean();

    if (isOmGrpcServerEnabled) {
      omS3gGrpcServer.start();
      isOmGrpcServerRunning = true;
    }
    setStartTime();
    omState = State.RUNNING;
    auditMap.put("NewOmState", omState.name());
    SYSTEMAUDIT.logWriteSuccess(buildAuditMessageForSuccess(OMSystemAction.STARTUP, auditMap));
  }

  /**
   * Iterate the Snapshot table, check the status
   * for every snapshot and update OMMetrics.
   */
  private void updateActiveSnapshotMetrics()
      throws IOException {

    long activeGauge = 0;
    long deletedGauge = 0;

    try (TableIterator<String, ? extends
        KeyValue<String, SnapshotInfo>> keyIter =
             metadataManager.getSnapshotInfoTable().iterator()) {

      while (keyIter.hasNext()) {
        SnapshotInfo info = keyIter.next().getValue();

        SnapshotInfo.SnapshotStatus snapshotStatus =
            info.getSnapshotStatus();

        if (snapshotStatus == SnapshotInfo.SnapshotStatus.SNAPSHOT_ACTIVE) {
          activeGauge++;
        } else if (snapshotStatus ==
            SnapshotInfo.SnapshotStatus.SNAPSHOT_DELETED) {
          deletedGauge++;
        }
      }
    }

    metrics.setNumSnapshotActive(activeGauge);
    metrics.setNumSnapshotDeleted(deletedGauge);
  }

  private void checkConfigBeforeBootstrap() throws IOException {
    List<OMNodeDetails> omsWithoutNewConfig = new ArrayList<>();
    for (Map.Entry<String, OMNodeDetails> entry : peerNodesMap.entrySet()) {
      String remoteNodeId = entry.getKey();
      OMNodeDetails remoteNodeDetails = entry.getValue();
      try (OMAdminProtocolClientSideImpl omAdminProtocolClient =
               OMAdminProtocolClientSideImpl.createProxyForSingleOM(
                   configuration, getRemoteUser(), entry.getValue())) {

        OMConfiguration remoteOMConfiguration =
            omAdminProtocolClient.getOMConfiguration();
        checkRemoteOMConfig(remoteNodeId, remoteOMConfiguration);
      } catch (IOException ioe) {
        LOG.error("Remote OM config check failed on OM {}", remoteNodeId, ioe);
        omsWithoutNewConfig.add(remoteNodeDetails);
      }
    }
    if (!omsWithoutNewConfig.isEmpty()) {
      String errorMsg = OmUtils.getOMAddressListPrintString(omsWithoutNewConfig)
          + " do not have or have incorrect information of the bootstrapping " +
          "OM. Update their ozone-site.xml before proceeding.";
      exitManager.exitSystem(1, errorMsg, LOG);
    }
  }

  /**
   * A new OM initializes its storage at the software version, but the OMs of a ring must run at the same apparent
   * version, which is lower while the ring is not finalized. Lower the apparent version in the VERSION file to the
   * lowest one reported by the peers. This is only done while the OM has no DB yet, so it has persisted nothing at the
   * higher version. A lagging peer can only make it start lower, and finalization over Ratis or from a snapshot then
   * raises it again, as for any lagging follower. If no peer reports its apparent version, for example because every
   * peer runs an older release without it, the bootstrap is refused rather than starting ahead of the ring.
   */
  private void adoptPeerApparentVersionBeforeBootstrap() throws IOException {
    if (new File(omMetaDir, OM_DB_NAME).exists()) {
      return;
    }
    // A peer may be down, which a force bootstrap expects, so do not retry the admin protocol or socket timeouts, and
    // use a short RPC timeout. Connecting to a host that does not answer still takes up to ipc.client.connect.timeout.
    OzoneConfiguration probeConf = OmUtils.createPeerProbeConfiguration(configuration, 0, TimeUnit.SECONDS.toMillis(5));
    int peerApparentVersion = Integer.MAX_VALUE;
    for (OMNodeDetails peerNodeDetails : peerNodesMap.values()) {
      try (OMAdminProtocolClientSideImpl omAdminProtocolClient =
               OMAdminProtocolClientSideImpl.createProxyForSingleOM(probeConf, getRemoteUser(), peerNodeDetails)) {
        peerApparentVersion = Math.min(peerApparentVersion, omAdminProtocolClient.getPeerApparentVersion());
      } catch (IOException ioe) {
        LOG.warn("Failed to get the apparent version of OM {} before bootstrap", peerNodeDetails.getNodeId(), ioe);
      }
    }
    if (peerApparentVersion == Integer.MAX_VALUE) {
      throw new IOException("Cannot bootstrap OM " + getOMNodeId() + ": none of its peers " + peerNodesMap.keySet()
          + " reported its apparent version, so the OM cannot start at the apparent version of the ring.");
    }
    if (peerApparentVersion < omStorage.getApparentVersion()) {
      LOG.info("Bootstrapping OM starts at apparent version {} of its peers instead of {}", peerApparentVersion,
          omStorage.getApparentVersion());
      omStorage.setApparentVersion(peerApparentVersion);
      omStorage.persistCurrentState();
    }
  }

  /**
   * Verify that the remote OM configuration is updated for the bootstrapping
   * OM.
   */
  private void checkRemoteOMConfig(String remoteNodeId,
      OMConfiguration remoteOMConfig) throws IOException {
    if (remoteOMConfig == null) {
      throw new IOException("Remote OM " + remoteNodeId + " configuration " +
          "returned null");
    }

    if (remoteOMConfig.getCurrentPeerList().contains(this.getOMNodeId())) {
      LOG.warn(
          "Remote OM {} already contains bootstrapping OM({}) as part of "
              + "its Raft group peers.",
          remoteNodeId, getOMNodeId());
    }

    OMNodeDetails omNodeDetailsInRemoteConfig = remoteOMConfig
        .getActiveOmNodesInNewConf().get(getOMNodeId());
    if (omNodeDetailsInRemoteConfig == null) {
      throw new IOException("Remote OM " + remoteNodeId + " does not have the" +
          " bootstrapping OM(" + getOMNodeId() + ") information on reloading " +
          "configs or it could not resolve the address.");
    }

    if (!omNodeDetailsInRemoteConfig.getRpcAddress().equals(
        this.omNodeDetails.getRpcAddress())) {
      throw new IOException("Remote OM " + remoteNodeId + " configuration has" +
          " bootstrapping OM(" + getOMNodeId() + ") address as " +
          omNodeDetailsInRemoteConfig.getRpcAddress() + " where the " +
          "bootstrapping OM address is " + omNodeDetails.getRpcAddress());
    }

    if (omNodeDetailsInRemoteConfig.isDecommissioned()) {
      throw new IOException("Remote OM " + remoteNodeId + " configuration has" +
          " bootstrapping OM(" + getOMNodeId() + ") in decommissioned " +
          "nodes list - " + OMConfigKeys.OZONE_OM_DECOMMISSIONED_NODES_KEY);
    }
  }

  @Override
  public void bootstrap(OMNodeDetails newOMNode) throws IOException {
    // Create InterOmServiceProtocol client to send request to other OMs
    try (OMInterServiceProtocolClientSideImpl omInterServiceProtocol =
             new OMInterServiceProtocolClientSideImpl(configuration,
                 getRemoteUser(), getOMServiceId())) {

      omInterServiceProtocol.bootstrap(omNodeDetails);

      LOG.info("Successfully bootstrapped OM {} and joined the Ratis group " +
          "{}", getOMNodeId(), omRatisServer.getRaftGroup());
    } catch (Exception e) {
      LOG.error("Failed to Bootstrap OM.");
      throw e;
    }
  }

  /**
   * When OMStateMachine receives a configuration change update, it calls
   * this function to update the peers list, if required. The configuration
   * change could be to add or to remove an OM from the ring.
   */
  public void updatePeerList(List<String> newPeers) {
    final Set<String> currentPeers = omRatisServer.getPeerIds();

    // NodeIds present in new node list and not in current peer list are the
    // bootstapped OMs and should be added to the peer list
    List<String> bootstrappedOMs = new ArrayList<>(newPeers);
    bootstrappedOMs.removeAll(currentPeers);

    // NodeIds present in current peer list but not in new node list are the
    // decommissioned OMs and should be removed from the peer list
    List<String> decommissionedOMs = new ArrayList<>(currentPeers);
    decommissionedOMs.removeAll(newPeers);

    // Add bootstrapped OMs to peer list
    for (String omNodeId : bootstrappedOMs) {
      // Check if its the local nodeId (bootstrapping OM)
      if (isCurrentNode(omNodeId)) {
        // For a Bootstrapping OM, none of the peers are added to it's
        // RatisServer's peer list and it needs to be updated here after
        // receiving the conf change notification from Ratis.
        for (String peerNodeId : newPeers) {
          if (peerNodeId.equals(omNodeId)) {
            omRatisServer.addRaftPeer(omNodeDetails);
          } else {
            omRatisServer.addRaftPeer(peerNodesMap.get(peerNodeId));
          }
        }
      } else {
        // For other nodes, add bootstrapping OM to OM peer list (which
        // internally adds to Ratis peer list too)
        try {
          addOMNodeToPeers(omNodeId);
        } catch (IOException e) {
          LOG.error("Fatal Error while adding bootstrapped node to " +
              "peer list. Shutting down the system as otherwise it " +
              "could lead to OM state divergence.", e);
          exitManager.forceExit(1, e, LOG);
        }
      }
    }

    // Remove decommissioned OMs from peer list
    for (String omNodeId : decommissionedOMs) {
      if (isCurrentNode(omNodeId)) {
        // Decommissioning Node should not receive the configuration change
        // request. It may receive the request if the newly added node id or
        // the decommissioned node id is same.
        LOG.warn("New OM node Id: {} is same as decommissioned earlier",
            omNodeId);
      } else {
        // Remove decommissioned node from peer list (which internally
        // removed from Ratis peer list too)
        try {
          removeOMNodeFromPeers(omNodeId);
        } catch (IOException e) {
          LOG.error("Fatal Error while removing decommissioned node from " +
              "peer list. Shutting down the system as otherwise it " +
              "could lead to OM state divergence.", e);
          exitManager.forceExit(1, e, LOG);
        }
      }
    }
  }

  /**
   * Check if the given nodeId is the current nodeId.
   */
  private boolean isCurrentNode(String omNodeID) {
    return getOMNodeId().equals(omNodeID);
  }

  /**
   * Add an OM Node to the peers list. This call comes from OMStateMachine
   * after a SetConfiguration request has been successfully executed by the
   * Ratis server.
   */
  private void addOMNodeToPeers(String newOMNodeId) throws IOException {
    OMNodeDetails newOMNodeDetails = null;
    try {
      newOMNodeDetails = OMNodeDetails.getOMNodeDetailsFromConf(
          getConfiguration(), getOMServiceId(), newOMNodeId);
      if (newOMNodeDetails == null) {
        // Load new configuration object to read in new peer information
        setConfiguration(reloadConfiguration());
        newOMNodeDetails = OMNodeDetails.getOMNodeDetailsFromConf(
            getConfiguration(), getOMServiceId(), newOMNodeId);

        if (newOMNodeDetails == null) {
          // If new node information is not present in the newly loaded
          // configuration also, throw an exception.
          // This case can also come when we have decommissioned a node and
          // ratis will apply previous transactions to add that node back.
          LOG.error(
              "There is no OM configuration for node ID {} in ozone-site.xml.",
              newOMNodeId);
          return;
        }
      }
    } catch (IOException e) {
      LOG.error("{}: Couldn't add OM {} to peer list.", getOMNodeId(),
          newOMNodeId);
      return;
    }

    if (omRatisSnapshotProvider == null) {
      omRatisSnapshotProvider = new OmRatisSnapshotProvider(
          configuration, omRatisSnapshotDir, peerNodesMap);
    } else {
      omRatisSnapshotProvider.addNewPeerNode(newOMNodeDetails);
    }
    omRatisServer.addRaftPeer(newOMNodeDetails);
    peerNodesMap.put(newOMNodeId, newOMNodeDetails);
    LOG.info("Added OM {}: {} to the Peer list.", newOMNodeId, newOMNodeDetails);
  }

  /**
   * Remove an OM Node from the peers list. This call comes from OMStateMachine
   * after a SetConfiguration request has been successfully executed by the
   * Ratis server.
   */
  private void removeOMNodeFromPeers(String decommNodeId) throws IOException {
    OMNodeDetails decommOMNodeDetails = peerNodesMap.get(decommNodeId);
    if (decommOMNodeDetails == null) {
      throw new IOException("Decommissioned Node " + decommNodeId + " not " +
          "present in peer list");
    }

    omRatisSnapshotProvider.removeDecommissionedPeerNode(decommNodeId);
    omRatisServer.removeRaftPeer(decommOMNodeDetails);
    peerNodesMap.remove(decommNodeId);
    LOG.info("Removed OM {} from OM Peer Nodes.", decommNodeId);
  }

  /**
   * Check if the input nodeId exists in the peers list.
   * @return true if the nodeId is self or it exists in peer node list,
   *         false otherwise.
   */
  @VisibleForTesting
  public boolean doesPeerExist(String omNodeId) {
    if (getOMNodeId().equals(omNodeId)) {
      return true;
    }
    if (peerNodesMap != null && !peerNodesMap.isEmpty()) {
      return peerNodesMap.containsKey(omNodeId);
    }
    return false;
  }

  /**
   * Return list of all current OM peers (does not reload configuration from
   * disk to find newly configured OMs).
   */
  public List<OMNodeDetails> getAllOMNodesInMemory() {
    List<OMNodeDetails> peerNodes = getPeerNodes();
    // Add current node also to list
    peerNodes.add(omNodeDetails);
    return peerNodes;
  }

  /**
   * Reload configuration from disk and return all the OM nodes present in
   * the new conf under current serviceId.
   */
  public List<OMNodeDetails> getAllOMNodesInNewConf() {
    OzoneConfiguration newConf = reloadConfiguration();
    List<OMNodeDetails> allOMNodeDetails = OmUtils.getAllOMHAAddresses(
        newConf, getOMServiceId(), true);
    if (allOMNodeDetails.isEmpty()) {
      // There are no addresses configured for HA. Return only current OM
      // details.
      return Collections.singletonList(omNodeDetails);
    }
    return allOMNodeDetails;
  }

  /**
   * Starts a Trash Emptier thread that does an fs.trashRoots and performs
   * checkpointing & deletion.
   */
  private void startTrashEmptier(Configuration conf) throws IOException {
    if (emptier == null) {
      float hadoopTrashInterval =
          conf.getFloat(FS_TRASH_INTERVAL_KEY, FS_TRASH_INTERVAL_DEFAULT);
      // check whether user has configured ozone specific trash-interval
      // if not fall back to hadoop configuration
      long trashInterval =
          (long) (conf.getFloat(
              OMConfigKeys.OZONE_FS_TRASH_INTERVAL_KEY, hadoopTrashInterval)
              * MSECS_PER_MINUTE);
      if (trashInterval == 0) {
        LOG.info("Trash Interval set to 0. Files deleted won't move to trash");
        return;
      } else if (trashInterval < 0) {
        throw new IOException("Cannot start trash emptier with negative " +
            "interval. Set " + FS_TRASH_INTERVAL_KEY + " to a positive value.");
      }

      OzoneManager i = this;
      FileSystem fs = SecurityUtil.doAsLoginUser(
          (PrivilegedExceptionAction<FileSystem>)
              () -> new TrashOzoneFileSystem(i));
      this.ozoneTrash = new OzoneTrash(fs, conf, this);
      this.emptier = new Thread(ozoneTrash.getEmptier(), threadPrefix + "TrashEmptier");
      this.emptier.setDaemon(true);
      this.emptier.start();
    }
  }

  /**
   * Creates a new instance of gRPC OzoneManagerServiceGrpc transport server
   * for serving s3g OmRequests.  If an earlier instance is already running
   * then returns the same.
   */
  private GrpcOzoneManagerServer getOmS3gGrpcServer(OzoneConfiguration conf) {
    if (isOmGrpcServerRunning) {
      return omS3gGrpcServer;
    }
    return startGrpcServer(configuration);
  }

  /**
   * Creates an instance of ratis server.
   * @param shouldBootstrap If OM is started in Bootstrap mode, then Ratis
   *                        server will be initialized without adding self to
   *                        Ratis group
   */
  private void initializeRatisServer(boolean shouldBootstrap)
      throws IOException {
    if (omRatisServer == null) {
      // This needs to be done before initializing Ratis.
      ratisReporterList = RatisDropwizardExports.
          registerRatisMetricReporters(ratisMetricsMap, this::isStopped);
      omRatisServer = OzoneManagerRatisServer.newOMRatisServer(
          configuration, this, omNodeDetails, peerNodesMap,
          secConfig, certClient, shouldBootstrap);
    }
    LOG.info("OzoneManager Ratis server initialized at port {}",
        omRatisServer.getServerPort());
  }

  public long getObjectIdFromTxId(long trxnId) {
    return OmUtils.getObjectIdFromTxId(metadataManager.getOmEpoch(),
        trxnId);
  }

  public TransactionInfo getTransactionInfo() {
    return omTransactionInfo.get();
  }

  public void setTransactionInfo(TransactionInfo info) {
    omTransactionInfo.set(info);
  }

  public long getRatisSnapshotIndex() throws IOException {
    TransactionInfo dbTxnInfo =
        TransactionInfo.readTransactionInfo(metadataManager);
    if (dbTxnInfo == null) {
      // If there are no transactions in the database, it has applied index 0
      // only.
      return 0;
    } else {
      return dbTxnInfo.getTransactionIndex();
    }
  }

  /**
   * Stop service.
   */
  public boolean stop() {
    LOG.info("{}: Stopping Ozone Manager", omNodeDetails.getOMPrintInfo());
    if (isStopped()) {
      return false;
    }
    try {
      omState = State.STOPPED;
      IOUtils.close(LOG, reconfigurationHandler);
      // Cancel the metrics timer and set to null.
      if (metricsTimer != null) {
        metricsTimer.cancel();
        metricsTimer = null;
      }
      omRpcServer.stop();
      if (isOmGrpcServerEnabled) {
        omS3gGrpcServer.stop();
      }
      if (omhaMetrics != null) {
        // omhaMetrics uses the Ratis server to check leadership status. Stop the metrics before the server so there is
        // no window to publish incorrect metrics.
        omhaMetrics.unRegister();
        omhaMetrics = null;
      }
      // When ratis is not enabled, we need to call stop() to stop
      // OzoneManageDoubleBuffer in OM server protocol.
      if (omRatisServer != null) {
        omRatisServer.stop();
      }
      isOmRpcServerRunning = false;
      if (isOmGrpcServerEnabled) {
        isOmGrpcServerRunning = false;
      }
      keyManager.stop();
      stopSecretManager();

      if (scmTopologyClient != null) {
        scmTopologyClient.stop();
      }

      if (httpServer != null) {
        httpServer.stop();
      }
      if (multiTenantManager != null) {
        multiTenantManager.stop();
      }
      stopTrashEmptier();
      metadataManager.stop();
      omSnapshotManager.close();
      metrics.unRegister();
      omClientProtocolMetrics.unregister();
      unregisterMXBean();
      if (omRatisSnapshotProvider != null) {
        omRatisSnapshotProvider.close();
      }
      serviceManager.stop();
      DeletingServiceMetrics.unregister();
      OMPerformanceMetrics.unregister();
      omSnapshotIntMetrics.unregister();
      RatisDropwizardExports.clear(ratisMetricsMap, ratisReporterList);
      scmClient.close();
      if (certClient != null) {
        certClient.close();
      }

      omRatisServer = null;

      if (volumeUtilizationMetrics != null) {
        volumeUtilizationMetrics.unRegister();
      }

      if (bucketUtilizationMetrics != null) {
        bucketUtilizationMetrics.unRegister();
      }

      if (omUpgradeFinalizeService != null) {
        omUpgradeFinalizeService.shutdown();
      }

      if (versionManager != null) {
        versionManager.close();
      }

      if (edekCacheLoader != null) {
        edekCacheLoader.shutdown();
      }
      if (revokedSTSTokenCleanupService != null) {
        revokedSTSTokenCleanupService.shutdown();
      }
      return true;
    } catch (Exception e) {
      LOG.error("OzoneManager stop failed.", e);
    }
    return false;
  }

  public void shutDown(String message) {
    stop();
    ExitUtils.terminate(0, message, LOG);
  }

  public void terminateOM() {
    stop();
    terminate(1);
  }

  /**
   * Wait until service has completed shutdown.
   */
  public void join() {
    try {
      omRpcServer.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.info("Interrupted during OzoneManager join.", e);
    }
  }

  private void startSecretManagerIfNecessary() {
    boolean shouldRun = isOzoneSecurityEnabled();
    if (shouldRun) {
      boolean running = delegationTokenMgr.isRunning();
      if (!running) {
        startSecretManager();
      }
    }
  }

  /**
   * @return true if delegation token operation is allowed
   */
  private boolean isAllowedDelegationTokenOp() throws IOException {
    AuthenticationMethod authMethod = getConnectionAuthenticationMethod();
    return !UserGroupInformation.isSecurityEnabled()
        || (authMethod == AuthenticationMethod.KERBEROS)
        || (authMethod == AuthenticationMethod.KERBEROS_SSL)
        || (authMethod == AuthenticationMethod.CERTIFICATE);
  }

  /**
   * Returns the caller of a delegation token operation. With security enabled the call must carry an RPC user.
   */
  private UserGroupInformation getDelegationTokenCaller() throws IOException {
    if (ProtobufRpcEngine.Server.getRemoteUser() == null && isSecurityEnabled()) {
      throw new OMException("Delegation token operations require an RPC user."
          + " Send the request over the OM RPC transport.", PERMISSION_DENIED);
    }
    return getRemoteUser();
  }

  /**
   * Returns authentication method used to establish the connection.
   *
   * @return AuthenticationMethod used to establish connection
   */
  private AuthenticationMethod getConnectionAuthenticationMethod()
      throws IOException {
    UserGroupInformation ugi = getDelegationTokenCaller();
    AuthenticationMethod authMethod = ugi.getAuthenticationMethod();
    if (authMethod == AuthenticationMethod.PROXY) {
      authMethod = ugi.getRealUser().getAuthenticationMethod();
    }
    return authMethod;
  }

  /**
   * Get delegation token from OzoneManager.
   *
   * @param renewer Renewer information
   * @return delegationToken DelegationToken signed by OzoneManager
   */
  @Override
  public Token<OzoneTokenIdentifier> getDelegationToken(Text renewer)
      throws OMException {
    try {
      if (!isAllowedDelegationTokenOp()) {
        throw new OMException("Delegation Token can be issued only with "
            + "kerberos or web authentication",
            INVALID_AUTH_METHOD);
      }
      if (delegationTokenMgr == null || !delegationTokenMgr.isRunning()) {
        LOG.warn("trying to get DT with no secret manager running in OM.");
        return null;
      }

      UserGroupInformation ugi = getDelegationTokenCaller();
      String user = ugi.getUserName();
      Text owner = new Text(user);
      Text realUser = null;
      if (ugi.getRealUser() != null) {
        realUser = new Text(ugi.getRealUser().getUserName());
      }

      return delegationTokenMgr.createToken(owner, renewer, realUser);
    } catch (OMException oex) {
      throw oex;
    } catch (IOException ex) {
      LOG.error("Get Delegation token failed, cause: {}", ex.getMessage());
      throw new OMException("Get Delegation token failed.", ex,
          TOKEN_ERROR_OTHER);
    }
  }

  /**
   * Method to renew a delegationToken issued by OzoneManager.
   *
   * @param token token to renew
   * @return new expiryTime of the token
   */
  @Override
  public long renewDelegationToken(Token<OzoneTokenIdentifier> token)
      throws OMException {
    long expiryTime;

    try {

      if (!isAllowedDelegationTokenOp()) {
        throw new OMException("Delegation Token can be renewed only with "
            + "kerberos or web authentication",
            INVALID_AUTH_METHOD);
      }
      String renewer = getDelegationTokenCaller().getShortUserName();
      expiryTime = delegationTokenMgr.renewToken(token, renewer);

    } catch (OMException oex) {
      throw oex;
    } catch (IOException ex) {
      OzoneTokenIdentifier id = null;
      try {
        id = OzoneTokenIdentifier.readProtoBuf(token.getIdentifier());
      } catch (IOException ignored) {
      }
      LOG.error("Delegation token renewal failed for dt id: {}, cause: {}",
          id, ex.getMessage());
      throw new OMException("Delegation token renewal failed for dt: " + token,
          ex, TOKEN_ERROR_OTHER);
    }
    return expiryTime;
  }

  /**
   * Cancels a delegation token.
   *
   * @param token token to cancel
   */
  @Override
  public void cancelDelegationToken(Token<OzoneTokenIdentifier> token)
      throws OMException {
    try {
      String canceller = getDelegationTokenCaller().getUserName();
      final OzoneTokenIdentifier id = delegationTokenMgr.cancelToken(token, canceller);
      LOG.trace("Delegation token cancelled for dt: {}", id);
    } catch (OMException oex) {
      throw oex;
    } catch (IOException ex) {
      LOG.error("Delegation token cancellation failed for dt id: {}, cause: {}",
          token.getIdentifier(), ex.getMessage());
      throw new OMException("Delegation token renewal failed for dt: " + token,
          ex, TOKEN_ERROR_OTHER);
    }
  }

  public boolean isOwner(UserGroupInformation callerUgi, String ownerName) {
    if (ownerName == null) {
      return false;
    }
    return callerUgi.getUserName().equals(ownerName) ||
        callerUgi.getShortUserName().equals(ownerName);
  }

  /**
   * A variant of checkAcls that doesn't throw exception if permission denied.
   *
   * @return true if permission granted, false if permission denied.
   */
  private boolean hasAcls(String userName, ResourceType resType,
      StoreType store, ACLType acl, String vol, String bucket, String key) {
    try {
      return checkAcls(resType, store, acl, vol, bucket, key,
          UserGroupInformation.createRemoteUser(userName),
          ProtobufRpcEngine.Server.getRemoteIp(),
          ProtobufRpcEngine.Server.getRemoteIp().getHostName(),
          false, getVolumeOwner(vol, acl, resType));
    } catch (OMException ex) {
      // Should not trigger exception here at all
      return false;
    }
  }

  public String getVolumeOwner(String vol, ACLType type, ResourceType resType)
      throws OMException {
    String volOwnerName = null;
    if (!vol.equals(OzoneConsts.OZONE_ROOT) &&
        !(type == ACLType.CREATE && resType == ResourceType.VOLUME)) {
      volOwnerName = getVolumeOwner(vol);
    }
    return volOwnerName;
  }

  private String getVolumeOwner(String volume) throws OMException {
    OMLockDetails omLockDetails = metadataManager.getLock().acquireReadLock(
        VOLUME_LOCK, volume);
    boolean lockAcquired = omLockDetails.isLockAcquired();
    String dbVolumeKey = metadataManager.getVolumeKey(volume);
    OmVolumeArgs volumeArgs;
    try {
      volumeArgs = metadataManager.getVolumeTable().get(dbVolumeKey);
    } catch (IOException ioe) {
      if (ioe instanceof OMException) {
        throw (OMException)ioe;
      } else {
        throw new OMException("getVolumeOwner for Volume " + volume + " failed",
            ResultCodes.INTERNAL_ERROR);
      }
    } finally {
      if (lockAcquired) {
        metadataManager.getLock().releaseReadLock(VOLUME_LOCK, volume);
      }
    }
    if (volumeArgs != null) {
      return volumeArgs.getOwnerName();
    } else {
      throw new OMException("Volume " + volume + " is not found",
          OMException.ResultCodes.VOLUME_NOT_FOUND);
    }
  }

  /**
   * Return the owner of a given bucket.
   *
   * @return String
   */
  public String getBucketOwner(String volume, String bucket, ACLType type,
       ResourceType resType) throws OMException {
    String bucketOwner = null;
    if ((resType != ResourceType.VOLUME) &&
        !(type == ACLType.CREATE && resType == ResourceType.BUCKET)) {
      bucketOwner = getBucketOwner(volume, bucket);
    }
    return bucketOwner;
  }

  private String getBucketOwner(String volume, String bucket)
      throws OMException {
    OmBucketInfo bucketInfo;

    OMLockDetails omLockDetails = metadataManager.getLock().acquireReadLock(
        BUCKET_LOCK, volume, bucket);
    boolean lockAcquired = omLockDetails.isLockAcquired();

    try {
      String dbBucketKey = metadataManager.getBucketKey(volume, bucket);
      bucketInfo = metadataManager.getBucketTable().get(dbBucketKey);
    } catch (IOException ioe) {
      if (ioe instanceof OMException) {
        throw (OMException)ioe;
      } else {
        throw new OMException("getBucketOwner for Bucket " + volume + "/" +
            bucket  + " failed: " + ioe.getMessage(),
            ResultCodes.INTERNAL_ERROR);
      }
    } finally {
      if (lockAcquired) {
        metadataManager.getLock().releaseReadLock(BUCKET_LOCK, volume, bucket);
      }
    }
    if (bucketInfo != null) {
      return bucketInfo.getOwner();
    } else {
      throw new OMException("Bucket not found", ResultCodes.BUCKET_NOT_FOUND);
    }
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

    return omMetadataReader.checkAcls(obj, contextBuilder, throwIfPermissionDenied);
  }

  /**
   * Check if admin privilege authorization should be enforced.
   * This controls system-level admin operations (upgrades, decommission, etc.)
   *
   * @return true if admin authorization checks should be performed
   */
  public boolean isAdminAuthorizationEnabled() {
    return secConfig != null && secConfig.isAuthorizationEnabled();
  }

  /**
   * Return true if Ozone acl's are enabled, else false.
   * ACLs are only effective when authorization is enabled.
   * This controls volume/bucket/key level permissions.
   *
   * @return boolean
   */
  public boolean getAclsEnabled() {
    return isAdminAuthorizationEnabled() && isAclEnabled;
  }

  public UncheckedAutoCloseableSupplier<IOmMetadataReader> getOmMetadataReader() {
    return rcOmMetadataReader;
  }

  /**
   * Return true if SPNEGO auth is enabled for OM HTTP server, otherwise false.
   *
   * @return boolean
   */
  public boolean isSpnegoEnabled() {
    return isSpnegoEnabled;
  }

  /**
   * Gets the volume information.
   *
   * @param volume - Volume name.
   * @return VolumeArgs or exception is thrown.
   */
  @Override
  public OmVolumeArgs getVolumeInfo(String volume) throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = buildAuditMap(volume);
    try {
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.VOLUME,
            StoreType.OZONE, ACLType.READ, volume,
            null, null);
      }
      metrics.incNumVolumeInfos();
      return volumeManager.getVolumeInfo(volume);
    } catch (Exception ex) {
      metrics.incNumVolumeInfoFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.READ_VOLUME,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.READ_VOLUME,
            auditMap));
      }
    }
  }

  /**
   * Lists volumes accessible by a specific user.
   *
   * @param userName - user name
   * @param prefix   - Filter prefix -- Return only entries that match this.
   * @param prevKey  - Previous key -- List starts from the next from the
   *                 prevkey
   * @param maxKeys  - Max number of keys to return.
   * @return List of Volumes.
   */
  @Override
  public List<OmVolumeArgs> listVolumeByUser(String userName, String prefix,
      String prevKey, int maxKeys) throws IOException {
    UserGroupInformation remoteUserUgi =
        ProtobufRpcEngine.Server.getRemoteUser();
    if (getAclsEnabled()) {
      if (remoteUserUgi == null) {
        LOG.error("Rpc user UGI is null. Authorization failed.");
        throw new OMException("Rpc user UGI is null. Authorization failed.",
            ResultCodes.PERMISSION_DENIED);
      }
    }
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.PREV_KEY, prevKey);
    auditMap.put(OzoneConsts.PREFIX, prefix);
    auditMap.put(OzoneConsts.MAX_KEYS, String.valueOf(maxKeys));
    auditMap.put(OzoneConsts.USERNAME, userName);
    try {
      metrics.incNumVolumeLists();
      if (getAclsEnabled()) {
        String remoteUserName = remoteUserUgi.getShortUserName();
        // if not admin nor list my own volumes, check ACL.
        if (!remoteUserName.equals(userName) && !isAdmin(remoteUserUgi)) {
          omMetadataReader.checkAcls(ResourceType.VOLUME,
              StoreType.OZONE, ACLType.LIST,
              OzoneConsts.OZONE_ROOT, null, null);
        }
        // List all volumes first
        List<OmVolumeArgs> listAllVolumes = volumeManager.listVolumes(
            null, prefix, prevKey, maxKeys);
        List<OmVolumeArgs> result = new ArrayList<>();
        // Filter all volumes by LIST ACL
        for (OmVolumeArgs volumeArgs : listAllVolumes) {
          if (hasAcls(userName, ResourceType.VOLUME, StoreType.OZONE,
              ACLType.LIST, volumeArgs.getVolume(), null, null)) {
            result.add(volumeArgs);
          }
        }
        return result;
      } else {
        // When ACL is not enabled, fallback to filter by owner
        return volumeManager.listVolumes(userName, prefix, prevKey, maxKeys);
      }
    } catch (Exception ex) {
      metrics.incNumVolumeListFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_VOLUMES,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_VOLUMES,
            auditMap));
      }
    }
  }

  /**
   * Lists volume all volumes in the cluster.
   *
   * @param prefix  - Filter prefix -- Return only entries that match this.
   * @param prevKey - Previous key -- List starts from the next from the
   *                prevkey
   * @param maxKeys - Max number of keys to return.
   * @return List of Volumes.
   */
  @Override
  public List<OmVolumeArgs> listAllVolumes(String prefix, String prevKey, int
      maxKeys) throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.PREV_KEY, prevKey);
    auditMap.put(OzoneConsts.PREFIX, prefix);
    auditMap.put(OzoneConsts.MAX_KEYS, String.valueOf(maxKeys));
    auditMap.put(OzoneConsts.USERNAME, null);
    try {
      metrics.incNumVolumeLists();
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.VOLUME,
            StoreType.OZONE, ACLType.LIST,
            OzoneConsts.OZONE_ROOT, null, null);
      }
      return volumeManager.listVolumes(null, prefix, prevKey, maxKeys);
    } catch (Exception ex) {
      metrics.incNumVolumeListFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_VOLUMES,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_VOLUMES,
            auditMap));
      }
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public List<OmBucketInfo> listBuckets(String volumeName, String startKey,
                                        String prefix, int maxNumOfBuckets,
                                        boolean hasSnapshot)
      throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = buildAuditMap(volumeName);
    auditMap.put(OzoneConsts.START_KEY, startKey);
    auditMap.put(OzoneConsts.PREFIX, prefix);
    auditMap.put(OzoneConsts.MAX_NUM_OF_BUCKETS,
        String.valueOf(maxNumOfBuckets));
    auditMap.put(OzoneConsts.HAS_SNAPSHOT, String.valueOf(hasSnapshot));

    try {
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.VOLUME,
            StoreType.OZONE, ACLType.LIST,
            volumeName, null, null);
      }
      metrics.incNumBucketLists();
      List<OmBucketInfo> buckets = bucketManager.listBuckets(volumeName,
          startKey, prefix, maxNumOfBuckets, hasSnapshot);
      Map<VolumeBucket, OmBucketInfo> resolvedSourceCache = new HashMap<>();
      for (int i = 0; i < buckets.size(); i++) {
        try {
          buckets.set(i, enrichLinkBucketInfo(buckets.get(i), resolvedSourceCache));
        } catch (IOException e) {
          LOG.debug("Failed to enrich listBuckets entry for {}/{}; returning raw entry",
              volumeName, buckets.get(i).getBucketName(), e);
        }
      }
      return buckets;
    } catch (IOException ex) {
      metrics.incNumBucketListFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_BUCKETS,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_BUCKETS,
            auditMap));
      }
    }
  }

  /**
   * For link buckets, follows the link chain and overlays the source bucket's
   * operational properties onto the link's {@link OmBucketInfo}. Non-link
   * buckets and dangling links are returned unchanged.
   */
  private OmBucketInfo enrichLinkBucketInfo(OmBucketInfo bucketInfo)
      throws IOException {
    return enrichLinkBucketInfo(bucketInfo, null);
  }

  private OmBucketInfo enrichLinkBucketInfo(
      OmBucketInfo bucketInfo,
      Map<VolumeBucket, OmBucketInfo> resolvedSourceCache)
      throws IOException {
    if (!bucketInfo.isLink()) {
      return bucketInfo;
    }
    // We already know that `bucketInfo` is a linked one,
    // so we skip one `getBucketInfo` and start with the known link.
    ResolvedBucket resolvedBucket =
        resolveBucketLink(new VolumeBucket(
                bucketInfo.getSourceVolume(),
                bucketInfo.getSourceBucket()),
            true);

    // If it is a dangling link it means no real bucket exists,
    // for example, it could have been deleted, but the links still present.
    if (resolvedBucket.isDangling()) {
      return bucketInfo;
    }
    OmBucketInfo realBucket = getResolvedSourceBucket(resolvedBucket, resolvedSourceCache);
    return realBucket != null
        ? bucketInfo.withOperationalPropertiesFrom(realBucket)
        : bucketInfo;
  }

  private OmBucketInfo getResolvedSourceBucket(
      ResolvedBucket resolvedBucket,
      Map<VolumeBucket, OmBucketInfo> resolvedSourceCache)
      throws IOException {
    VolumeBucket sourceKey = new VolumeBucket(
        resolvedBucket.realVolume(),
        resolvedBucket.realBucket());
    if (resolvedSourceCache != null) {
      OmBucketInfo cachedSource = resolvedSourceCache.get(sourceKey);
      if (cachedSource != null) {
        return cachedSource;
      }
    }
    if (getAclsEnabled()) {
      try {
        omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE,
            ACLType.READ, resolvedBucket.realVolume(),
            resolvedBucket.realBucket(), null);
      } catch (OMException e) {
        if (e.getResult() == PERMISSION_DENIED) {
          return null;
        }
        throw e;
      }
    }
    OmBucketInfo realBucket = bucketManager.getBucketInfo(
        resolvedBucket.realVolume(),
        resolvedBucket.realBucket());
    if (resolvedSourceCache != null) {
      resolvedSourceCache.put(sourceKey, realBucket);
    }
    return realBucket;
  }

  /**
   * Gets the bucket information.
   *
   * @param volume - Volume name.
   * @param bucket - Bucket name.
   * @return OmBucketInfo or exception is thrown.
   */
  @Override
  public OmBucketInfo getBucketInfo(String volume, String bucket)
      throws IOException {
    return getBucketInfo(volume, bucket, false).getBucketInfo();
  }

  @Override
  public BucketInfoWithS3Context getBucketInfo(String volume, String bucket, boolean assumeS3Context)
      throws IOException {
    String resolvedVolumeName = volume;
    BucketInfoWithS3Context.Builder builder = BucketInfoWithS3Context.newBuilder();
    if (assumeS3Context) {
      S3VolumeContext context = getS3VolumeContext(true);
      resolvedVolumeName = context.getOmVolumeArgs().getVolume();
      builder.setUserPrincipal(context.getUserPrincipal());
    }

    boolean auditSuccess = true;
    Map<String, String> auditMap = buildAuditMap(resolvedVolumeName);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    try {
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.BUCKET,
            StoreType.OZONE, ACLType.READ, resolvedVolumeName,
            bucket, null);
      }
      metrics.incNumBucketInfos();

      builder.setBucketInfo(enrichLinkBucketInfo(bucketManager.getBucketInfo(resolvedVolumeName, bucket)));
      return builder.build();
    } catch (Exception ex) {
      metrics.incNumBucketInfoFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.READ_BUCKET,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.READ_BUCKET,
            auditMap));
      }
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public OmKeyInfo lookupKey(OmKeyArgs args) throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader = getReader(args)) {
      return rcReader.get().lookupKey(args);
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public KeyInfoWithVolumeContext getKeyInfo(final OmKeyArgs args,
                                             boolean assumeS3Context)
      throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader = getReader(args)) {
      return rcReader.get().getKeyInfo(args, assumeS3Context);
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public ListKeysResult listKeys(String volumeName, String bucketName,
                                 String startKey, String keyPrefix, int maxKeys)
      throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
             getReader(volumeName, bucketName, keyPrefix)) {
      return rcReader.get().listKeys(
          volumeName, bucketName, startKey, keyPrefix, maxKeys);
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

  @Override
  public SnapshotInfo getSnapshotInfo(String volumeName, String bucketName,
                                      String snapshotName) throws IOException {
    metrics.incNumSnapshotInfos();
    Map<String, String> auditMap = buildAuditMap(volumeName);
    auditMap.put(OzoneConsts.BUCKET, bucketName);
    try {
      // Updating the volumeName & bucketName in case the bucket is a linked bucket. We need to do this before a
      // permission check, since linked bucket permissions and source bucket permissions could be different.
      ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volumeName, bucketName));
      auditMap = buildAuditMap(resolvedBucket.realVolume());
      auditMap.put(OzoneConsts.BUCKET, resolvedBucket.realBucket());
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE,
            ACLType.READ, resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
      }
      SnapshotInfo snapshotInfo =
          metadataManager.getSnapshotInfo(resolvedBucket.realVolume(), resolvedBucket.realBucket(), snapshotName);

      AUDIT.logReadSuccess(buildAuditMessageForSuccess(
          OMAction.SNAPSHOT_INFO, auditMap));
      return snapshotInfo;
    } catch (Exception ex) {
      metrics.incNumSnapshotInfoFails();
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.SNAPSHOT_INFO,
          auditMap, ex));
      throw ex;
    }
  }

  @Override
  public ListSnapshotResponse listSnapshot(
      String volumeName, String bucketName, String snapshotPrefix,
      String prevSnapshot, int maxListResult) throws IOException {
    metrics.incNumSnapshotLists();
    Map<String, String> auditMap = buildAuditMap(volumeName);
    auditMap.put(OzoneConsts.BUCKET, bucketName);
    try {
      // Updating the volumeName & bucketName in case the bucket is a linked bucket. We need to do this before a
      // permission check, since linked bucket permissions and source bucket permissions could be different.
      ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volumeName, bucketName));
      auditMap = buildAuditMap(resolvedBucket.realVolume());
      auditMap.put(OzoneConsts.BUCKET, resolvedBucket.realBucket());
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE,
            ACLType.LIST, resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
      }
      ListSnapshotResponse listSnapshotResponse =
          metadataManager.listSnapshot(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
              snapshotPrefix, prevSnapshot, maxListResult);

      AUDIT.logReadSuccess(buildAuditMessageForSuccess(
          OMAction.LIST_SNAPSHOT, auditMap));
      return listSnapshotResponse;
    } catch (Exception ex) {
      metrics.incNumSnapshotListFails();
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_SNAPSHOT,
          auditMap, ex));
      throw ex;
    }
  }

  @Override
  public SnapshotCountResponse snapshotCount(String bucketFilter)
      throws IOException {
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put("bucketFilter", StringUtils.defaultString(bucketFilter));

    try {
      BucketFilter parsedFilter = BucketFilter.parse(bucketFilter);
      Map<String, BucketSnapshotCount> bucketCounts = new LinkedHashMap<>();
      Map<String, Boolean> bucketAclCache = new LinkedHashMap<>();
      String tablePrefix = parsedFilter.getSnapshotInfoPrefix();
      Table<String, SnapshotInfo> snapshotInfoTable = metadataManager.getSnapshotInfoTable();

      Map<String, SnapshotInfo> cacheEntries = new LinkedHashMap<>();
      Iterator<Map.Entry<CacheKey<String>, CacheValue<SnapshotInfo>>>  cacheIter = snapshotInfoTable.cacheIterator();
      while (cacheIter.hasNext()) {
        Map.Entry<CacheKey<String>, CacheValue<SnapshotInfo>> entry = cacheIter.next();
        String key = entry.getKey().getCacheKey();
        if (key.startsWith(tablePrefix)) {
          CacheValue<SnapshotInfo> cacheValue = entry.getValue();
          SnapshotInfo snapshotInfo = cacheValue != null ? cacheValue.getCacheValue() : null;
          cacheEntries.put(key, snapshotInfo != null ? snapshotInfo.copyObject() : null);
        }
      }

      try (TableIterator<String, ? extends KeyValue<String, SnapshotInfo>> keyIter =
               snapshotInfoTable.iterator(tablePrefix)) {
        while (keyIter.hasNext()) {
          KeyValue<String, SnapshotInfo> entry = keyIter.next();
          if (cacheEntries.containsKey(entry.getKey())) {
            continue;
          }
          addSnapshotToCount(entry.getValue(), parsedFilter, bucketAclCache, bucketCounts);
        }
      }

      for (SnapshotInfo snapshotInfo : cacheEntries.values()) {
        if (snapshotInfo == null) {
          continue;
        }
        addSnapshotToCount(snapshotInfo, parsedFilter, bucketAclCache, bucketCounts);
      }

      if (parsedFilter.isExactBucketPath()) {
        String volumeName = parsedFilter.getVolumeName();
        String bucketName = parsedFilter.getBucketName();
        String bucketDbKey = metadataManager.getBucketKey(volumeName, bucketName);
        boolean bucketExists = metadataManager.getBucketTable().get(bucketDbKey) != null;
        if (bucketExists && (!getAclsEnabled() || hasListAccess(volumeName, bucketName, bucketAclCache))) {
          String bucketKey = volumeName + "/" + bucketName;
          bucketCounts.computeIfAbsent(bucketKey, unused -> new BucketSnapshotCount(volumeName, bucketName));
        }
      }

      long totalActive = 0;
      long totalDeleted = 0;
      long total = 0;
      List<SnapshotBucketCount> bucketCountList = new ArrayList<>(bucketCounts.size());
      for (BucketSnapshotCount bucketCount : bucketCounts.values()) {
        bucketCountList.add(bucketCount.toResponse());
        totalActive += bucketCount.active;
        totalDeleted += bucketCount.deleted;
        total += bucketCount.total;
      }

      AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_SNAPSHOT, auditMap));
      return new SnapshotCountResponse(totalActive, totalDeleted, total, bucketCountList);
    } catch (Exception ex) {
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_SNAPSHOT, auditMap, ex));
      throw ex;
    }
  }

  private void addSnapshotToCount(SnapshotInfo snapshotInfo, BucketFilter parsedFilter,
                                  Map<String, Boolean> bucketAclCache,
                                  Map<String, BucketSnapshotCount> bucketCounts) throws IOException {
    String volumeName = snapshotInfo.getVolumeName();
    String bucketName = snapshotInfo.getBucketName();
    if (!parsedFilter.matches(volumeName, bucketName)) {
      return;
    }

    if (getAclsEnabled() && !hasListAccess(volumeName, bucketName, bucketAclCache)) {
      return;
    }

    String bucketKey = volumeName + "/" + bucketName;
    BucketSnapshotCount bucketCount =
        bucketCounts.computeIfAbsent(bucketKey, unused -> new BucketSnapshotCount(volumeName, bucketName));
    bucketCount.increment(snapshotInfo.getSnapshotStatus());
  }

  private boolean hasListAccess(String volumeName, String bucketName, Map<String, Boolean> bucketAclCache)
      throws IOException {
    String bucketKey = volumeName + "/" + bucketName;
    Boolean hasAccess = bucketAclCache.get(bucketKey);
    if (hasAccess != null) {
      return hasAccess;
    }

    try {
      omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST, volumeName, bucketName, null);
      bucketAclCache.put(bucketKey, true);
      return true;
    } catch (OMException ex) {
      if (ex.getResult() == OMException.ResultCodes.PERMISSION_DENIED
          || ex.getResult() == OMException.ResultCodes.ACCESS_DENIED) {
        bucketAclCache.put(bucketKey, false);
        return false;
      }
      throw ex;
    }
  }

  private static final class BucketFilter {
    private final String volumeName;
    private final String bucketName;
    private final boolean exactBucketPath;

    private BucketFilter(String volumeName, String bucketName, boolean exactBucketPath) {
      this.volumeName = volumeName;
      this.bucketName = bucketName;
      this.exactBucketPath = exactBucketPath;
    }

    static BucketFilter parse(String filter) throws OMException {
      if (StringUtils.isBlank(filter)) {
        return new BucketFilter(null, null, false);
      }

      String normalized = StringUtils.strip(filter, "/");
      int slashIndex = normalized.indexOf('/');
      if (slashIndex < 0) {
        return new BucketFilter(null, normalized, false);
      }

      if (normalized.indexOf('/', slashIndex + 1) >= 0) {
        throw new OMException("Invalid --bucket filter. Use either <bucket> or <volume>/<bucket>.",
            OMException.ResultCodes.INVALID_REQUEST);
      }

      String volume = normalized.substring(0, slashIndex);
      String bucket = normalized.substring(slashIndex + 1);
      if (StringUtils.isBlank(volume) || StringUtils.isBlank(bucket)) {
        throw new OMException("Invalid --bucket filter. Use either <bucket> or <volume>/<bucket>.",
            OMException.ResultCodes.INVALID_REQUEST);
      }
      return new BucketFilter(volume, bucket, true);
    }

    boolean matches(String volume, String bucket) {
      if (bucketName == null) {
        return true;
      }
      if (volumeName == null) {
        return bucketName.equals(bucket);
      }
      return volumeName.equals(volume) && bucketName.equals(bucket);
    }

    String getSnapshotInfoPrefix() {
      if (exactBucketPath) {
        return OM_KEY_PREFIX + volumeName + OM_KEY_PREFIX + bucketName + OM_KEY_PREFIX;
      }
      return OM_KEY_PREFIX;
    }

    boolean isExactBucketPath() {
      return exactBucketPath;
    }

    String getVolumeName() {
      return volumeName;
    }

    String getBucketName() {
      return bucketName;
    }
  }

  private static final class BucketSnapshotCount {
    private final String volumeName;
    private final String bucketName;
    private long active;
    private long deleted;
    private long total;

    private BucketSnapshotCount(String volumeName, String bucketName) {
      this.volumeName = volumeName;
      this.bucketName = bucketName;
    }

    private void increment(SnapshotInfo.SnapshotStatus status) {
      if (status == SnapshotInfo.SnapshotStatus.SNAPSHOT_DELETED) {
        deleted++;
      } else if (status == SnapshotInfo.SnapshotStatus.SNAPSHOT_ACTIVE) {
        active++;
      }
      total++;
    }

    private SnapshotBucketCount toResponse() {
      return new SnapshotBucketCount(volumeName, bucketName, active, deleted, total);
    }
  }

  /**
   * Gets the lifecycle configuration information.
   * @param volumeName - Volume name.
   * @param bucketName - Bucket name.
   * @return OmLifecycleConfiguration or exception is thrown.
   * @throws IOException
   */
  @Override
  public OmLifecycleConfiguration getLifecycleConfiguration(String volumeName,
      String bucketName) throws IOException {
    Map<String, String> auditMap = buildAuditMap(volumeName);
    auditMap.put(OzoneConsts.BUCKET, bucketName);
    ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volumeName, bucketName));
    auditMap = buildAuditMap(resolvedBucket.realVolume());
    auditMap.put(OzoneConsts.BUCKET, resolvedBucket.realBucket());

    if (isAclEnabled) {
      omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.READ,
          resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
    }

    boolean auditSuccess = true;
    OMLockDetails omLockDetails = metadataManager.getLock().acquireReadLock(BUCKET_LOCK,
        resolvedBucket.realVolume(), resolvedBucket.realBucket());
    boolean lockAcquired = omLockDetails.isLockAcquired();
    try {
      return metadataManager.getLifecycleConfiguration(
          resolvedBucket.realVolume(), resolvedBucket.realBucket());
    } catch (Exception ex) {
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(
          OMAction.GET_LIFECYCLE_CONFIGURATION, auditMap, ex));
      throw ex;
    } finally {
      if (lockAcquired) {
        metadataManager.getLock().releaseReadLock(BUCKET_LOCK,
            resolvedBucket.realVolume(), resolvedBucket.realBucket());
      }
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(
            OMAction.GET_LIFECYCLE_CONFIGURATION, auditMap));
      }
    }
  }

  @Override
  public GetLifecycleServiceStatusResponse getLifecycleServiceStatus() {
    KeyLifecycleService keyLifecycleService = keyManager.getKeyLifecycleService();
    if (keyLifecycleService == null) {
      return GetLifecycleServiceStatusResponse.newBuilder()
          .setIsEnabled(keyLifecycleServiceConfig.isEnabled())
          .build();
    }
    return keyLifecycleService.status();
  }

  private Map<String, String> buildAuditMap(String volume) {
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    return auditMap;
  }

  public AuditLogger getAuditLogger() {
    return AUDIT;
  }

  public AuditLogger getSystemAuditLogger() {
    return SYSTEMAUDIT;
  }

  @Override
  public AuditMessage buildAuditMessageForSuccess(AuditAction op,
      Map<String, String> auditMap) {
    return omMetadataReader.buildAuditMessageForSuccess(op, auditMap);
  }

  @Override
  public AuditMessage buildAuditMessageForFailure(AuditAction op,
      Map<String, String> auditMap, Throwable throwable) {
    return omMetadataReader.buildAuditMessageForFailure(op,
        auditMap, throwable);
  }

  private void registerMXBean() {
    Map<String, String> jmxProperties = new HashMap<>();
    jmxProperties.put("component", "ServerRuntime");
    this.omInfoBeanName = HddsUtils.registerWithJmxProperties(
        "OzoneManager", "OzoneManagerInfo", jmxProperties, this);
  }

  private void unregisterMXBean() {
    if (this.omInfoBeanName != null) {
      MBeans.unregister(this.omInfoBeanName);
      this.omInfoBeanName = null;
    }
  }

  @Override
  public String getNamespace() {
    return omNodeDetails.getServiceId();
  }

  @Override
  public String getRpcPort() {
    return String.valueOf(omRpcAddress.getPort());
  }

  private static List<List<String>> getRatisRolesException(String exceptionString) {
    return Collections.singletonList(Collections.singletonList(exceptionString));
  }

  @Override
  public List<List<String>> getRatisRoles() {
    int port = omNodeDetails.getRatisPort();
    if (null == omRatisServer) {
      return getRatisRolesException("Server is shutting down");
    }

    String localLeaderStatus = omRatisServer.getLeaderStatus().name();
    String localNodeId = omNodeDetails.getNodeId();
    final RaftPeerId leaderId = omRatisServer.getLeaderId();
    if (leaderId == null) {
      LOG.error(NO_LEADER_ERROR_MESSAGE);
      return getRatisRolesException(NO_LEADER_ERROR_MESSAGE);
    }

    final List<ServiceInfo> serviceList;
    try {
      serviceList = getServiceList();
    } catch (IOException e) {
      LOG.error("Failed to getServiceList", e);
      return getRatisRolesException("IO-Exception Occurred, " + e.getMessage());
    }
    return OmUtils.format(serviceList, port, leaderId.toString(),
        localNodeId, localLeaderStatus);
  }

  @VisibleForTesting
  public OMHAMetrics getOmhaMetrics() {
    return omhaMetrics;
  }

  @Override
  public String getRatisLogDirectory() {
    return  OzoneManagerRatisUtils.getOMRatisDirectory(configuration);
  }

  @Override
  public String getRocksDbDirectory() {
    return String.valueOf(OMStorage.getOmDbDir(configuration));
  }

  @Override
  public String getHostname() {
    return omHostName;
  }

  @Override
  public String getRatisEvents() {
    return metrics != null ? metrics.getRatisEvents() : "";
  }

  @VisibleForTesting
  public OzoneManagerHttpServer getHttpServer() {
    return httpServer;
  }

  @Override
  public List<ServiceInfo> getServiceList() throws IOException {
    // When we implement multi-home this call has to be handled properly.
    List<ServiceInfo> services = new ArrayList<>();
    ServiceInfo.Builder omServiceInfoBuilder = ServiceInfo.newBuilder()
        .setNodeType(HddsProtos.NodeType.OM)
        .setHostname(omRpcAddress.getHostName())
        .setOmVersion(versionManager.getVersionForClient())
        .addServicePort(ServicePort.newBuilder()
            .setType(ServicePort.Type.RPC)
            .setValue(omRpcAddress.getPort())
            .build());
    Configuration hadoopConfig =
        LegacyHadoopConfigurationSource.asHadoopConfiguration(configuration);
    URI keyProviderUri = KMSUtil.getKeyProviderUri(
        hadoopConfig,
        CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH);
    String keyProviderUriStr =
        (keyProviderUri != null) ? keyProviderUri.toString() : null;
    omServiceInfoBuilder.setServerDefaults(
        new OzoneFsServerDefaults(keyProviderUriStr));
    if (httpServer != null
        && httpServer.getHttpAddress() != null) {
      omServiceInfoBuilder.addServicePort(ServicePort.newBuilder()
          .setType(ServicePort.Type.HTTP)
          .setValue(httpServer.getHttpAddress().getPort())
          .build());
    }
    if (httpServer != null
        && httpServer.getHttpsAddress() != null) {
      omServiceInfoBuilder.addServicePort(ServicePort.newBuilder()
          .setType(ServicePort.Type.HTTPS)
          .setValue(httpServer.getHttpsAddress().getPort())
          .build());
    }

    RaftPeerRole selfRole;
    RaftPeerId leaderId = null;
    if (omRatisServer == null) {
      selfRole = RaftPeerRole.LEADER;
    } else {
      leaderId = omRatisServer.getLeaderId();
      RaftPeerId selfPeerId = omRatisServer.getRaftPeerId();
      if (leaderId != null && leaderId.equals(selfPeerId)) {
        selfRole = RaftPeerRole.LEADER;
      } else if (omNodeDetails.isRatisListener()) {
        selfRole = RaftPeerRole.LISTENER;
      } else {
        selfRole = RaftPeerRole.FOLLOWER;
      }
    }
    OMRoleInfo omRole = OMRoleInfo.newBuilder()
        .setNodeId(getOMNodeId())
        .setServerRole(selfRole.name())
        .build();
    omServiceInfoBuilder.setOmRoleInfo(omRole);

    if (omRatisServer != null) {
      omServiceInfoBuilder.addServicePort(ServicePort.newBuilder()
          .setType(ServicePort.Type.RATIS)
          .setValue(omNodeDetails.getRatisPort())
          .build());
    }

    for (OMNodeDetails peerNode : peerNodesMap.values()) {
      ServiceInfo.Builder peerOmServiceInfoBuilder = ServiceInfo.newBuilder()
          .setNodeType(HddsProtos.NodeType.OM)
          .setHostname(peerNode.getHostName())
          // OM version is set through Ratis on finalization, so we can assume peers have the same version.
          .setOmVersion(versionManager.getVersionForClient())
          .addServicePort(ServicePort.newBuilder()
              .setType(ServicePort.Type.RPC)
              .setValue(peerNode.getRpcPort())
              .build());

      RaftPeerRole roleForPeer;
      if (leaderId != null && peerNode.getNodeId().equals(leaderId.toString())) {
        roleForPeer = RaftPeerRole.LEADER;
      } else if (peerNode.isRatisListener()) {
        roleForPeer = RaftPeerRole.LISTENER;
      } else {
        roleForPeer = RaftPeerRole.FOLLOWER;
      }
      OMRoleInfo peerOmRole = OMRoleInfo.newBuilder()
          .setNodeId(peerNode.getNodeId())
          .setServerRole(roleForPeer.name())
          .build();
      peerOmServiceInfoBuilder.setOmRoleInfo(peerOmRole);

      services.add(peerOmServiceInfoBuilder.build());
    }

    services.add(omServiceInfoBuilder.build());

    // For client we have to return SCM with container protocol port,
    // not block protocol. This is information is being not used by
    // RpcClient, but for compatibility leaving as it is and also making sure
    // that this works for SCM HA.
    Collection<InetSocketAddress> scmAddresses = getScmAddressForClients(
        configuration);

    for (InetSocketAddress scmAddr : scmAddresses) {
      ServiceInfo.Builder scmServiceInfoBuilder = ServiceInfo.newBuilder()
          .setNodeType(HddsProtos.NodeType.SCM)
          .setHostname(scmAddr.getHostName())
          .addServicePort(ServicePort.newBuilder()
              .setType(ServicePort.Type.RPC)
              .setValue(scmAddr.getPort()).build());
      services.add(scmServiceInfoBuilder.build());
    }
    metrics.incNumGetServiceLists();
    AUDIT.logReadSuccess(
        buildAuditMessageForSuccess(OMAction.GET_SERVICE_LIST,
            new LinkedHashMap<>()));
    return services;
  }

  @Override
  public ServiceInfoEx getServiceInfo() throws IOException {
    return serviceInfo.provide();
  }

  @Override
  public ListOpenFilesResult listOpenFiles(String path,
                                           int maxKeys,
                                           String contToken)
      throws IOException {

    metrics.incNumListOpenFiles();
    checkAdminUserPrivilege("list open files.");

    // Using final to make sure they are assigned once and only once in
    // every branch.
    final String dbOpenKeyPrefix, dbContTokenPrefix;
    final String volumeName, bucketName;
    final BucketLayout bucketLayout;

    // Process path prefix
    if (path == null || path.isEmpty() || path.equals(OM_KEY_PREFIX)) {
      // path is root
      dbOpenKeyPrefix = "";
      volumeName = "";
      bucketName = "";
      // default to FSO's OpenFileTable. TODO: client option to pass OBS/LEGACY?
      bucketLayout = BucketLayout.FILE_SYSTEM_OPTIMIZED;
    } else {
      // path is bucket or key prefix, break it down to volume, bucket, prefix
      StringTokenizer tokenizer = new StringTokenizer(path, OM_KEY_PREFIX);
      // Validate path to avoid NoSuchElementException
      if (tokenizer.countTokens() < 2) {
        metrics.incNumListOpenFilesFails();
        throw new OMException("Invalid path: " + path + ". " +
            "Only root level or bucket level path is supported at this time",
            INVALID_PATH);
      }

      volumeName = tokenizer.nextToken();
      bucketName = tokenizer.nextToken();

      OmBucketInfo bucketInfo;
      try {
        // as expected, getBucketInfo throws if volume or bucket does not exist
        bucketInfo = getBucketInfo(volumeName, bucketName);
      } catch (OMException ex) {
        metrics.incNumListOpenFilesFails();
        throw ex;
      } catch (IOException ex) {
        // Wrap IOException in OMException
        metrics.incNumListOpenFilesFails();
        throw new OMException(ex.getMessage(), NOT_SUPPORTED_OPERATION);
      }

      final String keyPrefix;
      if (tokenizer.hasMoreTokens()) {
        // Collect the rest but trim the leading "/"
        keyPrefix = tokenizer.nextToken("").substring(1);
      } else {
        keyPrefix = "";
      }

      // Determine dbKey prefix based on the bucket type
      bucketLayout = bucketInfo.getBucketLayout();
      switch (bucketLayout) {
      case FILE_SYSTEM_OPTIMIZED:
        dbOpenKeyPrefix = metadataManager.getOzoneKeyFSO(
            volumeName, bucketName, keyPrefix);
        break;
      case OBJECT_STORE:
      case LEGACY:
        dbOpenKeyPrefix = metadataManager.getOzoneKey(
            volumeName, bucketName, keyPrefix);
        break;
      default:
        metrics.incNumListOpenFilesFails();
        throw new OMException("Unsupported bucket layout: " +
            bucketInfo.getBucketLayout(), NOT_SUPPORTED_OPERATION);
      }
    }

    // Process cont. token
    if (contToken == null || contToken.isEmpty()) {
      // if a continuation token is not specified
      dbContTokenPrefix = dbOpenKeyPrefix;
    } else {
      dbContTokenPrefix = contToken;
    }

    // arg processing done. call inner impl (table iteration)
    return metadataManager.listOpenFiles(
        bucketLayout, maxKeys, dbOpenKeyPrefix,
        !StringUtils.isEmpty(contToken), dbContTokenPrefix);
  }

  @Override
  public void transferLeadership(String newLeaderId)
      throws IOException {
    checkAdminUserPrivilege("transfer raft leadership.");
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put("newLeaderId", newLeaderId);
    try {
      final RaftServer.Division division = omRatisServer.getServerDivision();
      final RaftPeerId curLeader = omRatisServer.getLeaderId();
      final RaftPeerId targetPeerId;
      if (newLeaderId.isEmpty()) {
        targetPeerId = division.getGroup().getPeers().stream()
            .map(RaftPeer::getId)
            .filter(id -> !id.equals(curLeader))
            .findFirst()
            .orElseThrow(() -> new IOException("Cannot find a new leader to transfer leadership."));
      } else {
        targetPeerId = RaftPeerId.valueOf(newLeaderId);
      }

      if (targetPeerId.equals(curLeader)) {
        LOG.info("Target {} is already the leader. Skipping leadership transfer.", targetPeerId);
        return;
      }

      final GrpcTlsConfig tlsConfig =
          OzoneManagerRatisUtils.createServerTlsConfig(secConfig, certClient);

      RatisHelper.transferRatisLeadership(configuration, division.getGroup(),
          targetPeerId, tlsConfig);
    } catch (IOException ex) {
      auditSuccess = false;
      AUDIT.logReadFailure(
          buildAuditMessageForFailure(OMAction.TRANSFER_LEADERSHIP,
              auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(
            buildAuditMessageForSuccess(OMAction.TRANSFER_LEADERSHIP,
                auditMap));
      }
    }
  }

  @Override
  public boolean triggerRangerBGSync(boolean noWait) throws IOException {

    // OM should be leader and ready.
    // This check should always pass if called from a client since there
    // is a leader check somewhere before entering this method.
    if (!isLeaderReady()) {
      // And even if we could allow followers to trigger sync, checkLeader()
      // calls inside the sync would quit the sync anyway.
      throw new OMException("OM is not leader or not ready", INVALID_REQUEST);
    }

    final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
    // Check Ozone admin privilege
    if (isAdminAuthorizationEnabled() && !isAdmin(ugi)) {
      throw new OMException("Only Ozone admins are allowed to trigger "
          + "Ranger background sync manually", PERMISSION_DENIED);
    }

    // Check if MT manager is inited
    final OMMultiTenantManager mtManager = getMultiTenantManager();
    if (mtManager == null) {
      throw new OMException("S3 Multi-Tenancy is not enabled",
          FEATURE_NOT_ENABLED);
    }

    // Check if Ranger BG sync task is inited
    final OMRangerBGSyncService bgSync = mtManager.getOMRangerBGSyncService();
    if (bgSync == null) {
      throw new OMException("Ranger background sync service is not initialized",
          FEATURE_NOT_ENABLED);
    }

    // Trigger Ranger BG Sync
    if (noWait) {
      final Thread t = new Thread(bgSync::triggerRangerSyncOnce,
          threadPrefix + "RangerSync");
      t.start();
      LOG.info("User '{}' manually triggered Multi-Tenancy Ranger Sync "
          + "in a new thread, tid={}", ugi, t.getId());
      return true;
    } else {
      LOG.info("User '{}' manually triggered Multi-Tenancy Ranger Sync", ugi);
      // Block in the handler thread
      return bgSync.triggerRangerSyncOnce();
    }
  }

  public boolean triggerSnapshotDefrag(boolean noWait) throws IOException {

    // Note: Any OM (leader or follower) can run snapshot defrag

    final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
    // Check Ozone admin privilege
    if (isAdminAuthorizationEnabled() && !isAdmin(ugi)) {
      throw new OMException("Only Ozone admins are allowed to trigger "
          + "snapshot defragmentation manually", PERMISSION_DENIED);
    }

    // Get the SnapshotDefragService from KeyManager
    final SnapshotDefragService defragService = keyManager.getSnapshotDefragService();
    if (defragService == null) {
      throw new OMException("Snapshot defragmentation service is not initialized",
          FEATURE_NOT_ENABLED);
    }

    // Trigger Snapshot Defragmentation
    if (noWait) {
      final Thread t = new Thread(() -> {
        try {
          defragService.triggerSnapshotDefragOnce();
        } catch (Exception e) {
          LOG.error("Error during snapshot defragmentation", e);
        }
      }, threadPrefix + "SnapshotDefragTrigger-" + System.currentTimeMillis());
      t.start();
      LOG.info("User '{}' manually triggered Snapshot Defragmentation without waiting"
          + " in a new thread, tid = {}", ugi, t.getId());
      return true;
    } else {
      LOG.info("User '{}' manually triggered Snapshot Defragmentation and is waiting", ugi);
      return defragService.triggerSnapshotDefragOnce();
    }
  }

  @Override
  public StatusAndMessages finalizeUpgrade(String unusedUpgradeClientId) {
    // Server-side stub; the real implementation is handled via the Ratis request path through
    // OMStartFinalizeUpgradeRequestLegacy
    throw new UnsupportedOperationException();
  }

  @Override
  public void finalizeUpgrade() throws IOException {
    versionManager.finalizeUpgrade();
  }

  @Override
  public void forceFinalizeUpgrade() throws IOException {
    // Server-side stub; the real implementation is handled via the Ratis request path through
    // OMStartFinalizeUpgradeRequest
    throw new UnsupportedOperationException();
  }

  @Override
  public QueryUpgradeStatusResponse queryUpgradeStatus() throws IOException {
    checkAdminUserPrivilege("query upgrade status.");
    HddsProtos.UpgradeStatus scmStatus;
    try {
      scmStatus = scmClient.getBlockClient().queryUpgradeStatus();
    } catch (SCMException e) {
      // SCM refuses the query while in safe mode
      if (e.getResult() == SCMException.ResultCodes.SAFE_MODE_EXCEPTION) {
        throw new OMException(e.getMessage(), e, NOT_SUPPORTED_OPERATION);
      }
      throw e;
    }

    HddsProtos.FinalizationStatus omFinalizationStatus;
    if (!versionManager.needsFinalization()) {
      omFinalizationStatus = HddsProtos.FinalizationStatus.FINALIZED;
    } else if (metadataManager.getMetaTable().get(FINALIZATION_IN_PROGRESS_KEY) != null) {
      omFinalizationStatus = HddsProtos.FinalizationStatus.IN_PROGRESS;
    } else {
      omFinalizationStatus = HddsProtos.FinalizationStatus.UNFINALIZED;
    }
    HddsProtos.FinalizationStatus hddsFinalizationStatus = scmStatus.getHddsFinalizationStatus();

    HddsProtos.FinalizationStatus clusterFinalizationStatus;
    if (omFinalizationStatus == HddsProtos.FinalizationStatus.FINALIZED
        && hddsFinalizationStatus == HddsProtos.FinalizationStatus.FINALIZED) {
      clusterFinalizationStatus = HddsProtos.FinalizationStatus.FINALIZED;
    } else if (omFinalizationStatus == HddsProtos.FinalizationStatus.UNFINALIZED
        && hddsFinalizationStatus == HddsProtos.FinalizationStatus.UNFINALIZED) {
      clusterFinalizationStatus = HddsProtos.FinalizationStatus.UNFINALIZED;
    } else {
      clusterFinalizationStatus = HddsProtos.FinalizationStatus.IN_PROGRESS;
    }

    return QueryUpgradeStatusResponse.newBuilder()
        .setOmFinalizationStatus(omFinalizationStatus)
        .setHddsStatus(scmStatus)
        .setOmApparentVersion(versionManager.getApparentVersion().serialize())
        .setClusterFinalizationStatus(clusterFinalizationStatus)
        .build();
  }

  @Override
  public StatusAndMessages queryUpgradeFinalizationProgress(
      String unusedUpgradeClientId, boolean unusedTakeover, boolean unusedReadonly)
      throws IOException {
    if (versionManager.needsFinalization()) {
      return FINALIZATION_REQUIRED_MSG;
    } else {
      return FINALIZATION_DONE_MSG;
    }
  }

  /**
   * List tenants.
   */
  @Override
  public TenantStateList listTenant() throws IOException {

    metrics.incNumTenantLists();

    final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
    if (isAdminAuthorizationEnabled() && !isAdmin(ugi)) {
      final OMException omEx = new OMException(
          "Only Ozone admins are allowed to list tenants.", PERMISSION_DENIED);
      AUDIT.logReadFailure(buildAuditMessageForFailure(
          OMAction.LIST_TENANT, new LinkedHashMap<>(), omEx));
      throw omEx;
    }

    final Table<String, OmDBTenantState> tenantStateTable =
        metadataManager.getTenantStateTable();

    // Won't iterate cache here, mainly because we can't acquire a read lock
    // for cache iteration: no tenant is specified, hence no volume name to
    // acquire VOLUME_LOCK on. There could be a few millis delay before entries
    // are flushed to the table. This should be acceptable for a list tenant
    // request.

    try (TableIterator<String, Table.KeyValue<String, OmDBTenantState>>
        iterator = tenantStateTable.iterator()) {

      final List<TenantState> tenantStateList = new ArrayList<>();

      // Iterate table
      while (iterator.hasNext()) {
        final Table.KeyValue<String, OmDBTenantState> dbEntry = iterator.next();
        final String tenantId = dbEntry.getKey();
        final OmDBTenantState omDBTenantState = dbEntry.getValue();
        assert (tenantId.equals(omDBTenantState.getTenantId()));
        tenantStateList.add(TenantState.newBuilder()
            .setTenantId(omDBTenantState.getTenantId())
            .setBucketNamespaceName(omDBTenantState.getBucketNamespaceName())
            .setUserRoleName(omDBTenantState.getUserRoleName())
            .setAdminRoleName(omDBTenantState.getAdminRoleName())
            .setBucketNamespacePolicyName(
                omDBTenantState.getBucketNamespacePolicyName())
            .setBucketPolicyName(omDBTenantState.getBucketPolicyName())
            .build());
      }

      AUDIT.logReadSuccess(buildAuditMessageForSuccess(
          OMAction.LIST_TENANT, new LinkedHashMap<>()));

      return new TenantStateList(tenantStateList);
    }
  }

  /**
   * Tenant get user info.
   */
  @Override
  public TenantUserInfoValue tenantGetUserInfo(String userPrincipal)
      throws IOException {

    metrics.incNumTenantGetUserInfos();

    if (StringUtils.isEmpty(userPrincipal)) {
      return null;
    }

    final List<ExtendedUserAccessIdInfo> accessIdInfoList = new ArrayList<>();

    // Won't iterate cache here for a similar reason as in OM#listTenant
    //  tenantGetUserInfo lists all accessIds assigned to a user across
    //  multiple tenants.

    // Retrieve the list of accessIds associated to this user principal
    final OmDBUserPrincipalInfo kerberosPrincipalInfo =
        metadataManager.getPrincipalToAccessIdsTable().get(userPrincipal);
    if (kerberosPrincipalInfo == null) {
      return null;
    }
    final Set<String> accessIds = kerberosPrincipalInfo.getAccessIds();

    final Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put("userPrincipal", userPrincipal);

    accessIds.forEach(accessId -> {
      try {
        final OmDBAccessIdInfo accessIdInfo =
            metadataManager.getTenantAccessIdTable().get(accessId);
        if (accessIdInfo == null) {
          // As we are not acquiring a lock, the accessId entry might have been
          //  removed from the TenantAccessIdTable already.
          //  Log a warning (shouldn't happen very often) and move on.
          LOG.warn("Expected accessId '{}' not found in TenantAccessIdTable. "
                  + "Might have been removed already.", accessId);
          return;
        }
        assert (accessIdInfo.getUserPrincipal().equals(userPrincipal));
        accessIdInfoList.add(ExtendedUserAccessIdInfo.newBuilder()
            .setUserPrincipal(userPrincipal)
            .setAccessId(accessId)
            .setTenantId(accessIdInfo.getTenantId())
            .setIsAdmin(accessIdInfo.getIsAdmin())
            .setIsDelegatedAdmin(accessIdInfo.getIsDelegatedAdmin())
            .build());
      } catch (IOException e) {
        LOG.error("Potential DB issue. Failed to retrieve OmDBAccessIdInfo "
            + "for accessId '{}' in TenantAccessIdTable.", accessId);
        // Audit
        auditMap.put("accessId", accessId);
        AUDIT.logWriteFailure(buildAuditMessageForFailure(
            OMAction.TENANT_GET_USER_INFO, auditMap, e));
        auditMap.remove("accessId");
      }
    });

    AUDIT.logReadSuccess(buildAuditMessageForSuccess(
        OMAction.TENANT_GET_USER_INFO, auditMap));

    return new TenantUserInfoValue(accessIdInfoList);
  }

  @Override
  public TenantUserList listUsersInTenant(String tenantId, String prefix)
      throws IOException {

    metrics.incNumTenantUserLists();

    if (StringUtils.isEmpty(tenantId)) {
      return null;
    }

    multiTenantManager.checkTenantExistence(tenantId);

    final String volumeName = multiTenantManager.getTenantVolumeName(tenantId);
    final Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.TENANT, tenantId);
    auditMap.put(OzoneConsts.VOLUME, volumeName);
    auditMap.put(OzoneConsts.USER_PREFIX, prefix);

    OMLockDetails omLockDetails =
        metadataManager.getLock().acquireReadLock(VOLUME_LOCK, volumeName);
    boolean lockAcquired = omLockDetails.isLockAcquired();
    try {
      final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
      if (!multiTenantManager.isTenantAdmin(ugi, tenantId, false)) {
        throw new OMException("Only tenant and ozone admins can access this " +
            "API. '" + ugi.getShortUserName() + "' is not an admin.",
            PERMISSION_DENIED);
      }
      final TenantUserList userList =
          multiTenantManager.listUsersInTenant(tenantId, prefix);
      AUDIT.logReadSuccess(buildAuditMessageForSuccess(
          OMAction.TENANT_LIST_USER, auditMap));
      return userList;
    } catch (IOException ex) {
      AUDIT.logReadFailure(buildAuditMessageForFailure(
          OMAction.TENANT_LIST_USER, auditMap, ex));
      throw ex;
    } finally {
      if (lockAcquired) {
        metadataManager.getLock().releaseReadLock(VOLUME_LOCK, volumeName);
      }
    }
  }

  @Override
  public S3VolumeContext getS3VolumeContext() throws IOException {
    return getS3VolumeContext(false);
  }

  S3VolumeContext getS3VolumeContext(boolean skipChecks) throws IOException {
    long start = Time.monotonicNowNanos();
    // Unless the OM request contains S3 authentication info with an access
    // ID that corresponds to a tenant volume, the request will be directed
    // to the default S3 volume.
    String s3Volume = HddsClientUtils.getDefaultS3VolumeName(configuration);
    S3Authentication s3Auth = getS3Auth();
    final String userPrincipal;

    if (s3Auth == null) {
      // This is the default user principal if request does not have S3Auth set
      userPrincipal = Server.getRemoteUser().getShortUserName();

      if (LOG.isDebugEnabled()) {
        // An old S3 gateway talking to a new OM may not attach the auth info.
        // This old version of s3g will also not have a client that supports
        // multi-tenancy, so we can direct requests to the default S3 volume.
        LOG.debug("S3 authentication was not attached to the OM request. " +
                "Directing requests to the default S3 volume {}.",
            s3Volume);
      }
    } else {
      // If this S3 request is authenticated with an STS session token, map
      // the request to the *original* long-lived access ID so that the
      // temporary credentials inherit that user's ACLs. Otherwise, fall back
      // to the accessId included directly in the S3Authentication.
      final String accessId = getS3AuthEffectiveAccessId();

      // If S3 Multi-Tenancy is not enabled, all S3 requests will be redirected
      // to the default s3v for compatibility
      final Optional<String> optionalTenantId = isS3MultiTenancyEnabled() ?
          multiTenantManager.getTenantForAccessID(accessId) : Optional.empty();

      if (!optionalTenantId.isPresent()) {
        final UserGroupInformation s3gUGI =
            UserGroupInformation.createRemoteUser(accessId);
        // When the accessId belongs to the default s3v (i.e. when the accessId
        // key pair is generated using the regular `ozone s3 getsecret`), the
        // user principal returned here should simply be the accessId's short
        // user name (processed by the auth_to_local rule)
        userPrincipal = s3gUGI.getShortUserName();

        if (LOG.isDebugEnabled()) {
          LOG.debug("No tenant found for access ID {}. Directing "
              + "requests to default s3 volume {}.", accessId, s3Volume);
        }
      } else {
        // S3 Multi-Tenancy is enabled, and the accessId is assigned to a tenant

        final String tenantId = optionalTenantId.get();

        OmDBTenantState tenantState =
            metadataManager.getTenantStateTable().get(tenantId);
        if (tenantState != null) {
          s3Volume = tenantState.getBucketNamespaceName();
        } else {
          String message = "Unable to find tenant '" + tenantId
              + "' details for access ID " + accessId
              + ". The tenant might have been removed during this operation, "
              + "or the OM DB is inconsistent";
          LOG.warn(message);
          throw new OMException(message, ResultCodes.TENANT_NOT_FOUND);
        }
        if (LOG.isDebugEnabled()) {
          LOG.debug("Get S3 volume request for access ID {} belonging to " +
                  "tenant {} is directed to the volume {}.", accessId, tenantId,
              s3Volume);
        }

        OMLockDetails omLockDetails = getMetadataManager().getLock()
            .acquireReadLock(VOLUME_LOCK, s3Volume);
        boolean acquiredVolumeLock = omLockDetails.isLockAcquired();

        try {
          // Inject user name to the response to be used for KMS on the client
          userPrincipal = OzoneAclUtils.accessIdToUserPrincipal(accessId);
        } finally {
          if (acquiredVolumeLock) {
            getMetadataManager().getLock().releaseReadLock(
                VOLUME_LOCK, s3Volume);
          }
        }
      }
    }


    final OmVolumeArgs volumeInfo;
    if (skipChecks) {
      // for internal usages, skip acl checks and metrics.
      volumeInfo = volumeManager.getVolumeInfo(s3Volume);
    } else {
      // for external usages, getVolumeInfo() performs acl checks
      // and metric updates.
      volumeInfo = getVolumeInfo(s3Volume);
    }

    final S3VolumeContext.Builder s3VolumeContext = S3VolumeContext.newBuilder()
        .setOmVolumeArgs(volumeInfo)
        .setUserPrincipal(userPrincipal);
    perfMetrics.addS3VolumeContextLatencyNs(Time.monotonicNowNanos() - start);
    return s3VolumeContext.build();
  }

  @Override
  public OmMultipartUploadListParts listParts(final String volumeName,
      final String bucketName, String keyName, String uploadID,
      int partNumberMarker, int maxParts)  throws IOException {
    return listParts(volumeName, bucketName, keyName, uploadID, partNumberMarker, maxParts, false);
  }

  public OmMultipartUploadListParts listParts(String volumeName, String bucketName, String keyName, String uploadID,
      int partNumberMarker, int maxParts, boolean assumeS3Context) throws IOException {
    String resolvedVolumeName = assumeS3Context ? getS3VolumeContext(true).getOmVolumeArgs().getVolume() : volumeName;
    final ResolvedBucket bucket = resolveBucketLink(new VolumeBucket(resolvedVolumeName, bucketName));
    final String realVolumeName = bucket.realVolume();
    final String realBucketName = bucket.realBucket();

    final Map<String, String> auditMap = bucket.audit();
    try {
      auditMap.put(OzoneConsts.KEY, keyName);
      auditMap.put(OzoneConsts.UPLOAD_ID, uploadID);
      auditMap.put(OzoneConsts.PART_NUMBER_MARKER,
          Integer.toString(partNumberMarker));
      auditMap.put(OzoneConsts.MAX_PARTS, Integer.toString(maxParts));
      OMMultipartUploadUtils.validateUploadId(uploadID);

      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(
            ResourceType.BUCKET, StoreType.OZONE, ACLType.READ, realVolumeName, realBucketName, null);
        omMetadataReader.checkAcls(
            ResourceType.KEY, StoreType.OZONE, ACLType.READ, realVolumeName, realBucketName, keyName);
      }

      metrics.incNumListMultipartUploadParts();
      final OmMultipartUploadListParts omMultipartUploadListParts = keyManager.listParts(
          realVolumeName, realBucketName, keyName, uploadID, partNumberMarker, maxParts);
      AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction
          .LIST_MULTIPART_UPLOAD_PARTS, auditMap));
      return omMultipartUploadListParts;
    } catch (Exception ex) {
      metrics.incNumListMultipartUploadPartFails();
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction
          .LIST_MULTIPART_UPLOAD_PARTS, auditMap, ex));
      throw ex;
    }
  }

  @Override
  public OmMultipartUploadList listMultipartUploads(String volumeName,
      String bucketName,
      String prefix, String keyMarker, String uploadIdMarker, int maxUploads, boolean withPagination)
      throws IOException {
    return listMultipartUploads(volumeName, bucketName, prefix, keyMarker, uploadIdMarker, maxUploads,
        withPagination, false);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public OmMultipartUploadList listMultipartUploads(String volumeName, String bucketName, String prefix,
      String keyMarker, String uploadIdMarker, int maxUploads, boolean withPagination, boolean assumeS3Context)
      throws IOException {
    String resolvedVolumeName = assumeS3Context ? getS3VolumeContext(true).getOmVolumeArgs().getVolume() : volumeName;
    final ResolvedBucket bucket = resolveBucketLink(new VolumeBucket(resolvedVolumeName, bucketName));
    final String realVolumeName = bucket.realVolume();
    final String realBucketName = bucket.realBucket();

    final Map<String, String> auditMap = bucket.audit();
    auditMap.put(OzoneConsts.PREFIX, prefix);

    try {
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(
            ResourceType.BUCKET, StoreType.OZONE, ACLType.READ, realVolumeName, realBucketName, null);
        omMetadataReader.checkAcls(
            ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST, realVolumeName, realBucketName, null);
      }

      metrics.incNumListMultipartUploads();
      final OmMultipartUploadList omMultipartUploadList = keyManager.listMultipartUploads(
          realVolumeName, realBucketName, prefix, keyMarker, uploadIdMarker, maxUploads, withPagination);
      AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_MULTIPART_UPLOADS, auditMap));
      return omMultipartUploadList;

    } catch (IOException ex) {
      metrics.incNumListMultipartUploadFails();
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_MULTIPART_UPLOADS, auditMap, ex));
      throw ex;
    }

  }

  /**
   * {@inheritDoc}
   */
  @Override
  public OzoneFileStatus getFileStatus(OmKeyArgs args) throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
        getReader(args)) {
      return rcReader.get().getFileStatus(args);
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public OmKeyInfo lookupFile(OmKeyArgs args) throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
        getReader(args)) {
      return rcReader.get().lookupFile(args);
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public List<OzoneFileStatus> listStatus(OmKeyArgs args, boolean recursive,
                                          String startKey, long numEntries)
          throws IOException {
    return listStatus(args, recursive, startKey, numEntries, false);
  }

  @Override
  public List<OzoneFileStatus> listStatus(OmKeyArgs args, boolean recursive,
      String startKey, long numEntries, boolean allowPartialPrefixes)
      throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
        getReader(args)) {
      return rcReader.get().listStatus(
          args, recursive, startKey, numEntries, allowPartialPrefixes);
    }
  }

  @Override
  public List<OzoneFileStatusLight> listStatusLight(OmKeyArgs args,
      boolean recursive, String startKey, long numEntries,
      boolean allowPartialPrefixes) throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
             getReader(args)) {
      return rcReader.get().listStatusLight(
          args, recursive, startKey, numEntries, allowPartialPrefixes);
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public List<OzoneAcl> getAcl(OzoneObj obj) throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
        getReader(obj)) {
      return rcReader.get().getAcl(obj);
    }
  }

  /**
   * Download and install latest checkpoint from leader OM.
   *
   * @param leaderId peerNodeID of the leader OM
   * @return If checkpoint is installed successfully, return the
   *         corresponding termIndex. Otherwise, return null.
   * @throws IOException if download or cleanup fails
   */
  public synchronized TermIndex installSnapshotFromLeader(String leaderId) throws IOException {
    if (!isRunningOrBootstrapping() || testInstallSnapshot) {
      LOG.warn("OzoneManager is not in running state nor bootstrapping, state {}. "
          + "Abort install snapshot from Leader.", omState);
      return null;
    }

    if (omRatisSnapshotProvider == null) {
      LOG.error("OM Snapshot Provider is not configured as there are no peer " +
          "nodes.");
      return null;
    }

    DBCheckpoint omDBCheckpoint = null;
    try {
      omDBCheckpoint = omRatisSnapshotProvider.
          downloadDBSnapshotFromLeader(leaderId);
    } catch (IOException ex) {
      if (OmRatisSnapshotProvider.isDiskFullOrQuotaIOException(ex)) {
        LOG.error(
            "Failed to download snapshot from leader {}: local disk appears full or over quota "
                + "on the OM ratis snapshot volume (see previous ERROR for path/usable space). "
                + "Free disk or adjust {}, {}, or {} before bootstrap can succeed.",
            leaderId,
            OZONE_OM_BOOTSTRAP_MIN_SPACE_KEY,
            OZONE_OM_BOOTSTRAP_CHECKPOINT_HEADROOM_RATIO_KEY,
            OZONE_OM_CHECKPOINT_ESTIMATED_SST_BYTES_HEADER);
      } else {
        LOG.error("Failed to download snapshot from Leader {}.", leaderId, ex);
      }
      cleanupCheckpoint(omDBCheckpoint);
      return null;
    }

    TermIndex termIndex = null;
    try {
      Path checkpointLocation = omDBCheckpoint.getCheckpointLocation();
      if (checkpointLocation == null) {
        throw new IOException("Cannot install checkpoint from leader " + leaderId + ": checkpointLocation is null");
      }
      // The follower refuses appendEntries while this install is in progress, so its commit index is fixed.
      // Apply up to it before installCheckpoint pauses the state machine, so that no committed entry is rejected.
      long committedIndex = omRatisServer.getServerDivision().getRaftLog().getLastCommittedIndex();
      omRatisServer.getOmStateMachine().awaitApplied(committedIndex);
      termIndex = installCheckpoint(leaderId, checkpointLocation);
    } catch (Exception ex) {
      LOG.error("Failed to install snapshot from Leader OM.", ex);
      throw new IOException("Failed to install snapshot from Leader " + leaderId, ex);
    } finally {
      cleanupCheckpoint(omDBCheckpoint);
    }
    return termIndex;
  }

  private boolean isRunningOrBootstrapping() {
    return omState == State.RUNNING || omState == State.BOOTSTRAPPING;
  }

  private void cleanupCheckpoint(DBCheckpoint omDBCheckpoint) throws IOException {
    if (omDBCheckpoint != null) {
      try {
        omDBCheckpoint.cleanupCheckpoint();
      } catch (IOException e) {
        LOG.error("Failed to cleanup checkpoint at {}",
            omDBCheckpoint.getCheckpointLocation(), e);
      }
    } else {
      // Download failed; clean up any partial content in candidate dir
      File candidateDir = omRatisSnapshotProvider.getCandidateDir();
      if (candidateDir.exists()) {
        try {
          org.apache.commons.io.FileUtils.deleteDirectory(candidateDir);
        } catch (IOException ioe) {
          LOG.error("Failed to delete candidate dir: {}", candidateDir, ioe);
          throw new IOException("Failed to cleanup candidate dir after download failure", ioe);
        }
      }
    }
  }

  /**
   * Install checkpoint obtained from leader using the dbCheckpoint endpoint.
   * The unpacked directory after installing hardlinks would comprise of
   * both active OM DB dir and the db.snapshots directory.
   * If the checkpoint snapshot index is greater than
   * OM's last applied transaction index, then re-initialize the OM
   * state via this checkpoint. Before re-initializing OM state, the OM Ratis
   * server should be stopped so that no new transactions can be applied
   */
  TermIndex installCheckpoint(String leaderId, Path checkpointLocation)
      throws Exception {
    Path omDbPath = Paths.get(checkpointLocation.toString(), OM_DB_NAME);
    TransactionInfo checkpointTrxnInfo = OzoneManagerRatisUtils
        .getTrxnInfoFromCheckpoint(configuration, omDbPath);
    LOG.info("Installing checkpoint with OMTransactionInfo {}",
        checkpointTrxnInfo);
    return installCheckpoint(leaderId, checkpointLocation, checkpointTrxnInfo);
  }

  TermIndex installCheckpoint(String leaderId, Path checkpointLocation,
      TransactionInfo checkpointTrxnInfo) throws Exception {
    long startTime = Time.monotonicNow();
    File oldDBLocation = metadataManager.getStore().getDbLocation();
    Path omDbPath = Paths.get(checkpointLocation.toString(), OM_DB_NAME);
    IOException installFailure = null;
    try {
      // Stop Background services
      keyManager.stop();
      stopSecretManager();
      stopTrashEmptier();
      omSnapshotManager.invalidateCache();
      // Pause the State Machine. It flushes the transactions already applied and rejects new ones until unpause.
      omRatisServer.getOmStateMachine().pause();
    } catch (Exception e) {
      // Stop the checkpoint install process and restart the services.
      keyManager.start(configuration);
      startSecretManagerIfNecessary();
      startTrashEmptier(configuration);
      throw new IOException("Failed to install checkpoint " + checkpointTrxnInfo + ": Cannot stop/pause services.", e);
    }
    File dbBackup = null;
    TermIndex termIndex = omRatisServer.getLastAppliedTermIndex();
    long term = termIndex.getTerm();
    long lastAppliedIndex = termIndex.getIndex();
    // Check if current applied log index is smaller than the downloaded
    // checkpoint transaction index. If yes, proceed by stopping the ratis
    // server so that the OM state can be re-initialized. If no then do not
    // proceed with installSnapshot.
    boolean canProceed = OzoneManagerRatisUtils.verifyTransactionInfo(
        checkpointTrxnInfo, lastAppliedIndex, leaderId, omDbPath);

    boolean oldOmMetadataManagerStopped = false;
    boolean newMetadataManagerStarted = false;
    boolean omRpcServerStopped = false;
    long time = Time.monotonicNow();
    if (canProceed) {
      // Stop RPC server before stop metadataManager
      omRpcServer.stop();
      isOmRpcServerRunning = false;
      omRpcServerStopped = true;
      LOG.info("RPC server is stopped. Spend {} ms.", Time.monotonicNow() - time);
      try {
        // Stop old metadataManager before replacing DB Dir
        time = Time.monotonicNow();
        metadataManager.stop();
        oldOmMetadataManagerStopped = true;
        LOG.info("metadataManager is stopped. Spend {} ms.", Time.monotonicNow() - time);
      } catch (Exception e) {
        String errorMsg = "Failed to stop metadataManager. Cannot proceed " +
            "with installing the new checkpoint.";
        LOG.error(errorMsg);
        exitManager.exitSystem(1, errorMsg, e, LOG);
      }
      try {
        time = Time.monotonicNow();
        dbBackup = replaceOMDBWithCheckpoint(lastAppliedIndex, oldDBLocation, checkpointLocation);
        term = checkpointTrxnInfo.getTerm();
        lastAppliedIndex = checkpointTrxnInfo.getTransactionIndex();
        LOG.info("Replaced DB with checkpoint from OM: {}, term: {}, " +
            "index: {}, time: {} ms", leaderId, term, lastAppliedIndex,
            Time.monotonicNow() - time);
      } catch (Exception e) {
        LOG.error("Failed to install Snapshot from {} as OM failed to replace" +
            " DB with downloaded checkpoint. Reloading old OM state.",
            leaderId, e);
        installFailure = new IOException("Failed to install checkpoint " + checkpointTrxnInfo
            + ": Cannot replace DB.", e);
      }
    } else {
      LOG.warn("Cannot proceed with InstallSnapshot as OM is at TermIndex {} " +
          "and checkpoint has lower TermIndex {}. Reloading old state of OM.",
          termIndex, checkpointTrxnInfo.getTermIndex());
    }

    if (oldOmMetadataManagerStopped) {
      // Close snapDiff's rocksDB instance only if metadataManager gets closed.
      omSnapshotManager.close();
    }

    // Keeping the old DB returns null below, so Ratis does not reload the state machine.
    boolean oldDbKept = lastAppliedIndex != checkpointTrxnInfo.getTransactionIndex();
    // Reload the OM DB store with the new checkpoint.
    // Restart (unpause) the state machine and update its last applied index
    // to the installed checkpoint's snapshot index.
    try {
      if (oldOmMetadataManagerStopped) {
        time = Time.monotonicNow();
        reloadOMState();
        // Ratis may read this field through getLatestSnapshot() when decideVote()
        // obtains the last entry. Publish the position used to unpause. After a failed
        // DB replacement, these values still identify the restored pre-install state.
        setTransactionInfo(TransactionInfo.valueOf(term, lastAppliedIndex));
        omRatisServer.getOmStateMachine().unpause(lastAppliedIndex, term, oldDbKept);
        newMetadataManagerStarted = true;
        LOG.info("Reloaded OM state with Term: {} and Index: {}. Spend {} ms",
            term, lastAppliedIndex, Time.monotonicNow() - time);
      } else {
        // OM DB is not stopped. Start the services.
        keyManager.start(configuration);
        startSecretManagerIfNecessary();
        startTrashEmptier(configuration);
        omRatisServer.getOmStateMachine().unpause(lastAppliedIndex, term, oldDbKept);
        LOG.info("OM DB is not stopped. Started services with Term: {} and " +
            "Index: {}", term, lastAppliedIndex);
      }
    } catch (Exception ex) {
      String errorMsg = "Failed to reload OM state and instantiate services.";
      exitManager.exitSystem(1, errorMsg, ex, LOG);
    }

    if (omRpcServerStopped && newMetadataManagerStarted) {
      // Start the RPC server. RPC server start requires metadataManager
      try {
        time = Time.monotonicNow();
        omRpcServer = getRpcServer(configuration);
        omRpcServer.start();
        isOmRpcServerRunning = true;
        LOG.info("RPC server is re-started. Spend {} ms.", Time.monotonicNow() - time);
      } catch (Exception e) {
        String errorMsg = "Failed to start RPC Server.";
        exitManager.exitSystem(1, errorMsg, e, LOG);
      }
    }
    buildDBCheckpointInstallAuditLog(leaderId, term, lastAppliedIndex);

    // Delete the backup DB
    try {
      if (dbBackup != null) {
        FileUtils.deleteFully(dbBackup);
      }
    } catch (Exception e) {
      LOG.error("Failed to delete the backup of the original DB {}",
          dbBackup, e);
    }
    if (installFailure != null) {
      throw installFailure;
    }
    if (lastAppliedIndex != checkpointTrxnInfo.getTransactionIndex()) {
      // An older checkpoint was skipped. Return null to Ratis to indicate that no snapshot was installed.
      return null;
    }
    // TODO: We should only return the snpashotIndex to the leader.
    //  Should be fixed after RATIS-586
    TermIndex newTermIndex = TermIndex.valueOf(term, lastAppliedIndex);
    LOG.info("Install Checkpoint is finished with Term: {} and Index: {}. " +
        "Spend {} ms.", newTermIndex.getTerm(), newTermIndex.getIndex(),
        (Time.monotonicNow() - startTime));
    return newTermIndex;
  }

  private void buildDBCheckpointInstallAuditLog(String leaderId, long term, long lastAppliedIndex) {
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(AUDIT_PARAM_LEADER_ID, leaderId);
    auditMap.put(AUDIT_PARAM_TERM, String.valueOf(term));
    auditMap.put(AUDIT_PARAM_LAST_APPLIED_INDEX, String.valueOf(lastAppliedIndex));
    SYSTEMAUDIT.logWriteSuccess(buildAuditMessageForSuccess(OMSystemAction.DB_CHECKPOINT_INSTALL, auditMap));
  }

  private void stopTrashEmptier() {
    if (this.emptier != null) {
      emptier.interrupt();
      emptier = null;
    }
  }

  /**
   * Replaces the OM DB with checkpoint data from leader.
   * Only backs up and replaces directories/files that are present in checkpointLocation.
   *
   * @param lastAppliedIndex last applied transaction index
   * @param oldDB current DB directory
   * @param checkpointLocation checkpoint data directory from leader
   * @return backup directory containing original state (only changed items)
   * @throws IOException if operations fail
   */
  File replaceOMDBWithCheckpoint(long lastAppliedIndex, File oldDB, Path checkpointLocation)
      throws IOException {

    // Create single parent backup directory
    String dbBackupName = OzoneConsts.OM_DB_BACKUP_PREFIX + lastAppliedIndex
        + "_" + System.currentTimeMillis();
    File dbDir = oldDB.getParentFile();
    File dbBackupDir = new File(dbDir, dbBackupName);

    if (!dbBackupDir.mkdirs()) {
      throw new IOException("Failed to create backup directory: " + dbBackupDir);
    }

    // Only backup items that are present in checkpointLocation
    // Track what we backed up for selective restore
    Set<String> backedUpItems = new HashSet<>();

    if (Files.exists(checkpointLocation) && Files.isDirectory(checkpointLocation)) {
      try (Stream<Path> checkpointContents = Files.list(checkpointLocation)) {
        for (Path checkpointItem : checkpointContents.collect(Collectors.toList())) {
          Path fileName = checkpointItem.getFileName();
          if (fileName == null) {
            LOG.warn("Skipping path with no file name: {}", checkpointItem);
            continue;
          }
          String itemName = fileName.toString();
          // Skip backup directories, raft logs, and marker files
          if (itemName.startsWith(OzoneConsts.OM_DB_BACKUP_PREFIX)
              || itemName.equals(DB_TRANSIENT_MARKER) ||
              itemName.equals(OZONE_RATIS_SNAPSHOT_DIR) ||
              itemName.equals(new File(getRatisLogDirectory()).getName())) {
            continue;
          }

          // Only backup if this item exists in dbDir
          Path existingItem = dbDir.toPath().resolve(itemName);
          if (Files.exists(existingItem)) {
            Path backupTarget = dbBackupDir.toPath().resolve(itemName);
            if (checkpointBackupInjector != null) {
              checkpointBackupInjector.pause();
            }
            Files.move(existingItem, backupTarget);
            backedUpItems.add(itemName);
          }
        }
      } catch (IOException e) {
        // Failing part way through leaves dbDir missing every item already moved into
        // dbBackupDir. Put them back before propagating: the caller reloads the DB on
        // this path, and RocksDB would otherwise re-create the missing om.db empty.
        LOG.error("Failed to back up existing DB contents from {} to {}. " +
                "Restoring from backup.",
            dbDir, dbBackupDir, e);
        restoreFromBackup(dbDir, dbBackupDir, backedUpItems);
        throw e;
      }
    }

    // Move checkpoint files (only items present in checkpointLocation)
    moveCheckpointFiles(oldDB, checkpointLocation, dbDir, dbBackupDir, backedUpItems);

    return dbBackupDir;
  }

  /**
   * Moves contents from checkpointLocation to dbDir, replacing existing files/dirs.
   * Only moves items that are present in checkpointLocation.
   * Uses a single parent backup for rollback on failure.
   *
   * @param oldDB the old DB directory (will be replaced)
   * @param checkpointLocation source directory containing checkpoint data
   * @param dbDir target directory (parent of oldDB)
   * @param dbBackupDir backup directory containing the original state
   * @param backedUpItems set of item names that were backed up (for selective restore)
   * @throws IOException if file operations fail
   */
  private void moveCheckpointFiles(File oldDB, Path checkpointLocation, File dbDir,
      File dbBackupDir, Set<String> backedUpItems) throws IOException {
    Path markerFile = new File(dbDir, DB_TRANSIENT_MARKER).toPath();
    try {
      // Create transient marker file
      Files.createFile(markerFile);
      // Move everything from checkpointLocation to dbDir, replacing existing
      if (!Files.exists(checkpointLocation) || !Files.isDirectory(checkpointLocation)) {
        throw new IOException("Checkpoint data directory does not exist: " + checkpointLocation);
      }
      try (Stream<Path> checkpointContents = Files.list(checkpointLocation)) {
        for (Path sourcePath : checkpointContents.collect(Collectors.toList())) {
          Path fileName = sourcePath.getFileName();
          if (fileName == null) {
            LOG.warn("Skipping path with no file name: {}", sourcePath);
            continue;
          }
          String itemName = fileName.toString();
          // Skip backup directories, raft logs, and marker files
          if (itemName.startsWith(OzoneConsts.OM_DB_BACKUP_PREFIX) ||
              itemName.equals(DB_TRANSIENT_MARKER) ||
              itemName.equals(OZONE_RATIS_SNAPSHOT_DIR) ||
              itemName.equals(new File(getRatisLogDirectory()).getName())) {
            continue;
          }
          Path targetPath = dbDir.toPath().resolve(itemName);
          if (Files.exists(targetPath)) {
            throw new IOException("Cannnot move checkpoint data into target." +
                "Checkpoint data already exists: " + targetPath);
          }
          // Move source to target
          Files.move(sourcePath, targetPath);
        }
      }
      // Success - delete marker file
      Files.deleteIfExists(markerFile);
    } catch (IOException e) {
      LOG.error("Failed to move checkpoint data from {} to {}. " +
              "Restoring from backup.",
          checkpointLocation, dbDir, e);
      restoreFromBackup(dbDir, dbBackupDir, backedUpItems);
      throw e;
    }
  }

  /**
   * Rolls dbDir back to the state captured in dbBackupDir, restoring only the items
   * recorded in backedUpItems and clearing the transient marker. Exits the OM if the
   * restore itself fails, since dbDir is then neither the old state nor the checkpoint.
   *
   * @param dbDir target directory to restore into
   * @param dbBackupDir backup directory holding the original state
   * @param backedUpItems names of the items that were backed up
   * @throws IOException if the exit manager declines to terminate the process
   */
  private void restoreFromBackup(File dbDir, File dbBackupDir, Set<String> backedUpItems)
      throws IOException {
    Path markerFile = new File(dbDir, DB_TRANSIENT_MARKER).toPath();
    // Rollback: restore only the items that were backed up
    try {
      // Delete only the items that were replaced
      for (String itemName : backedUpItems) {
        Path targetPath = dbDir.toPath().resolve(itemName);
        if (Files.exists(targetPath)) {
          if (Files.isDirectory(targetPath)) {
            FileUtil.fullyDelete(targetPath.toFile());
          } else {
            Files.delete(targetPath);
          }
        }
      }
      // Restore from backup - only restore items that were backed up
      if (dbBackupDir.exists() && dbBackupDir.isDirectory()) {
        File[] backupContents = dbBackupDir.listFiles();
        if (backupContents != null) {
          for (File backupItem : backupContents) {
            String itemName = backupItem.getName();
            if (backedUpItems.contains(itemName)) {
              Path targetPath = dbDir.toPath().resolve(itemName);
              Files.move(backupItem.toPath(), targetPath);
            }
          }
        }
      }
      Files.deleteIfExists(markerFile);
    } catch (IOException ex) {
      String errorMsg = "Failed to restore from backup. OM is in an inconsistent state.";
      exitManager.exitSystem(1, errorMsg, ex, LOG);
    }
  }

  /**
   * Re-instantiate MetadataManager with new DB checkpoint.
   * All the classes which use/ store MetadataManager should also be updated
   * with the new MetadataManager instance.
   */
  private void reloadOMState() throws IOException {
    instantiateServices(true);

    // Restart required services
    metadataManager.start(configuration);
    keyManager.start(configuration);
    startSecretManagerIfNecessary();
    startTrashEmptier(configuration);

    // Set metrics and start metrics background thread
    metrics.setNumVolumes(metadataManager.countRowsInTable(metadataManager
        .getVolumeTable()));
    metrics.setNumBuckets(metadataManager.countRowsInTable(metadataManager
        .getBucketTable()));
    metrics.setNumKeys(metadataManager.countEstimatedRowsInTable(metadataManager
        .getKeyTable(getBucketLayout())));

    // FSO(FILE_SYSTEM_OPTIMIZED)
    metrics.setNumDirs(metadataManager
        .countEstimatedRowsInTable(metadataManager.getDirectoryTable()));
    metrics.setNumFiles(metadataManager
        .countEstimatedRowsInTable(metadataManager.getFileTable()));

    // Delete the omMetrics file if it exists and save a new metrics file
    // with new data
    Files.deleteIfExists(getMetricsStorageFile().toPath());
    saveOmMetrics();
  }

  public static Logger getLogger() {
    return LOG;
  }

  public OzoneConfiguration getConfiguration() {
    return configuration;
  }

  public OmConfig getConfig() {
    return config;
  }

  public KeyLifecycleServiceConfig getKeyLifecycleServiceConfig() {
    return keyLifecycleServiceConfig;
  }

  @VisibleForTesting
  public void setConfiguration(OzoneConfiguration conf) {
    this.configuration = conf;
    config = conf.getObject(OmConfig.class);
    keyLifecycleServiceConfig = conf.getObject(KeyLifecycleServiceConfig.class);
  }

  public OzoneConfiguration reloadConfiguration() {
    if (testReloadConfigFlag) {
      // If this flag is set, do not reload config
      return this.configuration;
    }
    return new OzoneConfiguration();
  }

  public static void setTestReloadConfigFlag(boolean testReloadConfigFlag) {
    OzoneManager.testReloadConfigFlag = testReloadConfigFlag;
  }

  public static void setTestInstallSnapshot(boolean testInstallSnapshot) {
    OzoneManager.testInstallSnapshot = testInstallSnapshot;
  }

  public static void setTestSecureOmFlag(boolean testSecureOmFlag) {
    OzoneManager.testSecureOmFlag = testSecureOmFlag;
  }

  @VisibleForTesting
  public static void setUgi(UserGroupInformation user) {
    OzoneManager.testUgi = user;
  }

  public OMNodeDetails getNodeDetails() {
    return omNodeDetails;
  }

  public String getOMNodeId() {
    return omNodeDetails.getNodeId();
  }

  public String getOMServiceId() {
    return omNodeDetails.getServiceId();
  }

  public List<OMNodeDetails> getPeerNodes() {
    return new ArrayList<>(peerNodesMap.values());
  }

  public OMNodeDetails getPeerNode(String nodeID) {
    return peerNodesMap.get(nodeID);
  }

  @VisibleForTesting
  public CertificateClient getCertificateClient() {
    return certClient;
  }

  public String getComponent() {
    return omComponent;
  }

  /**
   * Return maximum volumes count per user.
   *
   * @return maxUserVolumeCount
   */
  public long getMaxUserVolumeCount() {
    return config.getMaxUserVolumeCount();
  }

  /**
   * Returns true if the current OM node is leader and in ready state to
   * process requests.
   *
   * If ratis is not enabled, then it always returns true.
   */
  public boolean isLeaderReady() {
    final OzoneManagerRatisServer ratisServer = omRatisServer;
    return ratisServer != null && ratisServer.getLeaderStatus() == LEADER_AND_READY;
  }

  /**
   * Returns true if the current OM node is leader.
   * Note that it also returns true if the OM is leader but is not ready.
   */
  public boolean isLeader() {
    final OzoneManagerRatisServer ratisServer = omRatisServer;
    if (ratisServer == null) {
      LOG.warn("OM Ratis server is not initialized; treating this OM as non-leader");
      return false;
    }

    final OzoneManagerRatisServer.RaftServerStatus leaderStatus =
        ratisServer.getLeaderStatus();
    return leaderStatus == LEADER_AND_READY
        || leaderStatus == LEADER_AND_NOT_READY;
  }

  /**
   * Checks the leader status.  Does nothing if this OM is leader and is ready.
   * @throws OMLeaderNotReadyException  if leader, but not ready
   * @throws OMNotLeaderException       if not leader
   */
  public void checkLeaderStatus() throws OMNotLeaderException,
      OMLeaderNotReadyException {
    OzoneManagerRatisServer.RaftServerStatus raftServerStatus =
        omRatisServer.getLeaderStatus();
    RaftPeerId raftPeerId = omRatisServer.getRaftPeerId();

    switch (raftServerStatus) {
    case LEADER_AND_READY: return;
    case LEADER_AND_NOT_READY:
      throw new OMLeaderNotReadyException(raftPeerId + " is Leader but not ready to process request yet.");
    case NOT_LEADER:
      throw omRatisServer.newOMNotLeaderException();
    default: throw new IllegalStateException(
        "Unknown Ratis Server state: " + raftServerStatus);
    }
  }

  /**
   * @return true if Ozone filesystem snapshot is enabled, false otherwise.
   */
  public boolean isFilesystemSnapshotEnabled() {
    return fsSnapshotEnabled;
  }

  /**
   * Get DB updates since a specific sequence number.
   *
   * @param dbUpdatesRequest request that encapsulates a sequence number.
   * @return Wrapper containing the updates.
   * @throws SequenceNumberNotFoundException if db is unable to read the data.
   */
  @Override
  public DBUpdates getDBUpdates(
      DBUpdatesRequest dbUpdatesRequest)
      throws IOException {
    // getDBUpdates returns the raw RocksDB delta of the entire OM metadata DB (all
    // volume/bucket/key names, ACLs, block locations, tenant/S3-secret state). It backs
    // OM->Recon replication and is not a per-object client read, so restrict it to admins,
    // read-only admins and the configured Recon service principal, matching
    // {@link OMDBCheckpointServlet} checkpoint download access.
    checkGetDBUpdatesPrivilege();
    long limitCount = Long.MAX_VALUE;
    if (dbUpdatesRequest.hasLimitCount()) {
      limitCount = dbUpdatesRequest.getLimitCount();
    }
    DBUpdatesWrapper updatesSince = metadataManager.getStore()
        .getUpdatesSince(dbUpdatesRequest.getSequenceNumber(), limitCount);
    DBUpdates dbUpdates = new DBUpdates(updatesSince.getData());
    dbUpdates.setCurrentSequenceNumber(updatesSince.getCurrentSequenceNumber());
    dbUpdates.setLatestSequenceNumber(updatesSince.getLatestSequenceNumber());
    dbUpdates.setDBUpdateSuccess(updatesSince.isDBUpdateSuccess());
    return dbUpdates;
  }

  public OzoneDelegationTokenSecretManager getDelegationTokenMgr() {
    return delegationTokenMgr;
  }

  public STSTokenSecretManager getSTSTokenSecretManager() {
    return stsTokenSecretManager;
  }

  /**
   * Return the list of Ozone administrators in effect.
   */
  public Collection<String> getOmAdminUsernames() {
    return omAdmins.getAdminUsernames();
  }

  public Collection<String> getOmReadOnlyAdminUsernames() {
    return readOnlyAdmins.getAdminUsernames();
  }

  public Collection<String> getOmAdminGroups() {
    return omAdmins.getAdminGroups();
  }

  public Collection<String> getOmBlacklistUsernames() {
    return omBlacklist.getBlacklistUsernames();
  }

  public Collection<String> getOmReadOnlyBlacklistUsernames() {
    return readBlacklist.getBlacklistUsernames();
  }

  public Collection<String> getOmBlacklistGroups() {
    return omBlacklist.getBlacklistGroups();
  }

  public Collection<String> getOmReadonlyBlacklistGroups() {
    return readBlacklist.getBlacklistGroups();
  }

  public OzoneBlacklist getOmBlacklist() {
    return omBlacklist;
  }

  /**
   * @param callerUgi Caller UserGroupInformation
   * @return return true if the {@code ugi} is a read-only OM admin
   */
  public boolean isReadOnlyAdmin(UserGroupInformation callerUgi) {
    return callerUgi != null && readOnlyAdmins.isAdmin(callerUgi);
  }

  /**
   * Return true if a UserGroupInformation is OM admin, false otherwise.
   * @param callerUgi Caller UserGroupInformation
   */
  public boolean isAdmin(UserGroupInformation callerUgi) {
    return callerUgi != null && omAdmins.isAdmin(callerUgi);
  }

  /**
   * @param callerUgi Caller UserGroupInformation
   * @return returns true if the {@code ugi} is under the blacklist.
   */
  public boolean isBlacklisted(UserGroupInformation callerUgi) {
    return callerUgi != null && omBlacklist.isBlacklisted(callerUgi);
  }

  /**
   * @param callerUgi Caller UserGroupInformation
   * @return returns true if the {@code ugi} is under the read blacklist.
   */
  public boolean isReadBlacklisted(UserGroupInformation callerUgi) {
    return callerUgi != null && readBlacklist.isBlacklisted(callerUgi);
  }

  /**
   * Check ozone admin privilege, throws exception if not admin.
   * Only checks admin privilege if authorization is enabled.
   */
  public void checkAdminUserPrivilege(String operation) throws IOException {
    // Skip check if authorization is disabled
    if (!isAdminAuthorizationEnabled()) {
      return;
    }
    
    final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
    if (!isAdmin(ugi)) {
      throw new OMException("Only Ozone admins are allowed to " + operation,
          PERMISSION_DENIED);
    }
  }

  /**
   * Authorize a getDBUpdates call, which returns the raw whole-DB metadata delta.
   * Allowed for full OM admins, read-only admins and the configured Recon service principal,
   * which consumes this feed to replicate the OM DB. Only enforced when admin authorization is
   * enabled. Recon access follows the same {@code ozone.recon.kerberos.principal} config as
   * {@link OMDBCheckpointServlet}.
   */
  private void checkGetDBUpdatesPrivilege() throws IOException {
    // Skip check if authorization is disabled
    if (!isAdminAuthorizationEnabled()) {
      return;
    }

    final UserGroupInformation ugi = ProtobufRpcEngine.Server.getRemoteUser();
    if (!isAdmin(ugi) && !isReadOnlyAdmin(ugi) && !isReconUser(ugi)) {
      throw new OMException("Only Ozone admins, read-only admins and Recon are allowed to "
          + "access the OM metadata database via getDBUpdates.", PERMISSION_DENIED);
    }
  }

  /**
   * Resolve the short name of the Recon service principal from {@code ozone.recon.kerberos.principal},
   * using the same mapping as {@link OMDBCheckpointServlet}.
   *
   * @return the Recon short name, or null when Recon is unconfigured or the principal cannot be mapped
   */
  private static String resolveReconUserShortName(OzoneConfiguration conf) {
    String reconPrincipal = conf.getObject(ReconConfig.class).getKerberosPrincipal();
    if (reconPrincipal.isEmpty()) {
      return null;
    }
    try {
      return UserGroupInformation.createRemoteUser(reconPrincipal).getShortUserName();
    } catch (IllegalArgumentException e) {
      LOG.warn("Unable to map Recon principal {} to a short name. Recon will be denied access to"
          + " getDBUpdates unless it is listed in {} or {}.", reconPrincipal, OZONE_ADMINISTRATORS,
          OZONE_READONLY_ADMINISTRATORS, e);
      return null;
    }
  }

  /**
   * @param callerUgi Caller UserGroupInformation
   * @return true if {@code callerUgi} is the configured Recon service principal
   */
  private boolean isReconUser(UserGroupInformation callerUgi) {
    return reconUser != null && callerUgi != null && reconUser.equals(callerUgi.getShortUserName());
  }

  public boolean isS3Admin(UserGroupInformation callerUgi) {
    return OzoneAdmins.isS3Admin(callerUgi, s3OzoneAdmins);
  }

  @VisibleForTesting
  public boolean isRunning() {
    return omState == State.RUNNING;
  }

  public ResolvedBucket resolveBucketLink(KeyArgs args,
      OMClientRequest omClientRequest) throws IOException {
    return resolveBucketLink(new VolumeBucket(args.getVolumeName(), args.getBucketName()), omClientRequest);
  }

  public ResolvedBucket resolveBucketLink(VolumeBucket requested)
      throws IOException {
    return resolveBucketLink(requested, false);
  }

  public ResolvedBucket resolveBucketLink(OmKeyArgs args)
      throws IOException {
    return resolveBucketLink(new VolumeBucket(args.getVolumeName(), args.getBucketName()));
  }

  public ResolvedBucket resolveBucketLink(VolumeBucket requested, OMClientRequest omClientRequest) throws IOException {
    final Set<VolumeBucket> linkChain = new LinkedHashSet<>();
    OmBucketInfo resolved;
    if (getAclsEnabled()) {
      resolved = resolveBucketLink(
          requested, linkChain, omClientRequest.createUGIForApi(), omClientRequest.getRemoteAddress(),
          omClientRequest.getHostName(), false);
    } else {
      resolved = resolveBucketLink(requested, linkChain, null, null, null, false);
    }
    return new ResolvedBucket(requested.getVolumeName(), requested.getBucketName(), resolved, linkChain);
  }

  public ResolvedBucket resolveBucketLink(VolumeBucket requested, boolean allowDanglingBuckets) throws IOException {
    return resolveBucketLink(requested, allowDanglingBuckets, getAclsEnabled());
  }

  public ResolvedBucket resolveBucketLink(VolumeBucket requested, boolean allowDanglingBuckets, boolean aclEnabled)
      throws IOException {
    final Set<VolumeBucket> linkChain = new LinkedHashSet<>();
    OmBucketInfo resolved;
    if (aclEnabled) {
      UserGroupInformation ugi = getRemoteUser();
      if (getS3Auth() != null) {
        final String principal = OzoneAclUtils.accessIdToUserPrincipal(getS3AuthEffectiveAccessId());
        ugi = UserGroupInformation.createRemoteUser(principal);
      }
      InetAddress remoteIp = Server.getRemoteIp();
      resolved = resolveBucketLink(
          requested, linkChain, ugi, remoteIp != null ? remoteIp : omRpcAddress.getAddress(),
          remoteIp != null ? remoteIp.getHostName() : omRpcAddress.getHostName(), allowDanglingBuckets, aclEnabled);
    } else {
      resolved = resolveBucketLink(requested, linkChain, null, null, null, allowDanglingBuckets, aclEnabled);
    }
    return new ResolvedBucket(requested.getVolumeName(), requested.getBucketName(), resolved, linkChain);
  }

  private OmBucketInfo resolveBucketLink(
      VolumeBucket volumeAndBucket,
      Set<VolumeBucket> visited,
      UserGroupInformation userGroupInformation,
      InetAddress remoteAddress,
      String hostName,
      boolean allowDanglingBuckets) throws IOException {
    return resolveBucketLink(volumeAndBucket, visited, userGroupInformation, remoteAddress, hostName,
        allowDanglingBuckets, getAclsEnabled());
  }

  /**
   * Resolves bucket symlinks. Read permission is required for following links.
   *
   * @param volumeAndBucket the bucket to be resolved (if it is a link)
   * @param visited collects link buckets visited during the resolution to
   *   avoid infinite loops
   * @return bucket location possibly updated with its actual volume and bucket
   *   after following bucket links
   * @throws IOException (most likely OMException) if ACL check fails, bucket is
   *   not found, loop is detected in the links, etc.
   */
  private OmBucketInfo resolveBucketLink(
      VolumeBucket volumeAndBucket,
      Set<VolumeBucket> visited,
      UserGroupInformation userGroupInformation,
      InetAddress remoteAddress,
      String hostName,
      boolean allowDanglingBuckets,
      boolean aclEnabled) throws IOException {

    String volumeName = volumeAndBucket.getVolumeName();
    String bucketName = volumeAndBucket.getBucketName();
    OmBucketInfo info;
    try {
      info = bucketManager.getBucketInfo(volumeName, bucketName);
    } catch (OMException e) {
      LOG.warn("Bucket {} not found in volume {}", bucketName, volumeName);
      if (allowDanglingBuckets) {
        return null;
      }

      if (!visited.isEmpty() && (e.getResult() == VOLUME_NOT_FOUND || e.getResult() == BUCKET_NOT_FOUND)) {
        throw new OMException("Cannot follow bucket link: linked source bucket does not exist", e, e.getResult());
      }
      throw e;
    }
    if (!info.isLink()) {
      return info;
    }

    if (!visited.add(volumeAndBucket)) {
      throw new OMException("Detected loop in bucket links",
          DETECTED_LOOP_IN_BUCKET_LINKS);
    }

    if (aclEnabled) {
      final ACLType type = ACLType.READ;
      checkAcls(ResourceType.BUCKET, StoreType.OZONE, type,
          volumeName, bucketName, null, userGroupInformation,
          remoteAddress, hostName, true,
          getVolumeOwner(volumeName, type, ResourceType.BUCKET));
    }

    return resolveBucketLink(
        new VolumeBucket(info.getSourceVolume(), info.getSourceBucket()),
        visited, userGroupInformation, remoteAddress, hostName,
        allowDanglingBuckets, aclEnabled);
  }

  @VisibleForTesting
  void setCheckpointBackupInjector(FaultInjector injector) {
    checkpointBackupInjector = injector;
  }

  @VisibleForTesting
  public void setExitManagerForTesting(ExitManager exitManagerForTesting) {
    exitManager = exitManagerForTesting;
  }

  public boolean getEnableFileSystemPaths() {
    return config.isFileSystemPathEnabled();
  }

  public boolean getKeyPathLockEnabled() {
    return configuration.getBoolean(OZONE_OM_KEY_PATH_LOCK_ENABLED,
        OZONE_OM_KEY_PATH_LOCK_ENABLED_DEFAULT);
  }

  public OzoneLockProvider getOzoneLockProvider() {
    return this.ozoneLockProvider;
  }

  public ReplicationConfig getDefaultReplicationConfig() {
    if (defaultReplicationConfig == null) {
      setReplicationFromConfig();
    }
    return defaultReplicationConfig;
  }

  public void setReplicationFromConfig() {
    final String replication = configuration.getTrimmed(
        OZONE_SERVER_DEFAULT_REPLICATION_KEY,
        OZONE_SERVER_DEFAULT_REPLICATION_DEFAULT);
    final String type = configuration.getTrimmed(
        OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY,
        OZONE_SERVER_DEFAULT_REPLICATION_TYPE_DEFAULT);
    defaultReplicationConfig = ReplicationConfig.parse(ReplicationType.valueOf(type),
        replication, configuration);
    LOG.info("Set default replication in OM: {}/{} -> {}", type, replication, defaultReplicationConfig);
  }

  public BucketLayout getOMDefaultBucketLayout() {
    return this.defaultBucketLayout;
  }

  /**
   * Create volume which is required for S3Gateway operations.
   */
  private void addS3GVolumeToDB() throws IOException {
    String s3VolumeName = HddsClientUtils.getDefaultS3VolumeName(configuration);
    String dbVolumeKey = metadataManager.getVolumeKey(s3VolumeName);

    if (!s3VolumeName.equals(OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT)) {
      LOG.warn("Make sure that all S3Gateway use same volume name." +
          " Otherwise user need to manually create/configure Volume " +
          "configured by S3Gateway");
    }
    if (!metadataManager.getVolumeTable().isExist(dbVolumeKey)) {
      if (TransactionInfo.readTransactionInfo(metadataManager) != null) {
        // Not a new DB: volumes change only through the Ratis log, a write here would apply on this OM alone.
        LOG.warn("Volume {} required for S3Gateway operations does not exist, create it with ozone sh volume create.",
            s3VolumeName);
        return;
      }
      // the highest transaction ID is reserved for this operation.
      long transactionID = MAX_TRXN_ID + 1;
      long objectID = OmUtils.addEpochToTxId(metadataManager.getOmEpoch(),
          transactionID);
      String userName =
          UserGroupInformation.getCurrentUser().getShortUserName();

      // Add volume and user info to DB and cache.

      OmVolumeArgs omVolumeArgs = createS3VolumeContext(s3VolumeName, objectID);

      String dbUserKey = metadataManager.getUserKey(userName);
      PersistedUserVolumeInfo userVolumeInfo =
          PersistedUserVolumeInfo.newBuilder()
          .setObjectID(objectID)
          .setUpdateID(transactionID)
          .addVolumeNames(s3VolumeName).build();


      // Commit to DB.
      try (BatchOperation batchOperation =
          metadataManager.getStore().initBatchOperation()) {
        metadataManager.getVolumeTable().putWithBatch(batchOperation,
            dbVolumeKey, omVolumeArgs);

        metadataManager.getUserTable().putWithBatch(batchOperation, dbUserKey,
            userVolumeInfo);

        metadataManager.getStore().commitBatchOperation(batchOperation);
      }

      // Add to cache.
      metadataManager.getVolumeTable().addCacheEntry(
          new CacheKey<>(dbVolumeKey),
          CacheValue.get(DEFAULT_OM_UPDATE_ID, omVolumeArgs));
      metadataManager.getUserTable().addCacheEntry(
          new CacheKey<>(dbUserKey),
          CacheValue.get(transactionID, userVolumeInfo));
      LOG.info("Created Volume {} With Owner {} required for S3Gateway " +
              "operations.", s3VolumeName, userName);
    }
  }

  private OmVolumeArgs createS3VolumeContext(String s3Volume,
      long objectID) throws IOException {
    String userName = UserGroupInformation.getCurrentUser().getShortUserName();
    long time = Time.now();

    // We need to set the updateID to DEFAULT_OM_UPDATE_ID, because when
    // acl op on S3v volume during updateID check it will fail if we have a
    // value with maximum transactionID. Because updateID checks if new
    // new updateID is greater than previous updateID, otherwise it fails.

    OmVolumeArgs.Builder omVolumeArgs = new OmVolumeArgs.Builder()
        .setVolume(s3Volume)
        .setUpdateID(DEFAULT_OM_UPDATE_ID)
        .setObjectID(objectID)
        .setCreationTime(time)
        .setModificationTime(time)
        .setOwnerName(userName)
        .setAdminName(userName)
        .setQuotaInBytes(OzoneConsts.QUOTA_RESET);

    // Provide ACLType of ALL which is default acl rights for user and group.
    List<OzoneAcl> listOfAcls = new ArrayList<>();
    //User ACL
    listOfAcls.add(OzoneAcl.of(ACLIdentityType.USER,
        userName, ACCESS, ACLType.ALL));
    //Group ACLs of the User
    List<String> userGroups = Arrays.asList(UserGroupInformation
        .createRemoteUser(userName).getGroupNames());

    userGroups.forEach((group) -> listOfAcls.add(
        OzoneAcl.of(ACLIdentityType.GROUP, group, ACCESS, ACLType.ALL)));

    // Add ACLs
    for (OzoneAcl ozoneAcl : listOfAcls) {
      omVolumeArgs.addAcl(ozoneAcl);
    }

    return omVolumeArgs.build();
  }

  public OMVersionManager getVersionManager() {
    return versionManager;
  }

  public int getMinMultipartUploadPartSize() {
    return minMultipartUploadPartSize;
  }

  @VisibleForTesting
  public void setMinMultipartUploadPartSize(int partSizeForTest) {
    this.minMultipartUploadPartSize = partSizeForTest;
  }

  @VisibleForTesting
  public boolean isOmRpcServerRunning() {
    return isOmRpcServerRunning;
  }

  @Override
  public EchoRPCResponse echoRPCReq(byte[] payloadReq, int payloadSizeResp,
                                    boolean writeToRatis) {
    return null;
  }

  @Override
  public LeaseKeyInfo recoverLease(String volumeName, String bucketName, String keyName, boolean force) {
    return null;
  }

  @Override
  public void setTimes(OmKeyArgs keyArgs, long mtime, long atime)
      throws IOException {
  }

  @Override
  public boolean setSafeMode(SafeModeAction action, boolean isChecked)
      throws IOException {
    switch (action) {
    case ENTER:
      throw new OMException("Enter safe mode is unsupported",
          INTERNAL_ERROR);
    case FORCE_EXIT:
      // SCM sees this call as coming from the OM user, so the caller has to be checked here.
      checkAdminUserPrivilege("force exit safe mode.");
      return getScmClient().getContainerClient().forceExitSafeMode();
    case GET:
      return getScmClient().getContainerClient().inSafeMode();
    //case LEAVE:
    // TODO: support LEAVE in the future.
    default:
      throw new OMException("Unsupported safe mode action " + action,
          INTERNAL_ERROR);
    }
  }

  @Override
  public String getQuotaRepairStatus() throws IOException {
    checkAdminUserPrivilege("quota repair status");
    return QuotaRepairTask.getStatus();
  }

  @Override
  public void startQuotaRepair(List<String> buckets) throws IOException {
    checkAdminUserPrivilege("start quota repair");
    new QuotaRepairTask(this).repair(buckets);
  }

  /** Derives the signing key on the RPC thread after S3 authentication has succeeded. */
  public byte[] getS3DerivedKey(S3Authentication s3Auth) throws IOException {
    final String awsSecretKey;
    if (StringUtils.isNotEmpty(s3Auth.getSessionToken())) {
      STSTokenIdentifier stsToken = getStsTokenIdentifier();
      if (stsToken == null || !s3Auth.getAccessId().equals(stsToken.getTempAccessKeyId())
          || StringUtils.isEmpty(stsToken.getSecretAccessKey())) {
        throw new OMException("Missing authenticated STS credentials for signing key derivation",
            OMException.ResultCodes.INVALID_TOKEN);
      }
      awsSecretKey = stsToken.getSecretAccessKey();
    } else {
      awsSecretKey = getS3SecretManager().getSecretString(s3Auth.getAccessId());
    }
    return AWSV4AuthValidator.getSigningKey(awsSecretKey, s3Auth.getStringToSign());
  }

  @Override
  public Map<String, String> getObjectTagging(final OmKeyArgs args)
      throws IOException {
    OmKeyArgs keyArgs = args;
    if (args.isAssumeS3Context()) {
      keyArgs = args.toBuilder().setVolumeName(
          getS3VolumeContext(true).getOmVolumeArgs().getVolume()).build();
    }
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader = getReader(keyArgs)) {
      return rcReader.get().getObjectTagging(keyArgs);
    }
  }

  @Override
  public Map<String, String> getBucketTagging(final OmBucketArgs args)
      throws IOException {
    try (UncheckedAutoCloseableSupplier<IOmMetadataReader> rcReader =
             getReader(args.getVolumeName(), args.getBucketName(), "")) {
      return rcReader.get().getBucketTagging(args);
    }
  }

  private BucketLayout getBucketLayout() {
    return BucketLayout.DEFAULT;
  }

  void saveNewCertId(String certId) {
    try {
      omStorage.setOmCertSerialId(certId);
      omStorage.persistCurrentState();
    } catch (IOException ex) {
      // New cert ID cannot be persisted into VERSION file.
      LOG.error("Failed to persist new cert ID {} to VERSION file." +
          "Terminating OzoneManager...", certId, ex);
      shutDown("OzoneManage shutdown because VERSION file persist failure.");
    }
  }

  public static HddsProtos.OzoneManagerDetailsProto getOmDetailsProto(
      ConfigurationSource config, String omID) {
    boolean flexibleFqdnResolutionEnabled = config.getBoolean(
        OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED,
        OZONE_FLEXIBLE_FQDN_RESOLUTION_ENABLED_DEFAULT);
    InetSocketAddress omRpcAdd = OmUtils.getOmAddress(config);
    String ip = null;

    boolean addressResolved = omRpcAdd != null && omRpcAdd.getAddress() != null;
    if (flexibleFqdnResolutionEnabled && !addressResolved && omRpcAdd != null) {
      InetSocketAddress omRpcAddWithHostName =
          OzoneNetUtils.getAddressWithHostNameLocal(omRpcAdd);
      if (omRpcAddWithHostName != null
          && omRpcAddWithHostName.getAddress() != null) {
        addressResolved = true;
        ip = omRpcAddWithHostName.getAddress().getHostAddress();
      }
    }

    if (!addressResolved) {
      LOG.error("Incorrect om rpc address. omRpcAdd:{}", omRpcAdd);
      throw new RuntimeException("Can't get SCM signed certificate. " +
          "omRpcAdd: " + omRpcAdd);
    }

    if (ip == null) {
      ip = omRpcAdd.getAddress().getHostAddress();
    }

    String hostname = omRpcAdd.getHostName();
    int port = omRpcAdd.getPort();

    HddsProtos.OzoneManagerDetailsProto.Builder omDetailsProtoBuilder =
        HddsProtos.OzoneManagerDetailsProto.newBuilder()
            .setHostName(hostname)
            .setIpAddress(ip)
            .setUuid(omID)
            .addPorts(HddsProtos.Port.newBuilder()
                .setName(RPC_PORT)
                .setValue(port)
                .build());

    HddsProtos.OzoneManagerDetailsProto omDetailsProto =
        omDetailsProtoBuilder.build();
    LOG.info("OzoneManager ports added:{}", omDetailsProto.getPortsList());
    return omDetailsProto;
  }

  /**
   * Get a referenced counted OmMetadataReader instance.
   * Caller is responsible of closing the return value.
   * Using try-with-resources is recommended.
   * @param keyArgs OmKeyArgs
   * @return UncheckedAutoCloseableSupplier<IOmMetadataReader, SnapshotCache>
   */
  private UncheckedAutoCloseableSupplier<IOmMetadataReader> getReader(OmKeyArgs keyArgs)
      throws IOException {
    return omSnapshotManager.getActiveFsMetadataOrSnapshot(
        keyArgs.getVolumeName(), keyArgs.getBucketName(), keyArgs.getKeyName());
  }

  /**
   * Get a referenced counted OmMetadataReader instance.
   * Caller is responsible of closing the return value.
   * Using try-with-resources is recommended.
   * @param volumeName volume name
   * @param bucketName bucket name
   * @param key key path
   * @return UncheckedAutoCloseableSupplier<IOmMetadataReader, SnapshotCache>
   */
  private UncheckedAutoCloseableSupplier<IOmMetadataReader> getReader(
          String volumeName, String bucketName, String key) throws IOException {
    return omSnapshotManager.getActiveFsMetadataOrSnapshot(
        volumeName, bucketName, key);
  }

  /**
   * Get a referenced counted OmMetadataReader instance.
   * Caller is responsible of closing the return value.
   * Using try-with-resources is recommended.
   * @param ozoneObj OzoneObj
   * @return UncheckedAutoCloseableSupplier<IOmMetadataReader, SnapshotCache>
   */
  private UncheckedAutoCloseableSupplier<IOmMetadataReader> getReader(OzoneObj ozoneObj)
      throws IOException {
    return omSnapshotManager.getActiveFsMetadataOrSnapshot(
        ozoneObj.getVolumeName(),
        ozoneObj.getBucketName(),
        ozoneObj.getKeyName());
  }

  @Override
  @Deprecated
  @SuppressWarnings("parameternumber")
  public SnapshotDiffResponse snapshotDiff(String volume,
                                           String bucket,
                                           String fromSnapshot,
                                           String toSnapshot,
                                           String token,
                                           int pageSize,
                                           boolean forceFullDiff,
                                           boolean disableNativeDiff)
      throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    auditMap.put(OzoneConsts.FROM_SNAPSHOT, fromSnapshot);
    auditMap.put(OzoneConsts.TO_SNAPSHOT, toSnapshot);
    auditMap.put(OzoneConsts.TOKEN, token);
    auditMap.put(OzoneConsts.PAGE_SIZE, String.valueOf(pageSize));
    auditMap.put(OzoneConsts.FORCE_FULL_DIFF, String.valueOf(forceFullDiff));
    auditMap.put(OzoneConsts.DISABLE_NATIVE_DIFF, String.valueOf(disableNativeDiff));

    try {
      // Updating the volumeName & bucketName in case the bucket is a linked bucket. We need to do this before a
      // permission check, since linked bucket permissions and source bucket permissions could be different.
      ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volume, bucket), false);
      if (getAclsEnabled()) {
        checkSnapshotDiffAcls(resolvedBucket);
      }
      // do not increment snapshot diff job metrics here, since it is not
      // a job, but a request.
      return omSnapshotManager.getSnapshotDiffReport(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
          fromSnapshot, toSnapshot, token, pageSize, forceFullDiff, disableNativeDiff);
    } catch (Exception ex) {
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.GET_SNAPSHOT_DIFF_REPORT,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.GET_SNAPSHOT_DIFF_REPORT,
            auditMap));
      }
    }
  }

  @Override
  public SnapshotDiffResponse snapshotDiff(String volume,
                                           String bucket,
                                           String fromSnapshot,
                                           String toSnapshot,
                                           String token,
                                           int pageSize)
      throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    auditMap.put(OzoneConsts.FROM_SNAPSHOT, fromSnapshot);
    auditMap.put(OzoneConsts.TO_SNAPSHOT, toSnapshot);
    auditMap.put(OzoneConsts.TOKEN, token);
    auditMap.put(OzoneConsts.PAGE_SIZE, String.valueOf(pageSize));

    try {
      // Updating the volumeName & bucketName in case the bucket is a linked bucket. We need to do this before a
      // permission check, since linked bucket permissions and source bucket permissions could be different.
      ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volume, bucket), false);
      if (getAclsEnabled()) {
        checkSnapshotDiffAcls(resolvedBucket);
      }
      // do not increment snapshot diff job metrics here, since it is not
      // a job, but a request.
      return omSnapshotManager.getSnapshotDiffResponse(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
              fromSnapshot, toSnapshot, token, pageSize);
    } catch (Exception ex) {
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.GET_SNAPSHOT_DIFF_REPORT,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.GET_SNAPSHOT_DIFF_REPORT,
            auditMap));
      }
    }
  }

  @Override
  public SubmitSnapshotDiffResponse submitSnapshotDiff(String volume,
                                                       String bucket,
                                                       String fromSnapshot,
                                                       String toSnapshot,
                                                       boolean forceFullDiff,
                                                       boolean disableNativeDiff,
                                                       boolean orderedReport)
      throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    auditMap.put(OzoneConsts.FROM_SNAPSHOT, fromSnapshot);
    auditMap.put(OzoneConsts.TO_SNAPSHOT, toSnapshot);
    auditMap.put(OzoneConsts.FORCE_FULL_DIFF, String.valueOf(forceFullDiff));
    auditMap.put(OzoneConsts.DISABLE_NATIVE_DIFF, String.valueOf(disableNativeDiff));
    auditMap.put(OzoneConsts.ORDERED_REPORT, String.valueOf(orderedReport));

    try {
      // Updating the volumeName & bucketName in case the bucket is a linked bucket. We need to do this before a
      // permission check, since linked bucket permissions and source bucket permissions could be different.
      ResolvedBucket resolvedBucket = resolveBucketLink(new VolumeBucket(volume, bucket), false);
      if (getAclsEnabled()) {
        checkSnapshotDiffAcls(resolvedBucket);
      }
      // do not increment snapshot diff job metrics here, since it is not
      // a job, but a request.
      return omSnapshotManager.submitSnapshotDiff(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
          fromSnapshot, toSnapshot, forceFullDiff, disableNativeDiff, orderedReport);
    } catch (Exception ex) {
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.SUBMIT_SNAPSHOT_DIFF_JOB,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.SUBMIT_SNAPSHOT_DIFF_JOB,
            auditMap));
      }
    }
  }

  /**
   * Snapshot diff reads snapshot info, as getSnapshotInfo does, and lists key names, as listKeys does.
   */
  private void checkSnapshotDiffAcls(ResolvedBucket resolvedBucket) throws IOException {
    omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.READ,
        resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
    omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST,
        resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
  }

  @Override
  public CancelSnapshotDiffResponse cancelSnapshotDiff(String volume,
                                                       String bucket,
                                                       String fromSnapshot,
                                                       String toSnapshot)
      throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    auditMap.put(OzoneConsts.FROM_SNAPSHOT, fromSnapshot);
    auditMap.put(OzoneConsts.TO_SNAPSHOT, toSnapshot);
    metrics.incNumCancelSnapshotDiffs();

    try {
      ResolvedBucket resolvedBucket = this.resolveBucketLink(new VolumeBucket(volume, bucket), false);
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE,
            ACLType.READ, resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
      }
      return omSnapshotManager.cancelSnapshotDiff(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
          fromSnapshot, toSnapshot);
    } catch (Exception ex) {
      metrics.incNumCancelSnapshotDiffJobFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.CANCEL_SNAPSHOT_DIFF_JOBS,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.CANCEL_SNAPSHOT_DIFF_JOBS,
            auditMap));
      }
    }
  }

  @Override
  public ListSnapshotDiffJobResponse listSnapshotDiffJobs(
      String volume,
      String bucket,
      String jobStatus,
      boolean listAllStatus,
      String prevSnapshotDiffJob,
      int maxListResult) throws IOException {
    boolean auditSuccess = true;
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, volume);
    auditMap.put(OzoneConsts.BUCKET, bucket);
    auditMap.put(OzoneConsts.JOB_STATUS, jobStatus);
    metrics.incNumListSnapshotDiffJobs();

    try {
      ResolvedBucket resolvedBucket = this.resolveBucketLink(new VolumeBucket(volume, bucket), false);
      if (getAclsEnabled()) {
        omMetadataReader.checkAcls(ResourceType.BUCKET, StoreType.OZONE, ACLType.LIST,
            resolvedBucket.realVolume(), resolvedBucket.realBucket(), null);
      }

      return omSnapshotManager.getSnapshotDiffList(resolvedBucket.realVolume(), resolvedBucket.realBucket(),
          jobStatus, listAllStatus, prevSnapshotDiffJob, maxListResult);
    } catch (Exception ex) {
      metrics.incNumListSnapshotDiffJobFails();
      auditSuccess = false;
      AUDIT.logReadFailure(buildAuditMessageForFailure(OMAction.LIST_SNAPSHOT_DIFF_JOBS,
          auditMap, ex));
      throw ex;
    } finally {
      if (auditSuccess) {
        AUDIT.logReadSuccess(buildAuditMessageForSuccess(OMAction.LIST_SNAPSHOT_DIFF_JOBS,
            auditMap));
      }
    }
  }

  /**
   * Validates/reloads SCM node list and proxies (block/container) without an OM restart.
   * Rolls back on missing node addresses. Requires address configs to be set prior to node list.
   */
  private String reconfScmNodes(String value) {
    if (StringUtils.isBlank(value)) {
      throw new IllegalArgumentException("Reconfiguration failed since setting an empty SCM nodes "
          + "configuration is not allowed");
    }
    // Publish the node list early so reloadScmNodes() sees it in the live config before the callback finishes.
    String scmNodesKey = ConfUtils.addKeySuffixes(OZONE_SCM_NODES_KEY,
        HddsUtils.getScmServiceId(configuration));
    String previous = configuration.get(scmNodesKey);
    configuration.set(scmNodesKey, value);
    try {
      scmClient.reloadScmNodes();
      LOG.info("Reloaded SCM proxy configuration for {} : {}", scmNodesKey, value);
    } catch (RuntimeException e) {
      // Restore previous node list on resolution failure and rethrow to signal FAILED.
      if (previous == null) {
        configuration.unset(scmNodesKey);
      } else {
        configuration.set(scmNodesKey, previous);
      }
      throw e;
    }
    return value;
  }

  /**
   * Callback that reloads SCM block and container proxies after reconfiguration finishes.
   * Ensures address-only changes take effect and applies newly added nodes if pre-configured.
   */
  @VisibleForTesting
  public void reloadScmProxiesOnReconfig(Map<String, Boolean> changedProperties,
      Configuration newConf) {
    String scmServiceId = HddsUtils.getScmServiceId(configuration);
    if (scmServiceId == null || scmClient == null) {
      return;
    }
    String scmNodesKey = ConfUtils.addKeySuffixes(OZONE_SCM_NODES_KEY, scmServiceId);
    String scmAddressPrefix =
        ConfUtils.addKeySuffixes(OZONE_SCM_ADDRESS_KEY, scmServiceId) + ".";
    boolean scmProxyKeyChanged = changedProperties.keySet().stream()
        .anyMatch(key -> key.equals(scmNodesKey) || key.startsWith(scmAddressPrefix));
    if (scmProxyKeyChanged) {
      try {
        scmClient.reloadScmNodes();
        LOG.info("Reloaded SCM failover proxies after reconfiguration of {} / {}*",
            scmNodesKey, scmAddressPrefix);
      } catch (RuntimeException e) {
        // Catch and log reload failures to keep existing proxies and avoid breaking the callback chain.
        LOG.warn("Failed to reload SCM failover proxies after reconfiguration of {} / {}*; "
            + "keeping the previous SCM proxy configuration", scmNodesKey, scmAddressPrefix, e);
      }
    }
  }

  private String reconfOzoneAdmins(String newVal) {
    Collection<String> admins =
        OzoneAdmins.getOzoneAdminsFromConfigValue(newVal, omStarterUser);
    omAdmins.setAdminUsernames(admins);
    LOG.info("Load conf {} : {}, and now admins are: {}", OZONE_ADMINISTRATORS,
        newVal, admins);
    return String.valueOf(newVal);
  }

  private String reconfOzoneReadOnlyAdmins(String newVal) {
    Collection<String> pReadOnlyAdmins =
        OzoneAdmins.getOzoneReadOnlyAdminsFromConfigValue(newVal);
    readOnlyAdmins.setAdminUsernames(pReadOnlyAdmins);
    LOG.info("Load conf {} : {}, and now readOnly admins are: {}",
        OZONE_READONLY_ADMINISTRATORS, newVal, pReadOnlyAdmins);
    return String.valueOf(newVal);
  }

  private String reconfOzoneBlacklistUsers(String newVal) {
    Collection<String> blacklistUsers =
        OzoneBlacklist.getOzoneBlacklistUsersFromConfigValue(newVal);
    omBlacklist.setBlacklistUsernames(blacklistUsers);
    LOG.info("Load conf {} : {}, and now blacklist users are: {}",
        OZONE_BLACKLIST_USERS, newVal, blacklistUsers);
    return String.valueOf(newVal);
  }

  private String reconfOzoneBlacklistGroups(String newVal) {
    Collection<String> blacklistGroups =
        OzoneBlacklist.getOzoneBlacklistGroupsFromConfigValue(newVal);
    omBlacklist.setBlacklistGroups(blacklistGroups);
    LOG.info("Load conf {} : {}, and now blacklist groups are: {}",
        OZONE_BLACKLIST_GROUPS, newVal, blacklistGroups);
    return String.valueOf(newVal);
  }

  private String reconfOzoneReadBlacklistUsers(String newVal) {
    Collection<String> readBlacklistUsers =
        OzoneBlacklist.getOzoneReadBlacklistUsersFromConfigValue(newVal);
    readBlacklist.setBlacklistUsernames(readBlacklistUsers);
    LOG.info("Load conf {} : {}, and now read blacklist users are: {}",
        OZONE_READ_BLACKLIST_USERS, newVal, readBlacklistUsers);
    return String.valueOf(newVal);
  }

  private String reconfOzoneReadBlacklistGroups(String newVal) {
    Collection<String> readBlacklistGroups =
        OzoneBlacklist.getOzoneReadBlacklistGroupsFromConfigValue(newVal);
    readBlacklist.setBlacklistGroups(readBlacklistGroups);
    LOG.info("Load conf {} : {}, and now read blacklist groups are: {}",
        OZONE_READ_BLACKLIST_GROUPS, newVal, readBlacklistGroups);
    return String.valueOf(newVal);
  }

  private String reconfOzoneKeyDeletingLimitPerTask(String newVal) {
    Preconditions.checkArgument(Integer.parseInt(newVal) >= 0,
        OZONE_KEY_DELETING_LIMIT_PER_TASK + " cannot be negative.");

    getKeyManager().getDeletingService()
        .setKeyLimitPerTask(Integer.parseInt(newVal));
    return newVal;
  }

  private String reconfOzoneDirDeletingServiceInterval(String newVal) {
    return newVal;
  }

  private String reconfOzoneThreadNumberDirDeletion(String newVal) {
    Preconditions.checkArgument(Integer.parseInt(newVal) >= 0,
        OZONE_THREAD_NUMBER_DIR_DELETION + " cannot be negative.");
    return newVal;
  }

  /**
   * Apply all changed KeyLifecycleService properties at once, after each of them is validated and stored
   * in {@link KeyLifecycleServiceConfig}.
   */
  private void reconfKeyLifecycleService(Map<String, Boolean> changedKeys, Configuration newConf) {
    KeyLifecycleService keyLifecycleService = getKeyManager().getKeyLifecycleService();
    // If the service is not running, the new values are picked up from the configuration when it is started.
    if (keyLifecycleService != null
        && changedKeys.keySet().stream().anyMatch(keyLifecycleServiceConfig.reconfigurableProperties()::contains)) {
      keyLifecycleService.reconfigure(keyLifecycleServiceConfig);
    }
  }

  private String reconfOzoneSnapshotSSTFilteringServiceInterval(String newVal) {
    getConfiguration().set(OZONE_SNAPSHOT_SST_FILTERING_SERVICE_INTERVAL, newVal);

    if (this.isFilesystemSnapshotEnabled()) {
      keyManager.restartSnapshotSstFilteringService(getConfiguration());
    } else {
      LOG.warn("Ozone filesystem snapshot is not enabled. {} is reconfigured but will not make any difference.",
          OZONE_SNAPSHOT_SST_FILTERING_SERVICE_INTERVAL);
    }
    return newVal;
  }

  public void validateReplicationConfig(ReplicationConfig replicationConfig)
      throws OMException {
    try {
      getReplicationConfigValidator().validate(replicationConfig);
    } catch (IllegalArgumentException e) {
      throw new OMException("Invalid replication config: " + replicationConfig,
          OMException.ResultCodes.INVALID_REQUEST);
    }
  }

  @VisibleForTesting
  public ReplicationConfigValidator getReplicationConfigValidator() {
    return replicationConfigValidator;
  }

  @VisibleForTesting
  public ReconfigurationHandler getReconfigurationHandler() {
    return reconfigurationHandler;
  }

  public OMServiceManager getOMServiceManager() {
    return serviceManager;
  }

  /**
   * Wait until both buffers are flushed.  This is used in cases like
   * "follower bootstrap tarball creation" where the rocksDb for the active
   * fs needs to synchronized with the rocksdb's for the snapshots.
   */
  public void awaitDoubleBufferFlush() throws InterruptedException {
    getOmRatisServer().getOmStateMachine().awaitDoubleBufferFlush();
  }

  /**
   * Test hook that lets a test make this OM reject a feature it supports, by listing the feature in
   * {@link OMConfigKeys#OZONE_OM_FEATURES_DISABLED}.
   * <p>
   * This is not a version gate: it reads only the config, not the OM version.
   * New features do not need to call it; add a call only for a feature that a test disables.
   */
  public void checkFeatureEnabled(OzoneManagerVersion feature) throws OMException {
    String disabledFeatures = configuration.get(OMConfigKeys.OZONE_OM_FEATURES_DISABLED, "");
    if (disabledFeatures.contains(feature.name())) {
      throw new OMException("Feature disabled: " + feature, OMException.ResultCodes.NOT_SUPPORTED_OPERATION);
    }
  }

  public void compactOMDB(String columnFamily,
      ManagedCompactRangeOptions.BottommostLevelCompaction bottommostLevelCompaction) throws IOException {
    checkAdminUserPrivilege("compact column family " + columnFamily);
    CompletableFuture<Void> compactFuture =
        CompactDBUtil.compactTableAsync(metadataManager, columnFamily, bottommostLevelCompaction);
    compactFuture.whenComplete((result, throwable) -> {
      if (throwable == null) {
        LOG.info("Compaction request for column family \"{}\" completed successfully.",
            columnFamily);
      } else {
        Throwable cause = throwable instanceof CompletionException
            && throwable.getCause() != null ? throwable.getCause() : throwable;
        LOG.error("Compaction request for column family \"{}\" failed.",
            columnFamily, cause);
      }
    });
  }

  public OMExecutionFlow getOmExecutionFlow() {
    return omExecutionFlow;
  }

  /**
   * OM Startup mode.
   */
  public enum StartupOption {
    REGUALR,
    BOOTSTRAP,
    FORCE_BOOTSTRAP
  }

  private enum State {
    INITIALIZED,
    BOOTSTRAPPING,
    RUNNING,
    STOPPED
  }
}
