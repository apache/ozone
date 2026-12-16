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

package org.apache.hadoop.ozone.om.request.bucket;

import static java.util.Collections.singletonList;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.PERMISSION_DENIED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.IOmMetadataReader;
import org.apache.hadoop.ozone.om.OmMetadataReader;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OMAuditLogger;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketPropertyRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.util.function.UncheckedAutoCloseableSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

/**
 * Tests where the requests that change or delete a bucket check ACLs.
 */
public class TestOMBucketRequestAclCheck extends BucketRequestTests {

  private static final String VOLUME = "test-volume";
  private static final String BUCKET = "test-bucket";
  private static final OzoneAcl ACL = OzoneAcl.parseAcl("user:bilbo:rw[ACCESS]");

  private OmMetadataReader omMetadataReader;

  static Stream<Arguments> requests() {
    return Stream.of(
        arguments(OMAction.DELETE_BUCKET, ACLType.DELETE, OMRequestTestUtils.createDeleteBucketRequest(VOLUME, BUCKET)),
        arguments(OMAction.SET_OWNER, ACLType.WRITE_ACL, setBucketPropertyRequest(bucketArgs().setOwnerName("bilbo"))),
        // WRITE as with Ranger: the mocked authorizer is not native
        arguments(OMAction.UPDATE_BUCKET, ACLType.WRITE,
            setBucketPropertyRequest(bucketArgs().setIsVersionEnabled(true))),
        arguments(OMAction.ADD_ACL, ACLType.WRITE_ACL, aclRequest(OMAction.ADD_ACL, VOLUME, BUCKET)),
        arguments(OMAction.REMOVE_ACL, ACLType.WRITE_ACL, aclRequest(OMAction.REMOVE_ACL, VOLUME, BUCKET)),
        arguments(OMAction.SET_ACL, ACLType.WRITE_ACL, aclRequest(OMAction.SET_ACL, VOLUME, BUCKET)));
  }

  private static OMRequest aclRequest(OMAction action, String volume, String bucket) {
    switch (action) {
    case ADD_ACL:
      return OMRequestTestUtils.createBucketAddAclRequest(volume, bucket, ACL);
    case REMOVE_ACL:
      return OMRequestTestUtils.createBucketRemoveAclRequest(volume, bucket, ACL);
    default:
      return OMRequestTestUtils.createBucketSetAclRequest(volume, bucket, singletonList(ACL));
    }
  }

  private static BucketArgs.Builder bucketArgs() {
    return BucketArgs.newBuilder().setVolumeName(VOLUME).setBucketName(BUCKET);
  }

  private static OMRequest setBucketPropertyRequest(BucketArgs.Builder args) {
    return OMRequest.newBuilder()
        .setClientId("client")
        .setCmdType(Type.SetBucketProperty)
        .setSetBucketPropertyRequest(SetBucketPropertyRequest.newBuilder().setBucketArgs(args))
        .build();
  }

  @BeforeEach
  void setupAcls() throws Exception {
    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    omMetadataReader = mock(OmMetadataReader.class);
    UncheckedAutoCloseableSupplier<IOmMetadataReader> rcOmMetadataReader = mock(UncheckedAutoCloseableSupplier.class);
    when(rcOmMetadataReader.get()).thenReturn(omMetadataReader);
    when(ozoneManager.getOmMetadataReader()).thenReturn(rcOmMetadataReader);
    OMRequestTestUtils.addVolumeAndBucketToDB(VOLUME, BUCKET, omMetadataManager);
  }

  @ParameterizedTest
  @MethodSource("requests")
  void testPreExecuteAclDenialIsAudited(OMAction action, ACLType aclType, OMRequest omRequest) throws Exception {
    denyAccess();
    OMClientRequest request = createRequest(omRequest);

    OMException e = assertThrows(OMException.class, () -> request.preExecute(ozoneManager));
    assertEquals(PERMISSION_DENIED, e.getResult());

    // OMExecutionFlow writes the audit builder of a request whose preExecute failed.
    OMAuditLogger.log(request.getAuditBuilder());
    ArgumentCaptor<AuditMessage> captor = ArgumentCaptor.forClass(AuditMessage.class);
    verify(auditLogger).logWrite(captor.capture());
    assertEquals(action.getAction(), captor.getValue().getOp());
    assertThat(captor.getValue().getFormattedMessage()).contains(VOLUME, BUCKET, "ret=FAILURE");
    assertEquals(0, omMetrics.getNumBucketUpdateFails());
  }

  @ParameterizedTest
  @MethodSource("requests")
  void testAclsCheckedOnlyInPreExecute(OMAction action, ACLType aclType, OMRequest omRequest) throws Exception {
    OMRequest preExecuted = createRequest(omRequest).preExecute(ozoneManager);
    verify(omMetadataReader).checkAcls(eq(OzoneObj.ResourceType.BUCKET), any(), eq(aclType),
        eq(VOLUME), eq(BUCKET), any(), any(), any(), any(), anyBoolean(), any());
    denyAccess();

    assertEquals(Status.OK, apply(preExecuted));
  }

  @ParameterizedTest
  @EnumSource(value = OMAction.class, names = {"ADD_ACL", "REMOVE_ACL", "SET_ACL"})
  void testChangesAclOfBucketCheckedInPreExecute(OMAction action) throws Exception {
    OzoneAcl otherAcl = OzoneAcl.parseAcl("user:frodo:rw[ACCESS]");
    String bucketKey = omMetadataManager.getBucketKey(VOLUME, BUCKET);
    OmBucketInfo.Builder bucket = omMetadataManager.getBucketTable().get(bucketKey).toBuilder();
    bucket.acls().set(action == OMAction.REMOVE_ACL ? Arrays.asList(ACL, otherAcl) : singletonList(otherAcl));
    omMetadataManager.getBucketTable().addCacheEntry(new CacheKey<>(bucketKey), CacheValue.get(1L, bucket.build()));
    VolumeBucket link = new VolumeBucket("link-volume", "link-bucket");
    when(ozoneManager.resolveBucketLink(eq(link), any(OMClientRequest.class)))
        .thenReturn(new ResolvedBucket(link, new VolumeBucket(VOLUME, BUCKET), "owner", BucketLayout.DEFAULT));
    OMRequest preExecuted = createRequest(aclRequest(action, link.getVolumeName(), link.getBucketName()))
        .preExecute(ozoneManager);
    verify(omMetadataReader).checkAcls(eq(OzoneObj.ResourceType.BUCKET), any(), eq(IAccessAuthorizer.ACLType.WRITE_ACL),
        eq(VOLUME), eq(BUCKET), any(), any(), any(), any(), anyBoolean(), any());

    // The link is replaced before the request is applied.
    when(ozoneManager.resolveBucketLink(eq(link)))
        .thenReturn(new ResolvedBucket(link, new VolumeBucket("other-volume", "other-bucket"), "owner",
            BucketLayout.DEFAULT));

    assertEquals(Status.OK, apply(preExecuted));
    List<OzoneAcl> expected = action == OMAction.ADD_ACL ? Arrays.asList(otherAcl, ACL)
        : singletonList(action == OMAction.SET_ACL ? ACL : otherAcl);
    assertThat(omMetadataManager.getBucketTable().get(bucketKey).getAcls())
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  private OMClientRequest createRequest(OMRequest omRequest) throws IOException {
    OMClientRequest request = OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager);
    request.setUGI(UserGroupInformation.getCurrentUser());
    return request;
  }

  private Status apply(OMRequest omRequest) throws IOException {
    return createRequest(omRequest).validateAndUpdateCache(ozoneManager, 100L).getOMResponse().getStatus();
  }

  private void denyAccess() throws IOException {
    when(omMetadataReader.checkAcls(any(), any(), any(), any(), any(), any(), any(), any(), any(), anyBoolean(), any()))
        .thenThrow(new OMException("denied", PERMISSION_DENIED));
  }
}
