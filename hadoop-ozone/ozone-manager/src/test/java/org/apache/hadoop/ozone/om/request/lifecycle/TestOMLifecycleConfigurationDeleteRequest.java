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

package org.apache.hadoop.ozone.om.request.lifecycle;

import static org.apache.hadoop.ozone.om.request.validation.ValidationContext.of;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.UUID;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleScanState;
import org.apache.hadoop.ozone.om.helpers.VolumeBucket;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.request.validation.ValidationContext;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManagerTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Test class for delete Lifecycle configuration request.
 */
public class TestOMLifecycleConfigurationDeleteRequest extends
    OMLifecycleConfigurationRequestTestBase {
  @Test
  public void testPreExecute() throws Exception {
    OMRequest omRequest = createDeleteLifecycleConfigurationRequest(
        UUID.randomUUID().toString(), UUID.randomUUID().toString());

    OMLifecycleConfigurationDeleteRequest request =
        new OMLifecycleConfigurationDeleteRequest(omRequest);

    // As user info gets added.
    assertNotEquals(omRequest, request.preExecute(ozoneManager));
  }

  @Test
  public void testPreExecuteWithLinkedBucket() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();
    String resolvedBucketName = bucketName + "-resolved";
    String resolvedVolumeName = volumeName + "-resolved";
    // Mock the bucket link resolution
    when(ozoneManager.resolveBucketLink(any(VolumeBucket.class), any(OMClientRequest.class)))
        .thenAnswer(i -> new ResolvedBucket(i.getArgument(0), 
            new VolumeBucket(resolvedVolumeName, resolvedBucketName),
            "owner", BucketLayout.FILE_SYSTEM_OPTIMIZED));

    OMRequest omRequest = createDeleteLifecycleConfigurationRequest(volumeName, bucketName);
    OMLifecycleConfigurationDeleteRequest request =
        new OMLifecycleConfigurationDeleteRequest(omRequest);
    OMRequest modifiedRequest = request.preExecute(ozoneManager);

    // Verify that the resolved volume and bucket names are used
    assertEquals(resolvedVolumeName,
        modifiedRequest.getDeleteLifecycleConfigurationRequest().getVolumeName());
    assertEquals(resolvedBucketName,
        modifiedRequest.getDeleteLifecycleConfigurationRequest().getBucketName());
  }

  @Test
  public void testValidateAndUpdateCache() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    // Create Volume and bucket entries in DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager);

    addLifecycleConfigurationToDB(volumeName, bucketName, "ownername");
    assertNotNull(omMetadataManager.getLifecycleConfigurationTable()
        .get(omMetadataManager.getBucketKey(volumeName, bucketName)));
    String bucketKey = omMetadataManager.getBucketKey(volumeName, bucketName);
    omMetadataManager.getLifecycleScanStateTable().put(bucketKey,
        new OmLifecycleScanState.Builder().setBucketKey(bucketKey).setScanStartTime(Time.now()).build());

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);

    OMLifecycleConfigurationDeleteRequest deleteRequest =
        new OMLifecycleConfigurationDeleteRequest(omRequest);

    deleteRequest.validateAndUpdateCache(ozoneManager, 1L);

    assertNull(omMetadataManager.getLifecycleConfigurationTable().get(
        omMetadataManager.getBucketKey(volumeName, bucketName)));
    assertNull(omMetadataManager.getLifecycleScanStateTable().get(bucketKey));
  }

  @Test
  public void testValidateAndUpdateCacheFailure() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    // Create Volume and bucket entries in DB.
    OMRequestTestUtils.addVolumeAndBucketToDB(volumeName, bucketName,
        omMetadataManager);

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);

    OMLifecycleConfigurationDeleteRequest deleteRequest =
        new OMLifecycleConfigurationDeleteRequest(omRequest);

    OMClientResponse omClientResponse = deleteRequest.validateAndUpdateCache(
        ozoneManager, 1L);

    OMResponse omResponse = omClientResponse.getOMResponse();
    assertEquals(
        OzoneManagerProtocolProtos.Status.LIFECYCLE_CONFIGURATION_NOT_FOUND,
        omResponse.getStatus());
  }

  private void addLifecycleConfigurationToDB(String volumeName,
      String bucketName, String ownerName) throws IOException {
    OMRequest originalRequest = setLifecycleConfigurationRequest(volumeName,
        bucketName, ownerName);

    OMLifecycleConfigurationSetRequest request =
        new OMLifecycleConfigurationSetRequest(originalRequest);

    OMRequest modifiedRequest = request.preExecute(ozoneManager);

    String lifecycleKey = omMetadataManager.getBucketKey(volumeName,
        bucketName);

    assertNull(omMetadataManager.getLifecycleConfigurationTable().get(
        lifecycleKey));

    request = new OMLifecycleConfigurationSetRequest(modifiedRequest);
    long txLogIndex = 1;

    request.validateAndUpdateCache(ozoneManager, txLogIndex);
  }

  @Test
  public void testDisallowDeleteLifecycleConfigurationBeforeFinalization() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    OMVersionManager versionManager = OMVersionManagerTestUtils.mockPreFinalizedOmVersionManager();
    ValidationContext ctx = of(versionManager, omMetadataManager);
    OMRequest request = createDeleteLifecycleConfigurationRequest(volumeName, bucketName);

    OMException ex = assertThrows(OMException.class, () ->
        OMLifecycleConfigurationDeleteRequest
            .disallowDeleteLifecycleConfigurationBeforeFinalization(request, ctx));

    assertEquals(OMException.ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION,
        ex.getResult());
  }

  @Test
  public void testPreExecuteNonNativeAuthorizerChecksWriteAcl() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(false);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);
    OMLifecycleConfigurationDeleteRequest request =
        spy(new OMLifecycleConfigurationDeleteRequest(omRequest));
    // Stub the ACL check so the branch can be asserted without a real authorizer.
    doNothing().when(request).checkAcls(eq(ozoneManager), eq(OzoneObj.ResourceType.BUCKET),
        eq(OzoneObj.StoreType.OZONE), eq(IAccessAuthorizer.ACLType.WRITE),
        eq(volumeName), eq(bucketName), isNull());

    request.preExecute(ozoneManager);

    verify(request).checkAcls(eq(ozoneManager), eq(OzoneObj.ResourceType.BUCKET),
        eq(OzoneObj.StoreType.OZONE), eq(IAccessAuthorizer.ACLType.WRITE),
        eq(volumeName), eq(bucketName), isNull());
  }

  @Test
  public void testPreExecuteNativeAuthorizerDeniesNonAdminNonOwner() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.getBucketOwner(eq(volumeName), eq(bucketName),
        any(IAccessAuthorizer.ACLType.class), any(OzoneObj.ResourceType.class)))
        .thenReturn("bucketOwner");
    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(false);
    when(ozoneManager.isOwner(any(UserGroupInformation.class), anyString())).thenReturn(false);

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);
    OMLifecycleConfigurationDeleteRequest request =
        new OMLifecycleConfigurationDeleteRequest(omRequest);
    request.setUGI(UserGroupInformation.createRemoteUser("regularUser"));

    OMException ex = assertThrows(OMException.class,
        () -> request.preExecute(ozoneManager));
    assertEquals(OMException.ResultCodes.PERMISSION_DENIED, ex.getResult());
  }

  @Test
  public void testPreExecuteNativeAuthorizerAllowsAdmin() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(true);

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);
    OMLifecycleConfigurationDeleteRequest request =
        new OMLifecycleConfigurationDeleteRequest(omRequest);
    request.setUGI(UserGroupInformation.createRemoteUser("adminUser"));

    assertNotNull(request.preExecute(ozoneManager));
  }

  @Test
  public void testPreExecuteNativeAuthorizerAllowsOwner() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    when(ozoneManager.getAclsEnabled()).thenReturn(true);
    IAccessAuthorizer authorizer = mock(IAccessAuthorizer.class);
    when(authorizer.isNative()).thenReturn(true);
    when(ozoneManager.getAccessAuthorizer()).thenReturn(authorizer);
    when(ozoneManager.getBucketOwner(eq(volumeName), eq(bucketName),
        any(IAccessAuthorizer.ACLType.class), any(OzoneObj.ResourceType.class)))
        .thenReturn("bucketOwner");
    when(ozoneManager.isAdmin(any(UserGroupInformation.class))).thenReturn(false);
    when(ozoneManager.isOwner(any(UserGroupInformation.class), eq("bucketOwner")))
        .thenReturn(true);

    OMRequest omRequest =
        createDeleteLifecycleConfigurationRequest(volumeName, bucketName);
    OMLifecycleConfigurationDeleteRequest request =
        new OMLifecycleConfigurationDeleteRequest(omRequest);
    request.setUGI(UserGroupInformation.createRemoteUser("ownerUser"));

    assertNotNull(request.preExecute(ozoneManager));
  }

  @Test
  public void testAllowDeleteLifecycleConfigurationAfterFinalization() throws Exception {
    String volumeName = UUID.randomUUID().toString();
    String bucketName = UUID.randomUUID().toString();

    OMVersionManager versionManager = OMVersionManagerTestUtils.mockFinalizedOmVersionManager();
    ValidationContext ctx = of(versionManager, omMetadataManager);
    OMRequest request = createDeleteLifecycleConfigurationRequest(volumeName, bucketName);

    OMRequest result = OMLifecycleConfigurationDeleteRequest
        .disallowDeleteLifecycleConfigurationBeforeFinalization(request, ctx);

    assertEquals(request, result);
  }
}
