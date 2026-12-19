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

package org.apache.hadoop.ozone.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.helpers.S3VolumeContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ObjectStore} S3 bucket creation.
 */
class TestObjectStore {

  private static final String BUCKET_NAME = "s3-bucket";

  private ClientProtocol proxy;
  private OzoneVolume s3Volume;
  private ObjectStore objectStore;

  @BeforeEach
  void setup() throws Exception {
    proxy = mock(ClientProtocol.class);
    s3Volume = mock(OzoneVolume.class);
    OmVolumeArgs volumeArgs = OmVolumeArgs.newBuilder()
        .setVolume("s3v")
        .setAdminName("admin")
        .setOwnerName("owner")
        .build();
    S3VolumeContext volumeContext = S3VolumeContext.newBuilder()
        .setOmVolumeArgs(volumeArgs)
        .setUserPrincipal("owner")
        .build();
    when(proxy.getS3VolumeContext()).thenReturn(volumeContext);
    when(proxy.buildOzoneVolume(volumeArgs)).thenReturn(s3Volume);

    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_S3G_DEFAULT_BUCKET_LAYOUT_KEY, BucketLayout.OBJECT_STORE.name());
    objectStore = new ObjectStore(conf, proxy);
  }

  @Test
  void testCreateS3BucketReusesVolumeOnPreFinalizedFallback() throws Exception {
    doThrow(new OMException("pre-finalized", ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION))
        .when(s3Volume)
        .createBucket(eq(BUCKET_NAME), argThat(args -> args.getBucketLayout() == BucketLayout.OBJECT_STORE));

    objectStore.createS3Bucket(BUCKET_NAME);

    verify(proxy, times(1)).getS3VolumeContext();
    verify(s3Volume).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.OBJECT_STORE));
    verify(s3Volume).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.LEGACY));
  }

  @Test
  void testCreateS3BucketWithExplicitLayoutDoesNotFallback() throws Exception {
    doThrow(new OMException("pre-finalized", ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION))
        .when(s3Volume)
        .createBucket(eq(BUCKET_NAME),
            argThat(args -> args.getBucketLayout() == BucketLayout.FILE_SYSTEM_OPTIMIZED));

    OMException ex = assertThrows(OMException.class,
        () -> objectStore.createS3Bucket(BUCKET_NAME, BucketLayout.FILE_SYSTEM_OPTIMIZED));

    assertEquals(ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION, ex.getResult());
    verify(proxy, times(1)).getS3VolumeContext();
    verify(s3Volume, never()).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.LEGACY));
  }

  @Test
  void testCreateS3BucketRejectsNullLayout() throws Exception {
    assertThrows(NullPointerException.class, () -> objectStore.createS3Bucket(BUCKET_NAME, (BucketLayout) null));

    verify(proxy, never()).getS3VolumeContext();
  }

  @Test
  void testCreateS3BucketKeepsTagsOnPreFinalizedFallback() throws Exception {
    Map<String, String> tags = ImmutableMap.of("team", "data-eng");
    doThrow(new OMException("pre-finalized", ResultCodes.NOT_SUPPORTED_OPERATION_PRIOR_FINALIZATION))
        .when(s3Volume)
        .createBucket(eq(BUCKET_NAME), argThat(args -> args.getBucketLayout() == BucketLayout.OBJECT_STORE));

    objectStore.createS3Bucket(BUCKET_NAME, tags);

    verify(s3Volume).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.OBJECT_STORE && tags.equals(args.getTags())));
    verify(s3Volume).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.LEGACY && tags.equals(args.getTags())));
  }

  @Test
  void testCreateS3BucketWithLayoutAndTags() throws Exception {
    Map<String, String> tags = ImmutableMap.of("team", "data-eng");

    objectStore.createS3Bucket(BUCKET_NAME, BucketLayout.FILE_SYSTEM_OPTIMIZED, tags);

    verify(s3Volume).createBucket(eq(BUCKET_NAME),
        argThat(args -> args.getBucketLayout() == BucketLayout.FILE_SYSTEM_OPTIMIZED && tags.equals(args.getTags())));
  }
}
