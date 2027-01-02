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

package org.apache.hadoop.ozone.s3.metrics;

import java.io.Closeable;
import java.util.Map;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.s3.S3GatewayConfigKeys;
import org.apache.hadoop.ozone.util.PerformanceMetrics;
import org.apache.hadoop.util.Time;

/**
 * This class maintains S3 Gateway related metrics.
 */
@InterfaceAudience.Private
@Metrics(about = "S3 Gateway Metrics", context = OzoneConsts.OZONE)
public final class S3GatewayMetrics implements Closeable, MetricsSource {

  public static final String SOURCE_NAME =
      S3GatewayMetrics.class.getSimpleName();

  // TODO: https://issues.apache.org/jira/browse/HDDS-13555
  @SuppressWarnings("PMD.SingularField")
  private MetricsRegistry registry;
  private static volatile S3GatewayMetrics instance;

  // BucketEndpoint
  private @Metric MutableCounterLong getBucketSuccess;
  private @Metric MutableCounterLong getBucketFailure;
  private @Metric MutableCounterLong createBucketSuccess;
  private @Metric MutableCounterLong createBucketFailure;
  private @Metric MutableCounterLong headBucketSuccess;
  private @Metric MutableCounterLong deleteBucketSuccess;
  private @Metric MutableCounterLong deleteBucketFailure;
  private @Metric MutableCounterLong getAclSuccess;
  private @Metric MutableCounterLong getAclFailure;
  private @Metric MutableCounterLong putAclSuccess;
  private @Metric MutableCounterLong putAclFailure;
  private @Metric MutableCounterLong listMultipartUploadsSuccess;
  private @Metric MutableCounterLong listMultipartUploadsFailure;
  private @Metric MutableCounterLong listKeyCount;

  // RootEndpoint
  private @Metric MutableCounterLong listS3BucketsSuccess;
  private @Metric MutableCounterLong listS3BucketsFailure;

  // ObjectEndpoint
  private @Metric MutableCounterLong createMultipartKeySuccess;
  private @Metric MutableCounterLong createMultipartKeyFailure;
  private @Metric MutableCounterLong copyObjectSuccess;
  private @Metric MutableCounterLong copyObjectFailure;
  private @Metric MutableCounterLong createKeySuccess;
  private @Metric MutableCounterLong createKeyFailure;
  private @Metric MutableCounterLong listPartsSuccess;
  private @Metric MutableCounterLong listPartsFailure;
  private @Metric MutableCounterLong getKeySuccess;
  private @Metric MutableCounterLong getKeyFailure;
  private @Metric MutableCounterLong headKeySuccess;
  private @Metric MutableCounterLong headKeyFailure;
  private @Metric MutableCounterLong initMultipartUploadSuccess;
  private @Metric MutableCounterLong initMultipartUploadFailure;
  private @Metric MutableCounterLong completeMultipartUploadSuccess;
  private @Metric MutableCounterLong completeMultipartUploadFailure;
  private @Metric MutableCounterLong abortMultipartUploadSuccess;
  private @Metric MutableCounterLong abortMultipartUploadFailure;
  private @Metric MutableCounterLong deleteKeySuccess;
  private @Metric MutableCounterLong deleteKeyFailure;
  private @Metric MutableCounterLong copyObjectSuccessLength;
  private @Metric MutableCounterLong putKeySuccessLength;
  private @Metric MutableCounterLong getKeySuccessLength;
  private @Metric MutableCounterLong getObjectTaggingSuccess;
  private @Metric MutableCounterLong getObjectTaggingFailure;
  private @Metric MutableCounterLong putObjectTaggingSuccess;
  private @Metric MutableCounterLong putObjectTaggingFailure;
  private @Metric MutableCounterLong deleteObjectTaggingSuccess;
  private @Metric MutableCounterLong deleteObjectTaggingFailure;
  private @Metric MutableCounterLong getObjectRetentionSuccess;
  private @Metric MutableCounterLong getObjectRetentionFailure;
  private @Metric MutableCounterLong putObjectRetentionSuccess;
  private @Metric MutableCounterLong putObjectRetentionFailure;
  private @Metric MutableCounterLong putObjectLegalHoldSuccess;
  private @Metric MutableCounterLong putObjectLegalHoldFailure;
  private @Metric MutableCounterLong getObjectLegalHoldSuccess;
  private @Metric MutableCounterLong getObjectLegalHoldFailure;
  private @Metric MutableCounterLong getBucketObjectLockConfigurationSuccess;
  private @Metric MutableCounterLong getBucketObjectLockConfigurationFailure;
  private @Metric MutableCounterLong getBucketTaggingSuccess;
  private @Metric MutableCounterLong getBucketTaggingFailure;
  private @Metric MutableCounterLong putBucketTaggingSuccess;
  private @Metric MutableCounterLong putBucketTaggingFailure;
  private @Metric MutableCounterLong deleteBucketTaggingSuccess;
  private @Metric MutableCounterLong deleteBucketTaggingFailure;
  private @Metric MutableCounterLong putBucketObjectLockConfigurationSuccess;
  private @Metric MutableCounterLong putBucketObjectLockConfigurationFailure;
  private @Metric MutableCounterLong putObjectAclSuccess;
  private @Metric MutableCounterLong putObjectAclFailure;
  private @Metric MutableCounterLong getObjectAttributesSuccess;
  private @Metric MutableCounterLong getObjectAttributesFailure;

  // S3 Gateway Latency Metrics
  // BucketEndpoint

  @Metric(about = "Latency for successfully retrieving an S3 bucket in " +
      "nanoseconds")
  private PerformanceMetrics getBucketSuccessLatencyNs;

  @Metric(about = "Latency for failing to retrieve an S3 bucket in nanoseconds")
  private PerformanceMetrics getBucketFailureLatencyNs;

  @Metric(about = "Latency for successfully creating an S3 bucket in " +
      "nanoseconds")
  private PerformanceMetrics createBucketSuccessLatencyNs;

  @Metric(about = "Latency for failing to create an S3 bucket in nanoseconds")
  private PerformanceMetrics createBucketFailureLatencyNs;

  @Metric(about = "Latency for successfully checking the existence of an " +
      "S3 bucket in nanoseconds")
  private PerformanceMetrics headBucketSuccessLatencyNs;

  @Metric(about = "Latency for successfully deleting an S3 bucket in " +
      "nanoseconds")
  private PerformanceMetrics deleteBucketSuccessLatencyNs;

  @Metric(about = "Latency for failing to delete an S3 bucket in nanoseconds")
  private PerformanceMetrics deleteBucketFailureLatencyNs;

  @Metric(about = "Latency for successfully retrieving an S3 bucket ACL " +
      "in nanoseconds")
  private PerformanceMetrics getAclSuccessLatencyNs;

  @Metric(about = "Latency for failing to retrieve an S3 bucket ACL " +
      "in nanoseconds")
  private PerformanceMetrics getAclFailureLatencyNs;

  @Metric(about = "Latency for successfully setting an S3 bucket ACL " +
      "in nanoseconds")
  private PerformanceMetrics putAclSuccessLatencyNs;

  @Metric(about = "Latency for failing to set an S3 bucket ACL " +
      "in nanoseconds")
  private PerformanceMetrics putAclFailureLatencyNs;

  @Metric(about = "Latency for successfully listing multipart uploads " +
      "in nanoseconds")
  private PerformanceMetrics listMultipartUploadsSuccessLatencyNs;

  @Metric(about = "Latency for failing to list multipart uploads " +
      "in nanoseconds")
  private PerformanceMetrics listMultipartUploadsFailureLatencyNs;

  // RootEndpoint

  @Metric(about = "Latency for successfully listing S3 buckets " +
      "in nanoseconds")
  private PerformanceMetrics listS3BucketsSuccessLatencyNs;

  @Metric(about = "Latency for failing to list S3 buckets " +
      "in nanoseconds")
  private PerformanceMetrics listS3BucketsFailureLatencyNs;

  // ObjectEndpoint

  @Metric(about = "Latency for successfully creating a multipart object key " +
      "in nanoseconds")
  private PerformanceMetrics createMultipartKeySuccessLatencyNs;

  @Metric(about = "Latency for failing to create a multipart object key in " +
      "nanoseconds")
  private PerformanceMetrics createMultipartKeyFailureLatencyNs;

  @Metric(about = "Latency for successfully copying an S3 object in " +
      "nanoseconds")
  private PerformanceMetrics copyObjectSuccessLatencyNs;

  @Metric(about = "Latency for failing to copy an S3 object in nanoseconds")
  private PerformanceMetrics copyObjectFailureLatencyNs;

  @Metric(about = "Latency for successfully creating an S3 object key in " +
      "nanoseconds")
  private PerformanceMetrics createKeySuccessLatencyNs;

  @Metric(about = "Latency for failing to create an S3 object key in " +
      "nanoseconds")
  private PerformanceMetrics createKeyFailureLatencyNs;

  @Metric(about = "Latency for successfully listing parts of a multipart " +
      "upload in nanoseconds")
  private PerformanceMetrics listPartsSuccessLatencyNs;

  @Metric(about = "Latency for failing to list parts of a multipart upload " +
      "in nanoseconds")
  private PerformanceMetrics listPartsFailureLatencyNs;

  @Metric(about = "Latency for successfully retrieving an S3 object in " +
      "nanoseconds")
  private PerformanceMetrics getKeySuccessLatencyNs;

  @Metric(about = "Latency for failing to retrieve an S3 object in nanoseconds")
  private PerformanceMetrics getKeyFailureLatencyNs;

  @Metric(about = "Latency for successfully retrieving metadata for an S3 " +
      "object in nanoseconds")
  private PerformanceMetrics headKeySuccessLatencyNs;

  @Metric(about = "Latency for failing to retrieve metadata for an S3 object " +
      "in nanoseconds")
  private PerformanceMetrics headKeyFailureLatencyNs;

  @Metric(about = "Latency for successfully initiating a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics initMultipartUploadSuccessLatencyNs;

  @Metric(about = "Latency for failing to initiate a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics initMultipartUploadFailureLatencyNs;

  @Metric(about = "Latency for successfully completing a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics completeMultipartUploadSuccessLatencyNs;

  @Metric(about = "Latency for failing to complete a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics completeMultipartUploadFailureLatencyNs;

  @Metric(about = "Latency for successfully aborting a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics abortMultipartUploadSuccessLatencyNs;

  @Metric(about = "Latency for failing to abort a multipart upload in " +
      "nanoseconds")
  private PerformanceMetrics abortMultipartUploadFailureLatencyNs;

  @Metric(about = "Latency for successfully deleting an S3 object in " +
      "nanoseconds")
  private PerformanceMetrics deleteKeySuccessLatencyNs;

  @Metric(about = "Latency for failing to delete an S3 object in nanoseconds")
  private PerformanceMetrics deleteKeyFailureLatencyNs;

  @Metric(about = "Latency for put metadata of an key in nanoseconds")
  private PerformanceMetrics putKeyMetadataLatencyNs;

  @Metric(about = "Latency for get metadata of an key in nanoseconds")
  private PerformanceMetrics getKeyMetadataLatencyNs;

  @Metric(about = "Latency for copy metadata of an key in nanoseconds")
  private PerformanceMetrics copyKeyMetadataLatencyNs;

  @Metric(about = "Latency for successful get object tagging of a key in nanoseconds")
  private PerformanceMetrics getObjectTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to get object tagging of a key in nanoseconds")
  private PerformanceMetrics getObjectTaggingFailureLatencyNs;

  @Metric(about = "Latency for successful put object tagging of a key in nanoseconds")
  private PerformanceMetrics putObjectTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to put object tagging of a key in nanoseconds")
  private PerformanceMetrics putObjectTaggingFailureLatencyNs;

  @Metric(about = "Latency for successful delete object tagging of a key in nanoseconds")
  private PerformanceMetrics deleteObjectTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to delete object tagging of a key in nanoseconds")
  private PerformanceMetrics deleteObjectTaggingFailureLatencyNs;

  @Metric(about = "Latency for successful get object retention of a key in nanoseconds")
  private PerformanceMetrics getObjectRetentionSuccessLatencyNs;

  @Metric(about = "Latency for failing to get object retention of a key in nanoseconds")
  private PerformanceMetrics getObjectRetentionFailureLatencyNs;

  @Metric(about = "Latency for successful put object retention of a key in nanoseconds")
  private PerformanceMetrics putObjectRetentionSuccessLatencyNs;

  @Metric(about = "Latency for failing to put object retention of a key in nanoseconds")
  private PerformanceMetrics putObjectRetentionFailureLatencyNs;

  @Metric(about = "Latency for successful put object legal hold of a key in nanoseconds")
  private PerformanceMetrics putObjectLegalHoldSuccessLatencyNs;

  @Metric(about = "Latency for failing to put object legal hold of a key in nanoseconds")
  private PerformanceMetrics putObjectLegalHoldFailureLatencyNs;

  @Metric(about = "Latency for successful get object legal hold of a key in nanoseconds")
  private PerformanceMetrics getObjectLegalHoldSuccessLatencyNs;

  @Metric(about = "Latency for failing to get object legal hold of a key in nanoseconds")
  private PerformanceMetrics getObjectLegalHoldFailureLatencyNs;

  @Metric(about = "Latency for successfully getting a bucket Object Lock configuration in nanoseconds")
  private PerformanceMetrics getBucketObjectLockConfigurationSuccessLatencyNs;

  @Metric(about = "Latency for failing to get a bucket Object Lock configuration in nanoseconds")
  private PerformanceMetrics getBucketObjectLockConfigurationFailureLatencyNs;

  @Metric(about = "Latency for successful get bucket tagging in nanoseconds")
  private PerformanceMetrics getBucketTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to get bucket tagging in nanoseconds")
  private PerformanceMetrics getBucketTaggingFailureLatencyNs;

  @Metric(about = "Latency for successful put bucket tagging in nanoseconds")
  private PerformanceMetrics putBucketTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to put bucket tagging in nanoseconds")
  private PerformanceMetrics putBucketTaggingFailureLatencyNs;

  @Metric(about = "Latency for successful delete bucket tagging in nanoseconds")
  private PerformanceMetrics deleteBucketTaggingSuccessLatencyNs;

  @Metric(about = "Latency for failing to delete bucket tagging in nanoseconds")
  private PerformanceMetrics deleteBucketTaggingFailureLatencyNs;

  @Metric(about = "Latency for successfully setting a bucket Object Lock configuration in nanoseconds")
  private PerformanceMetrics putBucketObjectLockConfigurationSuccessLatencyNs;

  @Metric(about = "Latency for failing to set a bucket Object Lock configuration in nanoseconds")
  private PerformanceMetrics putBucketObjectLockConfigurationFailureLatencyNs;

  @Metric(about = "Latency for successfully setting an S3 object ACL " +
      "in nanoseconds")
  private PerformanceMetrics putObjectAclSuccessLatencyNs;

  @Metric(about = "Latency for failing to set an S3 object ACL " +
      "in nanoseconds")
  private PerformanceMetrics putObjectAclFailureLatencyNs;

  @Metric(about = "Latency for successfully getting S3 object attributes in nanoseconds")
  private PerformanceMetrics getObjectAttributesSuccessLatencyNs;

  @Metric(about = "Latency for failing to get S3 object attributes in nanoseconds")
  private PerformanceMetrics getObjectAttributesFailureLatencyNs;

  private final Map<String, PerformanceMetrics> performanceMetrics;

  /**
   * Private constructor.
   */
  private S3GatewayMetrics(OzoneConfiguration conf) {
    this.registry = new MetricsRegistry(SOURCE_NAME);
    int[] intervals = conf.getInts(S3GatewayConfigKeys
        .OZONE_S3G_METRICS_PERCENTILES_INTERVALS_SECONDS_KEY);
    performanceMetrics = PerformanceMetrics.initializeMetrics(
        this, registry, "Ops", "Time", intervals);
  }

  @Override
  public void close() {
    IOUtils.closeQuietly(performanceMetrics.values());
  }

  /**
   * Create and returns S3 Gateway Metrics instance.
   *
   * @return S3GatewayMetrics
   */
  public static S3GatewayMetrics create(OzoneConfiguration conf) {
    S3GatewayMetrics local = instance;
    if (local == null) {
      synchronized (S3GatewayMetrics.class) {
        local = instance;
        if (local == null) {
          MetricsSystem ms = DefaultMetricsSystem.instance();
          local = ms.register(SOURCE_NAME, "S3 Gateway Metrics",
              new S3GatewayMetrics(conf));
          instance = local;
        }
      }
    }
    return local;
  }

  /**
   * Unregister the metrics instance.
   */
  public static void unRegister() {
    IOUtils.closeQuietly(instance);
    instance = null;
    MetricsSystem ms = DefaultMetricsSystem.instance();
    ms.unregisterSource(SOURCE_NAME);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    MetricsRecordBuilder recordBuilder = collector.addRecord(SOURCE_NAME);

    // BucketEndpoint
    getBucketSuccess.snapshot(recordBuilder, true);
    getBucketSuccessLatencyNs.snapshot(recordBuilder, true);
    getBucketFailure.snapshot(recordBuilder, true);
    getBucketFailureLatencyNs.snapshot(recordBuilder, true);
    createBucketSuccess.snapshot(recordBuilder, true);
    createBucketSuccessLatencyNs.snapshot(recordBuilder, true);
    createBucketFailure.snapshot(recordBuilder, true);
    createBucketFailureLatencyNs.snapshot(recordBuilder, true);
    headBucketSuccess.snapshot(recordBuilder, true);
    headBucketSuccessLatencyNs.snapshot(recordBuilder, true);
    deleteBucketSuccess.snapshot(recordBuilder, true);
    deleteBucketSuccessLatencyNs.snapshot(recordBuilder, true);
    deleteBucketFailure.snapshot(recordBuilder, true);
    deleteBucketFailureLatencyNs.snapshot(recordBuilder, true);
    getAclSuccess.snapshot(recordBuilder, true);
    getAclSuccessLatencyNs.snapshot(recordBuilder, true);
    getAclFailure.snapshot(recordBuilder, true);
    getAclFailureLatencyNs.snapshot(recordBuilder, true);
    putAclSuccess.snapshot(recordBuilder, true);
    putAclSuccessLatencyNs.snapshot(recordBuilder, true);
    putAclFailure.snapshot(recordBuilder, true);
    putAclFailureLatencyNs.snapshot(recordBuilder, true);
    listMultipartUploadsSuccess.snapshot(recordBuilder, true);
    listMultipartUploadsSuccessLatencyNs.snapshot(recordBuilder, true);
    listMultipartUploadsFailure.snapshot(recordBuilder, true);
    listMultipartUploadsFailureLatencyNs.snapshot(recordBuilder, true);

    // RootEndpoint
    listS3BucketsSuccess.snapshot(recordBuilder, true);
    listS3BucketsSuccessLatencyNs.snapshot(recordBuilder, true);
    listS3BucketsFailure.snapshot(recordBuilder, true);
    listS3BucketsFailureLatencyNs.snapshot(recordBuilder, true);

    // ObjectEndpoint
    createMultipartKeySuccess.snapshot(recordBuilder, true);
    createMultipartKeySuccessLatencyNs.snapshot(recordBuilder, true);
    createMultipartKeyFailure.snapshot(recordBuilder, true);
    createMultipartKeyFailureLatencyNs.snapshot(recordBuilder, true);
    copyObjectSuccess.snapshot(recordBuilder, true);
    copyObjectSuccessLatencyNs.snapshot(recordBuilder, true);
    copyObjectFailure.snapshot(recordBuilder, true);
    copyObjectFailureLatencyNs.snapshot(recordBuilder, true);
    createKeySuccess.snapshot(recordBuilder, true);
    createKeySuccessLatencyNs.snapshot(recordBuilder, true);
    createKeyFailure.snapshot(recordBuilder, true);
    createKeyFailureLatencyNs.snapshot(recordBuilder, true);
    listPartsSuccess.snapshot(recordBuilder, true);
    listPartsSuccessLatencyNs.snapshot(recordBuilder, true);
    listPartsFailure.snapshot(recordBuilder, true);
    listPartsFailureLatencyNs.snapshot(recordBuilder, true);
    getKeySuccess.snapshot(recordBuilder, true);
    getKeySuccessLatencyNs.snapshot(recordBuilder, true);
    getKeyFailure.snapshot(recordBuilder, true);
    getKeyFailureLatencyNs.snapshot(recordBuilder, true);
    headKeySuccess.snapshot(recordBuilder, true);
    headKeySuccessLatencyNs.snapshot(recordBuilder, true);
    headKeyFailure.snapshot(recordBuilder, true);
    headKeyFailureLatencyNs.snapshot(recordBuilder, true);
    initMultipartUploadSuccess.snapshot(recordBuilder, true);
    initMultipartUploadSuccessLatencyNs.snapshot(recordBuilder, true);
    initMultipartUploadFailure.snapshot(recordBuilder, true);
    initMultipartUploadFailureLatencyNs.snapshot(recordBuilder, true);
    completeMultipartUploadSuccess.snapshot(recordBuilder, true);
    completeMultipartUploadSuccessLatencyNs.snapshot(recordBuilder, true);
    completeMultipartUploadFailure.snapshot(recordBuilder, true);
    completeMultipartUploadFailureLatencyNs.snapshot(recordBuilder, true);
    abortMultipartUploadSuccess.snapshot(recordBuilder, true);
    abortMultipartUploadSuccessLatencyNs.snapshot(recordBuilder, true);
    abortMultipartUploadFailure.snapshot(recordBuilder, true);
    abortMultipartUploadFailureLatencyNs.snapshot(recordBuilder, true);
    deleteKeySuccess.snapshot(recordBuilder, true);
    deleteKeySuccessLatencyNs.snapshot(recordBuilder, true);
    deleteKeyFailure.snapshot(recordBuilder, true);
    deleteKeyFailureLatencyNs.snapshot(recordBuilder, true);
    putKeyMetadataLatencyNs.snapshot(recordBuilder, true);
    getKeyMetadataLatencyNs.snapshot(recordBuilder, true);
    copyKeyMetadataLatencyNs.snapshot(recordBuilder, true);
    copyObjectSuccessLength.snapshot(recordBuilder, true);
    putKeySuccessLength.snapshot(recordBuilder, true);
    getKeySuccessLength.snapshot(recordBuilder, true);
    listKeyCount.snapshot(recordBuilder, true);
    getObjectTaggingSuccess.snapshot(recordBuilder, true);
    getObjectTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    getObjectTaggingFailure.snapshot(recordBuilder, true);
    getObjectTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    putObjectTaggingSuccess.snapshot(recordBuilder, true);
    putObjectTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    putObjectTaggingFailure.snapshot(recordBuilder, true);
    putObjectTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    deleteObjectTaggingSuccess.snapshot(recordBuilder, true);
    deleteObjectTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    deleteObjectTaggingFailure.snapshot(recordBuilder, true);
    deleteObjectTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    getObjectRetentionSuccess.snapshot(recordBuilder, true);
    getObjectRetentionSuccessLatencyNs.snapshot(recordBuilder, true);
    getObjectRetentionFailure.snapshot(recordBuilder, true);
    getObjectRetentionFailureLatencyNs.snapshot(recordBuilder, true);
    putObjectRetentionSuccess.snapshot(recordBuilder, true);
    putObjectRetentionSuccessLatencyNs.snapshot(recordBuilder, true);
    putObjectRetentionFailure.snapshot(recordBuilder, true);
    putObjectRetentionFailureLatencyNs.snapshot(recordBuilder, true);
    putObjectLegalHoldSuccess.snapshot(recordBuilder, true);
    putObjectLegalHoldSuccessLatencyNs.snapshot(recordBuilder, true);
    putObjectLegalHoldFailure.snapshot(recordBuilder, true);
    putObjectLegalHoldFailureLatencyNs.snapshot(recordBuilder, true);
    getObjectLegalHoldSuccess.snapshot(recordBuilder, true);
    getObjectLegalHoldSuccessLatencyNs.snapshot(recordBuilder, true);
    getObjectLegalHoldFailure.snapshot(recordBuilder, true);
    getObjectLegalHoldFailureLatencyNs.snapshot(recordBuilder, true);
    getBucketObjectLockConfigurationSuccess.snapshot(recordBuilder, true);
    getBucketObjectLockConfigurationSuccessLatencyNs.snapshot(recordBuilder, true);
    getBucketObjectLockConfigurationFailure.snapshot(recordBuilder, true);
    getBucketObjectLockConfigurationFailureLatencyNs.snapshot(recordBuilder, true);
    getBucketTaggingSuccess.snapshot(recordBuilder, true);
    getBucketTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    getBucketTaggingFailure.snapshot(recordBuilder, true);
    getBucketTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    putBucketTaggingSuccess.snapshot(recordBuilder, true);
    putBucketTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    putBucketTaggingFailure.snapshot(recordBuilder, true);
    putBucketTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    deleteBucketTaggingSuccess.snapshot(recordBuilder, true);
    deleteBucketTaggingSuccessLatencyNs.snapshot(recordBuilder, true);
    deleteBucketTaggingFailure.snapshot(recordBuilder, true);
    deleteBucketTaggingFailureLatencyNs.snapshot(recordBuilder, true);
    putBucketObjectLockConfigurationSuccess.snapshot(recordBuilder, true);
    putBucketObjectLockConfigurationSuccessLatencyNs.snapshot(recordBuilder, true);
    putBucketObjectLockConfigurationFailure.snapshot(recordBuilder, true);
    putBucketObjectLockConfigurationFailureLatencyNs.snapshot(recordBuilder, true);
    putObjectAclSuccess.snapshot(recordBuilder, true);
    putObjectAclSuccessLatencyNs.snapshot(recordBuilder, true);
    putObjectAclFailure.snapshot(recordBuilder, true);
    putObjectAclFailureLatencyNs.snapshot(recordBuilder, true);
    getObjectAttributesSuccess.snapshot(recordBuilder, true);
    getObjectAttributesSuccessLatencyNs.snapshot(recordBuilder, true);
    getObjectAttributesFailure.snapshot(recordBuilder, true);
    getObjectAttributesFailureLatencyNs.snapshot(recordBuilder, true);
  }

  // INC and UPDATE
  // BucketEndpoint

  public long updateGetBucketSuccessStats(long startNanos) {
    getBucketSuccess.incr();
    return updateAndGetStats(getBucketSuccessLatencyNs, startNanos);
  }

  public void updateGetBucketFailureStats(long startNanos) {
    getBucketFailure.incr();
    getBucketFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateCreateBucketSuccessStats(long startNanos) {
    createBucketSuccess.incr();
    createBucketSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateCreateBucketFailureStats(long startNanos) {
    createBucketFailure.incr();
    createBucketFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateHeadBucketSuccessStats(long startNanos) {
    headBucketSuccess.incr();
    headBucketSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteBucketSuccessStats(long startNanos) {
    deleteBucketSuccess.incr();
    deleteBucketSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteBucketFailureStats(long startNanos) {
    deleteBucketFailure.incr();
    deleteBucketFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetAclSuccessStats(long startNanos) {
    getAclSuccess.incr();
    getAclSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetAclFailureStats(long startNanos) {
    getAclFailure.incr();
    getAclFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutAclSuccessStats(long startNanos) {
    putAclSuccess.incr();
    putAclSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutAclFailureStats(long startNanos) {
    putAclFailure.incr();
    putAclFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void incListKeyCount(int count) {
    listKeyCount.incr(count);
  }

  public void updateListMultipartUploadsSuccessStats(long startNanos) {
    listMultipartUploadsSuccess.incr();
    listMultipartUploadsSuccessLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateListMultipartUploadsFailureStats(long startNanos) {
    listMultipartUploadsFailure.incr();
    listMultipartUploadsFailureLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  // RootEndpoint

  public void updateListS3BucketsSuccessStats(long startNanos) {
    listS3BucketsSuccess.incr();
    listS3BucketsSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateListS3BucketsFailureStats(long startNanos) {
    listS3BucketsFailure.incr();
    listS3BucketsFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  // ObjectEndpoint

  public long updateCreateMultipartKeySuccessStats(long startNanos) {
    createMultipartKeySuccess.incr();
    return updateAndGetStats(createMultipartKeySuccessLatencyNs, startNanos);
  }

  public void updateCreateMultipartKeyFailureStats(long startNanos) {
    createMultipartKeyFailure.incr();
    createMultipartKeyFailureLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public long updateCopyObjectSuccessStats(long startNanos) {
    copyObjectSuccess.incr();
    return updateAndGetStats(copyObjectSuccessLatencyNs, startNanos);
  }

  public void updateCopyObjectFailureStats(long startNanos) {
    copyObjectFailure.incr();
    copyObjectFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public long updateCreateKeySuccessStats(long startNanos) {
    createKeySuccess.incr();
    return updateAndGetStats(createKeySuccessLatencyNs, startNanos);
  }

  public void updateCreateKeyFailureStats(long startNanos) {
    createKeyFailure.incr();
    createKeyFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public long updateListPartsSuccessStats(long startNanos) {
    listPartsSuccess.incr();
    return updateAndGetStats(listPartsSuccessLatencyNs, startNanos);
  }

  public void updateListPartsFailureStats(long startNanos) {
    listPartsFailure.incr();
    listPartsFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public long updateGetKeySuccessStats(long startNanos) {
    getKeySuccess.incr();
    return updateAndGetStats(getKeySuccessLatencyNs, startNanos);
  }

  public void updateGetKeyFailureStats(long startNanos) {
    getKeyFailure.incr();
    getKeyFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateHeadKeySuccessStats(long startNanos) {
    headKeySuccess.incr();
    headKeySuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateHeadKeyFailureStats(long startNanos) {
    headKeyFailure.incr();
    headKeyFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateInitMultipartUploadSuccessStats(long startNanos) {
    initMultipartUploadSuccess.incr();
    initMultipartUploadSuccessLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateInitMultipartUploadFailureStats(long startNanos) {
    initMultipartUploadFailure.incr();
    initMultipartUploadFailureLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateCompleteMultipartUploadSuccessStats(long startNanos) {
    completeMultipartUploadSuccess.incr();
    completeMultipartUploadSuccessLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateCompleteMultipartUploadFailureStats(long startNanos) {
    completeMultipartUploadFailure.incr();
    completeMultipartUploadFailureLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateAbortMultipartUploadSuccessStats(long startNanos) {
    abortMultipartUploadSuccess.incr();
    abortMultipartUploadSuccessLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateAbortMultipartUploadFailureStats(long startNanos) {
    abortMultipartUploadFailure.incr();
    abortMultipartUploadFailureLatencyNs.add(
        Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteKeySuccessStats(long startNanos) {
    deleteKeySuccess.incr();
    deleteKeySuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteKeyFailureStats(long startNanos) {
    deleteKeyFailure.incr();
    deleteKeyFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public long updateGetKeyMetadataStats(long startNanos) {
    return updateAndGetStats(getKeyMetadataLatencyNs, startNanos);
  }

  public long updateCopyKeyMetadataStats(long startNanos) {
    return updateAndGetStats(copyKeyMetadataLatencyNs, startNanos);
  }

  public long updatePutKeyMetadataStats(long startNanos) {
    return updateAndGetStats(putKeyMetadataLatencyNs, startNanos);
  }

  public void incCopyObjectSuccessLength(long bytes) {
    copyObjectSuccessLength.incr(bytes);
  }

  public void incPutKeySuccessLength(long bytes) {
    putKeySuccessLength.incr(bytes);
  }

  public void incGetKeySuccessLength(long bytes) {
    getKeySuccessLength.incr(bytes);
  }

  public void updateGetObjectTaggingSuccessStats(long startNanos) {
    this.getObjectTaggingSuccess.incr();
    this.getObjectTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectTaggingFailureStats(long startNanos) {
    this.getObjectTaggingFailure.incr();
    this.getObjectTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectTaggingSuccessStats(long startNanos) {
    this.putObjectTaggingSuccess.incr();
    this.putObjectTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectTaggingFailureStats(long startNanos) {
    this.putObjectTaggingFailure.incr();
    this.putObjectTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteObjectTaggingSuccessStats(long startNanos) {
    this.deleteObjectTaggingSuccess.incr();
    this.deleteObjectTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteObjectTaggingFailureStats(long startNanos) {
    this.deleteObjectTaggingFailure.incr();
    this.deleteObjectTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectRetentionSuccessStats(long startNanos) {
    this.getObjectRetentionSuccess.incr();
    this.getObjectRetentionSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectRetentionFailureStats(long startNanos) {
    this.getObjectRetentionFailure.incr();
    this.getObjectRetentionFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectRetentionSuccessStats(long startNanos) {
    this.putObjectRetentionSuccess.incr();
    this.putObjectRetentionSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectRetentionFailureStats(long startNanos) {
    this.putObjectRetentionFailure.incr();
    this.putObjectRetentionFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectLegalHoldSuccessStats(long startNanos) {
    this.putObjectLegalHoldSuccess.incr();
    this.putObjectLegalHoldSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectLegalHoldFailureStats(long startNanos) {
    this.putObjectLegalHoldFailure.incr();
    this.putObjectLegalHoldFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectLegalHoldSuccessStats(long startNanos) {
    this.getObjectLegalHoldSuccess.incr();
    this.getObjectLegalHoldSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectLegalHoldFailureStats(long startNanos) {
    this.getObjectLegalHoldFailure.incr();
    this.getObjectLegalHoldFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetBucketObjectLockConfigurationSuccessStats(long startNanos) {
    getBucketObjectLockConfigurationSuccess.incr();
    updateAndGetStats(getBucketObjectLockConfigurationSuccessLatencyNs, startNanos);
  }

  public void updateGetBucketObjectLockConfigurationFailureStats(long startNanos) {
    getBucketObjectLockConfigurationFailure.incr();
    updateAndGetStats(getBucketObjectLockConfigurationFailureLatencyNs, startNanos);
  }

  public void updateGetBucketTaggingSuccessStats(long startNanos) {
    this.getBucketTaggingSuccess.incr();
    this.getBucketTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetBucketTaggingFailureStats(long startNanos) {
    this.getBucketTaggingFailure.incr();
    this.getBucketTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutBucketTaggingSuccessStats(long startNanos) {
    this.putBucketTaggingSuccess.incr();
    this.putBucketTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutBucketTaggingFailureStats(long startNanos) {
    this.putBucketTaggingFailure.incr();
    this.putBucketTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteBucketTaggingSuccessStats(long startNanos) {
    this.deleteBucketTaggingSuccess.incr();
    this.deleteBucketTaggingSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateDeleteBucketTaggingFailureStats(long startNanos) {
    this.deleteBucketTaggingFailure.incr();
    this.deleteBucketTaggingFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutBucketObjectLockConfigurationSuccessStats(long startNanos) {
    putBucketObjectLockConfigurationSuccess.incr();
    updateAndGetStats(putBucketObjectLockConfigurationSuccessLatencyNs, startNanos);
  }

  public void updatePutBucketObjectLockConfigurationFailureStats(long startNanos) {
    putBucketObjectLockConfigurationFailure.incr();
    updateAndGetStats(putBucketObjectLockConfigurationFailureLatencyNs, startNanos);
  }

  public void updatePutObjectAclSuccessStats(long startNanos) {
    this.putObjectAclSuccess.incr();
    this.putObjectAclSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updatePutObjectAclFailureStats(long startNanos) {
    this.putObjectAclFailure.incr();
    this.putObjectAclFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectAttributesSuccessStats(long startNanos) {
    this.getObjectAttributesSuccess.incr();
    this.getObjectAttributesSuccessLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  public void updateGetObjectAttributesFailureStats(long startNanos) {
    this.getObjectAttributesFailure.incr();
    this.getObjectAttributesFailureLatencyNs.add(Time.monotonicNowNanos() - startNanos);
  }

  // GET
  public long getListS3BucketsSuccess() {
    return listS3BucketsSuccess.value();
  }

  public long getHeadBucketSuccess() {
    return headBucketSuccess.value();
  }

  public long getHeadKeySuccess() {
    return headKeySuccess.value();
  }

  public long getGetBucketSuccess() {
    return getBucketSuccess.value();
  }

  public long getGetBucketFailure() {
    return getBucketFailure.value();
  }

  public long getCreateBucketSuccess() {
    return createBucketSuccess.value();
  }

  public long getCreateBucketFailure() {
    return createBucketFailure.value();
  }

  public long getDeleteBucketSuccess() {
    return deleteBucketSuccess.value();
  }

  public long getDeleteBucketFailure() {
    return deleteBucketFailure.value();
  }

  public long getGetAclSuccess() {
    return getAclSuccess.value();
  }

  public long getGetAclFailure() {
    return getAclFailure.value();
  }

  public long getPutAclSuccess() {
    return putAclSuccess.value();
  }

  public long getPutAclFailure() {
    return putAclFailure.value();
  }

  public long getListMultipartUploadsSuccess() {
    return listMultipartUploadsSuccess.value();
  }

  public long getListMultipartUploadsFailure() {
    return listMultipartUploadsFailure.value();
  }

  public long getCreateMultipartKeySuccess() {
    return createMultipartKeySuccess.value();
  }

  public long getCreateMultipartKeyFailure() {
    return createMultipartKeyFailure.value();
  }

  public long getCompleteMultiPartUploadSuccess() {
    return completeMultipartUploadSuccess.value();
  }

  public long getCompleteMultiPartUploadFailure() {
    return completeMultipartUploadFailure.value();
  }

  public long getListPartsSuccess() {
    return listPartsSuccess.value();
  }

  public long getListPartsFailure() {
    return listPartsFailure.value();
  }

  public long getCopyObjectSuccess() {
    return copyObjectSuccess.value();
  }

  public long getCopyObjectFailure() {
    return copyObjectFailure.value();
  }

  public long getCreateKeyFailure() {
    return createKeyFailure.value();
  }

  public long getCreateKeySuccess() {
    return createKeySuccess.value();
  }

  public long getInitMultiPartUploadSuccess() {
    return initMultipartUploadSuccess.value();
  }

  public long getInitMultiPartUploadFailure() {
    return initMultipartUploadFailure.value();
  }

  public long getDeleteKeySuccess() {
    return deleteKeySuccess.value();
  }

  public long getDeleteKeyFailure() {
    return deleteKeyFailure.value();
  }

  public long getGetKeyFailure() {
    return getKeyFailure.value();
  }

  public long getGetKeySuccess() {
    return getKeySuccess.value();
  }

  public long getAbortMultiPartUploadSuccess() {
    return abortMultipartUploadSuccess.value();
  }

  public long getAbortMultiPartUploadFailure() {
    return abortMultipartUploadFailure.value();
  }

  public long getHeadKeyFailure() {
    return headKeyFailure.value();
  }

  public long getListS3BucketsFailure() {
    return listS3BucketsFailure.value();
  }

  public long getGetObjectTaggingSuccess() {
    return getObjectTaggingSuccess.value();
  }

  public long getGetObjectTaggingFailure() {
    return getObjectTaggingFailure.value();
  }

  public long getPutObjectTaggingSuccess() {
    return putObjectTaggingSuccess.value();
  }

  public long getPutObjectTaggingFailure() {
    return putObjectTaggingFailure.value();
  }

  public long getDeleteObjectTaggingSuccess() {
    return deleteObjectTaggingSuccess.value();
  }

  public long getDeleteObjectTaggingFailure() {
    return deleteObjectTaggingFailure.value();
  }

  public long getGetObjectRetentionSuccess() {
    return getObjectRetentionSuccess.value();
  }

  public long getGetObjectRetentionFailure() {
    return getObjectRetentionFailure.value();
  }

  public long getPutObjectLegalHoldSuccess() {
    return putObjectLegalHoldSuccess.value();
  }

  public long getPutObjectLegalHoldFailure() {
    return putObjectLegalHoldFailure.value();
  }

  public long getGetObjectLegalHoldSuccess() {
    return getObjectLegalHoldSuccess.value();
  }

  public long getGetObjectLegalHoldFailure() {
    return getObjectLegalHoldFailure.value();
  }

  public long getGetBucketTaggingSuccess() {
    return getBucketTaggingSuccess.value();
  }

  public long getGetBucketTaggingFailure() {
    return getBucketTaggingFailure.value();
  }

  public long getPutBucketTaggingSuccess() {
    return putBucketTaggingSuccess.value();
  }

  public long getPutBucketTaggingFailure() {
    return putBucketTaggingFailure.value();
  }

  public long getDeleteBucketTaggingSuccess() {
    return deleteBucketTaggingSuccess.value();
  }

  public long getDeleteBucketTaggingFailure() {
    return deleteBucketTaggingFailure.value();
  }

  private long updateAndGetStats(PerformanceMetrics metric, long startNanos) {
    long value = Time.monotonicNowNanos() - startNanos;
    metric.add(value);
    return value;
  }

  public static S3GatewayMetrics getMetrics() {
    return instance;
  }
}
