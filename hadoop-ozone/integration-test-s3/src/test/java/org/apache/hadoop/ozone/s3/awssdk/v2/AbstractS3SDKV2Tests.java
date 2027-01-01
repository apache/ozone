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

package org.apache.hadoop.ozone.s3.awssdk.v2;

import static org.apache.hadoop.ozone.OzoneConsts.MB;
import static org.apache.hadoop.ozone.s3.awssdk.S3SDKTestUtils.calculateDigest;
import static org.apache.hadoop.ozone.s3.awssdk.S3SDKTestUtils.createFile;
import static org.apache.hadoop.ozone.s3.awssdk.S3SDKTestUtils.getOmKeyModificationTime;
import static org.apache.hadoop.ozone.s3.awssdk.S3SDKTestUtils.getOmPartModificationTime;
import static org.apache.hadoop.ozone.s3.util.S3Utils.stripQuotes;
import static org.apache.http.HttpStatus.SC_BAD_REQUEST;
import static org.apache.http.HttpStatus.SC_OK;
import static org.apache.http.HttpStatus.SC_PARTIAL_CONTENT;
import static org.apache.http.HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static software.amazon.awssdk.core.sync.RequestBody.fromString;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.xml.bind.DatatypeConverter;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.client.DefaultReplicationConfig;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.OzoneQuota;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.StorageType;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmMultipartKeyInfo;
import org.apache.hadoop.ozone.om.service.KeyLifecycleService;
import org.apache.hadoop.ozone.s3.MultiS3GatewayService;
import org.apache.hadoop.ozone.s3.S3ClientFactory;
import org.apache.hadoop.ozone.s3.S3GatewayConfigKeys;
import org.apache.hadoop.ozone.s3.awssdk.S3SDKTestUtils;
import org.apache.hadoop.ozone.s3.endpoint.S3Owner;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.RFC1123Util;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.ClusterForTests;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.AbortIncompleteMultipartUpload;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.BucketLifecycleConfiguration;
import software.amazon.awssdk.services.s3.model.BucketType;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DataRedundancy;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteBucketTaggingRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.EncodingType;
import software.amazon.awssdk.services.s3.model.ExpirationStatus;
import software.amazon.awssdk.services.s3.model.GetBucketAclRequest;
import software.amazon.awssdk.services.s3.model.GetBucketLifecycleConfigurationResponse;
import software.amazon.awssdk.services.s3.model.GetBucketTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetBucketTaggingResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.Grant;
import software.amazon.awssdk.services.s3.model.Grantee;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.LifecycleExpiration;
import software.amazon.awssdk.services.s3.model.LifecycleRule;
import software.amazon.awssdk.services.s3.model.LifecycleRuleAndOperator;
import software.amazon.awssdk.services.s3.model.LifecycleRuleFilter;
import software.amazon.awssdk.services.s3.model.ListBucketsRequest;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListDirectoryBucketsRequest;
import software.amazon.awssdk.services.s3.model.ListDirectoryBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.ListPartsResponse;
import software.amazon.awssdk.services.s3.model.LocationType;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.MultipartUpload;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.NoSuchUploadException;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.Owner;
import software.amazon.awssdk.services.s3.model.Part;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutBucketAclRequest;
import software.amazon.awssdk.services.s3.model.PutBucketTaggingRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;
import software.amazon.awssdk.services.s3.model.Type;
import software.amazon.awssdk.services.s3.model.UploadPartCopyRequest;
import software.amazon.awssdk.services.s3.model.UploadPartCopyResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.CompleteMultipartUploadPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.CreateMultipartUploadPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.DeleteObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.HeadBucketPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.HeadObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedCompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedCreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedDeleteObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedHeadBucketRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedHeadObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedUploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.UploadPartPresignRequest;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedFileUpload;
import software.amazon.awssdk.transfer.s3.model.DownloadFileRequest;
import software.amazon.awssdk.transfer.s3.model.FileDownload;
import software.amazon.awssdk.transfer.s3.model.ResumableFileDownload;
import software.amazon.awssdk.utils.IoUtils;

/**
 * This is an abstract class to test the AWS Java S3 SDK operations.
 * This class should be extended for OM standalone and OM HA (Ratis) cluster setup.
 *
 * The test scenarios are adapted from
 * - https://github.com/awsdocs/aws-doc-sdk-examples/tree/main/javav2/example_code/s3/src/main/java/com/example/s3
 * - https://github.com/ceph/s3-tests
 *
 * TODO: Add tests to different types of S3 client (Async client, CRT-based client)
 *  See:
 *   - https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/examples-s3.html
 *   - https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/asynchronous.html
 *   - https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/crt-based-s3-client.html
 */
@TestMethodOrder(MethodOrderer.MethodName.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class AbstractS3SDKV2Tests extends OzoneTestBase implements ClusterForTests.TestCase {

  /**
   * Test-only key for the {@code host:port} http address of a gateway, outside the proxy, that has
   * {@code ozone.client.ec.parallel.read.enabled} set.
   */
  public static final String EC_PARALLEL_READ_S3G_HTTP_ADDRESS_KEY = "ozone.test.s3g.ec.parallel.read.http.address";

  private static final ExecutionAttribute<SdkBytes> ERROR_RESPONSE_BODY =
      new ExecutionAttribute<>("Conditional error XML");
  private static final int MAX_UPLOADS_LIMIT = 1000;
  private static final String READ_CONSISTENCY_HEADER =
      "x-ozone-read-consistency";
  private static final String LOCAL_LEASE_LOG_LIMIT_HEADER =
      "x-ozone-local-lease-log-limit";

  private MiniOzoneCluster cluster;
  private S3Client s3Client;
  private S3AsyncClient s3AsyncClient;

  @BeforeAll
  void createClient() throws Exception {
    cluster = cluster();
    S3ClientFactory s3Factory = new S3ClientFactory(cluster.getConf());
    s3Client = s3Factory.createS3ClientV2();
    s3AsyncClient = s3Factory.createS3AsyncClientV2();
  }

  private void captureErrorXml(AwsRequestOverrideConfiguration.Builder overrides) {
    overrides.addPlugin(c -> c.overrideConfiguration(o -> o.addExecutionInterceptor(new ExecutionInterceptor() {
      @Override
      public Optional<InputStream> modifyHttpResponseContent(Context.ModifyHttpResponse context,
          ExecutionAttributes attributes) {
        if (context.httpResponse().statusCode() < 400 || !context.responseBody().isPresent()) {
          return context.responseBody();
        }
        // S3's error unmarshaller does not consistently retain the raw response in AwsErrorDetails.
        try (InputStream body = context.responseBody().get()) {
          byte[] xml = IOUtils.toByteArray(body);
          attributes.putAttribute(ERROR_RESPONSE_BODY, SdkBytes.fromByteArray(xml));
          return Optional.of(new ByteArrayInputStream(xml));
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }

      @Override
      public Throwable modifyException(Context.FailedExecution context, ExecutionAttributes attributes) {
        SdkBytes xml = attributes.getAttribute(ERROR_RESPONSE_BODY);
        if (xml != null && context.exception() instanceof S3Exception) {
          S3Exception error = (S3Exception) context.exception();
          return error.toBuilder().awsErrorDetails(error.awsErrorDetails().toBuilder().rawResponse(xml).build())
              .build();
        }
        return context.exception();
      }
    })));
  }

  @AfterAll
  void closeClient() {
    if (s3Client != null) {
      s3Client.close();
    }
    if (s3AsyncClient != null) {
      s3AsyncClient.close();
    }
  }

  /**
   * s3-tests: test_bucket_create_exists.
   */
  @Test
  public void testCreateBucketAlreadyOwnedByYou() {
    final String bucketName = getBucketName("owned-by-you");
    s3Client.createBucket(b -> b.bucket(bucketName));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.createBucket(b -> b.bucket(bucketName)));
    assertEquals(409, exception.statusCode());
    assertEquals(S3ErrorTable.BUCKET_ALREADY_OWNED_BY_YOU.getCode(),
        exception.awsErrorDetails().errorCode());
    assertEquals("application/xml", exception.awsErrorDetails()
        .sdkHttpResponse().firstMatchingHeader("Content-Type").orElse(null));
  }

  @Test
  public void testCreateBucketAlreadyExistsDifferentOwner() throws IOException {
    final String bucketName = getBucketName("other-owner");
    final String otherOwner = "other-s3-owner";
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setOwner(otherOwner).build());
    }

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.createBucket(b -> b.bucket(bucketName)));
    assertEquals(409, exception.statusCode());
    assertEquals(S3ErrorTable.BUCKET_ALREADY_EXISTS.getCode(),
        exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testCreateBucket() {
    final String bucketName = getBucketName();

    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.headBucket(b -> b.bucket(bucketName));
    s3Client.getBucketAcl(b -> b.bucket(bucketName));
    assertThat(s3Client.listObjectsV2(b -> b.bucket(bucketName)).contents()).isEmpty();
  }

  @Test
  public void testBucketAclOperations() {
    // TODO HDDS-11738: Assert the bucket ACL when bucket S3 ACL logic has been fixed
    final String bucketName = getBucketName();
    final Owner owner = Owner.builder().id("owner").displayName("owner").build();
    final Grantee grantee = Grantee.builder().type(Type.CANONICAL_USER).id("testGrantee").build();

    s3Client.createBucket(b -> b.bucket(bucketName).grantRead("id=testGrantee"));

    s3Client.putBucketAcl(b -> b.bucket(bucketName).accessControlPolicy(p -> p.owner(owner).grants(
        Grant.builder().grantee(grantee).permission(Permission.READ).build(),
        Grant.builder().grantee(grantee).permission(Permission.WRITE).build())));
  }

  @Test
  public void testDeleteBucket() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.deleteBucket(b -> b.bucket(bucketName));

    final S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.headBucket(b -> b.bucket(bucketName)));
    assertEquals(404, exception.statusCode());
  }

  @Test
  public void testDeleteBucketNotExist() {
    final String bucketName = getBucketName();

    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.deleteBucket(b -> b.bucket(bucketName)));
    assertEquals(404, exception.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testDeleteBucketNonEmptyWithKeys() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    for (int i = 1; i <= 10; i++) {
      final String keyName = "key-" + i;
      s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
          RequestBody.fromString(RandomStringUtils.secure().nextAlphanumeric(1024)));
    }

    // Bucket deletion should fail if there are still keys in the bucket
    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.deleteBucket(b -> b.bucket(bucketName)));
    assertEquals(409, exception.statusCode());
    assertEquals(S3ErrorTable.BUCKET_NOT_EMPTY.getCode(), exception.awsErrorDetails().errorCode());

    for (S3Object object : s3Client.listObjectsV2Paginator(b -> b.bucket(bucketName)).contents()) {
      s3Client.deleteObject(b -> b.bucket(bucketName).key(object.key()));
    }
  }

  @Test
  public void testDeleteBucketNonEmptyWithIncompleteMultipartUpload(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    final File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();
    createFile(multipartUploadFile, (int) (5 * MB));

    // An incomplete multipart upload: parts uploaded, but not completed
    final String uploadId = initiateMultipartUpload(bucketName, keyName, new HashMap<>(), Collections.emptyList());
    uploadParts(bucketName, keyName, uploadId, multipartUploadFile, (int) MB);

    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.deleteBucket(b -> b.bucket(bucketName)));
    assertEquals(409, exception.statusCode());
    assertEquals(S3ErrorTable.BUCKET_NOT_EMPTY.getCode(), exception.awsErrorDetails().errorCode());

    // After the multipart upload is aborted, the bucket deletion should succeed
    s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId));
    s3Client.deleteBucket(b -> b.bucket(bucketName));
    assertThrows(NoSuchBucketException.class, () -> s3Client.headBucket(b -> b.bucket(bucketName)));
  }

  @Test
  public void testQuotaExceeded() throws IOException {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().getBucket(bucketName).setQuota(OzoneQuota.parseQuota("1", "10"));
    }

    final String content = RandomStringUtils.secure().nextAlphanumeric(1024);
    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content)));
    assertEquals(403, exception.statusCode());
    assertEquals(S3ErrorTable.QUOTA_EXCEEDED.getCode(), exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testGetObject() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    final Map<String, String> userMetadata = new HashMap<>();
    userMetadata.put("key1", "value1");
    userMetadata.put("key2", "value2");
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName).metadata(userMetadata)
        .tagging("tag1=value1&tag2=value2"), RequestBody.fromString(content));

    final ResponseBytes<GetObjectResponse> object = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName));
    assertEquals(2, object.response().tagCount());
    assertEquals(userMetadata, object.response().metadata());
    assertEquals(content, object.asUtf8String());
  }

  @Test
  public void testGetObjectWithoutETag() throws Exception {
    // Object uploaded using other protocols (e.g. ofs / ozone cli) will not have ETag.
    // Ensure that GetObject does not validate the ETag if there is none.
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String value = "sample value";
    final byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
    s3Client.createBucket(b -> b.bucket(bucketName));
    try (OzoneClient ozoneClient = cluster.newClient()) {
      final OzoneBucket bucket = ozoneClient.getObjectStore().getS3Volume().getBucket(bucketName);
      try (OzoneOutputStream out = bucket.createKey(keyName, valueBytes.length,
          ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS, ReplicationFactor.ONE), Collections.emptyMap())) {
        out.write(valueBytes);
      }
    }

    final ResponseBytes<GetObjectResponse> object = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName));
    assertNull(object.response().eTag());
    assertEquals(value, object.asUtf8String());

    final String lastModified = object.response().sdkHttpResponse().firstMatchingHeader("Last-Modified").orElse(null);
    final ResponseBytes<GetObjectResponse> range = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)
        .range("bytes=7-")
        .overrideConfiguration(c -> c.putHeader(S3Consts.IF_RANGE_HEADER, lastModified)));
    assertEquals("value", range.asUtf8String());
  }

  @Test
  public void testPutDoubleSlashPrefixObject() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = "//dir1";
    final String content = "bar";
    createFsoBucket(bucketName);

    final PutObjectResponse putObjectResponse = s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));
    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", putObjectResponse.eTag());

    final ResponseBytes<GetObjectResponse> object = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName));
    assertEquals(content.length(), object.response().contentLength());
    assertEquals(content, object.asUtf8String());
  }

  @Test
  public void testPutObjectAcl() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    final String originalETag = s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content)).eTag();
    final Owner owner = Owner.builder().id("owner").displayName("owner").build();
    final Grantee grantee = Grantee.builder().type(Type.CANONICAL_USER).id("testGrantee").build();

    assertNotImplemented(() -> s3Client.putObjectAcl(b -> b.bucket(bucketName).key(keyName)
        .accessControlPolicy(p -> p.owner(owner)
            .grants(Grant.builder().grantee(grantee).permission(Permission.READ).build()))));

    // Ensure that the object remains unchanged
    assertEquals(originalETag, s3Client.headObject(b -> b.bucket(bucketName).key(keyName)).eTag());
    assertEquals(content, s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());
  }

  @Test
  public void testPutObject() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName),
        RequestBody.fromString(content));

    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", putObjectResponse.eTag());

    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName)
    );
    GetObjectResponse getObjectResponse = objectBytes.response();

    assertEquals(content, objectBytes.asUtf8String());
    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", getObjectResponse.eTag());
  }

  @Test
  public void testPutDirectoryWithTrailingChecksum() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName() + "/";
    createFsoBucket(bucketName);
    try {
      List<String> payloadModes = new ArrayList<>();
      ExecutionInterceptor interceptor = new ExecutionInterceptor() {
        @Override
        public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes executionAttributes) {
          payloadModes.add(context.httpRequest().firstMatchingHeader(S3Consts.X_AMZ_CONTENT_SHA256).orElse(null));
          assertThat(context.httpRequest().firstMatchingHeader(S3Consts.X_AMZ_TRAILER))
              .contains("x-amz-checksum-crc32c");
        }
      };

      s3Client.putObject(b -> b.bucket(bucketName).key(keyName).checksumAlgorithm(ChecksumAlgorithm.CRC32_C)
          .overrideConfiguration(o -> o.addPlugin(c -> c.overrideConfiguration(
              overrides -> overrides.addExecutionInterceptor(interceptor)))), RequestBody.empty());

      assertThat(payloadModes).isNotEmpty().containsOnly(S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER);
      try (OzoneClient ozoneClient = cluster.newClient()) {
        OzoneBucket bucket = ozoneClient.getObjectStore().getS3Bucket(bucketName);
        assertThat(bucket.getFileStatus(keyName).isDirectory()).isTrue();
      }
    } finally {
      s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName));
      deleteFsoBucket(bucketName);
    }
  }

  @Test
  public void testFsoDirectoryContentType() throws Exception {
    final String bucketName = getBucketName();
    final String fileKey = "implicit/file";
    final String explicitDir = "explicit/";
    createFsoBucket(bucketName);
    s3Client.putObject(b -> b.bucket(bucketName).key(fileKey).contentType("video/mp4"), RequestBody.fromString("bar"));
    s3Client.putObject(b -> b.bucket(bucketName).key(explicitDir), RequestBody.empty());

    for (String dirKey : Arrays.asList("implicit/", explicitDir)) {
      HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(dirKey));
      assertEquals("application/x-directory", head.contentType());
      GetObjectResponse get = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(dirKey)).response();
      assertEquals("application/x-directory", get.contentType());
    }

    assertEquals("video/mp4", s3Client.headObject(b -> b.bucket(bucketName).key(fileKey)).contentType());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "bar"})
  public void testPutObjectAsyncWithTrailingChecksum(String content) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse response = s3AsyncClient.putObject(b -> b.bucket(bucketName).key(keyName)
            .checksumAlgorithm(ChecksumAlgorithm.CRC32_C), AsyncRequestBody.fromString(content))
        .get(30, TimeUnit.SECONDS);

    assertThat(response.eTag()).isNotEmpty();
    assertThat(s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String()).isEqualTo(content);
  }

  @Test
  public void testUploadPartAsyncWithTrailingChecksum() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "part1data";
    s3Client.createBucket(b -> b.bucket(bucketName));
    String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(keyName)).uploadId();

    UploadPartResponse response = s3AsyncClient.uploadPart(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId)
            .partNumber(1).checksumAlgorithm(ChecksumAlgorithm.CRC32_C), AsyncRequestBody.fromString(content))
        .get(30, TimeUnit.SECONDS);

    CompletedPart part = CompletedPart.builder().partNumber(1).eTag(response.eTag()).build();
    s3Client.completeMultipartUpload(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().parts(part).build()));

    assertThat(s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String()).isEqualTo(content);
  }

  @ParameterizedTest
  @ValueSource(strings = {"follower-stale", "follower-linearizable",
      "leader-only"})
  public void testGetObjectWithReadConsistencyHeader(String readConsistency) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName)
            .key(keyName)
            .overrideConfiguration(c -> {
              c.putHeader(READ_CONSISTENCY_HEADER, readConsistency);
              if ("follower-stale".equals(readConsistency)) {
                c.putHeader(LOCAL_LEASE_LOG_LIMIT_HEADER, "10");
              }
            }));

    assertEquals(content, objectBytes.asUtf8String());
  }

  /**
   * Serial reads come first: a serial read asserts that no parallel read thread exists, and the threads of the
   * parallel read pool outlive the read that starts them.
   */
  static Stream<Arguments> multiCellEcGetArguments() {
    Stream.Builder<Arguments> arguments = Stream.builder();
    for (boolean parallelRead : new boolean[] {false, true}) {
      for (String readConsistency : new String[] {"follower-stale", "follower-linearizable", "leader-only"}) {
        arguments.add(Arguments.of(readConsistency, parallelRead));
      }
    }
    return arguments.build();
  }

  /**
   * Gets an object of an EC bucket that spans several cells, so the gateway reads it with the request's S3
   * authentication and read-consistency hint on the request thread, and, through the gateway at
   * {@link #EC_PARALLEL_READ_S3G_HTTP_ADDRESS_KEY}, on its parallel read threads.
   */
  @ParameterizedTest
  @MethodSource("multiCellEcGetArguments")
  public void testGetMultiCellEcObjectWithReadConsistencyHeader(String readConsistency, boolean parallelRead)
      throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    ECReplicationConfig ecConfig = new ECReplicationConfig("rs-3-2-1024k");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName, BucketArgs.newBuilder()
          .setDefaultReplicationConfig(new DefaultReplicationConfig(ecConfig)).build());
    }
    // Two full stripes and a partial one.
    final byte[] content = new byte[7 * (int) OzoneConsts.MB + 100];
    ThreadLocalRandom.current().nextBytes(content);
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromBytes(content));
    try (OzoneClient ozoneClient = cluster.newClient()) {
      assertEquals(ecConfig, ozoneClient.getObjectStore().getS3Bucket(bucketName).getKey(keyName)
          .getReplicationConfig());
    }

    ResponseBytes<GetObjectResponse> objectBytes;
    try (S3Client readClient = parallelRead ? createEcParallelReadS3Client() : null) {
      objectBytes = (parallelRead ? readClient : s3Client).getObjectAsBytes(
          b -> b.bucket(bucketName)
              .key(keyName)
              .overrideConfiguration(c -> {
                c.putHeader(READ_CONSISTENCY_HEADER, readConsistency);
                if ("follower-stale".equals(readConsistency)) {
                  c.putHeader(LOCAL_LEASE_LOG_LIMIT_HEADER, "10");
                }
              }));
    }

    assertArrayEquals(content, objectBytes.asByteArray());
    // Only the gateway with parallel reads enabled starts the pool.
    assertEquals(parallelRead, Thread.getAllStackTraces().keySet().stream()
        .anyMatch(t -> t.getName().startsWith("ec-parallel-reader-")));
  }

  /** An S3 client bound to the gateway that reads the cells of EC keys in parallel. */
  private S3Client createEcParallelReadS3Client() throws Exception {
    String address = cluster.getConf().get(EC_PARALLEL_READ_S3G_HTTP_ADDRESS_KEY);
    assertNotNull(address, "expected the cluster to run a gateway with EC parallel reads enabled");
    OzoneConfiguration gatewayConf = new OzoneConfiguration(cluster.getConf());
    gatewayConf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, address);
    return new S3ClientFactory(gatewayConf).createS3ClientV2();
  }

  @Test
  public void testGetObjectWithInvalidReadConsistencyHeader() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("bar"));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName)
            .key(keyName)
            .overrideConfiguration(c -> c.putHeader(
                READ_CONSISTENCY_HEADER, "invalid"))));

    assertEquals(400, exception.statusCode());
    assertEquals("InvalidArgument", exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testPutObjectWithEmptyContentType() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .overrideConfiguration(c ->
                c.putHeader("Content-Type", "")),
        RequestBody.fromString(content));

    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"",
        putObjectResponse.eTag());
  }

  static Stream<Arguments> onlyTagKeyCasesV2() {
    Map<String, String> fooBarEmptyBar = new HashMap<>();
    fooBarEmptyBar.put("foo", "bar");
    fooBarEmptyBar.put("bar", "");
    return Stream.of(
        Arguments.of("tag1", Collections.singletonMap("tag1", "")),
        Arguments.of("foo=bar&bar", fooBarEmptyBar)
    );
  }

  @ParameterizedTest
  @MethodSource("onlyTagKeyCasesV2")
  public void testPutObjectWithOnlyTagKey(String taggingHeader,
      Map<String, String> expectedTags) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "0123456789";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectRequest request = PutObjectRequest.builder()
        .bucket(bucketName)
        .key(keyName)
        .tagging(taggingHeader)
        .build();
    s3Client.putObject(request, RequestBody.fromString(content));

    Map<String, String> actualTags = s3Client.getObjectTagging(
            b -> b.bucket(bucketName).key(keyName))
        .tagSet()
        .stream()
        .collect(Collectors.toMap(Tag::key, Tag::value));
    assertEquals(expectedTags, actualTags);
  }

  @Test
  public void testGetObjectTaggingReturnsTagsSortedByKey() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.empty());

    List<Tag> tagsPutOrder = Arrays.asList(
        Tag.builder().key("key2").value("val2").build(),
        Tag.builder().key("key").value("a@b").build());
    s3Client.putObjectTagging(b -> b.bucket(bucketName).key(keyName)
        .tagging(Tagging.builder().tagSet(tagsPutOrder).build()));

    GetObjectTaggingResponse taggingResult = s3Client.getObjectTagging(b -> b.bucket(bucketName).key(keyName));
    List<Tag> tagSet = taggingResult.tagSet();
    assertEquals(2, tagSet.size());
    assertEquals("key", tagSet.get(0).key());
    assertEquals("a@b", tagSet.get(0).value());
    assertEquals("key2", tagSet.get(1).key());
    assertEquals("val2", tagSet.get(1).value());
  }

  @Test
  public void testBucketTaggingPutGetDelete() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    S3Exception noTags = assertThrows(S3Exception.class,
        () -> s3Client.getBucketTagging(GetBucketTaggingRequest.builder().bucket(bucketName).build()));
    assertEquals(404, noTags.statusCode());
    assertEquals("NoSuchTagSet", noTags.awsErrorDetails().errorCode());

    List<Tag> tags = Arrays.asList(
        Tag.builder().key("tag-key1").value("tag-value1").build(),
        Tag.builder().key("tag-key2").value("tag-value2").build());
    s3Client.putBucketTagging(PutBucketTaggingRequest.builder()
        .bucket(bucketName)
        .tagging(Tagging.builder().tagSet(tags).build())
        .build());

    GetBucketTaggingResponse taggingResult = s3Client.getBucketTagging(
        GetBucketTaggingRequest.builder().bucket(bucketName).build());
    Map<String, String> actualTags = taggingResult.tagSet().stream()
        .collect(Collectors.toMap(Tag::key, Tag::value));
    assertEquals(2, actualTags.size());
    assertEquals("tag-value1", actualTags.get("tag-key1"));
    assertEquals("tag-value2", actualTags.get("tag-key2"));

    s3Client.deleteBucketTagging(DeleteBucketTaggingRequest.builder().bucket(bucketName).build());

    S3Exception afterDelete = assertThrows(S3Exception.class,
        () -> s3Client.getBucketTagging(GetBucketTaggingRequest.builder().bucket(bucketName).build()));
    assertEquals(404, afterDelete.statusCode());
    assertEquals("NoSuchTagSet", afterDelete.awsErrorDetails().errorCode());
  }

  @Test
  public void testCreateBucketWithTags() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName)
        .createBucketConfiguration(c -> c.tags(
            Tag.builder().key("tag-key1").value("tag-value1").build(),
            Tag.builder().key("tag-key2").value("tag-value2").build())));

    GetBucketTaggingResponse taggingResult = s3Client.getBucketTagging(
        GetBucketTaggingRequest.builder().bucket(bucketName).build());
    Map<String, String> actualTags = taggingResult.tagSet().stream()
        .collect(Collectors.toMap(Tag::key, Tag::value));
    assertEquals(2, actualTags.size());
    assertEquals("tag-value1", actualTags.get("tag-key1"));
    assertEquals("tag-value2", actualTags.get("tag-key2"));
  }

  @Test
  public void testGetObjectWithMalformedReadConsistencyHeader() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("bar"));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName)
            .key(keyName)
            .overrideConfiguration(c -> c.putHeader(
                READ_CONSISTENCY_HEADER, "follower-stale;logLimit=10"))));

    assertEquals(400, exception.statusCode());
    assertEquals("InvalidArgument", exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testPutObjectIfNoneMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .ifNoneMatch("*"),
        RequestBody.fromString(content));

    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", putObjectResponse.eTag());
  }

  @Test
  public void testPutObjectIfNoneMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .ifNoneMatch("*")
            .overrideConfiguration(this::captureErrorXml),
        RequestBody.fromString(content)));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-None-Match</Condition>");
  }

  @Test
  public void testPutObjectIfNoneMatchETag() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    PutObjectResponse initial = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName).ifNoneMatch("\"different-etag\""), RequestBody.fromString("original"));

    S3Exception error = assertThrows(S3Exception.class, () -> s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName).ifNoneMatch(initial.eTag()), RequestBody.fromString("replacement")));
    assertEquals(412, error.statusCode());
    assertEquals("PreconditionFailed", error.awsErrorDetails().errorCode());
    assertEquals("original", s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName).ifNoneMatch("\"different-etag\""),
        RequestBody.fromString("replacement"));
    assertEquals("replacement", s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());
  }

  @Test
  public void testPutObjectIfMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .ifMatch(initialResponse.eTag()),
        RequestBody.fromString("bar2"));

    assertNotNull(putObjectResponse.eTag());
    assertNotEquals(initialResponse.eTag(), putObjectResponse.eTag());

    HeadObjectResponse headObjectResponse = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName));
    assertEquals(putObjectResponse.eTag(), headObjectResponse.eTag());
  }

  @Test
  public void testPutObjectIfMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .ifMatch("wrong-etag")
            .overrideConfiguration(this::captureErrorXml),
        RequestBody.fromString("bar2")));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());

    HeadObjectResponse headObjectResponse = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName));
    assertEquals(initialResponse.eTag(), headObjectResponse.eTag());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Match</Condition>");
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  public void testPutObjectIfMatchMissingKeyFail(String ifMatch) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .ifMatch(ifMatch)
            .overrideConfiguration(this::captureErrorXml),
        RequestBody.fromString("bar2")));

    assertEquals(404, exception.statusCode());
    assertEquals("NoSuchKey", exception.awsErrorDetails().errorCode());
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName)));
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Key>" + keyName + "</Key>");
  }

  @Test
  public void testDeleteObjectIfMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName).ifMatch(initialResponse.eTag()));

    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testDeleteObjectIfMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName).ifMatch("wrong-etag")
        .overrideConfiguration(this::captureErrorXml)));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());

    HeadObjectResponse headObjectResponse = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName));
    assertEquals(initialResponse.eTag(), headObjectResponse.eTag());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Match</Condition>");
  }

  @Test
  public void testDeleteObjectIfMatchWildcard() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName).ifMatch("*"));

    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  public void testDeleteObjectIfMatchMissingKeyFail(String ifMatch) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName).ifMatch(ifMatch)
        .overrideConfiguration(this::captureErrorXml)));

    assertEquals(404, exception.statusCode());
    assertEquals("NoSuchKey", exception.awsErrorDetails().errorCode());
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName)));
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Key>" + keyName + "</Key>");
  }

  @ParameterizedTest
  @EnumSource(BucketLayout.class)
  public void testDeleteObjectsWithMixedETags(BucketLayout layout) throws Exception {
    final String bucketName = getBucketName();
    try (OzoneClient client = cluster.newClient()) {
      client.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(layout).build());
    }
    String staleETag = s3Client.putObject(
        b -> b.bucket(bucketName).key("overwritten"), RequestBody.fromString("old")).eTag();
    String currentETag = s3Client.putObject(
        b -> b.bucket(bucketName).key("overwritten"), RequestBody.fromString("new")).eTag();
    String matchingETag = s3Client.putObject(
        b -> b.bucket(bucketName).key("match"), RequestBody.fromString("match")).eTag();
    s3Client.putObject(b -> b.bucket(bucketName).key("plain"), RequestBody.fromString("plain"));
    s3Client.putObject(b -> b.bucket(bucketName).key("wildcard"), RequestBody.fromString("wildcard"));

    DeleteObjectsResponse response = s3Client.deleteObjects(b -> b.bucket(bucketName).delete(d -> d.objects(
        ObjectIdentifier.builder().key("overwritten").eTag(staleETag).build(),
        ObjectIdentifier.builder().key("plain").build(),
        ObjectIdentifier.builder().key("match").eTag(matchingETag).build(),
        ObjectIdentifier.builder().key("missing-with-condition").eTag("*").build(),
        ObjectIdentifier.builder().key("wildcard").eTag("*").build(),
        ObjectIdentifier.builder().key("missing").build())));

    assertThat(response.deleted()).extracting(DeletedObject::key)
        .containsExactlyInAnyOrder("plain", "match", "wildcard", "missing");
    assertThat(response.errors()).extracting(S3Error::key, S3Error::code)
        .containsExactlyInAnyOrder(tuple("overwritten", "PreconditionFailed"),
            tuple("missing-with-condition", "NoSuchKey"));
    List<S3Object> remaining = s3Client.listObjectsV2(b -> b.bucket(bucketName)).contents();
    assertThat(remaining).extracting(S3Object::key).containsExactly("overwritten");
    assertEquals(currentETag, remaining.get(0).eTag());
  }

  @Test
  public void testAbortMultipartUploadWithEmptyUploadIdKeepsObject() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    PutObjectResponse putResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(keyName).uploadId("")));

    assertEquals(404, exception.statusCode());
    assertEquals("NoSuchUpload", exception.awsErrorDetails().errorCode());
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertEquals(putResponse.eTag(), headObjectResponse.eTag());
  }

  @Test
  public void testGetObjectIfMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName).ifMatch(initialResponse.eTag()));

    assertEquals(content, response.asUtf8String());
  }

  @Test
  public void testGetObjectIfMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(
            b -> b.bucket(bucketName).key(keyName).ifMatch("wrong-etag")
            .overrideConfiguration(this::captureErrorXml)));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Match</Condition>");
  }

  @Test
  public void testGetObjectIfUnmodifiedSinceFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.getObjectAsBytes(b -> b
        .bucket(bucketName).key(keyName).ifUnmodifiedSince(headObjectResponse.lastModified().minusSeconds(60))
        .overrideConfiguration(this::captureErrorXml)));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Unmodified-Since</Condition>");
  }

  @Test
  public void testGetObjectIfNoneMatchReturnsNotModified() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(
            b -> b.bucket(bucketName).key(keyName)
                .ifNoneMatch(initialResponse.eTag())));

    assertEquals(304, exception.statusCode());
  }

  @Test
  public void testGetObjectIfModifiedSinceReturnsNotModified() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    HeadObjectResponse headObjectResponse = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(
            b -> b.bucket(bucketName).key(keyName)
                .ifModifiedSince(headObjectResponse.lastModified())));

    assertEquals(304, exception.statusCode());
  }

  @Test
  public void testGetObjectIfModifiedSinceFutureDateIsIgnored() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName).ifModifiedSince(Instant.now().plusSeconds(86400)));

    assertEquals(content, response.asUtf8String());
  }

  @Test
  public void testGetObjectRangeWithIfRange() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    PutObjectResponse putResponse = s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("0123456789"));
    GetObjectRequest resumeRequest = GetObjectRequest.builder()
        .bucket(bucketName)
        .key(keyName)
        .range("bytes=5-")
        .overrideConfiguration(c -> c.putHeader(S3Consts.IF_RANGE_HEADER, putResponse.eTag()))
        .build();

    assertEquals("56789", s3Client.getObjectAsBytes(resumeRequest).asUtf8String());
    ResponseBytes<GetObjectResponse> multipleRanges = s3Client.getObjectAsBytes(
        resumeRequest.toBuilder().range("bytes=0-1,4-5").build());
    assertEquals(SC_OK, multipleRanges.response().sdkHttpResponse().statusCode());
    assertEquals("0123456789", multipleRanges.asUtf8String());
    assertNull(multipleRanges.response().contentRange());

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("abcdefghij"));
    ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(resumeRequest);

    assertEquals("abcdefghij", response.asUtf8String());
    assertNull(response.response().contentRange());
  }

  @Test
  public void testGetMultipartObjectRangeWithIfRange(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final int partSize = (int) (5 * MB);
    s3Client.createBucket(b -> b.bucket(bucketName));
    File file = tempDir.resolve("object").toFile();
    createFile(file, partSize + 10);
    multipartUpload(bucketName, keyName, file, partSize, Collections.emptyMap(), Collections.emptyList());
    byte[] content = Files.readAllBytes(file.toPath());
    String eTag = s3Client.headObject(b -> b.bucket(bucketName).key(keyName)).eTag();
    assertThat(eTag).endsWith("-2\"");
    GetObjectRequest request = GetObjectRequest.builder()
        .bucket(bucketName)
        .key(keyName)
        .range("bytes=" + (partSize - 5) + "-" + (partSize + 4))
        .overrideConfiguration(c -> c.putHeader(S3Consts.IF_RANGE_HEADER, eTag))
        .build();

    ResponseBytes<GetObjectResponse> partial = s3Client.getObjectAsBytes(request);
    assertEquals(SC_PARTIAL_CONTENT, partial.response().sdkHttpResponse().statusCode());
    assertArrayEquals(Arrays.copyOfRange(content, partSize - 5, partSize + 5), partial.asByteArray());

    ResponseBytes<GetObjectResponse> full = s3Client.getObjectAsBytes(request.toBuilder()
        .overrideConfiguration(c -> c.putHeader(S3Consts.IF_RANGE_HEADER, eTag.replace("-2\"", "-3\"")))
        .build());
    assertEquals(SC_OK, full.response().sdkHttpResponse().statusCode());
    assertArrayEquals(content, full.asByteArray());
    assertNull(full.response().contentRange());
  }

  /**
   * Adapted from ceph s3-tests test_object_read_unreadable.
   */
  @Test
  public void testGetObjectUnreadableKey() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    String unreadableKey = new String(new byte[] {(byte) 0xae, (byte) 0x8a, '-'},
        StandardCharsets.ISO_8859_1);

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(unreadableKey)));

    assertEquals(400, exception.statusCode());
    assertEquals(S3ErrorTable.INVALID_URI.getCode(), exception.awsErrorDetails().errorCode());
    assertEquals(S3ErrorTable.INVALID_URI.getErrorMessage(), exception.awsErrorDetails().errorMessage());
  }

  /**
   * An object key containing a backslash (e.g. "dir\\file.txt") is a legitimate
   * S3 key that Jetty 9.4 passed through. The gateway runs with the relaxed
   * (suspicious-character admitting) URI compliance, so such a key -- which the
   * AWS SDK sends percent-encoded ("\\" as %5C) -- must round-trip through
   * put/get/delete rather than being rejected with a 400 by the connector.
   */
  @Test
  public void testPutGetDeleteKeyWithBackslash() {
    final String bucketName = getBucketName("backslash-uri-key");
    final String keyName = "dir\\file.txt";
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));
    ResponseBytes<GetObjectResponse> objectBytes =
        s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName));
    assertEquals(content, objectBytes.asUtf8String());
    s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName));
    assertThrows(NoSuchKeyException.class,
        () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  /**
   * The relaxed URI compliance re-admits suspicious characters but still rejects
   * genuinely illegal path characters (e.g. '[') and the %u UTF-16 encodings that
   * Jetty's LEGACY mode would re-admit with a 400. The AWS SDK always
   * percent-encodes keys -- and a percent-encoded '[' is admitted -- so the
   * unencoded illegal character is put on the wire with a raw request sent
   * straight to a single gateway's connector, bypassing the lenient LEGACY proxy
   * in front of the gateways which would otherwise mask the rejection.
   */
  @Test
  public void testGatewayRejectsIllegalUriPathCharacters() throws Exception {
    String[] hostPort = firstBackendAddress().split(":");
    String host = hostPort[0];
    int port = Integer.parseInt(hostPort[1]);

    // Unencoded illegal path character -> ILLEGAL_PATH_CHARACTERS.
    assertEquals(SC_BAD_REQUEST, rawGetStatus(host, port, "/bucket/a[b]"));
    // UTF-16 encodings are outside the S3 key use case and stay rejected.
    assertEquals(SC_BAD_REQUEST, rawGetStatus(host, port, "/bucket/%u002e"));
  }

  /**
   * A client may percent-encode the "." and ".." segments of an object key
   * ("%2e", "%2e%2e") so that they are not resolved away in transit. Jetty 9.4
   * passed those through; Jetty 12 rejects them with 400 unless the connector
   * allows the ambiguous path segment, which the S3 Gateway does. Sent as a raw
   * request to a single gateway -- the AWS SDK leaves "." and ".." unencoded, and
   * the LEGACY proxy in front of the gateways would mask a connector-level
   * rejection. Both forms name the same key, so the encoded request must reach
   * the endpoint and answer exactly as the unencoded one does.
   */
  @Test
  public void testGatewayAdmitsEncodedDotSegments() throws Exception {
    String[] hostPort = firstBackendAddress().split(":");
    String host = hostPort[0];
    int port = Integer.parseInt(hostPort[1]);

    int unencoded = rawGetStatus(host, port, "/bucket/dir/./file.txt");
    assertNotEquals(SC_BAD_REQUEST, unencoded);
    assertEquals(unencoded, rawGetStatus(host, port, "/bucket/dir/%2e/file.txt"));
    assertEquals(unencoded, rawGetStatus(host, port, "/bucket/dir/%2e%2e/file.txt"));
  }

  /**
   * An OBJECT_STORE bucket keeps "." and ".." segments as part of the key, so
   * such a key must round-trip through put/get/delete and stay distinct from the
   * key it would collapse to if the segments were resolved during dispatch. The
   * requests go straight to one backend gateway, bypassing the LEGACY proxy in
   * front of the gateways, so it is the gateway's own connector and Jetty/Jersey
   * dispatch that are exercised.
   */
  @Test
  public void testPutGetDeleteKeyWithDotSegments() throws Exception {
    final String bucketName = getBucketName("dot-segment-key");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(BucketLayout.OBJECT_STORE).build());
    }

    Map<String, String> contentByKey = new LinkedHashMap<>();
    contentByKey.put("dir/./file.txt", "dot");
    contentByKey.put("dir/../file.txt", "dotdot");
    contentByKey.put("dir/file.txt", "plain");
    contentByKey.put("file.txt", "root");

    try (S3Client backendClient = createBackendS3Client()) {
      for (Map.Entry<String, String> entry : contentByKey.entrySet()) {
        backendClient.putObject(b -> b.bucket(bucketName).key(entry.getKey()),
            RequestBody.fromString(entry.getValue()));
      }
      // Each key reads back its own content: the dot segments were neither
      // rejected by the connector nor resolved away during dispatch.
      for (Map.Entry<String, String> entry : contentByKey.entrySet()) {
        assertEquals(entry.getValue(),
            backendClient.getObjectAsBytes(b -> b.bucket(bucketName).key(entry.getKey())).asUtf8String(),
            entry.getKey());
      }
      for (String key : new String[] {"dir/./file.txt", "dir/../file.txt"}) {
        backendClient.deleteObject(b -> b.bucket(bucketName).key(key));
        assertThrows(NoSuchKeyException.class,
            () -> backendClient.headObject(b -> b.bucket(bucketName).key(key)));
      }
      // Deleting them left the keys they would have collapsed to untouched.
      assertEquals("plain",
          backendClient.getObjectAsBytes(b -> b.bucket(bucketName).key("dir/file.txt")).asUtf8String());
      assertEquals("root",
          backendClient.getObjectAsBytes(b -> b.bucket(bucketName).key("file.txt")).asUtf8String());
    }
  }

  /**
   * The {@code host:port} of one of the gateways behind the proxy. The proxy uses
   * lenient LEGACY URI compliance, so a test that asserts on a gateway's own URI
   * handling must address the gateway directly.
   */
  private String firstBackendAddress() {
    String backendAddresses = cluster.getConf().get(MultiS3GatewayService.BACKEND_HTTP_ADDRESSES_KEY);
    assertNotNull(backendAddresses,
        "expected backend gateway addresses to be exposed by MultiS3GatewayService");
    return backendAddresses.split(",")[0];
  }

  /** An S3 client bound to a single backend gateway instead of to the proxy. */
  private S3Client createBackendS3Client() throws Exception {
    OzoneConfiguration backendConf = new OzoneConfiguration(cluster.getConf());
    backendConf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, firstBackendAddress());
    return new S3ClientFactory(backendConf).createS3ClientV2();
  }

  /**
   * Sends a raw HTTP/1.1 GET with the request target verbatim (no URL
   * normalization or percent-encoding, which HttpURLConnection would apply) and
   * returns the response status code, so genuinely illegal unencoded path
   * characters reach the connector as-is.
   */
  private static int rawGetStatus(String host, int port, String requestTarget) throws IOException {
    try (Socket socket = new Socket(host, port)) {
      socket.setSoTimeout(5000);
      socket.getOutputStream().write(("GET " + requestTarget + " HTTP/1.1\r\n"
          + "Host: " + host + ":" + port + "\r\n"
          + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
      socket.getOutputStream().flush();
      BufferedReader reader = new BufferedReader(
          new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
      String statusLine = reader.readLine();
      assertNotNull(statusLine, "expected an HTTP status line");
      // e.g. "HTTP/1.1 400 Bad Request" -> 400
      return Integer.parseInt(statusLine.split(" ")[1]);
    }
  }

  @Test
  public void testGetObjectTorrentNotImplemented() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    assertNotImplemented(() -> s3Client.getObjectTorrent(b -> b.bucket(bucketName).key(keyName)));

    // object must be untouched
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertEquals(content.length(), headObjectResponse.contentLength());
  }

  @Test
  public void testGetObjectAclNotImplemented() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));

    assertNotImplemented(() -> s3Client.getObjectAcl(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testGetBucketAccelerateConfigurationNotImplemented() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    assertNotImplemented(() -> s3Client.getBucketAccelerateConfiguration(b -> b.bucket(bucketName)));
  }

  @Test
  public void testListObjectAnnotationsNotImplemented() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));

    assertNotImplemented(() -> s3Client.listObjectAnnotations(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testDeleteBucketMetadataTableConfigurationNotImplemented() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    assertNotImplemented(() -> s3Client.deleteBucketMetadataTableConfiguration(b -> b.bucket(bucketName)));

    // the empty bucket must not be deleted
    assertDoesNotThrow(() -> s3Client.headBucket(b -> b.bucket(bucketName)));
  }

  @Test
  public void testDeleteObjectsWithVersionIdNotImplemented() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));

    assertNotImplemented(
        () -> s3Client.deleteObjects(
            b -> b.bucket(bucketName).delete(d -> d.objects(ObjectIdentifier.builder().key(keyName)
                .versionId("nonexistent").build()))));

    // the current object must not be deleted
    assertDoesNotThrow(() -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testDeleteObjectsListedByListObjectVersions() {
    final String bucketName = getBucketName();
    final List<String> keyNames = Arrays.asList("dir/key 3", "key+1", "key2");
    s3Client.createBucket(b -> b.bucket(bucketName));
    keyNames.forEach(k -> s3Client.putObject(b -> b.bucket(bucketName).key(k), RequestBody.fromString("bar")));

    final List<ObjectVersion> versions = s3Client.listObjectVersionsPaginator(
            b -> b.bucket(bucketName).maxKeys(2).encodingType(EncodingType.URL))
        .versions().stream().collect(Collectors.toList());

    // versioning is not implemented, each object only has the null version
    assertThat(versions).extracting(ObjectVersion::key).containsExactlyElementsOf(keyNames);
    assertThat(versions).allSatisfy(v -> {
      assertThat(v.versionId()).isEqualTo("null");
      assertThat(v.isLatest()).isTrue();
      assertThat(v.size()).isEqualTo(3L);
    });

    final DeleteObjectsResponse deleted = s3Client.deleteObjects(b -> b.bucket(bucketName).delete(d -> d.objects(
        versions.stream()
            .map(v -> ObjectIdentifier.builder().key(v.key()).versionId(v.versionId()).build())
            .collect(Collectors.toList()))));

    assertThat(deleted.errors()).isEmpty();
    assertThat(deleted.deleted()).extracting(DeletedObject::key).containsExactlyInAnyOrderElementsOf(keyNames);
    assertThat(deleted.deleted()).extracting(DeletedObject::versionId).containsOnly("null");
    final ListObjectVersionsResponse remaining = s3Client.listObjectVersions(b -> b.bucket(bucketName));
    assertThat(remaining.versions()).isEmpty();
    assertThat(remaining.deleteMarkers()).isEmpty();
    assertThat(remaining.isTruncated()).isFalse();
  }

  @Test
  public void testDeleteObjectsKeepsNonEmptyFsoDirectory() throws Exception {
    final String bucketName = getBucketName();
    final List<String> keyNames = Arrays.asList("c/d2/file1.txt", "c/other.txt");
    createFsoBucket(bucketName);
    keyNames.forEach(k -> s3Client.putObject(b -> b.bucket(bucketName).key(k), RequestBody.fromString("bar")));

    final DeleteObjectsResponse deleted = s3Client.deleteObjects(b -> b.bucket(bucketName).delete(d -> d.objects(
        ObjectIdentifier.builder().key("c/d2/").build(), ObjectIdentifier.builder().key("c/").build())));

    assertThat(deleted.errors()).isEmpty();
    assertThat(deleted.deleted()).extracting(DeletedObject::key).containsExactlyInAnyOrder("c/d2/", "c/");
    for (String keyName : keyNames) {
      assertDoesNotThrow(() -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
    }
  }

  @Test
  public void testDeleteObjectsDeletesFsoDirectoriesWithTheirContents() throws Exception {
    final String bucketName = getBucketName();
    createFsoBucket(bucketName);
    for (String keyName : Arrays.asList("dir/file1.txt", "dir/sub/file2.txt")) {
      s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));
    }
    final List<String> listed = s3Client.listObjectsV2(b -> b.bucket(bucketName)).contents().stream()
        .map(S3Object::key).collect(Collectors.toList());
    assertThat(listed).containsExactly("dir/", "dir/file1.txt", "dir/sub/", "dir/sub/file2.txt");

    final DeleteObjectsResponse deleted = s3Client.deleteObjects(b -> b.bucket(bucketName).delete(d -> d.objects(
        listed.stream().map(k -> ObjectIdentifier.builder().key(k).build()).collect(Collectors.toList()))));

    assertThat(deleted.errors()).isEmpty();
    assertThat(s3Client.listObjectsV2(b -> b.bucket(bucketName)).contents()).isEmpty();
  }

  @Test
  public void testListObjectVersionsFiltersCommonPrefixesByKeyMarker() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    Arrays.asList("dir/a", "dir/b", "dira/c", "file")
        .forEach(key -> s3Client.putObject(b -> b.bucket(bucketName).key(key), RequestBody.fromString("bar")));

    final ListObjectVersionsResponse result = s3Client.listObjectVersions(
        b -> b.bucket(bucketName).delimiter("/").keyMarker("dir/a"));

    assertThat(result.commonPrefixes()).extracting(CommonPrefix::prefix).containsExactly("dira/");
    assertThat(result.versions()).extracting(ObjectVersion::key).containsExactly("file");
    assertThat(result.isTruncated()).isFalse();
  }

  @Test
  public void testPutObjectLegalHoldNotImplemented() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    assertNotImplemented(
        () -> s3Client.putObjectLegalHold(
            b -> b.bucket(bucketName).key(keyName).legalHold(h -> h.status(ObjectLockLegalHoldStatus.ON))));

    // the object must not be overwritten with the request body
    assertEquals(content, s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());
  }

  @Test
  public void testHeadObjectIfMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse initialResponse = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    HeadObjectResponse response = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName).ifMatch(initialResponse.eTag()));

    assertEquals(Long.valueOf(content.length()), response.contentLength());
  }

  @Test
  public void testHeadObjectRange() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "0123456789";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    HeadObjectResponse response = s3Client.headObject(b -> b.bucket(bucketName).key(keyName).range("bytes=0-4"));

    assertEquals(SC_PARTIAL_CONTENT, response.sdkHttpResponse().statusCode());
    assertEquals(Long.valueOf(5), response.contentLength());
    assertEquals("bytes 0-4/10", response.contentRange());
    assertEquals("bytes", response.acceptRanges());

    // A HEAD error has no body, so only the status code identifies InvalidRange.
    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName).range("bytes=10-20")));
    assertEquals(SC_REQUESTED_RANGE_NOT_SATISFIABLE, exception.statusCode());
  }

  /**
   * A stored object's Content-Type must come back on the wire exactly as it was
   * put, without a charset appended. This asserts the stored-object path through
   * the gateway's real filter chain (QuotingInputFilter then S3ContentTypeFilter
   * as declared in web.xml): on Jetty 12 a bare Content-Type such as
   * {@code binary/octet-stream} would otherwise go out as
   * {@code binary/octet-stream;charset=utf-8}. The S3ContentTypeFilter unit
   * tests only drive a Mockito response and cannot detect such a wire change.
   */
  @Test
  public void testHeadObjectContentTypePreservedVerbatim() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName).contentType("binary/octet-stream"),
        RequestBody.fromString(content));

    HeadObjectResponse headObjectResponse =
        s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertEquals("binary/octet-stream", headObjectResponse.contentType());
  }

  /**
   * A successful JAX-RS XML response (here ListBuckets) must carry a bare
   * {@code application/xml} Content-Type on the wire, with no charset appended.
   * This complements {@link #testHeadObjectContentTypePreservedVerbatim} (the
   * stored-object path) and {@link #testCreateBucketAlreadyOwnedByYou}, which
   * already asserts the same on the error-XML path: the success and error
   * responses set the Content-Type through different code paths, but both flow
   * through S3ContentTypeFilter. On Jetty 12 the bare value would otherwise go
   * out as {@code application/xml;charset=utf-8}. The S3ContentTypeFilter unit
   * tests only drive a Mockito response and cannot detect such a wire change.
   */
  @Test
  public void testListBucketsContentTypePreservedVerbatim() {
    ListBucketsResponse response = s3Client.listBuckets();
    assertEquals("application/xml", response.sdkHttpResponse()
        .firstMatchingHeader("Content-Type").orElse(null));
  }

  @Test
  public void testHeadObjectIfUnmodifiedSinceFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    HeadObjectResponse headObjectResponse = s3Client.headObject(
        b -> b.bucket(bucketName).key(keyName));

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.headObject(
            b -> b.bucket(bucketName).key(keyName)
                .ifUnmodifiedSince(headObjectResponse.lastModified()
                    .minusSeconds(60))));

    assertEquals(412, exception.statusCode());
  }

  @Test
  public void testPutObjectEmpty() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "";
    s3Client.createBucket(b -> b.bucket(bucketName));

    long initialAllocatedBlocks =
        cluster.getStorageContainerManager().getPipelineManager()
            .getMetrics().getTotalNumBlocksAllocated();

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName),
        RequestBody.fromString(content));

    assertEquals("\"d41d8cd98f00b204e9800998ecf8427e\"", putObjectResponse.eTag());

    // Verify via Ozone client that the key has no block locations
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ObjectStore store = ozoneClient.getObjectStore();
      OzoneVolume volume = store.getS3Volume();
      OzoneBucket bucket = volume.getBucket(bucketName);

      OzoneKeyDetails keyDetails = bucket.getKey(keyName);
      assertNotNull(keyDetails);
      assertEquals(0, keyDetails.getDataSize(),
          "Empty S3 object should have dataSize of 0");
      assertTrue(keyDetails.getOzoneKeyLocations().isEmpty(),
          "Empty S3 object should have no block locations");
    }

    // createKey should skip block allocation if data size is 0
    long currentAllocatedBlocks =
        cluster.getStorageContainerManager().getPipelineManager().getMetrics().getTotalNumBlocksAllocated();
    assertEquals(initialAllocatedBlocks, currentAllocatedBlocks);
  }

  @Test
  public void testPutObjectWithMD5Header() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
    byte[] md5Bytes = calculateDigest(new ByteArrayInputStream(contentBytes), 0, contentBytes.length);
    String md5Base64 = Base64.getEncoder().encodeToString(md5Bytes);

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .contentMD5(md5Base64),
        RequestBody.fromString(content));

    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", putObjectResponse.eTag());

    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName)
    );
    GetObjectResponse getObjectResponse = objectBytes.response();

    assertEquals(content, objectBytes.asUtf8String());
    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", getObjectResponse.eTag());
  }

  static Stream<Arguments> wrongContentMD5Provider() throws Exception {
    byte[] wrongContentBytes = "wrong".getBytes(StandardCharsets.UTF_8);
    byte[] wrongMd5Bytes = MessageDigest.getInstance("MD5").digest(wrongContentBytes);
    String wrongMd5Base64 = Base64.getEncoder().encodeToString(wrongMd5Bytes);

    return Stream.of(
        Arguments.of(wrongMd5Base64, S3ErrorTable.BAD_DIGEST.getCode()),
        Arguments.of("invalid-base64", S3ErrorTable.INVALID_DIGEST.getCode())
    );
  }

  @ParameterizedTest
  @MethodSource("wrongContentMD5Provider")
  public void testPutObjectWithWrongMD5Header(String contentMD5, String expectedErrorCode) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.putObject(b -> b
            .bucket(bucketName)
            .key(keyName)
            .contentMD5(contentMD5),
        RequestBody.fromString(content)));

    assertEquals(400, exception.statusCode());
    assertEquals(expectedErrorCode, exception.awsErrorDetails().errorCode());

    // Verify the object was not uploaded
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testDeleteObjectsWithMD5Header() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("bar"));

    // SDK 2.30+ sends a CRC32 checksum instead of Content-MD5 by default; LegacyMd5Plugin restores Content-MD5.
    List<String> sentContentMD5 = new ArrayList<>();
    ExecutionInterceptor interceptor = new ExecutionInterceptor() {
      @Override
      public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes executionAttributes) {
        context.httpRequest().firstMatchingHeader(S3Consts.CHECKSUM_HEADER).ifPresent(sentContentMD5::add);
      }
    };

    DeleteObjectsResponse response = s3Client.deleteObjects(b -> b.bucket(bucketName)
        .delete(d -> d.objects(ObjectIdentifier.builder().key(keyName).build()))
        .overrideConfiguration(o -> o.addPlugin(LegacyMd5Plugin.create())
            .addPlugin(c -> c.overrideConfiguration(overrides -> overrides.addExecutionInterceptor(interceptor)))));

    assertThat(sentContentMD5).hasSize(1);
    assertThat(response.errors()).isEmpty();
    assertThat(response.deleted()).extracting(DeletedObject::key).containsExactly(keyName);
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  @ParameterizedTest
  @MethodSource("wrongContentMD5Provider")
  public void testDeleteObjectsWithWrongMD5Header(String contentMD5, String expectedErrorCode) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.deleteObjects(b -> b
        .bucket(bucketName)
        .delete(d -> d.objects(ObjectIdentifier.builder().key(keyName).build()))
        .overrideConfiguration(c -> c.putHeader(S3Consts.CHECKSUM_HEADER, contentMD5))));

    assertEquals(400, exception.statusCode());
    assertEquals(expectedErrorCode, exception.awsErrorDetails().errorCode());

    HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", head.eTag());
    assertEquals(content.length(), head.contentLength());
    assertEquals(content, s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());
  }

  @Test
  public void testMultipartUploadWithMD5Header() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Initiate multipart upload
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Prepare part data
    String part1Content = "part1data";
    byte[] part1Bytes = part1Content.getBytes(StandardCharsets.UTF_8);
    byte[] part1Md5Bytes = calculateDigest(new ByteArrayInputStream(part1Bytes), 0, part1Bytes.length);
    String part1Md5Base64 = Base64.getEncoder().encodeToString(part1Md5Bytes);

    // Upload part 1 with MD5
    UploadPartResponse part1Response = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1)
            .contentMD5(part1Md5Base64),
        RequestBody.fromBytes(part1Bytes));

    // Verify ETag
    String expectedETag = DatatypeConverter.printHexBinary(part1Md5Bytes).toLowerCase();
    assertEquals(expectedETag, stripQuotes(part1Response.eTag()));

    // Complete multipart upload
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(part1Response.eTag())
        .build();

    s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build()));

    // Verify object was uploaded
    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName)
    );
    assertEquals(part1Content, objectBytes.asUtf8String());
  }

  @Test
  public void testCompleteMultipartUploadWithNoParts() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Initiate multipart upload
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().build())));

    assertThat(exception.statusCode()).isEqualTo(SC_BAD_REQUEST);
    assertThat(exception.awsErrorDetails().errorCode()).isEqualTo("MalformedXML");
  }

  @Test
  public void testCompleteMultipartUploadWithSubsetOfParts() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(keyName)).uploadId();
    byte[][] partBytes = {new byte[(int) (5 * MB)], new byte[4096], new byte[4096]};
    String[] partETags = new String[partBytes.length];
    for (int i = 0; i < partBytes.length; i++) {
      ThreadLocalRandom.current().nextBytes(partBytes[i]);
      final int partNumber = i + 1;
      partETags[i] = stripQuotes(s3Client.uploadPart(b -> b
              .bucket(bucketName)
              .key(keyName)
              .uploadId(uploadId)
              .partNumber(partNumber),
          RequestBody.fromBytes(partBytes[i])).eTag());
    }

    // Complete with parts 1 and 3 only; part 2 is uploaded but not part of the object.
    completeMultipartUpload(bucketName, keyName, uploadId, Arrays.asList(
        CompletedPart.builder().partNumber(1).eTag(partETags[0]).build(),
        CompletedPart.builder().partNumber(3).eTag(partETags[2]).build()));

    byte[] eTagsConcatenated = (partETags[0] + partETags[2]).getBytes(StandardCharsets.UTF_8);
    String expectedETag = DatatypeConverter.printHexBinary(calculateDigest(
        new ByteArrayInputStream(eTagsConcatenated), 0, eTagsConcatenated.length)).toLowerCase() + "-2";
    HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertEquals(expectedETag, stripQuotes(head.eTag()));
    assertEquals(2, head.partsCount());
    assertEquals((long) partBytes[0].length + partBytes[2].length, head.contentLength());

    ByteArrayOutputStream expectedContent = new ByteArrayOutputStream();
    expectedContent.write(partBytes[0]);
    expectedContent.write(partBytes[2]);
    assertArrayEquals(expectedContent.toByteArray(),
        s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asByteArray());
  }

  @Test
  public void testCompleteMultipartUploadWithDuplicatePartNumbers() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final int partSize = (int) (5 * MB);
    s3Client.createBucket(b -> b.bucket(bucketName));

    String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(keyName)).uploadId();
    List<CompletedPart> uploadedParts = new ArrayList<>();
    for (int partNumber = 1; partNumber <= 2; partNumber++) {
      byte[] partBytes = new byte[partSize];
      ThreadLocalRandom.current().nextBytes(partBytes);
      final int currentPartNumber = partNumber;
      UploadPartResponse response = s3Client.uploadPart(b -> b
              .bucket(bucketName)
              .key(keyName)
              .uploadId(uploadId)
              .partNumber(currentPartNumber),
          RequestBody.fromBytes(partBytes));
      uploadedParts.add(CompletedPart.builder().partNumber(partNumber).eTag(response.eTag()).build());
    }
    CompletedPart part1 = uploadedParts.get(0);
    CompletedPart part2 = uploadedParts.get(1);

    for (List<CompletedPart> duplicateParts : Arrays.asList(
        Arrays.asList(part1, part1), Arrays.asList(part1, part2, part1))) {
      S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
          .bucket(bucketName)
          .key(keyName)
          .uploadId(uploadId)
          .multipartUpload(CompletedMultipartUpload.builder().parts(duplicateParts).build())));
      assertEquals(SC_BAD_REQUEST, exception.statusCode());
      assertEquals("InvalidPartOrder", exception.awsErrorDetails().errorCode());
    }
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
    assertEquals(2, s3Client.listParts(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId)).parts().size());

    completeMultipartUpload(bucketName, keyName, uploadId, uploadedParts);
    assertEquals(2L * partSize, s3Client.headObject(b -> b.bucket(bucketName).key(keyName)).contentLength());
  }

  @ParameterizedTest
  @MethodSource("wrongContentMD5Provider")
  public void testMultipartUploadPartWithWrongMD5Header(String wrongMd5Base64, String expectedErrorCode) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Initiate multipart upload
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Prepare part data with wrong MD5
    String partContent = "partdata";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);

    // Upload part with wrong MD5 should fail
    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1)
            .contentMD5(wrongMd5Base64),
        RequestBody.fromBytes(partBytes)));

    assertEquals(400, exception.statusCode());
    assertEquals(expectedErrorCode, exception.awsErrorDetails().errorCode());

    // Abort the multipart upload
    s3Client.abortMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId));

    // Verify object was not created
    assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testCompleteMultipartUploadIfNoneMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Initiate multipart upload
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Upload a part
    String partContent = "part1data";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);
    UploadPartResponse partResponse = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1),
        RequestBody.fromBytes(partBytes));

    // Complete with If-None-Match: * (key doesn't exist, should succeed)
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(partResponse.eTag())
        .build();

    CompleteMultipartUploadResponse result = s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .ifNoneMatch("*")
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build()));

    assertNotNull(result.eTag());

    // Verify object was created
    assertDoesNotThrow(() -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName)));
  }

  @Test
  public void testCompleteMultipartUploadIfNoneMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // First, create an existing key
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("existing"));

    // Initiate multipart upload for same key
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Upload a part
    String partContent = "part1data";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);
    UploadPartResponse partResponse = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1),
        RequestBody.fromBytes(partBytes));

    // Complete with If-None-Match: * (key exists, should fail)
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(partResponse.eTag())
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .ifNoneMatch("*")
        .overrideConfiguration(this::captureErrorXml)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build())));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-None-Match</Condition>");
  }

  @Test
  public void testCompleteMultipartUploadIfNoneMatchETag() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    String currentETag = null;
    String currentContent = null;
    for (int attempt = 0; attempt < 3; attempt++) {
      String content = "content-" + attempt;
      String condition = attempt == 1 ? currentETag : "\"different-etag\"";
      String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(keyName)).uploadId();
      String partETag = s3Client.uploadPart(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId).partNumber(1),
          RequestBody.fromString(content)).eTag();
      CompleteMultipartUploadRequest request = CompleteMultipartUploadRequest.builder()
          .bucket(bucketName).key(keyName).uploadId(uploadId).ifNoneMatch(condition)
          .multipartUpload(CompletedMultipartUpload.builder()
              .parts(CompletedPart.builder().partNumber(1).eTag(partETag).build()).build()).build();
      if (attempt == 1) {
        S3Exception error = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(request));
        assertEquals(412, error.statusCode());
        assertEquals("PreconditionFailed", error.awsErrorDetails().errorCode());
        s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId));
      } else {
        currentETag = s3Client.completeMultipartUpload(request).eTag();
        currentContent = content;
      }
      assertEquals(currentContent, s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName)).asUtf8String());
    }
  }

  @Test
  public void testCompleteMultipartUploadIfMatch() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // First, create an existing key and get its ETag
    PutObjectResponse existingResult = s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("existing"));
    String existingETag = existingResult.eTag();

    // Initiate multipart upload for same key
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Upload a part
    String partContent = "newcontent";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);
    UploadPartResponse partResponse = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1),
        RequestBody.fromBytes(partBytes));

    // Complete with If-Match: <existingETag> (should succeed)
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(partResponse.eTag())
        .build();

    CompleteMultipartUploadResponse result = s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .ifMatch(existingETag)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build()));

    assertNotNull(result.eTag());
    assertNotEquals(existingETag, result.eTag());
  }

  @Test
  public void testCompleteMultipartUploadIfMatchFail() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // First, create an existing key
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("existing"));

    // Initiate multipart upload for same key
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Upload a part
    String partContent = "newcontent";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);
    UploadPartResponse partResponse = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1),
        RequestBody.fromBytes(partBytes));

    // Complete with If-Match: wrong-etag (should fail)
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(partResponse.eTag())
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .ifMatch("\"wrong-etag\"")
        .overrideConfiguration(this::captureErrorXml)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build())));

    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Match</Condition>");
  }

  @ParameterizedTest
  @ValueSource(strings = {"*", "\"some-etag\""})
  public void testCompleteMultipartUploadIfMatchMissingKeyFail(String ifMatch) {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Initiate multipart upload (key doesn't exist)
    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName));
    String uploadId = createResponse.uploadId();

    // Upload a part
    String partContent = "newcontent";
    byte[] partBytes = partContent.getBytes(StandardCharsets.UTF_8);
    UploadPartResponse partResponse = s3Client.uploadPart(b -> b
            .bucket(bucketName)
            .key(keyName)
            .uploadId(uploadId)
            .partNumber(1),
        RequestBody.fromBytes(partBytes));

    // Complete with If-Match on non-existent key (should fail)
    CompletedPart completedPart = CompletedPart.builder()
        .partNumber(1)
        .eTag(partResponse.eTag())
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .ifMatch(ifMatch)
        .overrideConfiguration(this::captureErrorXml)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedPart).build())));

    assertEquals(404, exception.statusCode());
    assertEquals("NoSuchKey", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Key>" + keyName + "</Key>");
  }

  @Test
  public void testListObjectsMany() throws Exception {
    testListObjectsMany(false);
  }

  @Test
  public void testListObjectsManyV2() throws Exception {
    testListObjectsMany(true);
  }

  @Test
  public void testListObjectsSpecialKeyNamesV2() throws Exception {
    final String bucketName = getBucketName("special-keys");
    final String content = "x";
    s3Client.createBucket(b -> b.bucket(bucketName));

    for (String keyName : S3SDKTestUtils.S3_SPECIAL_KEY_NAMES) {
      s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
          RequestBody.fromString(content));
      ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
          b -> b.bucket(bucketName).key(keyName));
      assertEquals(content, objectBytes.asUtf8String());
    }

    ListObjectsV2Response listObjectsResponse = s3Client.listObjectsV2(
        ListObjectsV2Request.builder().bucket(bucketName).build());
    List<String> listedKeys = listObjectsResponse.contents().stream()
        .map(S3Object::key)
        .collect(Collectors.toList());
    assertEquals(S3SDKTestUtils.S3_SPECIAL_KEY_NAMES, listedKeys);
  }

  @Test
  public void testListObjectsV2FetchOwner() {
    final String bucketName = getBucketName("fetch-owner");
    final String keyName = getKeyName("obj");
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString("x"));

    ListObjectsV2Response defaultResponse = s3Client.listObjectsV2(
        ListObjectsV2Request.builder().bucket(bucketName).build());
    assertThat(defaultResponse.contents()).isNotEmpty();
    assertNull(defaultResponse.contents().get(0).owner());

    ListObjectsV2Response falseResponse = s3Client.listObjectsV2(
        ListObjectsV2Request.builder().bucket(bucketName).fetchOwner(false).build());
    assertNull(falseResponse.contents().get(0).owner());

    ListObjectsV2Response trueResponse = s3Client.listObjectsV2(
        ListObjectsV2Request.builder().bucket(bucketName).fetchOwner(true).build());
    assertNotNull(trueResponse.contents().get(0).owner());
    assertNotNull(trueResponse.contents().get(0).owner().displayName());
    assertEquals(S3Owner.DEFAULT_S3OWNER_ID, trueResponse.contents().get(0).owner().id());
  }

  /**
   * StartAfter (and the V1 Marker) sorts before Prefix on a different branch, and the bucket has keys
   * between them that do not match Prefix. AWS returns every key and common prefix that matches Prefix
   * and sorts after StartAfter.
   */
  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"OBJECT_STORE", "FILE_SYSTEM_OPTIMIZED"})
  public void testListObjectsStartAfterBeforePrefix(BucketLayout layout) throws Exception {
    final String bucketName = getBucketName("start-after");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(layout).build());
    }
    for (String key : Arrays.asList("dir1/dir2/file1", "dir1/file2", "dir1bh/file1", "dir1bha/file1", "dir2/file1")) {
      s3Client.putObject(b -> b.bucket(bucketName).key(key), RequestBody.fromString("x"));
    }
    final String prefix = "dir1bh";
    final String startAfter = "dir1/dir2/file1";

    ListObjectsV2Response v2WithDelimiter = s3Client.listObjectsV2(b -> b.bucket(bucketName)
        .prefix(prefix).delimiter("/").startAfter(startAfter));
    assertThat(v2WithDelimiter.commonPrefixes()).extracting(CommonPrefix::prefix)
        .containsExactly("dir1bh/", "dir1bha/");
    assertThat(v2WithDelimiter.contents()).isEmpty();

    ListObjectsResponse v1WithDelimiter = s3Client.listObjects(b -> b.bucket(bucketName)
        .prefix(prefix).delimiter("/").marker(startAfter));
    assertThat(v1WithDelimiter.commonPrefixes()).extracting(CommonPrefix::prefix)
        .containsExactly("dir1bh/", "dir1bha/");

    // A non-delimited FSO listing of a Prefix that is also a directory lists only that directory,
    // so the result is compared with the listing without StartAfter.
    ListObjectsV2Response v2WithoutStartAfter = s3Client.listObjectsV2(b -> b.bucket(bucketName).prefix(prefix));
    assertThat(v2WithoutStartAfter.contents()).isNotEmpty();
    ListObjectsV2Response v2WithoutDelimiter = s3Client.listObjectsV2(b -> b.bucket(bucketName)
        .prefix(prefix).startAfter(startAfter));
    assertEquals(v2WithoutStartAfter.contents(), v2WithoutDelimiter.contents());

    // StartAfter sorts after every key matching Prefix.
    ListObjectsV2Response v2AfterPrefix = s3Client.listObjectsV2(b -> b.bucket(bucketName)
        .prefix(prefix).delimiter("/").startAfter("dir1bi"));
    assertThat(v2AfterPrefix.commonPrefixes()).isEmpty();
    assertThat(v2AfterPrefix.contents()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(value = BucketLayout.class, names = {"OBJECT_STORE", "FILE_SYSTEM_OPTIMIZED"})
  @Timeout(120)
  public void testListObjectsSlashPrefix(BucketLayout layout) throws Exception {
    final String bucketName = getBucketName("slash-prefix");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(layout).build());
    }
    s3Client.putObject(b -> b.bucket(bucketName).key(".cache/0"), RequestBody.fromString("x"));

    ListObjectsV2Response v2 = s3Client.listObjectsV2(b -> b.bucket(bucketName).prefix("/"));
    assertThat(v2.contents()).isEmpty();
    if (layout == BucketLayout.OBJECT_STORE) {
      ListObjectsV2Response afterSlash = s3Client.listObjectsV2(b -> b.bucket(bucketName).startAfter("/"));
      assertThat(afterSlash.contents()).isEmpty();
    }
  }

  /**
   * FSO removes the leading "/" from key names, so only an OBS bucket can have a key matching Prefix "/".
   */
  @Test
  @Timeout(120)
  public void testListObjectsSlashPrefixMatchesKey() throws Exception {
    final String bucketName = getBucketName("slash-prefix-key");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(BucketLayout.OBJECT_STORE).build());
    }
    s3Client.putObject(b -> b.bucket(bucketName).key(".cache/0"), RequestBody.fromString("x"));
    s3Client.putObject(b -> b.bucket(bucketName).key("/keep"), RequestBody.fromString("x"));

    ListObjectsV2Response v2 = s3Client.listObjectsV2(b -> b.bucket(bucketName).prefix("/"));
    assertThat(v2.contents()).extracting(S3Object::key).containsExactly("/keep");

    ListObjectsV2Response afterSlash = s3Client.listObjectsV2(b -> b.bucket(bucketName).startAfter("/"));
    assertThat(afterSlash.contents()).extracting(S3Object::key).containsExactly("/keep");
  }

  @Test
  public void testListObjectsLeadingSlashDelimiter() throws Exception {
    final String bucketName = getBucketName("leading-slash");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(BucketLayout.OBJECT_STORE).build());
    }
    for (String key : Arrays.asList("//double", "/leading", "/leading/x", "m")) {
      s3Client.putObject(b -> b.bucket(bucketName).key(key), RequestBody.fromString("x"));
    }

    ListObjectsV2Response response = s3Client.listObjectsV2(b -> b.bucket(bucketName).delimiter("/"));
    assertThat(response.commonPrefixes()).extracting(p -> p.prefix()).containsExactly("/");
    assertThat(response.contents()).extracting(S3Object::key).containsExactly("m");

    ListObjectsV2Response first = s3Client.listObjectsV2(b -> b.bucket(bucketName).delimiter("/").maxKeys(1));
    assertThat(first.commonPrefixes()).extracting(p -> p.prefix()).containsExactly("/");
    assertThat(first.isTruncated()).isTrue();
    ListObjectsV2Response second = s3Client.listObjectsV2(
        b -> b.bucket(bucketName).delimiter("/").maxKeys(1).continuationToken(first.nextContinuationToken()));
    assertThat(second.commonPrefixes()).isEmpty();
    assertThat(second.contents()).extracting(S3Object::key).containsExactly("m");
    assertThat(second.isTruncated()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/", "//d"})
  public void testListObjectsLastCommonPrefixFillsPage(String prefix) throws Exception {
    final String bucketName = getBucketName("last-common-prefix");
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ozoneClient.getObjectStore().getS3Volume().createBucket(bucketName,
          BucketArgs.newBuilder().setBucketLayout(BucketLayout.OBJECT_STORE).build());
    }
    s3Client.putObject(b -> b.bucket(bucketName).key(prefix + "dir/a"), RequestBody.fromString("x"));
    s3Client.putObject(b -> b.bucket(bucketName).key(prefix + "dir/b"), RequestBody.fromString("x"));

    ListObjectsV2Response response = s3Client.listObjectsV2(
        b -> b.bucket(bucketName).prefix(prefix).delimiter("/").maxKeys(1));
    assertThat(response.commonPrefixes()).extracting(p -> p.prefix()).containsExactly(prefix + "dir/");
    assertThat(response.contents()).isEmpty();
    assertThat(response.isTruncated()).isFalse();
    assertThat(response.nextContinuationToken()).isNull();

    s3Client.putObject(b -> b.bucket(bucketName).key(prefix + "tail"), RequestBody.fromString("x"));
    ListObjectsV2Response first = s3Client.listObjectsV2(
        b -> b.bucket(bucketName).prefix(prefix).delimiter("/").maxKeys(1));
    assertThat(first.commonPrefixes()).extracting(p -> p.prefix()).containsExactly(prefix + "dir/");
    assertThat(first.isTruncated()).isTrue();
    ListObjectsV2Response second = s3Client.listObjectsV2(b -> b.bucket(bucketName).prefix(prefix).delimiter("/")
        .maxKeys(1).continuationToken(first.nextContinuationToken()));
    assertThat(second.commonPrefixes()).isEmpty();
    assertThat(second.contents()).extracting(S3Object::key).containsExactly(prefix + "tail");
    assertThat(second.isTruncated()).isFalse();
  }

  private void testListObjectsMany(boolean isListV2) throws Exception {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    final List<String> keyNames = Arrays.asList(
        getKeyName("1"),
        getKeyName("2"),
        getKeyName("3")
    );
    final List<String> keyNamesWithoutETag = Arrays.asList(
        getKeyName("4"),
        getKeyName("5")
    );
    final Map<String, String> keyToEtag = new HashMap<>();
    for (String keyName: keyNames) {
      PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
          .bucket(bucketName)
          .key(keyName),
          RequestBody.fromString(RandomStringUtils.secure().nextAlphanumeric(5)));
      keyToEtag.put(keyName, putObjectResponse.eTag());
    }
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ObjectStore store = ozoneClient.getObjectStore();

      OzoneVolume volume = store.getS3Volume();
      OzoneBucket bucket = volume.getBucket(bucketName);

      for (String keyNameWithoutETag : keyNamesWithoutETag) {
        byte[] valueBytes = RandomStringUtils.secure().nextAlphanumeric(5).getBytes(StandardCharsets.UTF_8);
        try (OzoneOutputStream out = bucket.createKey(keyNameWithoutETag,
            valueBytes.length,
            ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS, ReplicationFactor.ONE),
            Collections.emptyMap())) {
          out.write(valueBytes);
        }
      }
    }

    List<S3Object> s3Objects;
    String continuationToken;
    if (isListV2) {
      ListObjectsV2Request listObjectsRequest = ListObjectsV2Request.builder()
          .bucket(bucketName)
          .maxKeys(2)
          .build();
      ListObjectsV2Response listObjectsResponse = s3Client.listObjectsV2(listObjectsRequest);
      s3Objects = listObjectsResponse.contents();
      assertEquals(bucketName, listObjectsResponse.name());
      assertTrue(listObjectsResponse.isTruncated());
      continuationToken = listObjectsResponse.nextContinuationToken();
    } else {
      ListObjectsRequest listObjectsRequest = ListObjectsRequest.builder()
          .bucket(bucketName)
          .maxKeys(2)
          .build();
      ListObjectsResponse listObjectsResponse = s3Client.listObjects(listObjectsRequest);
      s3Objects = listObjectsResponse.contents();
      assertEquals(bucketName, listObjectsResponse.name());
      assertTrue(listObjectsResponse.isTruncated());
      continuationToken = listObjectsResponse.nextMarker();
    }
    assertThat(s3Objects).hasSize(2);
    assertEquals(s3Objects.stream()
        .map(S3Object::key).collect(Collectors.toList()),
        keyNames.subList(0, 2));
    for (S3Object s3Object : s3Objects) {
      assertEquals(keyToEtag.get(s3Object.key()), s3Object.eTag());
    }

    // Include both keys with and without ETag
    if (isListV2) {
      ListObjectsV2Request listObjectsRequest = ListObjectsV2Request.builder()
          .bucket(bucketName)
          .maxKeys(5)
          .continuationToken(continuationToken)
          .build();
      ListObjectsV2Response listObjectsResponse = s3Client.listObjectsV2(listObjectsRequest);
      s3Objects = listObjectsResponse.contents();
      assertEquals(bucketName, listObjectsResponse.name());
      assertFalse(listObjectsResponse.isTruncated());
    } else {
      ListObjectsRequest listObjectsRequest = ListObjectsRequest.builder()
          .bucket(bucketName)
          .maxKeys(5)
          .marker(continuationToken)
          .build();
      ListObjectsResponse listObjectsResponse = s3Client.listObjects(listObjectsRequest);
      s3Objects = listObjectsResponse.contents();
      assertEquals(bucketName, listObjectsResponse.name());
      assertFalse(listObjectsResponse.isTruncated());
    }

    assertThat(s3Objects).hasSize(3);
    assertEquals(keyNames.get(2), s3Objects.get(0).key());
    assertEquals(keyNamesWithoutETag.get(0), s3Objects.get(1).key());
    assertEquals(keyNamesWithoutETag.get(1), s3Objects.get(2).key());
    for (S3Object s3Object : s3Objects) {
      assertEquals(keyToEtag.get(s3Object.key()), s3Object.eTag());
    }
  }

  @Test
  public void testCopyObject() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(sourceBucketName)
            .key(sourceKey),
        RequestBody.fromString(content));

    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", putObjectResponse.eTag());

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .build();

    CopyObjectResponse copyObjectResponse = s3Client.copyObject(copyReq);
    assertEquals("\"37b51d194a7513e45b56f6524f2d51f2\"", copyObjectResponse.copyObjectResult().eTag());
  }

  @Test
  public void testCopyObjectLastModifiedMatchesOmDb() throws Exception {
    final String sourceBucketName = getBucketName();
    final String destBucketName = getBucketName();
    final String sourceKey = getKeyName();
    final String destKey = getKeyName();
    final String content = "copy-last-modified-test-content";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString(content));

    final long sourceModificationTime = getOmKeyModificationTime(cluster, sourceBucketName, sourceKey);

    Thread.sleep(100);

    final CopyObjectResponse copyObjectResponse = s3Client.copyObject(
        CopyObjectRequest.builder()
            .sourceBucket(sourceBucketName)
            .sourceKey(sourceKey)
            .destinationBucket(destBucketName)
            .destinationKey(destKey)
            .build());

    assertNotNull(copyObjectResponse.copyObjectResult().lastModified());
    final long responseModificationTime = copyObjectResponse.copyObjectResult().lastModified().toEpochMilli();
    final long destModificationTime = getOmKeyModificationTime(cluster, destBucketName, destKey);

    assertEquals(destModificationTime, responseModificationTime);
    assertNotEquals(sourceModificationTime, responseModificationTime);
  }

  @Test
  public void testUploadPartCopyLastModifiedMatchesOmDb() throws Exception {
    final String bucketName = getBucketName();
    final String sourceKey = getKeyName();
    final String destKey = getKeyName();
    final String content = "copy-last-modified-test-content";
    s3Client.createBucket(b -> b.bucket(bucketName));

    s3Client.putObject(b -> b.bucket(bucketName).key(sourceKey), RequestBody.fromString(content));

    final long sourceModificationTime = getOmKeyModificationTime(cluster, bucketName, sourceKey);

    Thread.sleep(100);

    final CreateMultipartUploadResponse initResponse = s3Client.createMultipartUpload(
        b -> b.bucket(bucketName).key(destKey));
    final String uploadId = initResponse.uploadId();

    final UploadPartCopyResponse copyPartResponse = s3Client.uploadPartCopy(
        b -> b
            .sourceBucket(bucketName)
            .sourceKey(sourceKey)
            .destinationBucket(bucketName)
            .destinationKey(destKey)
            .uploadId(uploadId)
            .partNumber(1));

    assertNotNull(copyPartResponse.copyPartResult().lastModified());
    final long responseModificationTime = copyPartResponse.copyPartResult().lastModified().toEpochMilli();
    final long destPartModificationTime = getOmPartModificationTime(cluster, bucketName, destKey, uploadId, 1);

    assertEquals(destPartModificationTime, responseModificationTime);
    assertNotEquals(sourceModificationTime, responseModificationTime);
  }

  @Test
  public void testCopyObjectToSelfWithMetadataReplace() {
    final String bucketName = getBucketName();
    final String key = getKeyName();
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(key).metadata(Collections.singletonMap("meta1", "v1")),
        RequestBody.fromString(content));

    // Copying an object onto itself is allowed when the metadata is replaced.
    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(bucketName)
        .sourceKey(key)
        .destinationBucket(bucketName)
        .destinationKey(key)
        .metadataDirective(MetadataDirective.REPLACE)
        .metadata(Collections.singletonMap("meta2", "v2"))
        .build();

    CopyObjectResponse copyObjectResponse = assertDoesNotThrow(() -> s3Client.copyObject(copyReq));
    assertNotNull(copyObjectResponse.copyObjectResult().eTag());

    // The metadata was replaced in place: the new entry is present and the old one is gone.
    HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(key));
    assertThat(head.metadata())
        .containsEntry("meta2", "v2")
        .doesNotContainKey("meta1");

    // The object is still readable with its original content after the in-place copy.
    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(key));
    assertEquals(content, objectBytes.asUtf8String());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCopyMissingKeyXmlIdentifiesSourceOrDestination(boolean sourceMissing) {
    String bucketName = getBucketName();
    String sourceKey = getKeyName("source");
    String destinationKey = getKeyName("destination");
    s3Client.createBucket(b -> b.bucket(bucketName));
    if (!sourceMissing) {
      s3Client.putObject(b -> b.bucket(bucketName).key(sourceKey), fromString("source-content"));
    }
    CopyObjectRequest request = CopyObjectRequest.builder()
        .sourceBucket(bucketName).sourceKey(sourceKey)
        .destinationBucket(bucketName).destinationKey(destinationKey).ifMatch("wrong-etag")
        .overrideConfiguration(this::captureErrorXml).build();
    S3Exception error = assertThrows(S3Exception.class, () -> s3Client.copyObject(request));
    assertEquals(404, error.statusCode());
    assertEquals("NoSuchKey", error.awsErrorDetails().errorCode());
    String affectedKey = sourceMissing ? sourceKey : destinationKey;
    assertThat(error.awsErrorDetails().rawResponse().asUtf8String()).contains("<Key>" + affectedKey + "</Key>");
    assertThrows(NoSuchKeyException.class,
        () -> s3Client.headObject(b -> b.bucket(bucketName).key(destinationKey)));
  }

  @Test
  public void testPutEmptyIfMatchXmlNamesArgument() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    S3Exception error = assertThrows(S3Exception.class, () -> s3Client.putObject(
        b -> b.bucket(bucketName).key(keyName).ifMatch(" ")
        .overrideConfiguration(this::captureErrorXml), fromString("content")));
    assertEmptyIfMatchError(error);
  }

  @Test
  public void testCopyEmptyIfMatchXmlNamesArgument() {
    String bucketName = getBucketName();
    String sourceKey = getKeyName("source");
    String destinationKey = getKeyName("destination");
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(sourceKey), fromString("content"));
    S3Exception error = assertThrows(S3Exception.class, () -> s3Client.copyObject(b -> b
        .sourceBucket(bucketName).sourceKey(sourceKey).destinationBucket(bucketName).destinationKey(destinationKey)
        .ifMatch(" ").overrideConfiguration(this::captureErrorXml)));
    assertEmptyIfMatchError(error);
  }

  @Test
  public void testCompleteMultipartUploadEmptyIfMatchXmlNamesArgument() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(keyName)).uploadId();
    try {
      String eTag = s3Client.uploadPart(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId).partNumber(1),
          fromString("content")).eTag();
      S3Exception error = assertThrows(S3Exception.class, () -> s3Client.completeMultipartUpload(b -> b
          .bucket(bucketName).key(keyName).uploadId(uploadId).ifMatch(" ").overrideConfiguration(this::captureErrorXml)
          .multipartUpload(m -> m.parts(CompletedPart.builder().partNumber(1).eTag(eTag).build()))));
      assertEmptyIfMatchError(error);
    } finally {
      s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId));
    }
  }

  private static void assertEmptyIfMatchError(S3Exception error) {
    assertEquals(400, error.statusCode());
    assertThat(error.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Code>InvalidArgument</Code>",
            "<Message>If-Match header cannot be empty.</Message>",
            "<ArgumentName>If-Match</ArgumentName>");
  }

  @Test
  public void testCopyObjectWithSourceIfMatch() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(sourceBucketName)
            .key(sourceKey),
        RequestBody.fromString(content));

    String sourceETag = putObjectResponse.eTag();

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfMatch(sourceETag)
        .build();

    CopyObjectResponse copyObjectResponse = s3Client.copyObject(copyReq);
    assertEquals(sourceETag, copyObjectResponse.copyObjectResult().eTag());
  }

  @Test
  public void testCopyObjectWithSourceIfMatchFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString(content));

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfMatch("wrong-etag")
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>x-amz-copy-source-If-Match</Condition>");
  }

  @Test
  public void testCopyObjectWithSourceIfNoneMatch() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(sourceBucketName)
            .key(sourceKey),
        RequestBody.fromString(content));

    String sourceETag = putObjectResponse.eTag();

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfNoneMatch("different-etag")
        .build();

    CopyObjectResponse copyObjectResponse = s3Client.copyObject(copyReq);
    assertEquals(sourceETag, copyObjectResponse.copyObjectResult().eTag());
  }

  @Test
  public void testCopyObjectWithSourceIfNoneMatchFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(sourceBucketName)
            .key(sourceKey),
        RequestBody.fromString(content));

    String sourceETag = putObjectResponse.eTag();

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfNoneMatch(sourceETag)
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>x-amz-copy-source-If-None-Match</Condition>");
  }

  @Test
  public void testCopyObjectWithSourceIfModifiedSinceFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));
    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString("bar"));
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(sourceBucketName).key(sourceKey));

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfModifiedSince(headObjectResponse.lastModified())
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>x-amz-copy-source-If-Modified-Since</Condition>");
  }

  @Test
  public void testCopyObjectWithSourceIfUnmodifiedSinceFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));
    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString("bar"));
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(sourceBucketName).key(sourceKey));

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .copySourceIfUnmodifiedSince(headObjectResponse.lastModified().minusSeconds(60))
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>x-amz-copy-source-If-Unmodified-Since</Condition>");
  }

  @Test
  public void testCopyObjectWithDestinationIfNoneMatch() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b
            .bucket(sourceBucketName)
            .key(sourceKey),
        RequestBody.fromString(content));

    String sourceETag = putObjectResponse.eTag();

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .ifNoneMatch("*")
        .build();

    CopyObjectResponse copyObjectResponse = s3Client.copyObject(copyReq);
    assertEquals(sourceETag, copyObjectResponse.copyObjectResult().eTag());
  }

  @Test
  public void testCopyObjectWithDestinationIfNoneMatchFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString(content));
    s3Client.putObject(b -> b.bucket(destBucketName).key(destKey), RequestBody.fromString("existing"));

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .ifNoneMatch("*")
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-None-Match</Condition>");
  }

  @Test
  public void testCopyObjectWithDestinationIfMatch() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString(content));
    PutObjectResponse destPutResponse = s3Client.putObject(b -> b
            .bucket(destBucketName)
            .key(destKey),
        RequestBody.fromString("existing"));
    String destETag = destPutResponse.eTag();

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .ifMatch(destETag)
        .build();

    CopyObjectResponse copyObjectResponse = s3Client.copyObject(copyReq);
    assertNotNull(copyObjectResponse.copyObjectResult().eTag());
  }

  @Test
  public void testCopyObjectWithDestinationIfMatchFail() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    final String content = "bar";
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString(content));
    s3Client.putObject(b -> b.bucket(destBucketName).key(destKey), RequestBody.fromString("existing"));

    CopyObjectRequest copyReq = CopyObjectRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .ifMatch("wrong-etag")
        .overrideConfiguration(this::captureErrorXml)
        .build();

    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.copyObject(copyReq));
    assertEquals(412, exception.statusCode());
    assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
    assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
        .contains("<Condition>If-Match</Condition>");
  }

  @Test
  public void testUploadPartCopyMissingSourceKeyXml() {
    String bucketName = getBucketName();
    String sourceKey = getKeyName("source");
    String destKey = getKeyName("destination");
    s3Client.createBucket(b -> b.bucket(bucketName));
    String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(destKey)).uploadId();
    try {
      S3Exception error = assertThrows(S3Exception.class, () -> s3Client.uploadPartCopy(b -> b
          .sourceBucket(bucketName).sourceKey(sourceKey).destinationBucket(bucketName).destinationKey(destKey)
          .uploadId(uploadId).partNumber(1).overrideConfiguration(this::captureErrorXml)));
      assertEquals(404, error.statusCode());
      assertEquals("NoSuchKey", error.awsErrorDetails().errorCode());
      assertThat(error.awsErrorDetails().rawResponse().asUtf8String()).contains("<Key>" + sourceKey + "</Key>");
    } finally {
      s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(destKey).uploadId(uploadId));
    }
  }

  @Test
  public void testDeleteEmptyIfMatchXmlNamesArgument() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    S3Exception error = assertThrows(S3Exception.class, () -> s3Client.deleteObject(b -> b
        .bucket(bucketName).key(keyName).ifMatch(" ").overrideConfiguration(this::captureErrorXml)));
    assertEmptyIfMatchError(error);
  }

  @ParameterizedTest
  @CsvSource({"match, true, false", "match, false, true", "none-match, true, true", "none-match, false, false"})
  public void testUploadPartCopySourceETag(String condition, boolean matching, boolean rejected) {
    final String bucketName = getBucketName();
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    s3Client.createBucket(b -> b.bucket(bucketName));
    final String sourceETag = s3Client.putObject(b -> b.bucket(bucketName).key(sourceKey),
        RequestBody.fromString("copy-source-content")).eTag();
    final String uploadId = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(destKey)).uploadId();
    try {
      UploadPartCopyRequest.Builder request = UploadPartCopyRequest.builder()
          .sourceBucket(bucketName)
          .sourceKey(sourceKey)
          .destinationBucket(bucketName)
          .destinationKey(destKey)
          .uploadId(uploadId)
          .partNumber(1);
      String conditionalETag = matching ? sourceETag : "\"wrong-etag\"";
      if ("match".equals(condition)) {
        request.copySourceIfMatch(conditionalETag);
      } else {
        request.copySourceIfNoneMatch(conditionalETag);
      }
      if (rejected) {
        request.overrideConfiguration(this::captureErrorXml);
        S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.uploadPartCopy(request.build()));
        assertEquals(412, exception.statusCode());
        assertEquals("PreconditionFailed", exception.awsErrorDetails().errorCode());
        String failedCondition = "match".equals(condition)
            ? "x-amz-copy-source-If-Match" : "x-amz-copy-source-If-None-Match";
        assertThat(exception.awsErrorDetails().rawResponse().asUtf8String())
            .contains("<Condition>" + failedCondition + "</Condition>");
        assertTrue(s3Client.listParts(b -> b.bucket(bucketName).key(destKey).uploadId(uploadId)).parts().isEmpty());
      } else {
        UploadPartCopyResponse response = s3Client.uploadPartCopy(request.build());
        assertEquals(sourceETag, response.copyPartResult().eTag());
        assertEquals(1, s3Client.listParts(b -> b.bucket(bucketName).key(destKey).uploadId(uploadId)).parts().size());
      }
    } finally {
      s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(destKey).uploadId(uploadId));
    }
  }

  @Test
  public void testUploadPartCopyInvalidRange() {
    final String sourceBucketName = getBucketName("source");
    final String destBucketName = getBucketName("dest");
    final String sourceKey = getKeyName("source");
    final String destKey = getKeyName("dest");
    s3Client.createBucket(b -> b.bucket(sourceBucketName));
    s3Client.createBucket(b -> b.bucket(destBucketName));

    // Source object is exactly 5 bytes.
    s3Client.putObject(b -> b.bucket(sourceBucketName).key(sourceKey), RequestBody.fromString("hello"));

    CreateMultipartUploadResponse createResponse = s3Client.createMultipartUpload(b -> b
        .bucket(destBucketName)
        .key(destKey));
    String uploadId = createResponse.uploadId();

    UploadPartCopyRequest.Builder requestBuilder = UploadPartCopyRequest.builder()
        .sourceBucket(sourceBucketName)
        .sourceKey(sourceKey)
        .destinationBucket(destBucketName)
        .destinationKey(destKey)
        .uploadId(uploadId)
        .partNumber(1);

    // Case 1: range beyond the source object length, and start > end -> InvalidRange.
    // InvalidRange maps to HTTP 416; AWS also permits 400 for these cases.
    for (String invalidRange : Arrays.asList("bytes=0-21", "bytes=3-1")) {
      S3Exception outOfRange = assertThrows(S3Exception.class, () ->
          s3Client.uploadPartCopy(requestBuilder.copySourceRange(invalidRange).build()));
      assertThat(outOfRange.statusCode())
          .isIn(SC_BAD_REQUEST, SC_REQUESTED_RANGE_NOT_SATISFIABLE);
      assertEquals("InvalidRange", outOfRange.awsErrorDetails().errorCode());
    }

    // Case 2: malformed range values -> InvalidArgument (mirrors s3-tests).
    for (String malformedRange : Arrays.asList(
        "0-2", "bytes=0", "bytes=hello-world", "bytes=0-bar", "bytes=hello-", "bytes=0-2,3-5")) {
      S3Exception malformed = assertThrows(S3Exception.class, () ->
          s3Client.uploadPartCopy(requestBuilder.copySourceRange(malformedRange).build()));
      assertThat(malformed.statusCode()).isEqualTo(SC_BAD_REQUEST);
      assertEquals("InvalidArgument", malformed.awsErrorDetails().errorCode());
    }
  }

  @Test
  public void testGetObjectInvertedRange() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "0123456789";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    // An inverted range is ignored and the whole object is returned, matching AWS GetObject.
    ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName).range("bytes=8-3"));

    assertEquals(SC_OK, response.response().sdkHttpResponse().statusCode());
    assertEquals(content, response.asUtf8String());
    assertEquals(Long.valueOf(content.length()), response.response().contentLength());
    assertNull(response.response().contentRange());
  }

  @Test
  public void testGetAndHeadObjectUnsatisfiableRange() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String emptyKeyName = getKeyName("empty");
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("0123456789"));
    s3Client.putObject(b -> b.bucket(bucketName).key(emptyKeyName), RequestBody.empty());

    for (String range : Arrays.asList("bytes=10-", "bytes=-0", "bytes=10-20")) {
      S3Exception exception = assertThrows(S3Exception.class,
          () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName).range(range)));
      assertEquals(SC_REQUESTED_RANGE_NOT_SATISFIABLE, exception.statusCode(), range);
      assertEquals("InvalidRange", exception.awsErrorDetails().errorCode(), range);

      // HEAD responses have no body, so only the status code is checked.
      S3Exception headException = assertThrows(S3Exception.class,
          () -> s3Client.headObject(b -> b.bucket(bucketName).key(keyName).range(range)));
      assertEquals(SC_REQUESTED_RANGE_NOT_SATISFIABLE, headException.statusCode(), range);
    }

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(emptyKeyName).range("bytes=-5")));
    assertEquals(SC_REQUESTED_RANGE_NOT_SATISFIABLE, exception.statusCode());
    assertEquals("InvalidRange", exception.awsErrorDetails().errorCode());

    S3Exception headException = assertThrows(S3Exception.class,
        () -> s3Client.headObject(b -> b.bucket(bucketName).key(emptyKeyName).range("bytes=-5")));
    assertEquals(SC_REQUESTED_RANGE_NOT_SATISFIABLE, headException.statusCode());
  }

  @Test
  public void testGetAndHeadObjectRangeWithoutNumbers() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "0123456789";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));

    // "bytes=-" has neither a first byte nor a suffix length, so it is ignored like AWS GetObject.
    ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName).range("bytes=-"));

    assertEquals(SC_OK, response.response().sdkHttpResponse().statusCode());
    assertEquals(content, response.asUtf8String());
    assertEquals(Long.valueOf(content.length()), response.response().contentLength());
    assertNull(response.response().contentRange());

    HeadObjectResponse headResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName).range("bytes=-"));
    assertEquals(SC_OK, headResponse.sdkHttpResponse().statusCode());
    assertEquals(Long.valueOf(content.length()), headResponse.contentLength());
    assertNull(headResponse.contentRange());
  }

  @Test
  public void testLowLevelMultipartUpload(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final Map<String, String> userMetadata = new HashMap<>();
    userMetadata.put("key1", "value1");
    userMetadata.put("key2", "value2");

    List<Tag> tags = Arrays.asList(
        Tag.builder().key("tag1").value("value1").build(),
        Tag.builder().key("tag2").value("value2").build()
    );

    s3Client.createBucket(b -> b.bucket(bucketName));

    File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();

    createFile(multipartUploadFile, (int) (25 * MB));

    multipartUpload(bucketName, keyName, multipartUploadFile, (int) (5 * MB), userMetadata, tags);

    ResponseBytes<GetObjectResponse> objectBytes = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(keyName)
    );

    GetObjectResponse getObjectResponse = objectBytes.response();

    assertEquals(tags.size(), getObjectResponse.tagCount());

    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertTrue(headObjectResponse.hasMetadata());
    assertEquals(userMetadata, headObjectResponse.metadata());
  }

  @Test
  public void testGetAndHeadObjectWithZeroPartNumber() {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("content"));

    S3Exception getException = assertThrows(S3Exception.class, () -> s3Client.getObjectAsBytes(b -> b
        .bucket(bucketName).key(keyName).partNumber(0)));
    assertThat(getException.statusCode()).isEqualTo(SC_BAD_REQUEST);
    assertThat(getException.awsErrorDetails().errorCode()).isEqualTo(S3ErrorTable.INVALID_ARGUMENT.getCode());

    S3Exception headException = assertThrows(S3Exception.class, () -> s3Client.headObject(b -> b
        .bucket(bucketName).key(keyName).partNumber(0)));
    assertThat(headException.statusCode()).isEqualTo(SC_BAD_REQUEST);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1, 2})
  public void testGetAndHeadObjectWithPartNumberAndRange(int partNumber, @TempDir Path tempDir) throws Exception {
    String bucketName = getBucketName();
    String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    File partFile = tempDir.resolve("part").toFile();
    createFile(partFile, 10);
    multipartUpload(bucketName, keyName, partFile, 10, Collections.emptyMap(), Collections.emptyList());

    HeadObjectResponse headResponse = s3Client.headObject(b -> b.bucket(bucketName).key(keyName).partNumber(1));
    assertThat(headResponse.contentLength()).isEqualTo(10);

    S3Exception getException = assertThrows(S3Exception.class, () -> s3Client.getObjectAsBytes(b -> b
        .bucket(bucketName).key(keyName).partNumber(partNumber).range("bytes=0-4")));
    assertThat(getException.statusCode()).isEqualTo(SC_BAD_REQUEST);
    assertThat(getException.awsErrorDetails().errorCode()).isEqualTo(S3ErrorTable.INVALID_REQUEST.getCode());
    assertThat(getException.awsErrorDetails().errorMessage())
        .isEqualTo("Cannot specify both Range header and partNumber query parameter");

    S3Exception headException = assertThrows(S3Exception.class, () -> s3Client.headObject(b -> b
        .bucket(bucketName).key(keyName).partNumber(partNumber).range("bytes=0-4")));
    // HEAD errors have no body, so only the status code is available.
    assertThat(headException.statusCode()).isEqualTo(SC_BAD_REQUEST);
  }

  @Test
  public void testGetNotExistedPart(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();

    s3Client.createBucket(b -> b.bucket(bucketName));

    File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();

    createFile(multipartUploadFile, (int) (15 * MB));

    multipartUpload(bucketName, keyName, multipartUploadFile, (int) (5 * MB), new HashMap<>(), Collections.emptyList());

    // Reading a part number beyond the object's part count must fail with
    // InvalidPart, instead of returning an empty (0-byte) object.
    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.getObject(b -> b
        .bucket(bucketName)
        .key(keyName)
        .partNumber(4)));
    assertEquals(400, exception.statusCode());
    assertEquals("InvalidPart", exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testHeadObjectPartNumber(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();

    s3Client.createBucket(b -> b.bucket(bucketName));

    File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();

    createFile(multipartUploadFile, (int) (15 * MB));

    multipartUpload(bucketName, keyName, multipartUploadFile, (int) (5 * MB), new HashMap<>(), Collections.emptyList());

    // HEAD with a valid part number returns that part's metadata, including the
    // total number of parts.
    HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b
        .bucket(bucketName)
        .key(keyName)
        .partNumber(1));
    assertEquals(3, headObjectResponse.partsCount());

    // HEAD with a part number beyond the object's part count must fail with
    // HTTP 400, instead of returning whole-object metadata. HEAD has no
    // response body, so only the status code is available to the client.
    S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.headObject(b -> b
        .bucket(bucketName)
        .key(keyName)
        .partNumber(4)));
    assertEquals(400, exception.statusCode());
  }

  @Test
  public void testHeadObjectReturnsTaggingCount() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("obj"));

    List<Tag> tags = Arrays.asList(
        Tag.builder().key("tag1").value("v1").build(),
        Tag.builder().key("tag2").value("v2").build());

    s3Client.putObjectTagging(b -> b.bucket(bucketName).key(keyName)
        .tagging(Tagging.builder().tagSet(tags).build()));

    HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
    assertNotNull(head.tagCount());
    assertEquals(tags.size(), head.tagCount().intValue());
  }

  @Test
  public void testGetObjectAttributes() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final String content = "get-object-attributes-content";
    s3Client.createBucket(b -> b.bucket(bucketName));

    PutObjectResponse putObjectResponse = s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    GetObjectAttributesResponse attributesResponse = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE,
                ObjectAttributes.STORAGE_CLASS)
            .build());

    assertNotNull(attributesResponse.lastModified());
    assertEquals(
        putObjectResponse.eTag().replace("\"", ""),
        attributesResponse.eTag());
    assertEquals((long) content.length(), attributesResponse.objectSize());
    assertEquals("STANDARD", attributesResponse.storageClassAsString());
    assertNull(attributesResponse.objectParts());
  }

  @Test
  public void testGetObjectAttributesMultipartObjectParts(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();

    s3Client.createBucket(b -> b.bucket(bucketName));

    File multipartUploadFile = Files.createFile(tempDir.resolve("get-object-attributes-mpu.txt")).toFile();
    createFile(multipartUploadFile, (int) (15 * MB));
    multipartUpload(bucketName, keyName, multipartUploadFile, (int) (5 * MB), new HashMap<>(),
        Collections.emptyList());

    GetObjectAttributesResponse attributesResponse = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS, ObjectAttributes.E_TAG,
                ObjectAttributes.OBJECT_SIZE)
            .build());

    assertNotNull(attributesResponse.eTag());
    assertTrue(attributesResponse.eTag().contains("-"));
    assertEquals(multipartUploadFile.length(), attributesResponse.objectSize());
    assertNotNull(attributesResponse.objectParts());
    assertEquals(3, attributesResponse.objectParts().totalPartsCount());
    assertFalse(attributesResponse.objectParts().isTruncated());
    assertEquals(1000, attributesResponse.objectParts().maxParts());
    assertTrue(attributesResponse.objectParts().parts().isEmpty());

    GetObjectAttributesResponse firstPage = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS)
            .maxParts(2)
            .partNumberMarker(0)
            .build());
    assertTrue(firstPage.objectParts().isTruncated());
    assertEquals(2, firstPage.objectParts().maxParts());
    assertEquals(0, firstPage.objectParts().partNumberMarker());
    assertEquals(2, firstPage.objectParts().nextPartNumberMarker());
    assertTrue(firstPage.objectParts().parts().isEmpty());

    GetObjectAttributesResponse secondPage = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS)
            .maxParts(2)
            .partNumberMarker(2)
            .build());
    assertFalse(secondPage.objectParts().isTruncated());
    assertTrue(secondPage.objectParts().parts().isEmpty());
  }

  /**
   * Directory (FSO layout) buckets return per-part {@code Part} elements even when no additional
   * checksum was stored at upload time, matching AWS S3 directory-bucket behavior.
   */
  @Test
  public void testGetObjectAttrFsoMpuNoChecksum(@TempDir Path tempDir)
      throws Exception {
    final String bucketName = uniqueObjectName();
    final String keyName = getKeyName();
    final int partSize = (int) (5 * MB);

    createFsoBucket(bucketName);
    try {
      File multipartUploadFile =
          Files.createFile(tempDir.resolve("fso-get-object-attributes-mpu.txt")).toFile();
      createFile(multipartUploadFile, (int) (15 * MB));
      multipartUpload(bucketName, keyName, multipartUploadFile, partSize, new HashMap<>(),
          Collections.emptyList());

      GetObjectAttributesResponse attributesResponse = s3Client.getObjectAttributes(
          GetObjectAttributesRequest.builder()
              .bucket(bucketName)
              .key(keyName)
              .objectAttributes(ObjectAttributes.OBJECT_PARTS, ObjectAttributes.OBJECT_SIZE)
              .build());

      assertNotNull(attributesResponse.objectParts());
      assertEquals(3, attributesResponse.objectParts().totalPartsCount());
      assertFalse(attributesResponse.objectParts().isTruncated());
      assertEquals(multipartUploadFile.length(), attributesResponse.objectSize());
      assertEquals(3, attributesResponse.objectParts().parts().size());
      for (int i = 0; i < 3; i++) {
        assertEquals(i + 1, attributesResponse.objectParts().parts().get(i).partNumber());
        assertEquals((long) partSize, attributesResponse.objectParts().parts().get(i).size());
      }

      GetObjectAttributesResponse firstPage = s3Client.getObjectAttributes(
          GetObjectAttributesRequest.builder()
              .bucket(bucketName)
              .key(keyName)
              .objectAttributes(ObjectAttributes.OBJECT_PARTS)
              .maxParts(2)
              .partNumberMarker(0)
              .build());
      assertTrue(firstPage.objectParts().isTruncated());
      assertEquals(2, firstPage.objectParts().parts().size());
      assertEquals(1, firstPage.objectParts().parts().get(0).partNumber());
      assertEquals(2, firstPage.objectParts().parts().get(1).partNumber());

      GetObjectAttributesResponse secondPage = s3Client.getObjectAttributes(
          GetObjectAttributesRequest.builder()
              .bucket(bucketName)
              .key(keyName)
              .objectAttributes(ObjectAttributes.OBJECT_PARTS)
              .maxParts(2)
              .partNumberMarker(2)
              .build());
      assertFalse(secondPage.objectParts().isTruncated());
      assertEquals(1, secondPage.objectParts().parts().size());
      assertEquals(3, secondPage.objectParts().parts().get(0).partNumber());
    } finally {
      s3Client.deleteObject(b -> b.bucket(bucketName).key(keyName));
      deleteFsoBucket(bucketName);
    }
  }

  @Test
  public void testGetObjectAttributesNonContiguousMultipartObjectParts() throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final int partOneSize = (int) (5 * MB);
    final int partThreeSize = 4096;
    byte[] partOneBytes = new byte[partOneSize];
    byte[] partThreeBytes = new byte[partThreeSize];

    s3Client.createBucket(b -> b.bucket(bucketName));

    String uploadId = initiateMultipartUpload(bucketName, keyName, new HashMap<>(),
        Collections.emptyList());

    UploadPartResponse partOneResponse = s3Client.uploadPart(UploadPartRequest.builder()
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .partNumber(1)
        .build(), RequestBody.fromBytes(partOneBytes));

    UploadPartResponse partThreeResponse = s3Client.uploadPart(UploadPartRequest.builder()
        .bucket(bucketName)
        .key(keyName)
        .uploadId(uploadId)
        .partNumber(3)
        .build(), RequestBody.fromBytes(partThreeBytes));

    completeMultipartUpload(bucketName, keyName, uploadId, Arrays.asList(
        CompletedPart.builder()
            .partNumber(1)
            .eTag(stripQuotes(partOneResponse.eTag()))
            .build(),
        CompletedPart.builder()
            .partNumber(3)
            .eTag(stripQuotes(partThreeResponse.eTag()))
            .build()));

    GetObjectAttributesResponse attributesResponse = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS, ObjectAttributes.OBJECT_SIZE)
            .build());

    assertNotNull(attributesResponse.objectParts());
    assertEquals(2, attributesResponse.objectParts().totalPartsCount());
    assertFalse(attributesResponse.objectParts().isTruncated());
    assertTrue(attributesResponse.objectParts().parts().isEmpty());
    assertEquals((long) partOneSize + partThreeSize, attributesResponse.objectSize());

    GetObjectAttributesResponse firstPage = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS)
            .maxParts(1)
            .partNumberMarker(0)
            .build());
    assertTrue(firstPage.objectParts().isTruncated());
    assertEquals(0, firstPage.objectParts().partNumberMarker());
    assertEquals(1, firstPage.objectParts().nextPartNumberMarker());
    assertEquals(1, firstPage.objectParts().maxParts());
    assertTrue(firstPage.objectParts().parts().isEmpty());

    GetObjectAttributesResponse secondPage = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.OBJECT_PARTS)
            .maxParts(1)
            .partNumberMarker(1)
            .build());
    assertFalse(secondPage.objectParts().isTruncated());
    assertEquals(1, secondPage.objectParts().partNumberMarker());
    assertNull(secondPage.objectParts().nextPartNumberMarker());
    assertEquals(1, secondPage.objectParts().maxParts());
    assertTrue(secondPage.objectParts().parts().isEmpty());
  }

  @Test
  public void testGetObjectAttributesNoSuchKey() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    assertThrows(NoSuchKeyException.class, () -> s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.E_TAG)
            .build()));
  }

  @Test
  public void testGetObjectAttributesChecksumOmitted() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString("checksum-test"));

    GetObjectAttributesResponse attributesResponse = s3Client.getObjectAttributes(
        GetObjectAttributesRequest.builder()
            .bucket(bucketName)
            .key(keyName)
            .objectAttributes(ObjectAttributes.CHECKSUM, ObjectAttributes.E_TAG)
            .build());

    assertNotNull(attributesResponse.eTag());
    assertNull(attributesResponse.checksum());
  }

  @Test
  public void testResumableDownloadWithEtagMismatch() throws Exception {
    // Arrange
    final String bucketName = getBucketName("resumable");
    final String keyName = getKeyName("resumable");
    final String fileContent = "This is a test file for resumable download.";
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(fileContent));

    // Prepare a temp file for download
    Path downloadPath = Files.createTempFile("downloaded", ".txt");

    // Set up S3TransferManager
    try (S3TransferManager transferManager =
             S3TransferManager.builder().s3Client(s3AsyncClient).build()) {

      // First download
      DownloadFileRequest downloadRequest = DownloadFileRequest.builder()
          .getObjectRequest(b -> b.bucket(bucketName).key(keyName))
          .destination(downloadPath)
          .build();
      FileDownload download = transferManager.downloadFile(downloadRequest);
      ResumableFileDownload resumableFileDownload = download.pause();

      // Simulate etag mismatch by modifying the file in S3
      final String newContent = "This is new content to cause etag mismatch.";
      s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(newContent));

      // Resume download
      FileDownload resumedDownload = transferManager.resumeDownloadFile(resumableFileDownload);
      resumedDownload.completionFuture().get();

      String downloadedContent = new String(Files.readAllBytes(downloadPath), StandardCharsets.UTF_8);
      assertEquals(newContent, downloadedContent);

      File downloadFile = downloadPath.toFile();
      assertTrue(downloadFile.delete());
    }
  }

  @Nested
  @TestInstance(TestInstance.Lifecycle.PER_CLASS)
  class PresignedUrlTests {
    private static final String CONTENT = "bar";
    private static final String BUCKET_NAME = "v2-presigned-url-bucket";
    private final SdkHttpClient sdkHttpClient = ApacheHttpClient.create();
    // The URL will expire in 10 minutes.
    private final Duration duration = Duration.ofMinutes(10);
    private S3Presigner presigner;

    @BeforeAll
    public void setup() {
      s3Client.createBucket(b -> b.bucket(BUCKET_NAME));
      presigner = S3Presigner.builder()
          // TODO: Find a way to retrieve the path style configuration from S3Client instead
          .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
          .endpointOverride(s3Client.serviceClientConfiguration().endpointOverride().get())
          .region(s3Client.serviceClientConfiguration().region())
          .credentialsProvider(s3Client.serviceClientConfiguration().credentialsProvider()).build();
    }

    @AfterAll
    public void tearDown() {
      presigner.close();
      sdkHttpClient.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"annotation", "torrent"})
    public void testPresignedUrlGetObjectSubresourceNotImplemented(String subresource) throws Exception {
      final String keyName = getKeyName();
      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));

      // a presigned GetObject with the subresource query parameter, as clients without the typed API send it
      final GetObjectRequest objectRequest = GetObjectRequest.builder().bucket(BUCKET_NAME).key(keyName)
          .overrideConfiguration(o -> o.putRawQueryParameter(subresource, ""))
          .build();
      final URL presignedUrl = presigner.presignGetObject(b -> b.signatureDuration(duration)
          .getObjectRequest(objectRequest)).url();
      assertThat(presignedUrl.getQuery()).contains(subresource);

      final HttpURLConnection connection = S3SDKTestUtils.openHttpURLConnection(presignedUrl, "GET", null, null);
      try {
        assertEquals(HttpURLConnection.HTTP_NOT_IMPLEMENTED, connection.getResponseCode());
      } finally {
        connection.disconnect();
      }

      // the object must be untouched
      assertEquals(CONTENT.length(), s3Client.headObject(b -> b.bucket(BUCKET_NAME).key(keyName)).contentLength());
    }

    @Test
    public void testPresignedUrlGetWithCustomQueryParameter() throws Exception {
      final String keyName = getKeyName();
      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));

      // a query parameter unknown to S3, signed with the request
      final GetObjectRequest objectRequest = GetObjectRequest.builder().bucket(BUCKET_NAME).key(keyName)
          .overrideConfiguration(o -> o.putRawQueryParameter("x-custom-parameter", "custom-value"))
          .build();
      final URL presignedUrl = presigner.presignGetObject(b -> b.signatureDuration(duration)
          .getObjectRequest(objectRequest)).url();
      assertThat(presignedUrl.getQuery()).contains("x-custom-parameter=custom-value");

      final HttpURLConnection connection = S3SDKTestUtils.openHttpURLConnection(presignedUrl, "GET", null, null);
      try (InputStream s3is = connection.getInputStream()) {
        assertEquals(CONTENT, IoUtils.toUtf8String(s3is));
      } finally {
        connection.disconnect();
      }
    }

    @Test
    public void testPresignedUrlGet() throws Exception {
      final String keyName = getKeyName();

      s3Client.putObject(b -> b
              .bucket(BUCKET_NAME)
              .key(keyName),
          RequestBody.fromString(CONTENT));

      GetObjectRequest objectRequest = GetObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).build();

      GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
          .signatureDuration(duration)
          .getObjectRequest(objectRequest)
          .build();

      PresignedGetObjectRequest presignedRequest = presigner.presignGetObject(presignRequest);

      // Download the object using HttpUrlConnection (since v1.1)
      // Capture the response body to a byte array.
      URL presignedUrl = presignedRequest.url();
      HttpURLConnection connection = S3SDKTestUtils.openHttpURLConnection(presignedUrl, "GET", null, null);
      // Download the result of executing the request.
      try (InputStream s3is = connection.getInputStream();
           ByteArrayOutputStream bos = new ByteArrayOutputStream(CONTENT.getBytes(StandardCharsets.UTF_8).length)) {
        IoUtils.copy(s3is, bos);
        assertEquals(CONTENT, bos.toString("UTF-8"));
      } finally {
        connection.disconnect();
      }

      // Use the AWS SDK for Java SdkHttpClient class to do the download
      SdkHttpRequest request = SdkHttpRequest.builder().method(SdkHttpMethod.GET).uri(presignedUrl.toURI()).build();

      HttpExecuteRequest executeRequest = HttpExecuteRequest.builder().request(request).build();

      try (ByteArrayOutputStream bos = new ByteArrayOutputStream(CONTENT.getBytes(StandardCharsets.UTF_8).length)) {
        HttpExecuteResponse response = sdkHttpClient.prepareRequest(executeRequest).call();
        assertTrue(response.responseBody().isPresent(),
            () -> "The presigned url download request " + "should have a response body");
        response.responseBody().ifPresent(abortableInputStream -> {
          try {
            IoUtils.copy(abortableInputStream, bos);
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
        assertEquals(CONTENT, bos.toString("UTF-8"));
      }
    }

    @Test
    public void testHeadNotModifiedHasNoBody() throws Exception {
      String keyName = getKeyName();
      String etag = s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), fromString(CONTENT)).eTag();
      assertHeadHasNoBody(HeadObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).ifNoneMatch(etag).build(), 304);
    }

    @Test
    public void testHeadMissingKeyHasNoBody() throws Exception {
      assertHeadHasNoBody(HeadObjectRequest.builder().bucket(BUCKET_NAME).key(getKeyName()).build(), 404);
    }

    @Test
    public void testHeadPreconditionFailedHasNoBody() throws Exception {
      String keyName = getKeyName();
      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), fromString(CONTENT));
      assertHeadHasNoBody(HeadObjectRequest.builder().bucket(BUCKET_NAME).key(keyName)
          .ifMatch("wrong-etag").build(), 412);
    }

    private void assertHeadHasNoBody(HeadObjectRequest head, int status) throws Exception {
      PresignedHeadObjectRequest signed = presigner.presignHeadObject(HeadObjectPresignRequest.builder()
          .signatureDuration(duration).headObjectRequest(head).build());
      SdkHttpRequest.Builder request = SdkHttpRequest.builder().method(SdkHttpMethod.HEAD).uri(signed.url().toURI());
      signed.signedHeaders().forEach(request::putHeader);
      HttpExecuteResponse response = sdkHttpClient.prepareRequest(
          HttpExecuteRequest.builder().request(request.build()).build()).call();
      assertEquals(status, response.httpResponse().statusCode());
      if (response.responseBody().isPresent()) {
        try (InputStream body = response.responseBody().get()) {
          assertEquals(-1, body.read(), "HEAD must not expose error XML");
        }
      }
    }

    @Test
    public void testPresignedUrlGetRangeWithUnsignedIfRange() throws Exception {
      final String keyName = getKeyName();
      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));
      final PresignedGetObjectRequest presignedRequest = presigner.presignGetObject(b -> b.signatureDuration(duration)
          .getObjectRequest(o -> o.bucket(BUCKET_NAME).key(keyName).range("bytes=0-0")));
      final Map<String, List<String>> headers = new HashMap<>(presignedRequest.signedHeaders());
      headers.put(S3Consts.IF_RANGE_HEADER, Collections.singletonList("\"mismatched-etag\""));

      final HttpURLConnection connection =
          S3SDKTestUtils.openHttpURLConnection(presignedRequest.url(), "GET", headers, null);
      try {
        assertEquals(HttpURLConnection.HTTP_FORBIDDEN, connection.getResponseCode());
        assertThat(IoUtils.toUtf8String(connection.getErrorStream())).contains("<Code>AccessDenied</Code>");
      } finally {
        connection.disconnect();
      }
    }

    @Test
    public void testPresignedUrlHead() throws Exception {
      final String keyName = getKeyName();

      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));

      HeadObjectRequest objectRequest = HeadObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).build();

      HeadObjectPresignRequest presignRequest = HeadObjectPresignRequest.builder()
          .signatureDuration(duration)
          .headObjectRequest(objectRequest)
          .build();

      PresignedHeadObjectRequest presignedRequest = presigner.presignHeadObject(presignRequest);

      URL presignedUrl = presignedRequest.url();
      HttpURLConnection connection = null;
      try {
        connection = S3SDKTestUtils.openHttpURLConnection(presignedUrl, "HEAD", null, null);
        int responseCode = connection.getResponseCode();
        assertEquals(200, responseCode, "HeadObject presigned URL should return 200 OK");
      } finally {
        if (connection != null) {
          connection.disconnect();
        }
      }

      // Use the AWS SDK for Java SdkHttpClient class to test the HEAD request
      SdkHttpRequest request = SdkHttpRequest.builder().method(SdkHttpMethod.HEAD).uri(presignedUrl.toURI()).build();

      HttpExecuteRequest executeRequest = HttpExecuteRequest.builder().request(request).build();

      HttpExecuteResponse response = sdkHttpClient.prepareRequest(executeRequest).call();
      assertEquals(200, response.httpResponse().statusCode(),
          "HeadObject presigned URL should return 200 OK via SdkHttpClient");

      // Test HeadBucket presigned URL
      HeadBucketRequest bucketRequest = HeadBucketRequest.builder().bucket(BUCKET_NAME).build();

      HeadBucketPresignRequest headBucketPresignRequest = HeadBucketPresignRequest.builder()
          .signatureDuration(duration)
          .headBucketRequest(bucketRequest)
          .build();

      PresignedHeadBucketRequest presignedBucketRequest = presigner.presignHeadBucket(headBucketPresignRequest);

      URL presignedBucketUrl = presignedBucketRequest.url();
      HttpURLConnection bucketConnection = null;
      try {
        bucketConnection = S3SDKTestUtils.openHttpURLConnection(presignedBucketUrl, "HEAD", null, null);
        int bucketResponseCode = bucketConnection.getResponseCode();
        assertEquals(200, bucketResponseCode, "HeadBucket presigned URL should return 200 OK");
      } finally {
        if (bucketConnection != null) {
          bucketConnection.disconnect();
        }
      }

      // Use the AWS SDK for Java SdkHttpClient class to test the HEAD request for bucket
      SdkHttpRequest bucketSdkRequest = SdkHttpRequest.builder()
          .method(SdkHttpMethod.HEAD)
          .uri(presignedBucketUrl.toURI())
          .build();
      HttpExecuteRequest bucketExecuteRequest = HttpExecuteRequest.builder().request(bucketSdkRequest).build();

      HttpExecuteResponse bucketResponse = sdkHttpClient.prepareRequest(bucketExecuteRequest).call();
      assertEquals(200, bucketResponse.httpResponse().statusCode(),
          "HeadBucket presigned URL should return 200 OK via SdkHttpClient");
    }

    @Test
    public void testPresignedUrlPut() throws Exception {
      final String keyName = getKeyName();

      PutObjectRequest objectRequest = PutObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).build();

      PutObjectPresignRequest presignRequest = PutObjectPresignRequest.builder()
          .signatureDuration(duration)
          .putObjectRequest(objectRequest)
          .build();

      PresignedPutObjectRequest presignedRequest = presigner.presignPutObject(presignRequest);

      // use http url connection
      HttpURLConnection connection = null;
      String actualContent;
      try {
        connection = S3SDKTestUtils.openHttpURLConnection(presignedRequest.url(), "PUT",
            presignedRequest.signedHeaders(), CONTENT.getBytes(StandardCharsets.UTF_8));
        int responseCode = connection.getResponseCode();
        assertEquals(200, responseCode, "PutObject presigned URL should return 200 OK");
      } finally {
        if (connection != null) {
          connection.disconnect();
        }
      }
      //verify the object was uploaded
      ResponseInputStream<GetObjectResponse> object1 = s3Client.getObject(b1 -> b1.bucket(BUCKET_NAME).key(keyName));
      actualContent = IoUtils.toUtf8String(object1);
      assertEquals(CONTENT, actualContent);

      // Use the AWS SDK for Java SdkHttpClient class to test the PUT request
      SdkHttpRequest request = SdkHttpRequest.builder()
          .method(SdkHttpMethod.PUT)
          .uri(presignedRequest.url().toURI())
          .build();

      byte[] bytes = CONTENT.getBytes(StandardCharsets.UTF_8);
      HttpExecuteRequest executeRequest = HttpExecuteRequest.builder()
          .request(request)
          .contentStreamProvider(() -> new ByteArrayInputStream(bytes))
          .build();

      HttpExecuteResponse response = sdkHttpClient.prepareRequest(executeRequest).call();
      assertEquals(200, response.httpResponse().statusCode(),
          "PutObject presigned URL should return 200 OK via SdkHttpClient");

      //verify the object was uploaded
      ResponseInputStream<GetObjectResponse> object = s3Client.getObject(b -> b.bucket(BUCKET_NAME).key(keyName));
      actualContent = IoUtils.toUtf8String(object);
      assertEquals(CONTENT, actualContent);
    }

    @Test
    public void testPresignedUrlPutIfNoneMatchQuery() throws Exception {
      String key = getKeyName();
      PresignedPutObjectRequest request = presigner.presignPutObject(b -> b.signatureDuration(duration)
          .putObjectRequest(p -> p.bucket(BUCKET_NAME).key(key)
              .overrideConfiguration(o -> o.putRawQueryParameter(S3Consts.IF_NONE_MATCH_HEADER, "*"))));
      assertThat(request.url().getQuery()).contains("If-None-Match=%2A");
      assertConditionalPut(key, request, S3Consts.IF_NONE_MATCH_HEADER);
    }

    @Test
    public void testPresignedUrlPutIfMatchQuery() throws Exception {
      String key = getKeyName();
      String etag = s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(key), fromString("initial")).eTag();
      PresignedPutObjectRequest request = presigner.presignPutObject(b -> b.signatureDuration(duration)
          .putObjectRequest(p -> p.bucket(BUCKET_NAME).key(key)
              .overrideConfiguration(o -> o.putRawQueryParameter(S3Consts.IF_MATCH_HEADER, etag))));
      assertThat(request.url().getQuery()).contains("If-Match=%22");
      assertConditionalPut(key, request, S3Consts.IF_MATCH_HEADER);
    }

    @Test
    public void testPresignedUrlPutIfNoneMatchHeader() throws Exception {
      String key = getKeyName();
      PresignedPutObjectRequest request = presigner.presignPutObject(b -> b.signatureDuration(duration)
          .putObjectRequest(p -> p.bucket(BUCKET_NAME).key(key).ifNoneMatch("*")));
      assertThat(request.httpRequest().firstMatchingHeader(S3Consts.IF_NONE_MATCH_HEADER)).contains("*");
      assertConditionalPut(key, request, S3Consts.IF_NONE_MATCH_HEADER);
    }

    private void assertConditionalPut(String key, PresignedPutObjectRequest request, String condition)
        throws IOException {
      HttpURLConnection first = S3SDKTestUtils.openHttpURLConnection(request.url(), "PUT", request.signedHeaders(),
          CONTENT.getBytes(StandardCharsets.UTF_8));
      try {
        assertEquals(HttpURLConnection.HTTP_OK, first.getResponseCode());
      } finally {
        first.disconnect();
      }

      HttpURLConnection retry = S3SDKTestUtils.openHttpURLConnection(request.url(), "PUT", request.signedHeaders(),
          "replacement".getBytes(StandardCharsets.UTF_8));
      try {
        assertEquals(HttpURLConnection.HTTP_PRECON_FAILED, retry.getResponseCode());
        try (InputStream error = retry.getErrorStream()) {
          assertThat(IoUtils.toUtf8String(error)).contains("<Code>PreconditionFailed</Code>",
              "<Condition>" + condition + "</Condition>");
        }
      } finally {
        retry.disconnect();
      }
      assertEquals(CONTENT, s3Client.getObjectAsBytes(b -> b.bucket(BUCKET_NAME).key(key)).asUtf8String());
    }

    @Test
    public void testPresignedUrlPutSingleChunkWithWrongSha256() throws Exception {
      final String keyName = getKeyName();

      PutObjectRequest objectRequest = PutObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).build();

      PutObjectPresignRequest presignRequest = PutObjectPresignRequest.builder()
          .signatureDuration(duration)
          .putObjectRequest(objectRequest)
          .build();

      PresignedPutObjectRequest presignedRequest = presigner.presignPutObject(presignRequest);

      Map<String, List<String>> headers = presignedRequest.signedHeaders();
      List<String> sha256 = new ArrayList<>();
      sha256.add("wrong-sha256-value");
      headers.put(S3Consts.X_AMZ_CONTENT_SHA256, sha256);

      // use http url connection
      HttpURLConnection connection = null;
      try {
        connection = S3SDKTestUtils.openHttpURLConnection(presignedRequest.url(), "PUT",
            headers, CONTENT.getBytes(StandardCharsets.UTF_8));
        int responseCode = connection.getResponseCode();
        assertEquals(400, responseCode, "PutObject presigned URL should return 400 because of wrong SHA256");
      } finally {
        if (connection != null) {
          connection.disconnect();
        }
      }

      // Verify the object was not uploaded
      assertThrows(NoSuchKeyException.class, () -> s3Client.headObject(b -> b.bucket(BUCKET_NAME).key(keyName)));
    }

    @Test
    public void testPresignedUrlMultipartUpload(@TempDir Path tempDir) throws Exception {
      final String keyName = getKeyName();
      final Map<String, String> userMetadata = new HashMap<>();
      userMetadata.put("key1", "value1");
      userMetadata.put("key2", "value2");

      List<Tag> tags = Arrays.asList(Tag.builder().key("tag1").value("value1").build(),
          Tag.builder().key("tag2").value("value2").build());

      File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();
      createFile(multipartUploadFile, (int) (10 * MB));

      // generate create MPU presigned URL
      CreateMultipartUploadRequest createRequest = CreateMultipartUploadRequest.builder()
          .bucket(BUCKET_NAME)
          .key(keyName)
          .metadata(userMetadata)
          .tagging(Tagging.builder().tagSet(tags).build())
          .build();

      CreateMultipartUploadPresignRequest createMPUPresignRequest = CreateMultipartUploadPresignRequest.builder()
          .signatureDuration(duration)
          .createMultipartUploadRequest(createRequest)
          .build();

      PresignedCreateMultipartUploadRequest presignCreateMultipartUpload =
          presigner.presignCreateMultipartUpload(createMPUPresignRequest);

      mpuWithHttpURLConnection(presignCreateMultipartUpload, multipartUploadFile, keyName, userMetadata, tags);
      mpuWithSdkHttpClient(presignCreateMultipartUpload, multipartUploadFile, keyName, userMetadata, tags);
    }

    private void mpuWithHttpURLConnection(PresignedCreateMultipartUploadRequest presignCreateMultipartUpload,
                                          File multipartUploadFile, String keyName, Map<String, String> userMetadata,
                                          List<Tag> tags) throws IOException {
      // create MPU using presigned URL
      String uploadId;
      HttpURLConnection createMPUConnection = null;
      try {
        createMPUConnection = S3SDKTestUtils.openHttpURLConnection(presignCreateMultipartUpload.url(), "POST",
            presignCreateMultipartUpload.signedHeaders(), null);
        int createMultiPartUploadConnectionResponseCode = createMPUConnection.getResponseCode();
        assertEquals(200, createMultiPartUploadConnectionResponseCode,
            "CreateMultipartUploadPresignRequest should return 200 OK");

        try (InputStream is = createMPUConnection.getInputStream()) {
          String responseXml = IOUtils.toString(is, StandardCharsets.UTF_8);
          uploadId = S3SDKTestUtils.extractUploadId(responseXml);
        }
      } finally {
        if (createMPUConnection != null) {
          createMPUConnection.disconnect();
        }
      }

      // Upload parts using presigned URL
      List<CompletedPart> completedParts = uploadPartWithHttpURLConnection(multipartUploadFile, keyName, uploadId);

      // complete MPU using presigned URL
      CompleteMultipartUploadRequest completeRequest = CompleteMultipartUploadRequest.builder()
          .bucket(BUCKET_NAME)
          .key(keyName)
          .uploadId(uploadId)
          .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build())
          .build();
      CompleteMultipartUploadPresignRequest completeMPUPresignRequest = CompleteMultipartUploadPresignRequest.builder()
          .signatureDuration(duration)
          .completeMultipartUploadRequest(completeRequest)
          .build();

      PresignedCompleteMultipartUploadRequest presignedCompleteMultipartUploadRequest =
          presigner.presignCompleteMultipartUpload(completeMPUPresignRequest);

      completeMPUWithHttpUrlConnection(presignedCompleteMultipartUploadRequest, completedParts);

      // verify upload result
      HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(BUCKET_NAME).key(keyName));
      assertTrue(headObjectResponse.hasMetadata());
      assertEquals(userMetadata, headObjectResponse.metadata());

      ResponseInputStream<GetObjectResponse> object = s3Client.getObject(b -> b.bucket(BUCKET_NAME).key(keyName));
      assertEquals(tags.size(), object.response().tagCount());
      String actualContent = IoUtils.toUtf8String(object);
      String originalContent = new String(Files.readAllBytes(multipartUploadFile.toPath()), StandardCharsets.UTF_8);
      assertEquals(originalContent, actualContent, "Uploaded file content should match original file content");
    }

    private List<CompletedPart> uploadPartWithHttpURLConnection(File multipartUploadFile, String keyName,
                                                                String uploadId) throws IOException {
      List<CompletedPart> completedParts = new ArrayList<>();
      int partNumber = 1;
      ByteBuffer bb = ByteBuffer.allocate((int) (5 * MB));

      try (RandomAccessFile file = new RandomAccessFile(multipartUploadFile, "r")) {
        long fileSize = file.length();
        long position = 0;

        while (position < fileSize) {
          file.seek(position);
          long read = file.getChannel().read(bb);

          bb.flip();

          // First create an UploadPartRequest
          UploadPartRequest request = UploadPartRequest.builder()
              .bucket(BUCKET_NAME)
              .key(keyName)
              .uploadId(uploadId)
              .partNumber(partNumber)
              .contentLength((long) bb.remaining())
              .build();

          // Generate presigned URL for each part
          UploadPartPresignRequest presignRequest = UploadPartPresignRequest.builder()
              .signatureDuration(duration)
              .uploadPartRequest(request)
              .build();

          PresignedUploadPartRequest presignedRequest = presigner.presignUploadPart(presignRequest);

          // use presigned URL to upload the part
          HttpURLConnection connection = null;
          try {
            byte[] body = new byte[bb.remaining()];
            bb.get(body);
            connection = S3SDKTestUtils.openHttpURLConnection(presignedRequest.url(), "PUT",
                presignedRequest.signedHeaders(), body);

            int responseCode = connection.getResponseCode();
            assertEquals(200, responseCode, String.format("Upload part %d should return 200 OK", partNumber));

            String etag = connection.getHeaderField("ETag");
            CompletedPart part = CompletedPart.builder().partNumber(partNumber).eTag(etag).build();
            completedParts.add(part);
          } finally {
            if (connection != null) {
              connection.disconnect();
            }
          }

          bb.clear();
          position += read;
          partNumber++;
        }
      }
      return completedParts;
    }

    private void completeMPUWithHttpUrlConnection(PresignedCompleteMultipartUploadRequest request,
                                                  List<CompletedPart> completedParts) throws IOException {
      HttpURLConnection connection = null;
      try {
        String xmlPayload = buildCompleteMultipartUploadXml(completedParts);
        byte[] payloadBytes = xmlPayload.getBytes(StandardCharsets.UTF_8);
        connection = S3SDKTestUtils.openHttpURLConnection(request.url(), "POST", request.signedHeaders(), payloadBytes);

        int responseCode = connection.getResponseCode();
        assertEquals(200, responseCode, "CompleteMultipartUploadPresignRequest should return 200 OK");
      } finally {
        if (connection != null) {
          connection.disconnect();
        }
      }
    }

    private void mpuWithSdkHttpClient(PresignedCreateMultipartUploadRequest presignCreateMultipartUpload,
                                      File multipartUploadFile, String keyName, Map<String, String> userMetadata,
                                      List<Tag> tags) throws Exception {
      // create MPU using presigned URL
      String uploadId = createMPUWithSdkHttpClient(presignCreateMultipartUpload);

      // Upload parts using presigned URL
      List<CompletedPart> completedParts = uploadPartWithSdkHttpClient(multipartUploadFile, keyName, uploadId);

      // complete MPU using presigned URL
      completeMPUWithSdkHttpClient(keyName, uploadId, completedParts);

      // verify upload result
      HeadObjectResponse headObjectResponse = s3Client.headObject(b -> b.bucket(BUCKET_NAME).key(keyName));
      assertTrue(headObjectResponse.hasMetadata());
      assertEquals(userMetadata, headObjectResponse.metadata());

      ResponseInputStream<GetObjectResponse> object = s3Client.getObject(b -> b.bucket(BUCKET_NAME).key(keyName));
      assertEquals(tags.size(), object.response().tagCount());
      String actualContent = IoUtils.toUtf8String(object);
      String originalContent = new String(Files.readAllBytes(multipartUploadFile.toPath()), StandardCharsets.UTF_8);
      assertEquals(originalContent, actualContent, "Uploaded file content should match original file content");
    }

    private void completeMPUWithSdkHttpClient(String keyName, String uploadId, List<CompletedPart> completedParts)
        throws Exception {
      CompleteMultipartUploadRequest request = CompleteMultipartUploadRequest.builder()
          .bucket(BUCKET_NAME)
          .key(keyName)
          .uploadId(uploadId)
          .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build())
          .build();

      CompleteMultipartUploadPresignRequest presignRequest = CompleteMultipartUploadPresignRequest.builder()
          .signatureDuration(duration)
          .completeMultipartUploadRequest(request)
          .build();

      PresignedCompleteMultipartUploadRequest presignedCompleteMultipartUploadRequest =
          presigner.presignCompleteMultipartUpload(presignRequest);

      String xmlPayload = buildCompleteMultipartUploadXml(completedParts);
      byte[] payloadBytes = xmlPayload.getBytes(StandardCharsets.UTF_8);

      SdkHttpRequest sdkHttpRequest = SdkHttpRequest.builder()
          .method(SdkHttpMethod.POST)
          .uri(presignedCompleteMultipartUploadRequest.url().toURI())
          .build();

      HttpExecuteRequest httpExecuteRequest = HttpExecuteRequest.builder()
          .request(sdkHttpRequest)
          .contentStreamProvider(() -> new ByteArrayInputStream(payloadBytes))
          .build();

      HttpExecuteResponse response = sdkHttpClient.prepareRequest(httpExecuteRequest).call();
      assertEquals(200, response.httpResponse().statusCode(),
          "CompleteMultipartUploadPresignRequest should return 200 OK");
    }

    private List<CompletedPart> uploadPartWithSdkHttpClient(File multipartUploadFile, String keyName, String uploadId)
        throws Exception {
      List<CompletedPart> completedParts = new ArrayList<>();
      int partNumber = 1;
      ByteBuffer bb = ByteBuffer.allocate((int) (5 * MB));

      try (RandomAccessFile file = new RandomAccessFile(multipartUploadFile, "r")) {
        long fileSize = file.length();
        long position = 0;

        while (position < fileSize) {
          file.seek(position);
          long read = file.getChannel().read(bb);

          bb.flip();

          // Generate presigned URL for each part
          UploadPartRequest request = UploadPartRequest.builder()
              .bucket(BUCKET_NAME)
              .key(keyName)
              .uploadId(uploadId)
              .partNumber(partNumber)
              .contentLength((long) bb.remaining())
              .build();

          UploadPartPresignRequest presignRequest = UploadPartPresignRequest.builder()
              .signatureDuration(duration)
              .uploadPartRequest(request)
              .build();

          PresignedUploadPartRequest presignedRequest = presigner.presignUploadPart(presignRequest);

          // upload each part using presigned URL
          SdkHttpRequest uploadPartSdkRequest = SdkHttpRequest.builder()
              .method(SdkHttpMethod.PUT)
              .uri(presignedRequest.url().toURI())
              .build();

          byte[] bytes = new byte[bb.remaining()];
          bb.get(bytes);

          HttpExecuteRequest executeRequest = HttpExecuteRequest.builder()
              .request(uploadPartSdkRequest)
              .contentStreamProvider(() -> new ByteArrayInputStream(bytes))
              .build();

          HttpExecuteResponse response = sdkHttpClient.prepareRequest(executeRequest).call();

          String etag = response.httpResponse().firstMatchingHeader("ETag")
              .orElseThrow(() -> new RuntimeException("ETag missing in response"));

          CompletedPart part = CompletedPart.builder().partNumber(partNumber).eTag(etag).build();
          completedParts.add(part);

          bb.clear();
          position += read;
          partNumber++;
        }
      }
      return completedParts;
    }

    private String createMPUWithSdkHttpClient(PresignedCreateMultipartUploadRequest request) throws Exception {
      String uploadId;
      SdkHttpRequest sdkHttpRequest = SdkHttpRequest.builder()
          .method(SdkHttpMethod.POST)
          .uri(request.url().toURI())
          .headers(request.signedHeaders())
          .build();

      HttpExecuteRequest httpExecuteRequest = HttpExecuteRequest.builder()
          .request(sdkHttpRequest)
          .build();

      HttpExecuteResponse response = sdkHttpClient.prepareRequest(httpExecuteRequest).call();
      try (InputStream is = response.responseBody().get()) {
        String responseXml = IOUtils.toString(is, StandardCharsets.UTF_8);
        uploadId = S3SDKTestUtils.extractUploadId(responseXml);
      }
      return uploadId;
    }

    private String buildCompleteMultipartUploadXml(List<CompletedPart> parts) {
      StringBuilder xml = new StringBuilder();
      xml.append("<CompleteMultipartUpload>\n");
      for (CompletedPart part : parts) {
        xml.append("  <Part>\n")
            .append("    <PartNumber>").append(part.partNumber()).append("</PartNumber>\n")
            .append("    <ETag>").append(stripQuotes(part.eTag())).append("</ETag>\n")
            .append("  </Part>\n");
      }
      xml.append("</CompleteMultipartUpload>");
      return xml.toString();
    }

    @Test
    public void testPresignedUrlDelete() throws Exception {
      final String keyName = getKeyName();

      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));

      DeleteObjectRequest objectRequest = DeleteObjectRequest.builder().bucket(BUCKET_NAME).key(keyName).build();

      DeleteObjectPresignRequest presignRequest = DeleteObjectPresignRequest.builder()
          .signatureDuration(Duration.ofMinutes(10))
          .deleteObjectRequest(objectRequest)
          .build();

      PresignedDeleteObjectRequest presignedRequest = presigner.presignDeleteObject(presignRequest);

      // use http url connection
      HttpURLConnection connection = null;
      try {
        connection = S3SDKTestUtils.openHttpURLConnection(presignedRequest.url(), "DELETE", null, null);
        int responseCode = connection.getResponseCode();
        assertEquals(204, responseCode, "DeleteObject presigned URL should return 204 No Content");

        //verify the object was deleted
        assertThrows(NoSuchKeyException.class, () -> s3Client.getObject(b -> b.bucket(BUCKET_NAME).key(keyName)));
      } finally {
        if (connection != null) {
          connection.disconnect();
        }
      }

      // use SdkHttpClient
      s3Client.putObject(b -> b.bucket(BUCKET_NAME).key(keyName), RequestBody.fromString(CONTENT));

      SdkHttpRequest request = SdkHttpRequest.builder()
          .method(SdkHttpMethod.DELETE)
          .uri(presignedRequest.url().toURI())
          .build();

      HttpExecuteRequest executeRequest = HttpExecuteRequest.builder().request(request).build();

      HttpExecuteResponse response = sdkHttpClient.prepareRequest(executeRequest).call();
      assertEquals(204, response.httpResponse().statusCode(),
          "DeleteObject presigned URL should return 204 No Content via SdkHttpClient");

      //verify the object was deleted
      assertThrows(NoSuchKeyException.class, () -> s3Client.getObject(b -> b.bucket(BUCKET_NAME).key(keyName)));
    }
  }

  /**
   * Tests the functionality to create a snapshot of an Ozone bucket and then read files
   * from the snapshot directory using the S3 SDK.
   *
   * <p>The test follows these steps:
   * <ol>
   *   <li>Create a bucket and upload a file via the S3 client.</li>
   *   <li>Create a snapshot on the bucket using the Ozone client.</li>
   *   <li>Construct the snapshot object key using the ".snapshot" directory format.</li>
   *   <li>Retrieve the object from the snapshot and verify that its content matches
   *       the originally uploaded content.</li>
   * </ol>
   * </p>
   *
   * @throws Exception if the test fails due to any errors during bucket creation, snapshot creation,
   *         file upload, or retrieval.
   */
  @Test
  public void testReadSnapshotDirectoryUsingS3SDK() throws Exception {
    final String bucketName = getBucketName("snapshot");
    final String keyName = getKeyName("snapshotfile");
    final String content = "snapshot test content";

    // Create the bucket and upload an object using S3 SDK.
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key(keyName),
        RequestBody.fromString(content));

    String snapshotName = "snap1";
    // Create a snapshot using the Ozone client.
    // Snapshots in Ozone are created on the bucket and are exposed via the ".snapshot" directory.
    try (OzoneClient ozoneClient = cluster.newClient()) {
      ObjectStore store = ozoneClient.getObjectStore();
      OzoneVolume volume = store.getS3Volume();

      store.createSnapshot(volume.getName(), bucketName, snapshotName);
    }

    // Use the S3 SDK to read the file from the snapshot directory.
    // The key in the snapshot is constructed using the special ".snapshot" prefix.
    String snapshotKey = ".snapshot/" + snapshotName + "/" + keyName;
    ResponseBytes<GetObjectResponse> snapshotResponse = s3Client.getObjectAsBytes(
        b -> b.bucket(bucketName).key(snapshotKey));

    assertEquals(content, snapshotResponse.asUtf8String());
  }

  @Test
  public void testS3LifecycleConfigurationCreateSuccessfully() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    LifecycleRule rule1 = LifecycleRule.builder()
        .id("expire-logs-after-365-days")
        .prefix("logs/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(365).build())
        .build();

    BucketLifecycleConfiguration configuration = BucketLifecycleConfiguration.builder()
        .rules(rule1)
        .build();

    // Set lifecycle configuration
    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(configuration));

    // Verify the configuration was set
    GetBucketLifecycleConfigurationResponse response =
        s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName));
    List<LifecycleRule> rules = response.rules();
    assertEquals(1, rules.size());

    // Verify rule 1
    LifecycleRule retrievedRule1 = rules.get(0);
    assertEquals("expire-logs-after-365-days", retrievedRule1.id());
    assertEquals("logs/", retrievedRule1.prefix());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule1.status());
    assertEquals(365, retrievedRule1.expiration().days());
  }

  @Test
  public void testS3LifecycleConfigurationCreationFailed() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Test 1: Invalid configuration (no prefix, filter, or expiration)
    LifecycleRule rule = LifecycleRule.builder()
        .id("invalid")
        .status(ExpirationStatus.ENABLED)
        .build();
    BucketLifecycleConfiguration configuration = BucketLifecycleConfiguration.builder()
        .rules(rule)
        .build();

    S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.putBucketLifecycleConfiguration(b -> b
            .bucket(bucketName)
            .lifecycleConfiguration(configuration)));
    assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, exception.statusCode());
    assertEquals(S3ErrorTable.INVALID_ARGUMENT.getCode(), exception.awsErrorDetails().errorCode());

    // Test 2: Non-existent bucket
    final String nonExistentBucket = getBucketName("nonexistent");
    LifecycleRule validRule = LifecycleRule.builder()
        .id("test-rule")
        .prefix("test/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(30).build())
        .build();
    BucketLifecycleConfiguration validConfig = BucketLifecycleConfiguration.builder()
        .rules(validRule)
        .build();

    S3Exception exception2 = assertThrows(S3Exception.class,
        () -> s3Client.putBucketLifecycleConfiguration(b -> b
            .bucket(nonExistentBucket)
            .lifecycleConfiguration(validConfig)));
    assertEquals(HttpURLConnection.HTTP_NOT_FOUND, exception2.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), exception2.awsErrorDetails().errorCode());

    LifecycleRule pastDateRule = LifecycleRule.builder()
        .id("past-date")
        .prefix("logs/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().date(Instant.parse("2020-01-01T00:00:00Z")).build())
        .build();
    BucketLifecycleConfiguration pastDateConfig = BucketLifecycleConfiguration.builder()
        .rules(pastDateRule)
        .build();

    S3Exception exception3 = assertThrows(S3Exception.class,
        () -> s3Client.putBucketLifecycleConfiguration(b -> b
            .bucket(bucketName)
            .lifecycleConfiguration(pastDateConfig)));
    assertEquals(HttpURLConnection.HTTP_BAD_REQUEST, exception3.statusCode());
    assertEquals(S3ErrorTable.INVALID_REQUEST.getCode(), exception3.awsErrorDetails().errorCode());
    assertTrue(exception3.awsErrorDetails().errorMessage().contains("must be in the future"),
        "The client should receive OM's detailed message explaining the date is in the past, got: "
            + exception3.awsErrorDetails().errorMessage());
  }

  @Test
  public void testS3LifecycleConfigurationDelete() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Test delete lifecycle for a bucket, while it doesn't have lifecycle
    S3Exception noConfig = assertThrows(S3Exception.class,
        () -> s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName)));
    assertEquals(HttpURLConnection.HTTP_NOT_FOUND, noConfig.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_LIFECYCLE_CONFIGURATION.getCode(), noConfig.awsErrorDetails().errorCode());
    // Idempotent delete: no exception expected even without an existing config
    s3Client.deleteBucketLifecycle(b -> b.bucket(bucketName));

    // First create a lifecycle configuration
    LifecycleRule rule = LifecycleRule.builder()
        .id("test-rule")
        .prefix("test/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(30).build())
        .build();
    BucketLifecycleConfiguration configuration = BucketLifecycleConfiguration.builder()
        .rules(rule)
        .build();

    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(configuration));
    // Verify it exists
    GetBucketLifecycleConfigurationResponse response =
        s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName));
    assertEquals(1, response.rules().size());
    // Delete the lifecycle configuration
    s3Client.deleteBucketLifecycle(b -> b.bucket(bucketName));
    S3Exception afterDelete = assertThrows(S3Exception.class,
        () -> s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName)));
    assertEquals(HttpURLConnection.HTTP_NOT_FOUND, afterDelete.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_LIFECYCLE_CONFIGURATION.getCode(), afterDelete.awsErrorDetails().errorCode());
    // Test delete on non-existent bucket
    final String nonExistentBucket = getBucketName("nonexistent");
    S3Exception noBucket = assertThrows(S3Exception.class,
        () -> s3Client.deleteBucketLifecycle(b -> b.bucket(nonExistentBucket)));
    assertEquals(HttpURLConnection.HTTP_NOT_FOUND, noBucket.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), noBucket.awsErrorDetails().errorCode());
  }

  /**
   * HeadObject and GetObject return x-amz-expiration for a key that an enabled lifecycle Expiration rule applies to.
   */
  @Test
  public void testObjectExpirationHeader() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    s3Client.putObject(b -> b.bucket(bucketName).key("logs/a"), RequestBody.fromString("a"));
    s3Client.putObject(b -> b.bucket(bucketName).key("data/a"), RequestBody.fromString("a"));
    LifecycleRule rule = LifecycleRule.builder()
        .id("expire-logs")
        .prefix("logs/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(30).build())
        .build();
    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(BucketLifecycleConfiguration.builder().rules(rule).build()));

    HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key("logs/a"));
    // The modification time plus 30 days, rounded up to the next midnight UTC.
    Instant expiryDate = head.lastModified().plus(30, ChronoUnit.DAYS).truncatedTo(ChronoUnit.DAYS)
        .plus(1, ChronoUnit.DAYS);
    String expected = "expiry-date=\"" + RFC1123Util.FORMAT.format(expiryDate.atZone(ZoneId.of("GMT")))
        + "\", rule-id=\"expire-logs\"";
    assertEquals(expected, head.expiration());
    assertEquals(expected, s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key("logs/a")).response().expiration());

    // No rule applies to a key outside the prefix.
    assertNull(s3Client.headObject(b -> b.bucket(bucketName).key("data/a")).expiration());
    assertNull(s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key("data/a")).response().expiration());
  }

  /**
   * PutObject returns x-amz-expiration for a key that an enabled lifecycle Expiration rule applies to, computed by OM
   * on commit the same way as for HeadObject.
   */
  @Test
  public void testPutObjectExpirationHeader() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    LifecycleRule rule = LifecycleRule.builder()
        .id("expire logs")
        .prefix("logs/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(30).build())
        .build();
    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(BucketLifecycleConfiguration.builder().rules(rule).build()));

    PutObjectResponse put = s3Client.putObject(b -> b.bucket(bucketName).key("logs/a"), RequestBody.fromString("a"));
    assertNotNull(put.expiration());
    // As in AWS S3, the rule ID is URL-encoded.
    assertThat(put.expiration()).endsWith("rule-id=\"expire%20logs\"");
    assertEquals(s3Client.headObject(b -> b.bucket(bucketName).key("logs/a")).expiration(), put.expiration());

    // No rule applies to a key outside the prefix.
    assertNull(s3Client.putObject(b -> b.bucket(bucketName).key("data/a"), RequestBody.fromString("a")).expiration());
  }

  @Test
  public void testS3LifecycleConfigurationGet() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Test get on bucket without lifecycle configuration
    S3Exception noConfig = assertThrows(S3Exception.class,
        () -> s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName)));
    assertEquals(HttpURLConnection.HTTP_NOT_FOUND, noConfig.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_LIFECYCLE_CONFIGURATION.getCode(), noConfig.awsErrorDetails().errorCode());

    // Create a comprehensive lifecycle configuration
    LifecycleRule rule1 = LifecycleRule.builder()
        .id("expire-old-files")
        .prefix("old/")
        .status(ExpirationStatus.ENABLED)
        .expiration(LifecycleExpiration.builder().days(365).build())
        .build();
    BucketLifecycleConfiguration configuration = BucketLifecycleConfiguration.builder()
        .rules(rule1)
        .build();

    // Set the configuration
    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(configuration));

    // Get and verify the configuration
    GetBucketLifecycleConfigurationResponse response =
        s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName));
    List<LifecycleRule> rules = response.rules();
    assertEquals(1, rules.size());

    // Verify first rule
    LifecycleRule retrievedRule1 = rules.get(0);
    assertEquals("expire-old-files", retrievedRule1.id());
    assertEquals("old/", retrievedRule1.prefix());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule1.status());
    assertEquals(365, retrievedRule1.expiration().days());
  }

  @Test
  public void testGetLifecycleWithAbortIncompleteMultipartUpload() {
    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    LifecycleRule rule1 = LifecycleRule.builder()
        .id("abort-incomplete-mpu-with-prefix")
        .prefix("uploads/")
        .status(ExpirationStatus.ENABLED)
        .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder()
            .daysAfterInitiation(7)
            .build())
        .build();

    LifecycleRule rule2 = LifecycleRule.builder()
        .id("abort-incomplete-mpu-with-tag")
        .filter(LifecycleRuleFilter.builder()
            .tag(Tag.builder().key("env").value("dev").build())
            .build())
        .status(ExpirationStatus.ENABLED)
        .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder()
            .daysAfterInitiation(14)
            .build())
        .build();

    LifecycleRule rule3 = LifecycleRule.builder()
        .id("abort-incomplete-mpu-with-and-operator")
        .filter(LifecycleRuleFilter.builder()
            .and(LifecycleRuleAndOperator.builder()
                .prefix("temp/")
                .tags(Tag.builder().key("type").value("temporary").build())
                .build())
            .build())
        .status(ExpirationStatus.ENABLED)
        .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder()
            .daysAfterInitiation(3)
            .build())
        .build();

    LifecycleRule rule4 = LifecycleRule.builder()
        .id("abort-incomplete-mpu-no-filter")
        .prefix("")
        .status(ExpirationStatus.ENABLED)
        .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder()
            .daysAfterInitiation(29)
            .build())
        .build();

    BucketLifecycleConfiguration configuration = BucketLifecycleConfiguration.builder()
        .rules(rule1, rule2, rule3, rule4)
        .build();

    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(configuration));

    GetBucketLifecycleConfigurationResponse response =
        s3Client.getBucketLifecycleConfiguration(b -> b.bucket(bucketName));

    List<LifecycleRule> rules = response.rules();
    assertEquals(4, rules.size());

    LifecycleRule retrievedRule1 = rules.get(0);
    assertEquals("abort-incomplete-mpu-with-prefix", retrievedRule1.id());
    assertEquals("uploads/", retrievedRule1.prefix());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule1.status());
    assertEquals(7, retrievedRule1.abortIncompleteMultipartUpload().daysAfterInitiation());

    LifecycleRule retrievedRule2 = rules.get(1);
    assertEquals("abort-incomplete-mpu-with-tag", retrievedRule2.id());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule2.status());
    assertEquals(14, retrievedRule2.abortIncompleteMultipartUpload().daysAfterInitiation());
    assertEquals("env", retrievedRule2.filter().tag().key());
    assertEquals("dev", retrievedRule2.filter().tag().value());

    LifecycleRule retrievedRule3 = rules.get(2);
    assertEquals("abort-incomplete-mpu-with-and-operator", retrievedRule3.id());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule3.status());
    assertEquals(3, retrievedRule3.abortIncompleteMultipartUpload().daysAfterInitiation());
    assertEquals("temp/", retrievedRule3.filter().and().prefix());
    assertEquals(1, retrievedRule3.filter().and().tags().size());
    Tag andTag = retrievedRule3.filter().and().tags().get(0);
    assertEquals("type", andTag.key());
    assertEquals("temporary", andTag.value());

    LifecycleRule retrievedRule4 = rules.get(3);
    assertEquals("abort-incomplete-mpu-no-filter", retrievedRule4.id());
    assertEquals("", retrievedRule4.prefix());
    assertEquals(ExpirationStatus.ENABLED, retrievedRule4.status());
    assertEquals(29, retrievedRule4.abortIncompleteMultipartUpload().daysAfterInitiation());
  }

  /**
   * End-to-end test verifying that KeyLifecycleService correctly aborts
   * incomplete multipart uploads based on lifecycle configuration.
   */
  @Test
  void testAbortIncompleteMultipartUploadE2E() throws Exception {
    OzoneManager ozoneManager = cluster().getOzoneManager();
    KeyLifecycleService lifecycleService = ozoneManager.getKeyManager().getKeyLifecycleService();
    if (lifecycleService == null) {
      return;
    }

    final String bucketName = getBucketName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    String s3VolumeName;
    try (OzoneClient ozoneClient = cluster().newClient()) {
      s3VolumeName = ozoneClient.getObjectStore().getS3Volume().getName();
    }

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    // Create 3 MPUs
    String matchingOldKey = "temp/old-file.txt";
    CreateMultipartUploadResponse mpu1 = s3Client.createMultipartUpload(
        b -> b.bucket(bucketName).key(matchingOldKey));

    String nonMatchingOldKey = "permanent/old-file.txt";
    CreateMultipartUploadResponse mpu2 = s3Client.createMultipartUpload(
        b -> b.bucket(bucketName).key(nonMatchingOldKey));

    String matchingRecentKey = "temp/recent-file.txt";
    CreateMultipartUploadResponse mpu3 = s3Client.createMultipartUpload(
        b -> b.bucket(bucketName).key(matchingRecentKey));

    assertEquals(3, s3Client.listMultipartUploads(b -> b.bucket(bucketName)).uploads().size());

    // Without a lifecycle configuration neither response has the abort headers.
    assertNull(mpu3.abortDate());
    assertNull(mpu3.abortRuleId());
    ListPartsResponse partsWithoutRule = s3Client.listParts(
        b -> b.bucket(bucketName).key(matchingRecentKey).uploadId(mpu3.uploadId()));
    assertNull(partsWithoutRule.abortDate());
    assertNull(partsWithoutRule.abortRuleId());

    // Backdate 2 MPUs to 2 days ago
    long oldCreationTime = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2);
    updateMpuCreationTime(metadataManager, s3VolumeName, bucketName,
        matchingOldKey, mpu1.uploadId(), oldCreationTime);
    updateMpuCreationTime(metadataManager, s3VolumeName, bucketName,
        nonMatchingOldKey, mpu2.uploadId(), oldCreationTime);

    // Set lifecycle rule: abort MPUs with prefix "temp/" after 1 day
    LifecycleRule rule = LifecycleRule.builder()
        .id("abort-temp-uploads")
        .prefix("temp/")
        .status(ExpirationStatus.ENABLED)
        .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder()
            .daysAfterInitiation(1)
            .build())
        .build();

    s3Client.putBucketLifecycleConfiguration(b -> b
        .bucket(bucketName)
        .lifecycleConfiguration(BucketLifecycleConfiguration.builder()
            .rules(rule)
            .build()));

    // ListParts of the existing upload follows the configuration that is current now.
    ListPartsResponse partsWithRule = s3Client.listParts(
        b -> b.bucket(bucketName).key(matchingRecentKey).uploadId(mpu3.uploadId()));
    assertEquals(expectedAbortDate(metadataManager, s3VolumeName, bucketName, matchingRecentKey, mpu3.uploadId()),
        partsWithRule.abortDate());
    assertEquals("abort-temp-uploads", partsWithRule.abortRuleId());

    // CreateMultipartUpload returns the same headers. Abort the upload so that the counts below still hold.
    String newKey = "temp/new-file.txt";
    CreateMultipartUploadResponse mpu4 = s3Client.createMultipartUpload(b -> b.bucket(bucketName).key(newKey));
    assertEquals(expectedAbortDate(metadataManager, s3VolumeName, bucketName, newKey, mpu4.uploadId()),
        mpu4.abortDate());
    assertEquals("abort-temp-uploads", mpu4.abortRuleId());
    s3Client.abortMultipartUpload(b -> b.bucket(bucketName).key(newKey).uploadId(mpu4.uploadId()));

    // Trigger lifecycle service
    lifecycleService.runPeriodicalTaskNow();

    // Wait for abort
    GenericTestUtils.waitFor(() -> {
      return s3Client.listMultipartUploads(b -> b.bucket(bucketName)).uploads().size() == 2;
    }, 500, 30000);

    // Verify results
    ListMultipartUploadsResponse listAfter = s3Client.listMultipartUploads(b -> b.bucket(bucketName));
    List<String> remainingKeys = listAfter.uploads().stream()
        .map(u -> u.key())
        .collect(Collectors.toList());

    assertFalse(remainingKeys.contains(matchingOldKey), "Old MPU with matching prefix should be aborted");
    assertTrue(remainingKeys.contains(nonMatchingOldKey), "Old MPU with non-matching prefix should remain");
    assertTrue(remainingKeys.contains(matchingRecentKey), "Recent MPU should remain");
  }

  /**
   * The abort date of a multipart upload under a rule with DaysAfterInitiation 1: the header has whole seconds.
   */
  private static Instant expectedAbortDate(OMMetadataManager metadataManager, String volumeName, String bucketName,
      String keyName, String uploadId) throws IOException {
    long creationTime = metadataManager.getMultipartInfoTable()
        .get(metadataManager.getMultipartKey(volumeName, bucketName, keyName, uploadId)).getCreationTime();
    return Instant.ofEpochMilli(creationTime).plus(1, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
  }

  private void updateMpuCreationTime(OMMetadataManager metadataManager,
      String volumeName, String bucketName, String keyName,
      String uploadId, long newCreationTime) throws Exception {
    String multipartKey = metadataManager.getMultipartKey(volumeName, bucketName, keyName, uploadId);
    OmMultipartKeyInfo existingInfo = metadataManager.getMultipartInfoTable().get(multipartKey);
    if (existingInfo == null) {
      throw new RuntimeException("Multipart key info not found: " + multipartKey);
    }

    OmMultipartKeyInfo updatedInfo = new OmMultipartKeyInfo.Builder()
        .setUploadID(existingInfo.getUploadID())
        .setCreationTime(newCreationTime)
        .setReplicationConfig(existingInfo.getReplicationConfig())
        .setObjectID(existingInfo.getObjectID())
        .setUpdateID(existingInfo.getUpdateID())
        .setParentID(existingInfo.getParentID())
        .build();

    metadataManager.getMultipartInfoTable().put(multipartKey, updatedInfo);
  }

  @Test
  public void testListObjectsSpecialKeyNames() {
    final String bucketName = getBucketName("special-keys");
    final String content = "x";
    s3Client.createBucket(b -> b.bucket(bucketName));
    for (String keyName : S3SDKTestUtils.S3_SPECIAL_KEY_NAMES) {
      s3Client.putObject(b -> b.bucket(bucketName).key(keyName), RequestBody.fromString(content));
    }

    // ListObjects (the original API, not ListObjectsV2)
    final ListObjectsResponse response = s3Client.listObjects(b -> b.bucket(bucketName));
    assertEquals(S3SDKTestUtils.S3_SPECIAL_KEY_NAMES,
        response.contents().stream().map(S3Object::key).collect(Collectors.toList()));
  }

  @Test
  public void testListObjectsBucketNotExist() {
    final String bucketName = getBucketName();

    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.listObjects(b -> b.bucket(bucketName)));
    assertEquals(404, exception.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testListObjectsV2BucketNotExist() {
    final String bucketName = getBucketName();

    final S3Exception exception = assertThrows(S3Exception.class,
        () -> s3Client.listObjectsV2(b -> b.bucket(bucketName)));
    assertEquals(404, exception.statusCode());
    assertEquals(S3ErrorTable.NO_SUCH_BUCKET.getCode(), exception.awsErrorDetails().errorCode());
  }

  @Test
  public void testHighLevelMultipartUpload(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final long fileSize = 20 * MB;
    final long partSize = 5 * MB;
    s3Client.createBucket(b -> b.bucket(bucketName));
    final File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();
    createFile(multipartUploadFile, (int) fileSize);

    // the transfer manager uploads in parallel parts when its client has multipart upload enabled
    try (S3AsyncClient multipartClient = S3AsyncClient.builder()
        .multipartEnabled(true)
        .multipartConfiguration(c -> c.thresholdInBytes(partSize).minimumPartSizeInBytes(partSize))
        .forcePathStyle(true)
        .disableS3ExpressSessionAuth(true)
        .endpointOverride(s3Client.serviceClientConfiguration().endpointOverride().get())
        .region(s3Client.serviceClientConfiguration().region())
        .credentialsProvider(s3Client.serviceClientConfiguration().credentialsProvider())
        .build();
         S3TransferManager transferManager = S3TransferManager.builder().s3Client(multipartClient).build()) {
      final CompletedFileUpload upload = transferManager.uploadFile(b -> b
          .putObjectRequest(r -> r.bucket(bucketName).key(keyName))
          .source(multipartUploadFile)).completionFuture().get();

      // a multipart upload ETag ends with the number of parts
      assertThat(upload.response().eTag()).endsWith("-" + fileSize / partSize + "\"");
    }
    assertEquals(fileSize, s3Client.headObject(b -> b.bucket(bucketName).key(keyName)).contentLength());
  }

  @Test
  public void testListMultipartUploads() {
    final String bucketName = getBucketName();
    final String multipartKey1 = getKeyName("multipart1");
    final String multipartKey2 = getKeyName("multipart2");
    s3Client.createBucket(b -> b.bucket(bucketName));

    final List<String> uploadIds = new ArrayList<>();
    uploadIds.add(initiateMultipartUpload(bucketName, multipartKey1, new HashMap<>(), Collections.emptyList()));
    uploadIds.add(initiateMultipartUpload(bucketName, multipartKey1, new HashMap<>(), Collections.emptyList()));
    uploadIds.add(initiateMultipartUpload(bucketName, multipartKey2, new HashMap<>(), Collections.emptyList()));

    final ListMultipartUploadsResponse response = s3Client.listMultipartUploads(b -> b
        .bucket(bucketName).maxUploads(5000));
    assertEquals(uploadIds, response.uploads().stream().map(MultipartUpload::uploadId).collect(Collectors.toList()));
  }

  @ParameterizedTest
  @ValueSource(ints = {10, 5000})
  public void testListMultipartUploadsPagination(int requestedMaxUploads) {
    final String bucketName = getBucketName() + "-" + requestedMaxUploads;
    final String multipartKeyPrefix = getKeyName("multipart");
    s3Client.createBucket(b -> b.bucket(bucketName));

    final List<String> allKeys = new ArrayList<>();
    final Map<String, String> keyToUploadId = new HashMap<>();
    final int effectiveMaxUploads = Math.min(requestedMaxUploads, MAX_UPLOADS_LIMIT);
    final int uploadsCreated = 2 * effectiveMaxUploads + 5;
    final int expectedPages = uploadsCreated / effectiveMaxUploads + 1;
    for (int i = 0; i < uploadsCreated; i++) {
      final String key = String.format("%s-%04d", multipartKeyPrefix, i);
      allKeys.add(key);
      keyToUploadId.put(key, initiateMultipartUpload(bucketName, key, new HashMap<>(), Collections.emptyList()));
    }
    Collections.sort(allKeys);

    final Set<String> retrievedKeys = new HashSet<>();
    String keyMarker = null;
    String uploadIdMarker = null;
    boolean truncated;
    int pageCount = 0;
    do {
      final String requestKeyMarker = keyMarker;
      final String requestUploadIdMarker = uploadIdMarker;
      final ListMultipartUploadsResponse result = s3Client.listMultipartUploads(b -> b.bucket(bucketName)
          .maxUploads(requestedMaxUploads).keyMarker(requestKeyMarker).uploadIdMarker(requestUploadIdMarker));
      pageCount++;

      if (pageCount < expectedPages) {
        assertEquals(effectiveMaxUploads, result.uploads().size());
        assertTrue(result.isTruncated());
      } else {
        assertEquals(uploadsCreated % effectiveMaxUploads, result.uploads().size());
        assertFalse(result.isTruncated());
      }
      for (MultipartUpload upload : result.uploads()) {
        retrievedKeys.add(upload.key());
        assertEquals(keyToUploadId.get(upload.key()), upload.uploadId());
      }

      assertThat(result.prefix()).isNullOrEmpty();
      assertEquals(requestUploadIdMarker, emptyToNull(result.uploadIdMarker()));
      assertEquals(requestKeyMarker, emptyToNull(result.keyMarker()));
      assertEquals(effectiveMaxUploads, result.maxUploads());
      if (result.isTruncated()) {
        final MultipartUpload lastUploadOnPage = result.uploads().get(result.uploads().size() - 1);
        assertEquals(lastUploadOnPage.key(), result.nextKeyMarker());
        assertEquals(lastUploadOnPage.uploadId(), result.nextUploadIdMarker());
      } else {
        assertNull(emptyToNull(result.nextKeyMarker()));
        assertNull(emptyToNull(result.nextUploadIdMarker()));
      }

      keyMarker = result.nextKeyMarker();
      uploadIdMarker = result.nextUploadIdMarker();
      truncated = result.isTruncated();
    } while (truncated);

    assertEquals(expectedPages, pageCount);
    assertEquals(uploadsCreated, retrievedKeys.size(), "Should retrieve all uploads");
    assertEquals(allKeys, retrievedKeys.stream().sorted().collect(Collectors.toList()),
        "Retrieved keys should match expected keys in order");

    final String prefix = multipartKeyPrefix + "-001";
    final ListMultipartUploadsResponse prefixResult = s3Client.listMultipartUploads(b -> b
        .bucket(bucketName).prefix(prefix));
    assertEquals(prefix, prefixResult.prefix());
    assertEquals(IntStream.rangeClosed(0, 9).mapToObj(i -> prefix + i).collect(Collectors.toList()),
        prefixResult.uploads().stream().map(MultipartUpload::key).collect(Collectors.toList()));
  }

  @Test
  public void testListMultipartUploadsPaginationCornerCases() {
    final String bucketName = getBucketName();
    final String keyA = getKeyName("samekey");
    final String keyB = getKeyName("after");
    s3Client.createBucket(b -> b.bucket(bucketName));

    // Several uploads for the same key, to verify the upload-id-marker semantics
    final List<String> keyAUploadIds = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      keyAUploadIds.add(initiateMultipartUpload(bucketName, keyA, new HashMap<>(), Collections.emptyList()));
    }
    // Another key, to ensure that the listing proceeds past keyA
    initiateMultipartUpload(bucketName, keyB, new HashMap<>(), Collections.emptyList());
    // Uploads of the same key are listed in upload id order
    Collections.sort(keyAUploadIds);

    // upload-id-marker at the lowest upload id: only the larger upload ids of keyA are returned
    final List<String> sameKeyIds = s3Client.listMultipartUploads(b -> b.bucket(bucketName)
            .keyMarker(keyA).uploadIdMarker(keyAUploadIds.get(0)).maxUploads(100))
        .uploads().stream().filter(u -> keyA.equals(u.key())).map(MultipartUpload::uploadId)
        .collect(Collectors.toList());
    assertThat(sameKeyIds).allSatisfy(id -> assertThat(id).isGreaterThan(keyAUploadIds.get(0)));

    // upload-id-marker at the highest upload id: no upload of keyA is returned
    assertThat(s3Client.listMultipartUploads(b -> b.bucket(bucketName)
            .keyMarker(keyA).uploadIdMarker(keyAUploadIds.get(2)).maxUploads(100)).uploads())
        .noneMatch(u -> keyA.equals(u.key()));
  }

  @Test
  public void testListParts(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    final int maxParts = 2;
    s3Client.createBucket(b -> b.bucket(bucketName));
    final String uploadId = initiateMultipartUpload(bucketName, keyName, new HashMap<>(), Collections.emptyList());
    final File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();
    createFile(multipartUploadFile, (int) (5 * MB));
    final List<CompletedPart> uploadedParts = uploadParts(bucketName, keyName, uploadId, multipartUploadFile,
        (int) MB);

    final List<Part> listedParts = new ArrayList<>();
    int partNumberMarker = 0;
    int remainingParts = uploadedParts.size();
    ListPartsResponse response;
    do {
      final int marker = partNumberMarker;
      response = s3Client.listParts(b -> b.bucket(bucketName).key(keyName).uploadId(uploadId)
          .maxParts(maxParts).partNumberMarker(marker));
      if (remainingParts > maxParts) {
        assertTrue(response.isTruncated());
        partNumberMarker = response.nextPartNumberMarker();
        remainingParts -= maxParts;
      } else {
        assertFalse(response.isTruncated());
      }
      listedParts.addAll(response.parts());
    } while (response.isTruncated());

    assertEquals(uploadedParts.size(), listedParts.size());
    for (int i = 0; i < uploadedParts.size(); i++) {
      assertEquals(uploadedParts.get(i).partNumber(), listedParts.get(i).partNumber());
      assertEquals(uploadedParts.get(i).eTag(), stripQuotes(listedParts.get(i).eTag()));
    }
  }

  @Test
  public void testListPartsNotFound() {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));

    final S3Exception exception = assertThrows(NoSuchUploadException.class,
        () -> s3Client.listParts(b -> b.bucket(bucketName).key(keyName).uploadId("nonexist")));
    assertEquals(404, exception.statusCode());
  }

  @Test
  public void testGetParticularPart(@TempDir Path tempDir) throws Exception {
    final String bucketName = getBucketName();
    final String keyName = getKeyName();
    s3Client.createBucket(b -> b.bucket(bucketName));
    final File multipartUploadFile = Files.createFile(tempDir.resolve("multipartupload.txt")).toFile();
    createFile(multipartUploadFile, (int) (15 * MB));
    multipartUpload(bucketName, keyName, multipartUploadFile, (int) (5 * MB), new HashMap<>(), Collections.emptyList());

    final long allPartsLength = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName))
        .response().contentLength();
    long partsLength = 0;
    for (int part = 1; part <= 3; part++) {
      final int partNumber = part;
      final long partLength = s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(keyName).partNumber(partNumber))
          .response().contentLength();
      assertEquals(allPartsLength / 3, partLength, "part " + partNumber);
      partsLength += partLength;
    }
    assertEquals(allPartsLength, partsLength);
  }

  private static String emptyToNull(String value) {
    return value == null || value.isEmpty() ? null : value;
  }

  private String getBucketName() {
    return getBucketName("");
  }

  private String getBucketName(String ignored) {
    return uniqueObjectName();
  }

  private String getKeyName() {
    return getKeyName("");
  }

  private String getKeyName(String ignored) {
    return uniqueObjectName();
  }

  private static void assertNotImplemented(Executable request) {
    final S3Exception exception = assertThrows(S3Exception.class, request);
    assertEquals(501, exception.statusCode());
    assertEquals(S3ErrorTable.NOT_IMPLEMENTED.getCode(), exception.awsErrorDetails().errorCode());
    assertEquals(S3ErrorTable.NOT_IMPLEMENTED.getErrorMessage(), exception.awsErrorDetails().errorMessage());
  }

  private void createFsoBucket(String bucketName) throws Exception {
    try (OzoneClient ozoneClient = cluster.newClient()) {
      OzoneVolume volume = ozoneClient.getObjectStore().getS3Volume();
      volume.createBucket(bucketName, BucketArgs.newBuilder()
          .setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED)
          .build());
    }
  }

  private void deleteFsoBucket(String bucketName) throws Exception {
    try (OzoneClient ozoneClient = cluster.newClient()) {
      OzoneVolume volume = ozoneClient.getObjectStore().getS3Volume();
      volume.deleteBucket(bucketName);
    }
  }

  private String multipartUpload(String bucketName, String key, File file, int partSize,
                                 Map<String, String> userMetadata, List<Tag> tags) throws Exception {
    String uploadId = initiateMultipartUpload(bucketName, key, userMetadata, tags);

    List<CompletedPart> completedParts = uploadParts(bucketName, key, uploadId, file, partSize);

    completeMultipartUpload(bucketName, key, uploadId, completedParts);

    return uploadId;
  }

  private String initiateMultipartUpload(String bucketName, String key,
                                         Map<String, String> metadata, List<Tag> tags) {
    CreateMultipartUploadResponse createMultipartUploadResponse = s3Client.createMultipartUpload(b -> b
        .bucket(bucketName)
        .metadata(metadata)
        .tagging(Tagging.builder().tagSet(tags).build())
        .key(key));

    assertEquals(bucketName, createMultipartUploadResponse.bucket());
    assertEquals(key, createMultipartUploadResponse.key());

    return createMultipartUploadResponse.uploadId();
  }

  private List<CompletedPart> uploadParts(String bucketName, String key, String uploadId, File inputFile, int partSize)
      throws Exception {
    // Upload the parts of the file
    int partNumber = 1;
    ByteBuffer bb = ByteBuffer.allocate(partSize);
    List<CompletedPart> completedParts = new ArrayList<>();
    try (RandomAccessFile file = new RandomAccessFile(inputFile, "r");
         InputStream fileInputStream = Files.newInputStream(inputFile.toPath())) {
      long fileSize = file.length();
      long position = 0;
      while (position < fileSize) {
        file.seek(position);
        long read = file.getChannel().read(bb);

        bb.flip(); // Swap position and limit before reading from the buffer
        UploadPartRequest uploadPartRequest = UploadPartRequest.builder()
            .bucket(bucketName)
            .key(key)
            .uploadId(uploadId)
            .partNumber(partNumber)
            .build();

        UploadPartResponse partResponse = s3Client.uploadPart(
            uploadPartRequest,
            RequestBody.fromByteBuffer(bb));

        assertEquals(DatatypeConverter.printHexBinary(
            calculateDigest(fileInputStream, 0, partSize)).toLowerCase(), stripQuotes(partResponse.eTag()));

        CompletedPart part = CompletedPart.builder()
            .partNumber(partNumber)
            .eTag(stripQuotes(partResponse.eTag()))
            .build();
        completedParts.add(part);

        bb.clear();
        position += read;
        partNumber++;
      }
    }

    return completedParts;
  }

  private void completeMultipartUpload(String bucketName, String key, String uploadId,
                                       List<CompletedPart> completedParts) {
    CompleteMultipartUploadResponse compResponse = s3Client.completeMultipartUpload(b -> b
        .bucket(bucketName)
        .key(key)
        .uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build()));
    assertEquals(bucketName, compResponse.bucket());
    assertEquals(key, compResponse.key());
  }

  @Nested
  @TestInstance(TestInstance.Lifecycle.PER_CLASS)
  class S3BucketOwnershipVerificationConditionsTests {

    private static final String DEFAULT_BUCKET_NAME = "default-bucket";
    private String correctOwner;
    private static final String WRONG_OWNER = "wrong-owner";
    private static final String BUCKET_VERIFICATION_TEST_KEY = "test-key";

    @BeforeAll
    public void setup() {
      // create bucket to verify bucket ownership
      s3Client.createBucket(b -> b.bucket(DEFAULT_BUCKET_NAME));
      GetBucketAclRequest normalRequest = GetBucketAclRequest.builder().bucket(DEFAULT_BUCKET_NAME).build();
      correctOwner = s3Client.getBucketAcl(normalRequest).owner().displayName();

      // create objects to verify bucket ownership
      s3Client.putObject(b -> b.bucket(DEFAULT_BUCKET_NAME).key(BUCKET_VERIFICATION_TEST_KEY), RequestBody.empty());
    }

    @Nested
    class BucketEndpointTests {

      @Test
      public void testGetBucketAcl() {
        GetBucketAclRequest correctRequest = GetBucketAclRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.getBucketAcl(correctRequest));

        GetBucketAclRequest wrongRequest = GetBucketAclRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.getBucketAcl(wrongRequest));
      }

      @Test
      public void testListObjects() {
        ListObjectsRequest correctRequest = ListObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.listObjects(correctRequest));

        ListObjectsRequest wrongRequest = ListObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.listObjects(wrongRequest));
      }

      @Test
      public void testListMultipartUploads() {
        ListMultipartUploadsRequest correctRequest = ListMultipartUploadsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .maxUploads(5000)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.listMultipartUploads(correctRequest));

        ListMultipartUploadsRequest wrongRequest = ListMultipartUploadsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(
            () -> s3Client.listMultipartUploads(wrongRequest));
      }

      @Test
      public void testPutBucketAcl() {
        PutBucketAclRequest correctRequest = PutBucketAclRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .grantRead("")
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.putBucketAcl(correctRequest));

        PutBucketAclRequest wrongRequest = PutBucketAclRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .grantRead("")
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.putBucketAcl(wrongRequest));
      }

      @Test
      public void testHeadBucket() {
        HeadBucketRequest correctRequest = HeadBucketRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.headBucket(correctRequest));

        HeadBucketRequest wrongRequest = HeadBucketRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.headBucket(wrongRequest));
        assertEquals(403, exception.statusCode());
      }

      @Test
      public void testDeleteBucket() {
        s3Client.createBucket(builder -> builder.bucket("for-delete"));
        String newCorrectOwner = s3Client.getBucketAcl(builder -> builder.bucket("for-delete")).owner().displayName();

        DeleteBucketRequest wrongRequest = DeleteBucketRequest.builder()
            .bucket("for-delete")
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.deleteBucket(wrongRequest));

        DeleteBucketRequest correctRequest = DeleteBucketRequest.builder()
            .bucket("for-delete")
            .expectedBucketOwner(newCorrectOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.deleteBucket(correctRequest));
      }

      @Test
      public void testMultiDelete() {
        DeleteObjectsRequest correctRequest = DeleteObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .delete(Delete.builder().objects(ObjectIdentifier.builder().key("test").build()).build())
            .build();

        verifyPassBucketOwnershipVerification(() -> s3Client.deleteObjects(correctRequest));

        DeleteObjectsRequest wrongRequest = DeleteObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .delete(Delete.builder().objects(ObjectIdentifier.builder().key("test").build()).build())
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.deleteObjects(wrongRequest));
      }
    }

    @Nested
    class ObjectEndpointTests {

      private static final String TEST_CONTENT = "test-content";

      @Test
      public void testCreateKey() {
        String newKey = "create-key";

        PutObjectRequest wrongRequest = PutObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.putObject(wrongRequest, fromString(TEST_CONTENT)));

        PutObjectRequest correctRequest = PutObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.putObject(correctRequest, fromString(TEST_CONTENT)));
      }

      @Test
      public void testPutObjectTagging() {
        List<Tag> tags = new ArrayList<>();
        tags.add(Tag.builder().key("env").value("test").build());
        tags.add(Tag.builder().key("project").value("example").build());
        PutObjectTaggingRequest wrongRequest = PutObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .tagging(Tagging.builder().tagSet(tags).build())
            .expectedBucketOwner(WRONG_OWNER)
            .build();

        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.putObjectTagging(wrongRequest));

        PutObjectTaggingRequest correctRequest = PutObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .tagging(Tagging.builder().tagSet(tags).build())
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.putObjectTagging(correctRequest));
      }

      @Test
      public void testCreateMultipartKey() {
        CreateMultipartUploadRequest wrongRequest = CreateMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.createMultipartUpload(wrongRequest));

        CreateMultipartUploadRequest correctRequest = CreateMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.createMultipartUpload(correctRequest));
      }

      @Test
      public void testCreateMultipartByCopy() {
        String sourceKey = "test-multipart-by-copy-source-key";
        String destKey = "test-multipart-by-copy-dest-key";

        s3Client.putObject(b -> b.bucket(DEFAULT_BUCKET_NAME).key(sourceKey), fromString(TEST_CONTENT));

        CreateMultipartUploadResponse initResponse =
            s3Client.createMultipartUpload(b -> b.bucket(DEFAULT_BUCKET_NAME).key(destKey));

        String uploadId = initResponse.uploadId();

        UploadPartCopyRequest wrongRequest = UploadPartCopyRequest.builder()
            .sourceBucket(DEFAULT_BUCKET_NAME)
            .sourceKey(sourceKey)
            .expectedSourceBucketOwner(WRONG_OWNER)
            .destinationBucket(DEFAULT_BUCKET_NAME)
            .destinationKey(destKey)
            .uploadId(uploadId)
            .partNumber(1)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.uploadPartCopy(wrongRequest));

        UploadPartCopyRequest correctRequest = UploadPartCopyRequest.builder()
            .sourceBucket(DEFAULT_BUCKET_NAME)
            .sourceKey(sourceKey)
            .expectedSourceBucketOwner(correctOwner)
            .destinationBucket(DEFAULT_BUCKET_NAME)
            .destinationKey(destKey)
            .uploadId(uploadId)
            .expectedBucketOwner(correctOwner)
            .partNumber(1)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.uploadPartCopy(correctRequest));
      }

      @Test
      public void testCopyObject() {
        String sourceKey = "test-copy-object-source-key";
        String destKey = "test-copy-object-dest-key";
        s3Client.putObject(b -> b.bucket(DEFAULT_BUCKET_NAME).key(sourceKey), fromString("test"));

        CopyObjectRequest wrongRequest = CopyObjectRequest.builder()
            .sourceBucket(DEFAULT_BUCKET_NAME)
            .sourceKey(sourceKey)
            .destinationBucket(DEFAULT_BUCKET_NAME)
            .destinationKey(destKey)
            .expectedSourceBucketOwner(WRONG_OWNER)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.copyObject(wrongRequest));

        CopyObjectRequest correctRequest = CopyObjectRequest.builder()
            .sourceBucket(DEFAULT_BUCKET_NAME)
            .sourceKey(sourceKey)
            .destinationBucket(DEFAULT_BUCKET_NAME)
            .destinationKey(destKey)
            .expectedSourceBucketOwner(correctOwner)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.copyObject(correctRequest));
      }

      @Test
      public void testCreateDirectory() {
        String newKey = "create-directory-key/";

        PutObjectRequest wrongRequest = PutObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.putObject(wrongRequest, RequestBody.empty()));

        PutObjectRequest correctRequest = PutObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.putObject(correctRequest, RequestBody.empty()));
      }

      @Test
      public void testGetKey() {
        GetObjectRequest correctRequest = GetObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.getObject(correctRequest));

        GetObjectRequest wrongRequest = GetObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.getObject(wrongRequest));
      }

      @Test
      public void testGetObjectTagging() {
        GetObjectTaggingRequest correctRequest = GetObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.getObjectTagging(correctRequest));

        GetObjectTaggingRequest wrongRequest = GetObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.getObjectTagging(wrongRequest));
      }

      @Test
      public void testListParts() {
        String newKey = "list-parts-key";
        CreateMultipartUploadResponse multipartUploadResponse = s3Client.createMultipartUpload(b -> {
          b.bucket(DEFAULT_BUCKET_NAME)
              .key(newKey)
              .build();
        });

        String uploadId = multipartUploadResponse.uploadId();

        s3Client.uploadPart(
            UploadPartRequest.builder()
                .bucket(DEFAULT_BUCKET_NAME)
                .key(newKey)
                .uploadId(uploadId)
                .partNumber(1)
                .contentLength((long) TEST_CONTENT.getBytes(StandardCharsets.UTF_8).length)
                .build(), fromString(TEST_CONTENT));

        ListPartsRequest correctRequest = ListPartsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .uploadId(uploadId)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.listParts(correctRequest));

        ListPartsRequest wrongResponse = ListPartsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .uploadId(uploadId)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.listParts(wrongResponse));
      }

      @Test
      public void testHeadKey() {
        HeadObjectRequest correctRequest = HeadObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.headObject(correctRequest));

        HeadObjectRequest wrongRequest = HeadObjectRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        S3Exception exception = assertThrows(S3Exception.class, () -> s3Client.headObject(wrongRequest));
        assertEquals(403, exception.statusCode());
      }

      @Test
      public void testDeleteKey() {
        String newKey = "delete-key";
        s3Client.putObject(b -> b.bucket(DEFAULT_BUCKET_NAME).key(newKey), fromString(TEST_CONTENT));

        DeleteObjectsRequest wrongRequest = DeleteObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(WRONG_OWNER)
            .delete(Delete.builder().objects(ObjectIdentifier.builder().key(newKey).build()).build())
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.deleteObjects(wrongRequest));

        DeleteObjectsRequest correctRequest = DeleteObjectsRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .expectedBucketOwner(correctOwner)
            .delete(Delete.builder().objects(ObjectIdentifier.builder().key(newKey).build()).build())
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.deleteObjects(correctRequest));
      }

      @Test
      public void testDeleteObjectTagging() {
        DeleteObjectTaggingRequest correctRequest = DeleteObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.deleteObjectTagging(correctRequest));

        DeleteObjectTaggingRequest wrongRequest = DeleteObjectTaggingRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.deleteObjectTagging(wrongRequest));
      }

      @Test
      public void testAbortMultipartUpload() {
        CreateMultipartUploadResponse multipartUploadResponse =
            s3Client.createMultipartUpload(b -> b.bucket(DEFAULT_BUCKET_NAME).key(BUCKET_VERIFICATION_TEST_KEY));

        String uploadId = multipartUploadResponse.uploadId();

        AbortMultipartUploadRequest wrongRequest = AbortMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .uploadId(uploadId)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.abortMultipartUpload(wrongRequest));

        AbortMultipartUploadRequest correctRequest = AbortMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(BUCKET_VERIFICATION_TEST_KEY)
            .uploadId(uploadId)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.abortMultipartUpload(correctRequest));
      }

      @Test
      public void testInitMultipartUpload() {
        String newKey = "init-multipart-upload-key";

        CreateMultipartUploadRequest wrongRequest = CreateMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.createMultipartUpload(wrongRequest));

        CreateMultipartUploadRequest correctRequest = CreateMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.createMultipartUpload(correctRequest));
      }

      @Test
      public void testCompleteMultipartUpload() {
        String newKey = "complete-multipart-upload-key";
        CreateMultipartUploadResponse multipartUploadResponse =
            s3Client.createMultipartUpload(b -> b.bucket(DEFAULT_BUCKET_NAME).key(newKey));

        String uploadId = multipartUploadResponse.uploadId();

        UploadPartResponse uploadPartResponse = s3Client.uploadPart(b -> b.bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .uploadId(uploadId)
            .partNumber(1)
            .contentLength((long) TEST_CONTENT.getBytes(StandardCharsets.UTF_8).length)
            .build(), fromString(TEST_CONTENT));

        CompletedMultipartUpload completedUpload = CompletedMultipartUpload.builder()
            .parts(
                CompletedPart.builder().partNumber(1).eTag(stripQuotes(uploadPartResponse.eTag())).build()
            ).build();


        CompleteMultipartUploadRequest wrongRequest = CompleteMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .uploadId(uploadId)
            .multipartUpload(completedUpload)
            .expectedBucketOwner(WRONG_OWNER)
            .build();
        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.completeMultipartUpload(wrongRequest));

        CompleteMultipartUploadRequest correctRequest = CompleteMultipartUploadRequest.builder()
            .bucket(DEFAULT_BUCKET_NAME)
            .key(newKey)
            .uploadId(uploadId)
            .multipartUpload(completedUpload)
            .expectedBucketOwner(correctOwner)
            .build();
        verifyPassBucketOwnershipVerification(() -> s3Client.completeMultipartUpload(correctRequest));
      }
    }

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class LinkBucketTests {
      private static final String NON_S3_VOLUME_NAME = "link-bucket-volume";
      private OzoneVolume nonS3Volume;
      private OzoneVolume s3Volume;

      @BeforeAll
      public void setup() throws Exception {
        try (OzoneClient ozoneClient = cluster.newClient()) {
          ozoneClient.getObjectStore().createVolume(NON_S3_VOLUME_NAME);
          nonS3Volume = ozoneClient.getObjectStore().getVolume(NON_S3_VOLUME_NAME);
          s3Volume = ozoneClient.getObjectStore().getS3Volume();
        }
      }

      @Test
      public void setBucketVerificationOnLinkBucket() throws Exception {
        // create link bucket
        String linkBucketName = "link-bucket";
        nonS3Volume.createBucket(OzoneConsts.BUCKET);
        BucketArgs.Builder bb = new BucketArgs.Builder()
            .setStorageType(StorageType.DEFAULT)
            .setVersioning(false)
            .setSourceVolume(NON_S3_VOLUME_NAME)
            .setSourceBucket(OzoneConsts.BUCKET);
        s3Volume.createBucket(linkBucketName, bb.build());

        GetBucketAclRequest wrongRequest = GetBucketAclRequest.builder()
            .bucket(linkBucketName)
            .expectedBucketOwner(WRONG_OWNER)
            .build();

        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.getBucketAcl(wrongRequest));

        String owner = s3Client.getBucketAcl(GetBucketAclRequest.builder()
            .bucket(linkBucketName)
            .build()).owner().displayName();
        GetBucketAclRequest correctRequest = GetBucketAclRequest.builder()
            .bucket(linkBucketName)
            .expectedBucketOwner(owner)
            .build();

        verifyPassBucketOwnershipVerification(() -> s3Client.getBucketAcl(correctRequest));
      }

      @Test
      public void testDanglingBucket() throws Exception {
        String sourceBucket = "source-bucket";
        String linkBucket = "link-bucket-dangling";
        nonS3Volume.createBucket(sourceBucket);
        BucketArgs.Builder bb = new BucketArgs.Builder()
            .setStorageType(StorageType.DEFAULT)
            .setVersioning(false)
            .setSourceVolume(NON_S3_VOLUME_NAME)
            .setSourceBucket(sourceBucket);
        s3Volume.createBucket(linkBucket, bb.build());

        // remove source bucket to make dangling bucket
        nonS3Volume.deleteBucket(sourceBucket);

        GetBucketAclRequest wrongRequest = GetBucketAclRequest.builder()
            .bucket(linkBucket)
            .expectedBucketOwner(WRONG_OWNER)
            .build();

        verifyBucketOwnershipVerificationAccessDenied(() -> s3Client.getBucketAcl(wrongRequest));

        String owner = s3Client.getBucketAcl(GetBucketAclRequest.builder()
            .bucket(linkBucket)
            .build()).owner().displayName();
        GetBucketAclRequest correctRequest = GetBucketAclRequest.builder()
            .bucket(linkBucket)
            .expectedBucketOwner(owner)
            .build();

        verifyPassBucketOwnershipVerification(() -> s3Client.getBucketAcl(correctRequest));
      }
    }

    private void verifyPassBucketOwnershipVerification(Executable function) {
      assertDoesNotThrow(function);
    }

    private void verifyBucketOwnershipVerificationAccessDenied(Executable function) {
      S3Exception exception = assertThrows(S3Exception.class, function);
      assertEquals(403, exception.statusCode());
      assertEquals("Access Denied", exception.awsErrorDetails().errorCode());
    }
  }

  static Stream<Arguments> standardObjectHeaderContentEncodingCases() {
    return Stream.of(
        Arguments.of("gzip", "gzip"),
        Arguments.of("deflate, gzip", "deflate, gzip"),
        Arguments.of("gzip, aws-chunked", "gzip"),
        Arguments.of("aws-chunked, gzip", "gzip"),
        Arguments.of("aws-chunked", null),
        Arguments.of("aws-chunked, aws-chunked", null));
  }

  /**
   * ceph s3-tests coverage for standard object headers persisted on PUT and returned on HEAD/GET.
   */
  @Nested
  class StandardObjectHeaderTests {

    private static final String CONTENT = "bar";
    private static final String CACHE_CONTROL = "public, max-age=14400";

    /**
     * s3-tests: test_object_write_cache_control.
     */
    @Test
    public void testObjectWriteCacheControl() {
      final String bucketName = getBucketName("cache-control");
      final String keyName = getKeyName("cache-control");
      s3Client.createBucket(b -> b.bucket(bucketName));

      s3Client.putObject(b -> b.bucket(bucketName).key(keyName).cacheControl(CACHE_CONTROL),
          RequestBody.fromString(CONTENT));

      HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
      assertEquals(CACHE_CONTROL, head.cacheControl());

      GetObjectResponse getObject = s3Client.getObject(b -> b.bucket(bucketName).key(keyName)).response();
      assertEquals(CACHE_CONTROL, getObject.cacheControl());
    }

    /**
     * s3-tests: test_object_write_expires.
     */
    @Test
    public void testObjectWriteExpires() {
      final String bucketName = getBucketName("expires");
      final String keyName = getKeyName("expires");
      final Instant expires = Instant.now().plusSeconds(6000).truncatedTo(ChronoUnit.SECONDS);
      s3Client.createBucket(b -> b.bucket(bucketName));

      s3Client.putObject(b -> b.bucket(bucketName).key(keyName).expires(expires),
          RequestBody.fromString(CONTENT));

      HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
      assertEquals(expires, head.expires());

      GetObjectResponse getObject = s3Client.getObject(b -> b.bucket(bucketName).key(keyName)).response();
      assertEquals(expires, getObject.expires());
    }

    /**
     * s3-tests: test_object_content_encoding_aws_chunked.
     */
    @ParameterizedTest
    @MethodSource("org.apache.hadoop.ozone.s3.awssdk.v2.AbstractS3SDKV2Tests#standardObjectHeaderContentEncodingCases")
    public void testObjectContentEncodingAwsChunked(String requestEncoding,
        String expectedEncoding) {
      final String bucketName = getBucketName("content-encoding");
      final String keyName = getKeyName("encoding");
      s3Client.createBucket(b -> b.bucket(bucketName));

      s3Client.putObject(b -> b.bucket(bucketName).key(keyName)
              .contentEncoding(requestEncoding),
          RequestBody.fromString(CONTENT));

      HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
      assertEquals(expectedEncoding, head.contentEncoding());

      GetObjectResponse getObject = s3Client.getObject(b -> b.bucket(bucketName).key(keyName)).response();
      assertEquals(expectedEncoding, getObject.contentEncoding());
    }

    @Test
    public void testObjectWriteContentLanguageAndDisposition() {
      final String bucketName = getBucketName("lang-disp");
      final String keyName = getKeyName("lang-disp");
      final String language = "en-CA";
      final String disposition = "attachment; filename=\"test.txt\"";
      s3Client.createBucket(b -> b.bucket(bucketName));

      s3Client.putObject(b -> b.bucket(bucketName).key(keyName)
              .contentLanguage(language)
              .contentDisposition(disposition),
          RequestBody.fromString(CONTENT));

      HeadObjectResponse head = s3Client.headObject(b -> b.bucket(bucketName).key(keyName));
      assertEquals(language, head.contentLanguage());
      assertEquals(disposition, head.contentDisposition());

      GetObjectResponse getObject =
          s3Client.getObject(b -> b.bucket(bucketName).key(keyName)).response();
      assertEquals(language, getObject.contentLanguage());
      assertEquals(disposition, getObject.contentDisposition());
    }
  }

  /**
   * Integration tests for ListBuckets (GET / ListAllMyBuckets).
   */
  @Nested
  class ListBucketsTests {

    @Test
    public void testListBuckets() throws Exception {
      List<String> bucketNames = new ArrayList<>();
      for (int i = 0; i <= 5; i++) {
        String bucketName = getBucketName(String.valueOf(i));
        s3Client.createBucket(b -> b.bucket(bucketName));
        bucketNames.add(bucketName);
      }

      ListBucketsResponse syncResponse = s3Client.listBuckets();
      List<String> listBucketNames = syncResponse.buckets().stream()
          .map(Bucket::name)
          .collect(Collectors.toList());

      assertThat(listBucketNames).containsAll(bucketNames);

      String expectedOwner = UserGroupInformation.getCurrentUser().getShortUserName();
      assertEquals(expectedOwner, syncResponse.owner().displayName());
      assertEquals(S3Owner.DEFAULT_S3OWNER_ID, syncResponse.owner().id());
    }

    /**
     * Verifies {@code maxBuckets=1} returns one bucket per page and a continuation token
     * when more buckets exist.
     */
    @Test
    public void testListBucketsPaginatedMaxBucketsOne() throws Exception {
      final String bucketA = uniqueObjectName("bucket-a");
      final String bucketB = uniqueObjectName("bucket-b");
      s3Client.createBucket(b -> b.bucket(bucketA));
      s3Client.createBucket(b -> b.bucket(bucketB));
      try {
        List<String> found = S3SDKTestUtils.collectBucketsOnePerPage((token, max) -> {
          ListBucketsRequest.Builder reqBuilder = ListBucketsRequest.builder()
              .maxBuckets(max);
          if (token != null) {
            reqBuilder.continuationToken(token);
          }
          ListBucketsResponse page = s3Client.listBuckets(reqBuilder.build());
          return new S3SDKTestUtils.BucketListPage(
              page.buckets().stream().map(Bucket::name).collect(Collectors.toList()),
              page.continuationToken());
        });
        List<String> foundTestBuckets = S3SDKTestUtils.filterToExpectedBuckets(
            found, bucketA, bucketB);
        assertThat(foundTestBuckets).containsExactlyInAnyOrder(bucketA, bucketB);
      } finally {
        s3Client.deleteBucket(b -> b.bucket(bucketA));
        s3Client.deleteBucket(b -> b.bucket(bucketB));
      }
    }

    /**
     * Verifies pagination: listing buckets page-by-page using {@code maxBuckets}
     * and the returned continuation token, until all buckets are retrieved.
     */
    @Test
    public void testListBucketsPaginationReturnsAllBuckets() throws Exception {
      final int totalBuckets = 5;
      final int pageSize = 2;
      List<String> created = new ArrayList<>();

      for (int i = 0; i < totalBuckets; i++) {
        String name = uniqueObjectName("paginated-" + i);
        s3Client.createBucket(b -> b.bucket(name));
        created.add(name);
      }

      try {
        List<String> retrieved = new ArrayList<>();
        String continuationToken = null;

        do {
          ListBucketsRequest.Builder reqBuilder = ListBucketsRequest.builder()
              .maxBuckets(pageSize);
          if (continuationToken != null) {
            reqBuilder.continuationToken(continuationToken);
          }

          ListBucketsResponse response = s3Client.listBuckets(reqBuilder.build());

          response.buckets().stream()
              .map(Bucket::name)
              .filter(created::contains)
              .forEach(retrieved::add);

          continuationToken = response.continuationToken();
        } while (continuationToken != null);

        assertThat(retrieved).containsExactlyInAnyOrderElementsOf(created);
      } finally {
        for (String name : created) {
          s3Client.deleteBucket(b -> b.bucket(name));
        }
      }
    }

    /**
     * Verifies that page 2 can use only {@code continuationToken} without {@code maxBuckets}.
     * The first page uses {@code maxBuckets=1}; subsequent pages send only the token.
     */
    @Test
    public void testListBucketsContinuationTokenWithoutMaxBuckets() throws Exception {
      List<String> created = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        String name = uniqueObjectName("token-only-" + i);
        s3Client.createBucket(b -> b.bucket(name));
        created.add(name);
      }

      try {
        List<String> retrieved = new ArrayList<>();
        String continuationToken = null;
        boolean firstPage = true;

        do {
          ListBucketsRequest.Builder reqBuilder = ListBucketsRequest.builder();
          if (firstPage) {
            reqBuilder.maxBuckets(1);
            firstPage = false;
          } else {
            reqBuilder.continuationToken(continuationToken);
          }

          ListBucketsResponse response = s3Client.listBuckets(reqBuilder.build());
          if (continuationToken == null) {
            assertEquals(1, response.buckets().size());
            assertNotNull(response.continuationToken());
          } else {
            assertFalse(response.buckets().isEmpty());
          }

          response.buckets().stream()
              .map(Bucket::name)
              .filter(created::contains)
              .forEach(retrieved::add);

          continuationToken = response.continuationToken();
        } while (continuationToken != null);

        assertThat(retrieved).containsExactlyInAnyOrderElementsOf(created);
      } finally {
        for (String name : created) {
          s3Client.deleteBucket(b -> b.bucket(name));
        }
      }
    }
  }

  /**
   * Integration tests for the ListDirectoryBuckets S3 API (HDDS-15450).
   *
   * <p>These tests verify that GET / with the {@code max-directory-buckets} query parameter
   * correctly routes to the ListDirectoryBuckets handler and returns only FSO (File System
   * Optimized) buckets, while {@code ListBuckets} continues to return all bucket types.
   *
   * <p>Note: passing {@code maxDirectoryBuckets} explicitly is required to trigger the
   * ListDirectoryBuckets routing in Ozone's S3 Gateway, because both ListBuckets and
   * ListDirectoryBuckets share the same {@code GET /} endpoint and must be distinguished
   * by either the {@code max-directory-buckets} query parameter or S3 Express credential
   * scope. See {@code RootEndpoint#isListDirectoryBucketsRequest()}.
   */
  @Nested
  class ListDirectoryBucketsTests {

    /**
     * Verifies that only FSO (directory) buckets are returned, and OBS buckets are excluded.
     * Also verifies that the standard ListBuckets still returns all bucket types.
     */
    @Test
    public void testListDirectoryBucketsReturnsOnlyFSOBuckets() throws Exception {
      final String obsBucketName = uniqueObjectName();
      final String fsoBucketName1 = uniqueObjectName();
      final String fsoBucketName2 = uniqueObjectName();

      s3Client.createBucket(b -> b.bucket(obsBucketName));
      createFsoBucket(fsoBucketName1);
      createFsoBucket(fsoBucketName2);
      try {
        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(1000)
                .build());

        List<String> dirBucketNames = response.buckets().stream()
            .map(Bucket::name)
            .collect(Collectors.toList());

        assertThat(dirBucketNames).contains(fsoBucketName1, fsoBucketName2);
        assertThat(dirBucketNames).doesNotContain(obsBucketName);
      } finally {
        s3Client.deleteBucket(b -> b.bucket(obsBucketName));
        deleteFsoBucket(fsoBucketName1);
        deleteFsoBucket(fsoBucketName2);
      }
    }

    /**
     * Verifies that an empty result with no continuation token is returned when no FSO
     * buckets exist (only OBS buckets present).
     */
    @Test
    public void testListDirectoryBucketsEmptyWhenNoFSOBuckets() throws Exception {
      final String obsBucketName = uniqueObjectName();

      s3Client.createBucket(b -> b.bucket(obsBucketName));
      try {
        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(1000)
                .build());

        List<String> dirBucketNames = response.buckets().stream()
            .map(Bucket::name)
            .collect(Collectors.toList());

        assertThat(dirBucketNames).doesNotContain(obsBucketName);
        assertNull(response.continuationToken());
      } finally {
        s3Client.deleteBucket(b -> b.bucket(obsBucketName));
      }
    }

    /**
     * Verifies pagination: listing FSO buckets page-by-page using {@code maxDirectoryBuckets}
     * and the returned continuation token, until all buckets are retrieved.
     */
    @Test
    public void testListDirectoryBucketsPaginationReturnsAllBuckets() throws Exception {
      final int totalBuckets = 5;
      final int pageSize = 2;
      List<String> created = new ArrayList<>();

      for (int i = 0; i < totalBuckets; i++) {
        String name = uniqueObjectName();
        createFsoBucket(name);
        created.add(name);
      }

      try {
        List<String> retrieved = new ArrayList<>();
        String continuationToken = null;

        do {
          ListDirectoryBucketsRequest.Builder reqBuilder = ListDirectoryBucketsRequest.builder()
              .maxDirectoryBuckets(pageSize);
          if (continuationToken != null) {
            reqBuilder.continuationToken(continuationToken);
          }

          ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(reqBuilder.build());

          response.buckets().stream()
              .map(Bucket::name)
              .filter(created::contains)
              .forEach(retrieved::add);

          continuationToken = response.continuationToken();
        } while (continuationToken != null);

        assertThat(retrieved).containsExactlyInAnyOrderElementsOf(created);
      } finally {
        for (String name : created) {
          deleteFsoBucket(name);
        }
      }
    }

    /**
     * Verifies that a single page returns no continuation token when fewer buckets exist
     * than the requested max.
     */
    @Test
    public void testListDirectoryBucketsNoContinuationTokenWhenResultFitsOnePage() throws Exception {
      final String fsoBucketName = uniqueObjectName();
      createFsoBucket(fsoBucketName);

      try {
        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(1000)
                .build());

        List<String> dirBucketNames = response.buckets().stream()
            .map(Bucket::name)
            .collect(Collectors.toList());

        assertThat(dirBucketNames).contains(fsoBucketName);
        assertNull(response.continuationToken(),
            "No continuation token expected when all results fit on one page");
      } finally {
        deleteFsoBucket(fsoBucketName);
      }
    }

    /**
     * Verifies response fields: name, creationDate, bucketRegion, and bucketArn are populated.
     * The BucketArn must match the expected S3 Express ARN format.
     */
    @Test
    public void testListDirectoryBucketsResponseFieldsArePopulated() throws Exception {
      final String fsoBucketName = uniqueObjectName();
      createFsoBucket(fsoBucketName);

      try {
        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(1000)
                .build());

        Bucket bucket = response.buckets().stream()
            .filter(b -> b.name().equals(fsoBucketName))
            .findFirst()
            .orElse(null);

        assertNotNull(bucket, "FSO bucket should be present in response");
        assertEquals(fsoBucketName, bucket.name());
        assertNotNull(bucket.creationDate(), "CreationDate must be set");
        assertNotNull(bucket.bucketRegion(), "BucketRegion must be set");

        // BucketArn should follow the S3 Express ARN format: arn:aws:s3express:<region>:<accountId>:bucket/<name>
        assertNotNull(bucket.bucketArn(), "BucketArn must be set");
        assertThat(bucket.bucketArn())
            .startsWith("arn:aws:s3express:")
            .endsWith(":bucket/" + fsoBucketName);
      } finally {
        deleteFsoBucket(fsoBucketName);
      }
    }

    /**
     * Verifies that maxDirectoryBuckets=0 returns an empty result immediately.
     */
    @Test
    public void testListDirectoryBucketsMaxZeroReturnsEmpty() throws Exception {
      final String fsoBucketName = uniqueObjectName();
      createFsoBucket(fsoBucketName);

      try {
        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(0)
                .build());

        assertEquals(0, response.buckets().size());
      } finally {
        deleteFsoBucket(fsoBucketName);
      }
    }

    /**
     * Verifies that creating an FSO bucket does not affect the standard ListBuckets result —
     * FSO buckets must also appear in ListBuckets (they are still S3-accessible buckets).
     */
    @Test
    public void testListBucketsIncludesFSOBuckets() throws Exception {
      final String fsoBucketName = uniqueObjectName();
      createFsoBucket(fsoBucketName);

      try {
        List<String> allBuckets = s3Client.listBuckets().buckets().stream()
            .map(Bucket::name)
            .collect(Collectors.toList());

        assertThat(allBuckets).contains(fsoBucketName);
      } finally {
        deleteFsoBucket(fsoBucketName);
      }
    }

    /**
     * Verifies that CreateBucket with bucket type Directory creates an FSO bucket
     * and supports object operations on nested paths.
     */
    @Test
    public void testCreateDirectoryBucket() throws Exception {
      final String bucketName = uniqueObjectName();
      final String nestedKey = "dir1/dir2/object1";
      final String content = "directory-bucket-content";

      s3Client.createBucket(b -> b.bucket(bucketName)
          .createBucketConfiguration(c -> c
              .location(l -> l.type(LocationType.AVAILABILITY_ZONE).name("usw2-az1"))
              .bucket(i -> i.type(BucketType.DIRECTORY).dataRedundancy(DataRedundancy.SINGLE_AVAILABILITY_ZONE))));
      try {
        try (OzoneClient ozoneClient = cluster.newClient()) {
          assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED,
              ozoneClient.getObjectStore().getS3Bucket(bucketName).getBucketLayout());
        }

        ListDirectoryBucketsResponse response = s3Client.listDirectoryBuckets(
            ListDirectoryBucketsRequest.builder()
                .maxDirectoryBuckets(1000)
                .build());
        assertThat(response.buckets()).extracting(Bucket::name).contains(bucketName);

        s3Client.putObject(b -> b.bucket(bucketName).key(nestedKey), RequestBody.fromString(content));
        assertEquals(content,
            s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(nestedKey)).asUtf8String());

        ListObjectsV2Response listResponse = s3Client.listObjectsV2(
            b -> b.bucket(bucketName).prefix("dir1/"));
        assertThat(listResponse.contents()).extracting(S3Object::key).contains(nestedKey);

        s3Client.deleteObject(b -> b.bucket(bucketName).key(nestedKey));
        assertThrows(NoSuchKeyException.class,
            () -> s3Client.getObjectAsBytes(b -> b.bucket(bucketName).key(nestedKey)));
      } finally {
        s3Client.deleteObject(b -> b.bucket(bucketName).key(nestedKey));
        s3Client.deleteObject(b -> b.bucket(bucketName).key("dir1/dir2/"));
        s3Client.deleteObject(b -> b.bucket(bucketName).key("dir1/"));
        s3Client.deleteBucket(b -> b.bucket(bucketName));
      }
    }
  }
}
