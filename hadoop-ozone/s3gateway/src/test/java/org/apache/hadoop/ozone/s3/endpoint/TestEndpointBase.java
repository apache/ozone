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

package org.apache.hadoop.ozone.s3.endpoint;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signatureInfo;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CUSTOM_METADATA_HEADER_PREFIX;
import static org.apache.hadoop.ozone.s3.util.S3Consts.LOCAL_LEASE_LOG_LIMIT_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.READ_CONSISTENCY_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RESERVED_USER_METADATA_KEY_PREFIX;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_UNSIGNED_PAYLOAD_TRAILER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_TRAILER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.client.ClientProtocolStub;
import org.apache.hadoop.ozone.client.ObjectStoreStub;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests the s3 EndpointBase class methods.
 * Test methods of the EndpointBase.
 */
public class TestEndpointBase {

  @ParameterizedTest
  @CsvSource({
      "ozone-s3-internal-multipart-upload-id, ozone-s3-internal-multipart-parts, ozone-s3-internal-etag",
      // after a copy with rclone through a gateway before 2.3
      "Ozone-S3-Internal-Multipart-Upload-Id, Ozone-S3-Internal-Multipart-Parts, Ozone-S3-Internal-Etag"})
  public void testCompletedMultipartUploadMetadataIsNotReturned(String uploadId, String parts, String userETag) {
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(Map.of(
        uploadId, "upload-id",
        parts, "parts-hash",
        userETag, "user-etag",
        "custom-key", "custom-value"));
    EndpointBase endpoint = new EndpointBase() { };
    Response.ResponseBuilder response = Response.ok();
    endpoint.addCustomMetadataHeaders(response, key);

    MultivaluedMap<String, Object> headers = response.build().getHeaders();
    assertEquals("user-etag", headers.getFirst(CUSTOM_METADATA_HEADER_PREFIX + "etag"));
    assertEquals("custom-value", headers.getFirst(CUSTOM_METADATA_HEADER_PREFIX + "custom-key"));
    assertEquals(2, headers.size());
  }

  @Test
  void testRemappedMetadataWinsOverPlainNameOnRead() {
    Map<String, String> metadata = new LinkedHashMap<>();
    metadata.put("content-type", "system");
    metadata.put("Ozone-S3-Internal-Content-Type", "user");
    metadata.put("ozone-s3-internal-cache-control", "user-cache");
    metadata.put("CaChe-ConTrol", "system-cache");
    metadata.put("content-language", "legacy");
    OzoneKey key = mock(OzoneKey.class);
    when(key.getMetadata()).thenReturn(metadata);
    Response.ResponseBuilder response = Response.ok();
    new EndpointBase() { }.addCustomMetadataHeaders(response, key);

    MultivaluedMap<String, Object> headers = response.build().getHeaders();
    assertThat(headers.get(CUSTOM_METADATA_HEADER_PREFIX + "content-type")).containsExactly("user");
    assertThat(headers.get(CUSTOM_METADATA_HEADER_PREFIX + "cache-control")).containsExactly("user-cache");
    assertThat(headers.get(CUSTOM_METADATA_HEADER_PREFIX + "content-language")).containsExactly("legacy");
  }

  /**
   * Verify s3 metadata key "gdprEnabled" can't be set up directly
   * from the normal client's request,
   * it should be decided on the server side.
   */
  @Test
  public void testFilterGDPRFromCustomMetadataHeaders()
          throws OS3Exception {
    MultivaluedMap<String, String> s3requestHeaders
            = new MultivaluedHashMap<>();
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + "custom-key1", "custom-value1");
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + "custom-key2", "custom-value2");
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + OzoneConsts.GDPR_FLAG, "true");

    EndpointBase endpointBase = new EndpointBase() {
    };

    Map<String, String> filteredCustomMetadata =
            endpointBase.getCustomMetadataFromHeaders(s3requestHeaders);
    assertThat(filteredCustomMetadata).containsKey("custom-key1");
    assertEquals(
            "custom-value1", filteredCustomMetadata.get("custom-key1"));
    assertThat(filteredCustomMetadata).containsKey("custom-key2");
    assertEquals(
            "custom-value2", filteredCustomMetadata.get("custom-key2"));
    assertThat(filteredCustomMetadata).doesNotContainKey(OzoneConsts.GDPR_FLAG);
  }

  /**
   * Verify s3 request metadata size should be smaller than 2 KB.
   */
  @Test
  public void testCustomMetadataHeadersSizeOverbig() {
    MultivaluedMap<String, String> s3requestHeaders
            = new MultivaluedHashMap<>();
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + "custom-key1", "custom-value1");
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + "custom-key2", "custom-value2");
    s3requestHeaders.add(
            CUSTOM_METADATA_HEADER_PREFIX + "custom-key3",
            new String(new byte[3000], StandardCharsets.UTF_8));

    EndpointBase endpointBase = new EndpointBase() {
    };

    OS3Exception e = assertThrows(OS3Exception.class, () -> endpointBase
        .getCustomMetadataFromHeaders(s3requestHeaders),
        "getCustomMetadataFromHeaders should fail." +
            " Expected OS3Exception not thrown");
    assertThat(e.getCode()).contains("MetadataTooLarge");
  }

  @Test
  public void testCustomMetadataHeadersWithUpperCaseHeaders() throws OS3Exception {
    MultivaluedMap<String, String> s3requestHeaders = new MultivaluedHashMap<>();
    String key = "CUSTOM-KEY";
    String value = "custom-value1";
    s3requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX.toUpperCase(Locale.ROOT) + key, value);

    EndpointBase endpointBase = new EndpointBase() {
    };

    Map<String, String> customMetadata = endpointBase.getCustomMetadataFromHeaders(s3requestHeaders);

    assertEquals(value, customMetadata.get(key));
  }

  @Test
  public void testAccessDeniedResultCodes() {
    final EndpointBase endpointBase = new EndpointBase() {
      @Override
      public void init() { }
    };

    assertTrue(endpointBase.isAccessDenied(new OMException(ResultCodes.PERMISSION_DENIED)));
    assertTrue(endpointBase.isAccessDenied(new OMException(ResultCodes.INVALID_TOKEN)));
    assertTrue(endpointBase.isAccessDenied(new OMException(ResultCodes.REVOKED_TOKEN)));
    assertFalse(endpointBase.isAccessDenied(new OMException(ResultCodes.INTERNAL_ERROR)));
    assertFalse(endpointBase.isAccessDenied(new OMException(ResultCodes.BUCKET_NOT_FOUND)));
  }

  @Test
  public void testExpiredTokenResultCode() {
    final EndpointBase endpointBase = new EndpointBase() {
      @Override
      public void init() { }
    };

    assertTrue(endpointBase.isExpiredToken(new OMException(ResultCodes.TOKEN_EXPIRED)));
    assertFalse(endpointBase.isExpiredToken(new OMException(ResultCodes.INVALID_TOKEN)));
  }

  @Test
  public void testListS3BucketsHandlesRuntimeExceptionWrappingOMException() throws Exception {
    final EndpointBase endpointBase = new EndpointBase() {
      @Override
      public void init() { }

      @Override
      protected OzoneVolume getVolume() {
        final OzoneVolume volume = mock(OzoneVolume.class);
        when(volume.listBuckets(anyString())).thenThrow(
            new RuntimeException(new OMException("Permission Denied", ResultCodes.PERMISSION_DENIED)));
        return volume;
      }
    };

    final OS3Exception e = assertThrows(
        OS3Exception.class, () -> endpointBase.listS3Buckets(
            "prefix", volume -> { }), "listS3Buckets should fail.");

    // Ensure we get the correct code
    assertEquals("AccessDenied", e.getCode());
  }

  @Test
  public void testListS3BucketsHandlesRuntimeExceptionWrappingOMExceptionVolumeNotFound() throws Exception {
    final EndpointBase endpointBase = new EndpointBase() {
      @Override
      public void init() { }

      @Override
      protected OzoneVolume getVolume() {
        final OzoneVolume volume = mock(OzoneVolume.class);
        when(volume.listBuckets(anyString())).thenThrow(
            new RuntimeException(new OMException("Volume Not Found", ResultCodes.VOLUME_NOT_FOUND)));
        return volume;
      }
    };

    // Ensure we get an empty iterator
    assertFalse(endpointBase.listS3Buckets("prefix", volume -> { }).hasNext());
  }

  @ParameterizedTest
  @MethodSource("reservedInternalMetadataKeyPrefixCases")
  public void testRejectReservedInternalMetadataKeyPrefix(String metadataKey) {
    MultivaluedMap<String, String> s3requestHeaders = new MultivaluedHashMap<>();
    s3requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + metadataKey, "user-value");

    EndpointBase endpointBase = new EndpointBase() {
    };

    OS3Exception e = assertThrows(OS3Exception.class, () -> endpointBase
        .getCustomMetadataFromHeaders(s3requestHeaders));
    assertThat(e.getCode()).contains(INVALID_ARGUMENT.getCode());
    assertThat(e.getErrorMessage()).contains(RESERVED_USER_METADATA_KEY_PREFIX);
  }

  @ParameterizedTest
  @ValueSource(strings = {"ozone-s3-internal-multipart-upload-id", "Ozone-S3-Internal-Multipart-Parts",
      "ozone-s3-internal-sse-algorithm"})
  void testInternalMetadataReturnedByOlderGatewayIsIgnored(String metadataKey) {
    MultivaluedMap<String, String> requestHeaders = new MultivaluedHashMap<>();
    requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + metadataKey, "internal");
    requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + "owner", "me");

    assertEquals(Map.of("owner", "me"), new EndpointBase() { }.getCustomMetadataFromHeaders(requestHeaders));
  }

  @Test
  void testRemappedMetadataReturnedByOlderGatewayIsKept() {
    MultivaluedMap<String, String> requestHeaders = new MultivaluedHashMap<>();
    requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + "Ozone-S3-Internal-Cache-Control", "user-control");
    requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + "ozone-s3-internal-content-type", "user-type");
    requestHeaders.add(CUSTOM_METADATA_HEADER_PREFIX + "Content-Type", "system-type");

    assertEquals(
        Map.of(EndpointBase.CACHE_CONTROL_CUSTOM, "user-control", EndpointBase.CONTENT_TYPE_CUSTOM, "user-type"),
        new EndpointBase() { }.getCustomMetadataFromHeaders(requestHeaders));
  }

  @Test
  public void testReadConsistencyHeaderLocalLease() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-stale");

    RootEndpoint endpoint = newRootEndpoint(headers);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LOCAL_LEASE,
        clientProtocol.getThreadLocalReadConsistency());
  }

  @Test
  public void testReadConsistencyHeaderLocalLeaseContext() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-stale");
    when(headers.getHeaderString(LOCAL_LEASE_LOG_LIMIT_HEADER))
        .thenReturn("10");

    RootEndpoint endpoint = newRootEndpoint(headers);

    ClientProtocolStub clientProtocol = (ClientProtocolStub) endpoint
        .getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LOCAL_LEASE,
        clientProtocol.getThreadLocalReadConsistency());
    assertEquals(10L, clientProtocol.getThreadLocalLocalLeaseLogLimit());
    assertThat(clientProtocol.getThreadLocalLocalLeaseTimeMs()).isNull();
  }

  @Test
  public void testReadConsistencyHeaderLocalLeaseContextAllowsMinusOne() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-stale");
    when(headers.getHeaderString(LOCAL_LEASE_LOG_LIMIT_HEADER))
        .thenReturn("-1");

    RootEndpoint endpoint = newRootEndpoint(headers);

    ClientProtocolStub clientProtocol = (ClientProtocolStub) endpoint
        .getClient().getObjectStore().getClientProxy();
    assertEquals(-1L, clientProtocol.getThreadLocalLocalLeaseLogLimit());
    assertThat(clientProtocol.getThreadLocalLocalLeaseTimeMs()).isNull();
  }

  @Test
  public void testReadConsistencyHeaderLinearizableFollower() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-linearizable");

    RootEndpoint endpoint = newRootEndpoint(headers);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LINEARIZABLE_ALLOW_FOLLOWER,
        clientProtocol.getThreadLocalReadConsistency());
  }

  @ParameterizedTest
  @ValueSource(strings = {"follower-stale", "follower-linearizable"})
  public void testReadConsistencyHeaderUsesLeaderInSecureMode(
      String readConsistency) {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn(readConsistency);
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_SECURITY_ENABLED_KEY, true);

    RootEndpoint endpoint = newRootEndpoint(headers, conf);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LINEARIZABLE_LEADER_ONLY,
        clientProtocol.getThreadLocalReadConsistency());
  }

  @Test
  public void testReadConsistencyHeaderUnsetUsesLeaderInSecureMode() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_SECURITY_ENABLED_KEY, true);

    RootEndpoint endpoint = newRootEndpoint(null, conf);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LINEARIZABLE_LEADER_ONLY,
        clientProtocol.getThreadLocalReadConsistency());
  }

  @Test
  public void testReadConsistencyHeaderLeaderOnly() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("leader-only");

    RootEndpoint endpoint = newRootEndpoint(headers);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertEquals(ReadConsistency.LINEARIZABLE_LEADER_ONLY,
        clientProtocol.getThreadLocalReadConsistency());
  }

  @Test
  public void testReadConsistencyHeaderUnsetByDefault() {
    RootEndpoint endpoint = newRootEndpoint(null);

    ClientProtocol clientProtocol =
        endpoint.getClient().getObjectStore().getClientProxy();
    assertThat(clientProtocol.getThreadLocalReadConsistency()).isNull();
  }

  @Test
  public void testInvalidReadConsistencyHeader() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("eventual");

    OS3Exception e = assertThrows(OS3Exception.class,
        () -> EndpointBuilder.newRootEndpointBuilder()
            .setHeaders(headers)
            .build());
    assertThat(e.getCode()).isEqualTo("InvalidArgument");
  }

  @Test
  public void testInvalidLocalLeaseContextWithoutLocalLease() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-linearizable");
    when(headers.getHeaderString(LOCAL_LEASE_LOG_LIMIT_HEADER))
        .thenReturn("10");

    OS3Exception e = assertThrows(OS3Exception.class,
        () -> EndpointBuilder.newRootEndpointBuilder()
            .setHeaders(headers)
            .build());
    assertThat(e.getCode()).isEqualTo("InvalidArgument");
  }

  @Test
  public void testInvalidLocalLeaseContextValue() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(READ_CONSISTENCY_HEADER))
        .thenReturn("follower-stale");
    when(headers.getHeaderString(LOCAL_LEASE_LOG_LIMIT_HEADER))
        .thenReturn("abc");

    OS3Exception e = assertThrows(OS3Exception.class,
        () -> EndpointBuilder.newRootEndpointBuilder()
            .setHeaders(headers)
            .build());
    assertThat(e.getCode()).isEqualTo("InvalidArgument");
  }

  private static Stream<String> reservedInternalMetadataKeyPrefixCases() {
    return Stream.of(
        RESERVED_USER_METADATA_KEY_PREFIX + "multipart-parts-extra",
        RESERVED_USER_METADATA_KEY_PREFIX.toUpperCase(Locale.ROOT) + "unknown");
  }

  static Stream<Arguments> signedChunkOmVersionCases() {
    String payloadHash = SignatureTestUtils.sha256Hex(new byte[0], 0, 0);
    return Stream.of(OzoneManagerVersion.DEFAULT_VERSION, OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS,
        OzoneManagerVersion.S3_DERIVED_KEY, OzoneManagerVersion.ZDU,
        OzoneManagerVersion.UNKNOWN_VERSION).flatMap(version -> {
          boolean unsupported = version == OzoneManagerVersion.DEFAULT_VERSION
              || version == OzoneManagerVersion.LOOKUP_FILE_REJECTS_OBS;
          return Stream.of(
              Arguments.of(version, true, true, STREAMING_AWS4_HMAC_SHA256_PAYLOAD, unsupported, true),
              Arguments.of(version, true, true, STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER, unsupported, true),
              Arguments.of(version, false, true, STREAMING_AWS4_HMAC_SHA256_PAYLOAD, false, true),
              Arguments.of(version, false, true, STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER, false, true),
              Arguments.of(version, true, false, STREAMING_AWS4_HMAC_SHA256_PAYLOAD, false, false),
              Arguments.of(version, true, false, STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER, false, false),
              Arguments.of(version, true, true, STREAMING_UNSIGNED_PAYLOAD_TRAILER, false, false),
              Arguments.of(version, true, true, UNSIGNED_PAYLOAD, false, false),
              Arguments.of(version, true, true, payloadHash, false, false));
        });
  }

  @ParameterizedTest
  @MethodSource("signedChunkOmVersionCases")
  void testSignedChunksRequireSupportingOm(OzoneManagerVersion version, boolean secure, boolean signPayload,
      String algorithm, boolean unsupported, boolean verificationRequired) throws Exception {
    ClientProtocol protocol = mock(ClientProtocol.class);
    when(protocol.getOmVersion()).thenReturn(version);
    EndpointBase endpoint = new EndpointBase() {
      @Override
      protected ClientProtocol getClientProtocol() {
        return protocol;
      }
    };
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_SECURITY_ENABLED_KEY, secure);
    endpoint.setOzoneConfiguration(conf);
    endpoint.setSignatureInfo(signatureInfo(signPayload));
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(algorithm);
    when(headers.getHeaderString(X_AMZ_TRAILER)).thenReturn("x-amz-checksum-crc32c");
    endpoint.setHeaders(headers);

    byte[] payload = "body".getBytes(StandardCharsets.UTF_8);
    try (ByteArrayInputStream body = new ByteArrayInputStream(payload)) {
      if (unsupported) {
        OS3Exception ex = assertThrows(OS3Exception.class,
            () -> endpoint.getS3ChunkInputStreamInfo(body, payload.length, "4", "key"));
        assertThat(ex.getCode()).isEqualTo(S3ErrorTable.NOT_IMPLEMENTED.getCode());
        assertThat(ex.getHttpCode()).isEqualTo(501);
        assertThat(ex.getErrorMessage()).contains("Ozone Manager", "signed chunk verification");
      } else {
        EndpointBase.S3ChunkInputStreamInfo info = endpoint.getS3ChunkInputStreamInfo(body, payload.length, "4", "key");
        try (MultiDigestInputStream stream = info.getMultiDigestInputStream()) {
          assertThat(info.isChunkSignatureVerificationRequired()).isEqualTo(verificationRequired);
          assertThat(info.getEffectiveLength()).isEqualTo(payload.length);
          if (secure && verificationRequired) {
            OS3Exception ex = assertThrows(OS3Exception.class, () -> endpoint.attachChunkValidator(info, "key", null));
            assertThat(ex.getCode()).isEqualTo(S3ErrorTable.INTERNAL_ERROR.getCode());
          } else {
            endpoint.attachChunkValidator(info, "key", null);
          }
          assertThat(body.available()).isEqualTo(payload.length);
        }
      }
      assertThat(body.available()).isEqualTo(payload.length);
    }
  }

  private static RootEndpoint newRootEndpoint(HttpHeaders headers) {
    return newRootEndpoint(headers, new OzoneConfiguration());
  }

  private static RootEndpoint newRootEndpoint(HttpHeaders headers,
      OzoneConfiguration conf) {
    ClientProtocol clientProtocol = new ClientProtocolStub(null);
    ObjectStoreStub objectStore =
        new ObjectStoreStub(conf, clientProtocol);
    EndpointBuilder<RootEndpoint> builder = EndpointBuilder
        .newRootEndpointBuilder()
        .setClient(new OzoneClientStub(objectStore))
        .setConfig(conf);
    if (headers != null) {
      builder.setHeaders(headers);
    }
    return builder.build();
  }

}
