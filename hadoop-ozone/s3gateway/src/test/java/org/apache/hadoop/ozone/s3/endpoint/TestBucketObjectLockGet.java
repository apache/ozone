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

import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode.COMPLIANCE;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.DAYS;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit.YEARS;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.BUCKET_OWNER_MISMATCH;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_XML_NAMESPACE;
import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.StringWriter;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import javax.xml.bind.JAXBException;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests the S3 GET bucket Object Lock configuration endpoint. */
public class TestBucketObjectLockGet {
  private static final String BUCKET = "locked-bucket";
  private static final String ENABLED = "<ObjectLockEnabled>Enabled</ObjectLockEnabled>";

  private BucketEndpoint endpoint;
  private ClientProtocol proxy;
  private String volume;

  @BeforeEach
  void setUp() throws IOException {
    OzoneClient client = spy(new OzoneClientStub());
    client.getObjectStore().createS3Bucket(BUCKET);
    proxy = mock(ClientProtocol.class);
    doReturn(proxy).when(client).getProxy();
    volume = client.getObjectStore().getS3Volume().getName();
    endpoint = EndpointBuilder.newBucketEndpointBuilder().setClient(client).build();
    endpoint.queryParamsForTest().set(QueryParams.OBJECT_LOCK, "");
    when(endpoint.getContext().getMethod()).thenReturn(HttpMethod.GET);
  }

  @Test
  void returnsEnabledWithoutARule() throws Exception {
    MetricsRecordBuilder before = getMetrics(endpoint.getMetrics());
    when(proxy.getBucketObjectLockConfiguration(volume, BUCKET)).thenReturn(BucketRetention.empty());

    try (Response response = endpoint.get(BUCKET)) {
      assertThat(response.getStatus()).isEqualTo(200);
      assertThat(response.getMediaType()).isEqualTo(MediaType.APPLICATION_XML_TYPE);
      assertThat(xml(response.getEntity())).contains("xmlns=\"" + S3_XML_NAMESPACE + "\"", ENABLED)
          .doesNotContain("<Rule>");
    }
    verify(proxy, never()).getBucketDetails(any(), any());
    assertGetMetricsIncremented("GetBucketObjectLockConfigurationSuccess", before);
  }

  @Test
  void serializesDefaultRetentionAndEventHold() throws Exception {
    BucketRetention retention = new BucketRetention(COMPLIANCE,
        new RetentionDuration(YEARS, 2), new RetentionDuration(DAYS, 30));
    when(proxy.getBucketObjectLockConfiguration(volume, BUCKET)).thenReturn(retention);

    try (Response response = endpoint.get(BUCKET)) {
      assertThat(response.getStatus()).isEqualTo(200);
      assertThat(xml(response.getEntity())).contains(ENABLED, "<Rule><DefaultRetention>", "<Mode>COMPLIANCE</Mode>",
          "<Years>2</Years>", "<DefaultEventHold><Days>30</Days></DefaultEventHold>");
    }
  }

  @ParameterizedTest
  @CsvSource({"alice, true", "bob, false"})
  void checksTheNamedLinkOwner(String expectedOwner, boolean allowed) throws Exception {
    OzoneBucket link = OzoneBucket.newBuilder(new OzoneConfiguration(), proxy)
        .setVolumeName(volume)
        .setName(BUCKET)
        .setOwner("alice")
        .setSourceVolume("source-volume")
        .setSourceBucket("source-bucket")
        .build();
    when(proxy.getBucketDetails(null, BUCKET)).thenReturn(link);
    when(endpoint.getHeaders().getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn(expectedOwner);

    if (allowed) {
      when(proxy.getBucketObjectLockConfiguration(volume, BUCKET)).thenReturn(BucketRetention.empty());
      try (Response response = endpoint.get(BUCKET)) {
        assertThat(response.getStatus()).isEqualTo(200);
      }
      verify(proxy).getBucketObjectLockConfiguration(volume, BUCKET);
    } else {
      MetricsRecordBuilder before = getMetrics(endpoint.getMetrics());
      assertErrorResponse(BUCKET_OWNER_MISMATCH, () -> endpoint.get(BUCKET));
      verify(proxy, never()).getBucketObjectLockConfiguration(any(), any());
      assertGetMetricsIncremented("GetBucketObjectLockConfigurationFailure", before);
    }
  }

  private void assertGetMetricsIncremented(String counter, MetricsRecordBuilder before) {
    MetricsRecordBuilder after = getMetrics(endpoint.getMetrics());
    String latencySamples = counter + "LatencyNsNumOps";
    assertCounter(counter, getLongCounter(counter, before) + 1, after);
    assertCounter(latencySamples, getLongCounter(latencySamples, before) + 1, after);
  }

  private static String xml(Object response) throws JAXBException {
    StringWriter writer = new StringWriter();
    JAXBContext.newInstance(response.getClass()).createMarshaller().marshal(response, writer);
    return writer.toString();
  }
}
