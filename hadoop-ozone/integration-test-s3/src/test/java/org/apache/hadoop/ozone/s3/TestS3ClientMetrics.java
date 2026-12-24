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

package org.apache.hadoop.ozone.s3;

import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_PROMETHEUS_ENABLED;
import static org.apache.hadoop.hdds.utils.IOUtils.closeQuietly;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_S3G_DEFAULT_BUCKET_LAYOUT_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY;
import static org.apache.ozone.test.GenericTestUtils.waitFor;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.conf.OMClientConfig;
import org.apache.hadoop.ozone.om.OmClientMetrics;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.ozone.test.ClusterForTests;
import org.apache.ratis.util.function.CheckedSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.S3Error;

/** Verifies backend client metrics through real S3 HTTP requests. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TestS3ClientMetrics extends ClusterForTests<MiniOzoneCluster> {
  private static final String BUCKET = "client-metrics";
  private static final String CONTENT = "OM client latency metrics";

  private final S3GatewayService s3g =
      new S3GatewayService(conf -> conf.setBoolean(HDDS_PROMETHEUS_ENABLED, true), null);
  private S3Client s3;
  private OmClientMetrics.Handle metricsHandle;

  @Override
  protected OzoneConfiguration createOzoneConfig() {
    OzoneConfiguration conf = createBaseConfiguration();
    // All services share one metrics system; let S3G own its single Prometheus sink.
    conf.setBoolean(HDDS_PROMETHEUS_ENABLED, false);
    conf.set(OZONE_S3G_DEFAULT_BUCKET_LAYOUT_KEY, BucketLayout.OBJECT_STORE.name());
    return conf;
  }

  @Override
  protected MiniOzoneCluster createCluster() throws Exception {
    return newClusterBuilder().addService(s3g).build();
  }

  @Override
  protected void onClusterReady() throws Exception {
    s3 = new S3ClientFactory(s3g.getConf()).createS3ClientV2();
    s3.createBucket(request -> request.bucket(BUCKET));
    metricsHandle = OmClientMetrics.acquireHandle(new OMClientConfig());
  }

  @BeforeAll
  void beforeAll() throws Exception {
    startCluster();
  }

  @AfterAll
  void afterAll() {
    closeQuietly(s3, metricsHandle);
    shutdownCluster();
  }

  @Test
  void putAndGetRecordBackendCalls() throws Exception {
    // MiniOzoneCluster shares the metrics system with S3G. Only the S3 client operates in these measurement windows.
    long commits = count(Type.CommitKey);
    s3.putObject(request -> request.bucket(BUCKET).key("object"), RequestBody.fromString(CONTENT));
    assertIncreased(Type.CommitKey, commits);

    long lookups = count(Type.GetKeyInfo);
    assertThat(s3.getObjectAsBytes(request -> request.bucket(BUCKET).key("object")).asUtf8String()).isEqualTo(CONTENT);
    assertIncreased(Type.GetKeyInfo, lookups);

    DefaultMetricsSystem.instance().publishMetricsNow();
    assertThat(adminResponse("/prom")).contains("om_client_metrics_commit_key_latency_ns_num_ops");
    // Hadoop caches JMX attributes, so newly observed command types need a cache refresh.
    waitFor((CheckedSupplier<Boolean, Exception>) () -> {
      String jmx = adminResponse("/jmx?qry=Hadoop:service=*,name=OmClientMetrics");
      return jmx.contains("CommitKeyLatencyNsNumOps") && jmx.contains("GetKeyInfoLatencyNsNumOps");
    }, 100, 30_000);
  }

  @Test
  void conditionalDeleteObjectsUsesOneBatch() {
    String eTag = s3.putObject(b -> b.bucket(BUCKET).key("match"), RequestBody.fromString("one")).eTag();
    s3.putObject(b -> b.bucket(BUCKET).key("unconditional"), RequestBody.fromString("two"));
    s3.putObject(b -> b.bucket(BUCKET).key("keep"), RequestBody.fromString("three"));

    long singles = count(Type.DeleteKey);
    long batches = count(Type.DeleteKeys);
    DeleteObjectsResponse response = s3.deleteObjects(b -> b.bucket(BUCKET).delete(d -> d.objects(
        ObjectIdentifier.builder().key("match").eTag(eTag).build(),
        ObjectIdentifier.builder().key("unconditional").build(),
        ObjectIdentifier.builder().key("keep").eTag(eTag).build())));

    assertThat(count(Type.DeleteKey)).isEqualTo(singles);
    assertThat(count(Type.DeleteKeys)).isEqualTo(batches + 1);
    assertThat(response.deleted()).extracting(DeletedObject::key).containsExactly("match", "unconditional");
    assertThat(response.errors()).singleElement().satisfies(error -> {
      assertThat(error.key()).isEqualTo("keep");
      assertThat(error.code()).isEqualTo("PreconditionFailed");
    });
    assertThat(s3.getObjectAsBytes(b -> b.bucket(BUCKET).key("keep")).asUtf8String()).isEqualTo("three");
  }

  @Test
  void duplicateDeleteObjectsUsesOneBatch() {
    RequestBody body = RequestBody.fromString("current");
    String eTag = s3.putObject(b -> b.bucket(BUCKET).key("stale-first"), body).eTag();
    s3.putObject(b -> b.bucket(BUCKET).key("match-first"), body);
    s3.putObject(b -> b.bucket(BUCKET).key("both-match"), body);

    long singles = count(Type.DeleteKey);
    long batches = count(Type.DeleteKeys);
    DeleteObjectsResponse response = s3.deleteObjects(b -> b.bucket(BUCKET).delete(d -> d.objects(
        ObjectIdentifier.builder().key("stale-first").eTag("stale").build(),
        ObjectIdentifier.builder().key("match-first").eTag(eTag).build(),
        ObjectIdentifier.builder().key("both-match").eTag(eTag).build(),
        ObjectIdentifier.builder().key("stale-first").eTag(eTag).build(),
        ObjectIdentifier.builder().key("both-match").eTag(eTag).build(),
        ObjectIdentifier.builder().key("match-first").eTag("stale").build())));

    assertThat(count(Type.DeleteKey)).isEqualTo(singles);
    assertThat(count(Type.DeleteKeys)).isEqualTo(batches + 1);
    assertThat(response.deleted()).extracting(DeletedObject::key)
        .containsExactly("match-first", "both-match", "stale-first");
    assertThat(response.errors()).extracting(S3Error::key).containsExactly("stale-first", "both-match", "match-first");
    assertThat(response.errors()).extracting(S3Error::code)
        .containsExactly("PreconditionFailed", "NoSuchKey", "NoSuchKey");
    assertThat(s3.listObjectsV2(b -> b.bucket(BUCKET)).contents()).extracting(o -> o.key())
        .doesNotContain("stale-first", "match-first", "both-match");
  }

  private void assertIncreased(Type type, long before) {
    assertThat(count(type)).as("%s completed calls", type).isGreaterThan(before);
  }

  private long count(Type type) {
    String name = type + "LatencyNsNumOps";
    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metricsHandle.metrics().getMetrics(collector, true);
    for (MetricsRecord record : collector.getRecords()) {
      for (AbstractMetric metric : record.metrics()) {
        if (metric.name().equals(name)) {
          return metric.value().longValue();
        }
      }
    }
    return 0;
  }

  private String adminResponse(String path) throws Exception {
    URL url = new URL("http://" + s3g.getConf().get(OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY) + path);
    URLConnection connection = url.openConnection();
    connection.setConnectTimeout(5_000);
    connection.setReadTimeout(5_000);
    try (InputStream response = connection.getInputStream()) {
      return IOUtils.toString(response, StandardCharsets.UTF_8);
    }
  }
}
