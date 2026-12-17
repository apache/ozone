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

package org.apache.hadoop.hdds.tracing;

import static io.opentelemetry.api.common.AttributeKey.booleanKey;
import static io.opentelemetry.api.common.AttributeKey.longKey;
import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;

/**
 * {@link SpanProcessor} that collects ended spans in memory, so tests can assert on them.
 */
public final class InMemorySpanCollectorForTesting implements SpanProcessor, AutoCloseable {

  private final List<ReadableSpan> spans = new CopyOnWriteArrayList<>();

  private InMemorySpanCollectorForTesting() {
  }

  /** Registers a collecting SDK as the global OpenTelemetry and initializes Ozone tracing with it. */
  public static InMemorySpanCollectorForTesting install(String serviceName) {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.tracing.enabled", true);
    conf.setDouble("ozone.tracing.sampler", 1.0);
    return install(serviceName, conf);
  }

  /** Same as {@link #install(String)} with an explicit configuration (e.g. internal tracing keys). */
  public static InMemorySpanCollectorForTesting install(String serviceName, OzoneConfiguration conf) {
    TracingUtil.shutdownTracing();
    GlobalOpenTelemetry.resetForTest();
    InMemorySpanCollectorForTesting collector = new InMemorySpanCollectorForTesting();
    // Same sampler as TracingUtil#buildSdkTracerProvider (no span sampling): ignores the parent's sampled flag.
    Sampler sampler = Sampler.traceIdRatioBased(conf.getObject(TracingConfig.class).getTraceSamplerRatio());
    GlobalOpenTelemetry.set(OpenTelemetrySdk.builder()
        .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(collector).setSampler(sampler).build())
        .build());
    TracingUtil.initTracing(serviceName, conf);
    return collector;
  }

  public List<ReadableSpan> getSpans() {
    return spans;
  }

  public List<ReadableSpan> named(String name) {
    return spans.stream().filter(span -> span.getName().equals(name)).collect(Collectors.toList());
  }

  /** @return the only ended span named {@code spanName}; fails unless there is exactly one. */
  public void assertNoSpan(String spanName) {
    assertTrue(named(spanName).isEmpty(), () -> "unexpected span " + spanName);
  }

  public SpanData onlySpan(String spanName) {
    List<ReadableSpan> matches = named(spanName);
    assertEquals(1, matches.size(), () -> "spans named " + spanName + ": " + spans);
    return matches.get(0).toSpanData();
  }

  /**
   * @return W3C traceparent carrier for the only ended span named {@code spanName}, in the same form as
   * {@link TracingUtil#exportCurrentSpan()}.
   */
  public String traceParent(String spanName) {
    SpanData span = onlySpan(spanName);
    return "traceparent=00-" + span.getTraceId() + "-" + span.getSpanId() + "-"
        + span.getSpanContext().getTraceFlags().asHex() + ";";
  }

  public void assertError(String spanName, String expectedDescription) {
    SpanData span = onlySpan(spanName);
    assertEquals(StatusCode.ERROR, span.getStatus().getStatusCode(), () -> spanName + " status");
    assertEquals(expectedDescription, span.getStatus().getDescription(), () -> spanName + " status description");
  }

  public void assertKind(String spanName, SpanKind expected) {
    assertEquals(expected, onlySpan(spanName).getKind(), () -> spanName + " kind");
  }

  public void assertNotError(String spanName) {
    assertNotEquals(StatusCode.ERROR, onlySpan(spanName).getStatus().getStatusCode(), () -> spanName + " status");
  }

  public void assertAttribute(String spanName, String key, String expected) {
    assertEquals(expected, onlySpan(spanName).getAttributes().get(stringKey(key)), () -> spanName + " " + key);
  }

  public void assertAttribute(String spanName, String key, long expected) {
    assertEquals(expected, onlySpan(spanName).getAttributes().get(longKey(key)), () -> spanName + " " + key);
  }

  public void assertAttribute(String spanName, String key, boolean expected) {
    assertEquals(expected, onlySpan(spanName).getAttributes().get(booleanKey(key)), () -> spanName + " " + key);
  }

  /** Fails if the span has {@code key} with a value of any type. */
  public void assertNoAttribute(String spanName, String key) {
    Set<String> keys = onlySpan(spanName).getAttributes().asMap().keySet().stream()
        .map(AttributeKey::getKey)
        .collect(Collectors.toSet());
    assertFalse(keys.contains(key), () -> spanName + " has attribute " + key + ": " + keys);
  }

  /** Fails unless the span recorded exactly one exception event, of type {@code type}. */
  public void assertExceptionRecorded(String spanName, Class<? extends Throwable> type) {
    List<String> types = onlySpan(spanName).getEvents().stream()
        .filter(event -> "exception".equals(event.getName()))
        .map(event -> event.getAttributes().get(stringKey("exception.type")))
        .collect(Collectors.toList());
    assertEquals(Collections.singletonList(type.getName()), types, () -> spanName + " exception events");
  }

  /** Fails unless the span named {@code childName} is a direct child of the span named {@code parentName}. */
  public void assertParent(String childName, String parentName) {
    SpanData child = onlySpan(childName);
    SpanData parent = onlySpan(parentName);
    assertEquals(parent.getTraceId(), child.getTraceId(), () -> childName + " trace ID");
    assertEquals(parent.getSpanId(), child.getParentSpanId(), () -> childName + " parent");
  }

  /** Fails unless {@code encodedContext}, as sent to another service, is the trace context of the named span. */
  public void assertTraceContext(String spanName, String encodedContext) {
    SpanData span = onlySpan(spanName);
    assertTrue(encodedContext.contains(span.getTraceId()) && encodedContext.contains(span.getSpanId()),
        () -> spanName + " trace context: " + encodedContext);
  }

  @Override
  public void close() {
    TracingUtil.shutdownTracing();
    GlobalOpenTelemetry.resetForTest();
  }

  @Override
  public void onStart(Context parentContext, ReadWriteSpan span) {
  }

  @Override
  public boolean isStartRequired() {
    return false;
  }

  @Override
  public void onEnd(ReadableSpan span) {
    spans.add(span);
  }

  @Override
  public boolean isEndRequired() {
    return true;
  }
}
