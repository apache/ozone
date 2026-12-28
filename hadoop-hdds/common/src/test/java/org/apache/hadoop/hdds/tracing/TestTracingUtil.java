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

import static org.apache.hadoop.hdds.tracing.TracingUtil.MdcContextStorage.MDC_SPAN_ID;
import static org.apache.hadoop.hdds.tracing.TracingUtil.MdcContextStorage.MDC_TRACE_ID;
import static org.apache.hadoop.hdds.tracing.TracingUtil.createProxy;
import static org.apache.hadoop.hdds.tracing.TracingUtil.exportCurrentSpan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextStorage;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingDecision;
import io.opentelemetry.sdk.trace.samplers.SamplingResult;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.hadoop.hdds.conf.InMemoryConfigurationForTesting;
import org.apache.hadoop.hdds.conf.MutableConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.tracing.TestTraceAllMethod.Service;
import org.apache.hadoop.hdds.tracing.TestTraceAllMethod.ServiceImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

/**
 * Test for {@link TracingUtil}.
 */
public class TestTracingUtil {
  private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
  private static final String PARENT_SPAN_ID = "b7ad6b7169203331";
  private static final String CHILD_SPAN_ID = "00f067aa0ba902b7";

  @AfterEach
  public void clearMdc() {
    MDC.clear();
  }

  private static Context spanContext(String spanId) {
    return Context.root().with(Span.wrap(
        SpanContext.create(TRACE_ID, spanId, TraceFlags.getSampled(), TraceState.getDefault())));
  }

  private static TracingUtil.MdcContextStorage mdcContextStorage() {
    return new TracingUtil.MdcContextStorage(ContextStorage.defaultStorage());
  }

  /** Puts a real GlobalOpenTelemetry in place with no exporter, so tests stay offline and shut down fast. */
  @BeforeEach
  public void setUp() {
    TracingUtil.shutdownTracing();
    GlobalOpenTelemetry.resetForTest();
    SdkTracerProvider provider =
        SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(SpanExporter.noop())).build();
    GlobalOpenTelemetry.set(OpenTelemetrySdk.builder().setTracerProvider(provider).build());
  }

  @AfterEach
  public void cleanup() {
    TracingUtil.shutdownTracing();
    GlobalOpenTelemetry.resetForTest();
  }

  private static MutableConfigurationSource tracingEnabled() {
    MutableConfigurationSource config = new InMemoryConfigurationForTesting();
    config.setBoolean("ozone.tracing.enabled", true);
    return config;
  }

  private static SpanKind spanKind(Span span) {
    return ((ReadableSpan) span).getKind();
  }

  @Test
  public void testDefaultMethod() {
    Service subject = TracingUtil.createInternalProxy(new ServiceImpl(), Service.class,
        tracingEnabled());

    assertEquals("Hello default", subject.defaultMethod());
  }

  @Test
  public void testSpanKindProxyReturnsDelegateWhenTracingOff() {
    ServiceImpl delegate = new ServiceImpl();
    assertSame(delegate, createProxy(delegate, Service.class, SpanKind.INTERNAL));
  }

  @Test
  public void testSpanKindProxyCreatesRootSpanWithoutParent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test-service")) {
      Service proxy = createProxy(new ServiceImpl(), Service.class, SpanKind.INTERNAL);
      assertEquals("normal", proxy.normalMethod());
      collector.assertKind("ServiceImpl.normalMethod", SpanKind.INTERNAL);
      assertFalse(collector.onlySpan("ServiceImpl.normalMethod").getParentSpanContext().isValid());
    }
  }

  @Test
  public void testSpanKindProxyCreatesChildSpans() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test-service")) {
      Service proxy = createProxy(new ServiceImpl(), Service.class, SpanKind.CLIENT);
      Span parent = TracingUtil.createInternalSpan("parent");
      try (Scope ignored = parent.makeCurrent()) {
        assertEquals("normal", proxy.normalMethod());
        assertEquals("skipped", proxy.skippedMethod());
        assertThrows(IOException.class, proxy::tracedThrowingMethod);
      } finally {
        parent.end();
      }

      collector.assertParent("ServiceImpl.normalMethod", "parent");
      collector.assertKind("ServiceImpl.normalMethod", SpanKind.CLIENT);
      assertTrue(collector.named("ServiceImpl.skippedMethod").isEmpty());
      collector.assertParent("ServiceImpl.tracedThrowingMethod", "parent");
      collector.assertError("ServiceImpl.tracedThrowingMethod", "Failed");
      collector.assertExceptionRecorded("ServiceImpl.tracedThrowingMethod", IOException.class);
      collector.assertNotError("parent");
    }
  }

  @Test
  public void testInitTracing() {
    TracingUtil.initTracing("testInitTracing", tracingEnabled());
    try (TracingUtil.TraceCloseable ignored = TracingUtil.createActivatedSpan("initTracing")) {
      exportCurrentSpan();
    } catch (Exception e) {
      fail("Should not get exception");
    }
  }

  @Test
  public void testImportAndCreateSpanNullOrEmptyParent() {
    TracingUtil.initTracing("NoParentService", tracingEnabled().getObject(TracingConfig.class));
    for (String parent : new String[] {null, ""}) {
      Span span = TracingUtil.importAndCreateSpan("root-child", parent);
      try (Scope ignored = span.makeCurrent()) {
        assertTrue(Span.current().getSpanContext().isValid());
      } finally {
        span.end();
      }
    }
  }

  @Test
  public void testImportAndCreateSpanWithExportedParentContext() {
    TracingUtil.initTracing("import-w3c", tracingEnabled().getObject(TracingConfig.class));
    String parentCarrier;
    try (TracingUtil.TraceCloseable ignored = TracingUtil.createActivatedSpan("parent")) {
      parentCarrier = TracingUtil.exportCurrentSpan();
    }
    assertFalse(parentCarrier.isEmpty(), "exported trace context should not be empty");
    Span child = TracingUtil.importAndCreateSpan("child", parentCarrier);
    try (Scope s = child.makeCurrent()) {
      assertTrue(Span.current().getSpanContext().isValid());
    } finally {
      child.end();
    }
  }

  @Test
  public void testIsCurrentSpanSampled() {
    assertFalse(TracingUtil.isCurrentSpanSampled());
    try (Scope ignored = spanContext(PARENT_SPAN_ID).makeCurrent()) {
      assertTrue(TracingUtil.isCurrentSpanSampled());
    }
    Span unsampled = Span.wrap(
        SpanContext.create(TRACE_ID, PARENT_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault()));
    try (Scope ignored = unsampled.makeCurrent()) {
      assertFalse(TracingUtil.isCurrentSpanSampled());
    }
  }

  @Test
  public void testExecuteInNewSpanUsesParentWhenContextHasActiveSpan() {
    TracingUtil.initTracing("nested-span", tracingEnabled().getObject(TracingConfig.class));
    try (TracingUtil.TraceCloseable ignored = TracingUtil.createActivatedSpan("outer")) {
      TracingUtil.executeInNewSpan("inner", () ->
          assertTrue(Span.current().getSpanContext().isValid()));
    }
  }

  @Test
  public void testAddAttributesFromMapToCurrentSpan() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Map<String, String> attributes = new HashMap<>();
      attributes.put("size", "128");
      attributes.put("skipped", null);

      TracingUtil.executeInNewSpan("request", () -> TracingUtil.addAttributesToCurrentSpan(attributes));

      collector.assertAttribute("request", "size", "128");
      collector.assertNoAttribute("request", "skipped");
    }
  }

  @Test
  public void testAddAttributesFromNullMapOrWithoutSpanIsIgnored() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      TracingUtil.addAttributesToCurrentSpan(Collections.singletonMap("size", "128"));
      TracingUtil.executeInNewSpan("request", () -> TracingUtil.addAttributesToCurrentSpan((Map<String, String>) null));

      collector.assertNoAttribute("request", "size");
    }
  }

  @Test
  public void testAssertNoSpan() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      collector.assertNoSpan("request");

      TracingUtil.executeInNewSpan("request", () -> { });

      assertThrows(AssertionError.class, () -> collector.assertNoSpan("request"));
    }
  }

  @Test
  public void testExecuteInSpanRecordsException() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      assertThrows(IOException.class, () -> TracingUtil.executeInNewSpan("supplier", () -> {
        throw new IOException("supplier failed");
      }));

      collector.assertError("supplier", "supplier failed");
      collector.assertExceptionRecorded("supplier", IOException.class);
    }
  }

  @Test
  public void testTextExtractorAsTextMapGetter() {
    TracingUtil.TextExtractor getter = new TracingUtil.TextExtractor();
    String carrier =
        "traceparent=00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01;";
    assertTrue(getter.keys(carrier).iterator().hasNext());
    assertEquals(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        getter.get(carrier, "traceparent"));
  }

  @Test
  public void testTextExtractorEmptyAndMalformedEntries() {
    TracingUtil.TextExtractor ex = new TracingUtil.TextExtractor();
    ex.keys("");
    assertFalse(ex.keys("").iterator().hasNext());

    TracingUtil.TextExtractor ex2 = new TracingUtil.TextExtractor();
    String carrier = "notkeyvalue;traceparent=00-a-b-01;orphan=";
    assertTrue(ex2.keys(carrier).iterator().hasNext());
    assertEquals("00-a-b-01", ex2.get(carrier, "traceparent"));
    assertEquals("00-a-b-01", ex2.get(carrier, "traceparent"));
  }

  @Test
  public void testTextExtractorSharedInstanceIsStateless() {
    TracingUtil.TextExtractor ex = TracingUtil.TextExtractor.INSTANCE;
    assertEquals("00-a-b-01", ex.get("traceparent=00-a-b-01;", "traceparent"));
    assertEquals("00-c-d-00", ex.get("traceparent=00-c-d-00;tracestate=s=1;", "traceparent"));
    assertEquals("s=1", ex.get("traceparent=00-c-d-00;tracestate=s=1;", "tracestate"));
    assertEquals("s1", ex.get("tracestate=s1", "tracestate"));
    assertFalse(ex.keys("").iterator().hasNext());
  }

  @Test
  public void testTextExtractorPreservesTraceState() {
    String carrier = "traceparent=00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01;"
        + "tracestate=congo=t61rcWkgMzE;";
    Context extracted = W3CTraceContextPropagator.getInstance()
        .extract(Context.root(), carrier, TracingUtil.TextExtractor.INSTANCE);
    SpanContext spanContext = Span.fromContext(extracted).getSpanContext();
    assertEquals("0af7651916cd43dd8448eb211c80319c", spanContext.getTraceId());
    assertEquals("t61rcWkgMzE", spanContext.getTraceState().get("congo"));
  }

  @Test
  public void testImportAndCreateSpanDefaultsToInternal() {
    TracingUtil.initTracing("serviceTestKind",
        tracingEnabled().getObject(TracingConfig.class));

    Span root = TracingUtil.importAndCreateSpan("rootspan", null);
    try {
      assertEquals(SpanKind.INTERNAL, spanKind(root));
    } finally {
      root.end();
    }

    String parent;
    try (TracingUtil.TraceCloseable ignored =
             TracingUtil.createActivatedSpan("parentSpan")) {
      parent = TracingUtil.exportCurrentSpan();
    }
    Span child = TracingUtil.importAndCreateSpan("childSpan", parent);
    try {
      assertEquals(SpanKind.INTERNAL, spanKind(child));
    } finally {
      child.end();
    }
  }

  @Test
  public void testImportAndCreateSpanUsesExplicitKind() {
    TracingUtil.initTracing("span-kind-explicit",
        tracingEnabled().getObject(TracingConfig.class));

    Span server = TracingUtil.importAndCreateSpan(
        "server", null, SpanKind.SERVER);
    try {
      assertEquals(SpanKind.SERVER, spanKind(server));
    } finally {
      server.end();
    }
  }

  @Test
  public void testMdcNotChangedWithoutInstall() {
    assertFalse(ContextStorage.get() instanceof TracingUtil.MdcContextStorage);
    TracingUtil.initTracing("mdc-not-installed", tracingEnabled().getObject(TracingConfig.class));
    MDC.put(MDC_TRACE_ID, "app-trace");
    try (TracingUtil.TraceCloseable ignored = TracingUtil.createActivatedSpan("span")) {
      assertTrue(Span.current().getSpanContext().isValid());
      assertEquals("app-trace", MDC.get(MDC_TRACE_ID));
      assertNull(MDC.get(MDC_SPAN_ID));
    }
    try (Scope ignored = Span.getInvalid().makeCurrent()) {
      assertEquals("app-trace", MDC.get(MDC_TRACE_ID));
    }
    assertEquals("app-trace", MDC.get(MDC_TRACE_ID));
  }

  @Test
  public void testInstallAfterContextInitializedHasNoEffect() {
    ContextStorage storage = ContextStorage.get();
    Context.current();
    TracingUtil.installMdcContextStorage();
    assertSame(storage, ContextStorage.get());
    try (Scope ignored = spanContext(PARENT_SPAN_ID).makeCurrent()) {
      assertNull(MDC.get(MDC_TRACE_ID));
    }
  }

  @Test
  public void testMdcContextStorageSetsAndRestoresMdc() {
    TracingUtil.MdcContextStorage storage = mdcContextStorage();
    try (Scope ignored = storage.attach(spanContext(PARENT_SPAN_ID))) {
      assertEquals(TRACE_ID, MDC.get(MDC_TRACE_ID));
      assertEquals(PARENT_SPAN_ID, MDC.get(MDC_SPAN_ID));
      try (Scope ignoredInner = storage.attach(spanContext(CHILD_SPAN_ID))) {
        assertEquals(CHILD_SPAN_ID, MDC.get(MDC_SPAN_ID));
      }
      assertEquals(PARENT_SPAN_ID, MDC.get(MDC_SPAN_ID));
      try (Scope ignoredInner = storage.attach(Context.root().with(Span.getInvalid()))) {
        assertNull(MDC.get(MDC_TRACE_ID));
        assertNull(MDC.get(MDC_SPAN_ID));
      }
      assertEquals(TRACE_ID, MDC.get(MDC_TRACE_ID));
      assertEquals(PARENT_SPAN_ID, MDC.get(MDC_SPAN_ID));
    }
    assertNull(MDC.get(MDC_TRACE_ID));
    assertNull(MDC.get(MDC_SPAN_ID));
  }

  @Test
  public void testMdcContextStorageClearsStaleMdc() {
    MDC.put(MDC_TRACE_ID, "stale-trace");
    MDC.put(MDC_SPAN_ID, "stale-span");
    try (Scope ignored = mdcContextStorage().attach(spanContext(PARENT_SPAN_ID))) {
      assertEquals(PARENT_SPAN_ID, MDC.get(MDC_SPAN_ID));
    }
    assertNull(MDC.get(MDC_TRACE_ID));
    assertNull(MDC.get(MDC_SPAN_ID));
  }

  @Test
  public void testMdcContextStorageOnOtherThread() throws Exception {
    TracingUtil.MdcContextStorage storage = mdcContextStorage();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      String[] inSpan = executor.submit(() -> {
        try (Scope ignored = storage.attach(spanContext(PARENT_SPAN_ID))) {
          return new String[] {MDC.get(MDC_TRACE_ID), MDC.get(MDC_SPAN_ID)};
        }
      }).get();
      assertEquals(TRACE_ID, inSpan[0]);
      assertEquals(PARENT_SPAN_ID, inSpan[1]);
      assertNull(executor.submit(() -> MDC.get(MDC_TRACE_ID)).get());
      assertNull(executor.submit(() -> MDC.get(MDC_SPAN_ID)).get());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testCreateSpanIsChildOfCurrentSpan() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span parent = TracingUtil.createInternalSpan("parent");
      try (Scope ignored = parent.makeCurrent()) {
        Span child = TracingUtil.createSpan("child", SpanKind.CLIENT);
        child.end();
      } finally {
        parent.end();
      }

      collector.assertParent("child", "parent");
      collector.assertKind("parent", SpanKind.INTERNAL);
      collector.assertKind("child", SpanKind.CLIENT);
    }
  }

  @Test
  public void testCreateSpanWithoutParentStartsRootWhenEnabled() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span span = TracingUtil.createInternalSpan("root");
      assertTrue(span.getSpanContext().isValid());
      span.end();
      assertFalse(collector.onlySpan("root").getParentSpanContext().isValid());
    }
  }

  @Test
  public void testRecordExceptionSetsErrorAndAddsEvent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span span = TracingUtil.createInternalSpan("failing");
      try (Scope ignored = span.makeCurrent()) {
        TracingUtil.recordErrorInCurrentSpan(new IOException("disk failed"));
      } finally {
        span.end();
      }

      collector.assertError("failing", "disk failed");
      collector.assertExceptionRecorded("failing", IOException.class);
    }
  }

  @Test
  public void testRecordExceptionInCatchMarksSpanNotParent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span parent = TracingUtil.createInternalSpan("parent");
      try (Scope ignored = parent.makeCurrent()) {
        Span span = TracingUtil.createInternalSpan("failing");
        try (Scope ignored2 = span.makeCurrent()) {
          throw new IOException("disk failed");
        } catch (IOException e) {
          TracingUtil.recordError(span, e);
        } finally {
          span.end();
        }
      } finally {
        parent.end();
      }

      collector.assertError("failing", "disk failed");
      collector.assertExceptionRecorded("failing", IOException.class);
      assertEquals(StatusCode.UNSET, collector.onlySpan("parent").getStatus().getStatusCode());
      assertTrue(collector.onlySpan("parent").getEvents().isEmpty());
    }
  }

  @Test
  public void testRecordExceptionWithoutMessageSetsError() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span span = TracingUtil.createInternalSpan("failing");
      try (Scope ignored = span.makeCurrent()) {
        TracingUtil.recordErrorInCurrentSpan(new IllegalStateException());
      } finally {
        span.end();
      }
      collector.assertError("failing", "");
    }
  }

  @Test
  public void testRecordExceptionWithNullSetsError() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span span = TracingUtil.createInternalSpan("failing");
      try (Scope ignored = span.makeCurrent()) {
        TracingUtil.recordErrorInCurrentSpan(null);
      } finally {
        span.end();
      }
      collector.assertError("failing", "");
    }
  }

  @Test
  public void testCurrentSpanHelpersSetAttributesAndEvents() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      Span span = TracingUtil.createInternalSpan("request");
      try (Scope ignored = span.makeCurrent()) {
        TracingUtil.addAttributesToCurrentSpan("volume", "vol1");
        TracingUtil.addAttributesToCurrentSpan("bucket", (String) null);
        TracingUtil.addAttributesToCurrentSpan("dataSize", 1024L);
        TracingUtil.addAttributesToCurrentSpan("om.success", false);
        TracingUtil.addEventToCurrentSpan("client.datanode.failover", "datanode", "dn1");
        TracingUtil.addEventToCurrentSpan("scm.allocate.failed", "reason", null);
      } finally {
        span.end();
      }

      collector.assertAttribute("request", "volume", "vol1");
      collector.assertNoAttribute("request", "bucket");
      collector.assertAttribute("request", "dataSize", 1024L);
      collector.assertAttribute("request", "om.success", false);
      collector.assertNotError("request");

      SpanData data = collector.onlySpan("request");
      assertEquals(2, data.getEvents().size());
      assertEquals("client.datanode.failover", data.getEvents().get(0).getName());
      assertEquals("dn1", data.getEvents().get(0).getAttributes().get(AttributeKey.stringKey("datanode")));
      assertEquals("scm.allocate.failed", data.getEvents().get(1).getName());
      assertTrue(data.getEvents().get(1).getAttributes().isEmpty());
    }
  }

  @Test
  public void testCurrentSpanHelpersWithoutCurrentSpanAreNoOp() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test")) {
      assertFalse(Span.current().getSpanContext().isValid());
      TracingUtil.addAttributesToCurrentSpan("volume", "vol1");
      TracingUtil.addAttributesToCurrentSpan("dataSize", 1L);
      TracingUtil.addAttributesToCurrentSpan("om.success", true);
      TracingUtil.addEventToCurrentSpan("event", "k", "v");
      TracingUtil.recordErrorInCurrentSpan(new IOException("ignored"));
      assertTrue(collector.getSpans().isEmpty());
    }
  }

  @Test
  public void testExecuteInternalSpanReturnsEmptyExportWhenTracingOff() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.tracing.enabled", false);
    TracingUtil.initTracing("test-tracing-off", conf.getObject(TracingConfig.class));
    TracingUtil.executeInternalSpan("root", () ->
        assertEquals("", exportCurrentSpan()));
  }

  @Test
  public void testExecuteInternalSpanNotRecordedWhenInternalTracingOff() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.tracing.enabled", true);
    conf.setBoolean("ozone.tracing.internal.enabled", false);
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test", conf)) {
      TracingUtil.executeInternalSpan("root", () -> {
        assertEquals("", exportCurrentSpan());
        TracingUtil.executeInternalSpan("child", () -> { });
      });
      assertTrue(collector.getSpans().isEmpty());
      TracingUtil.executeInNewSpan("afterInternal", () -> { });
      collector.onlySpan("afterInternal");
    }
  }

  @Test
  public void testExecuteInternalSpanRecordsTreeWhenInternalTracingOn() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean("ozone.tracing.enabled", true);
    conf.setBoolean("ozone.tracing.internal.enabled", true);
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("test", conf)) {
      TracingUtil.executeInternalSpan("root", () -> {
        TracingUtil.executeInternalSpan("child", () -> { });
      });
      collector.assertParent("child", "root");
    }
  }

  private static String carrier(String flags) {
    return "traceparent=00-" + TRACE_ID + "-" + PARENT_SPAN_ID + "-" + flags + ";";
  }

  private static Context unsampledContext() {
    return Context.root().with(Span.wrap(
        SpanContext.create(TRACE_ID, PARENT_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault())));
  }

  /** Fails unless the current span is the unsampled parent itself, not a span created under it. */
  private static void assertCurrentIsUnsampledParent() {
    assertFalse(Span.current().isRecording());
    assertEquals(PARENT_SPAN_ID, Span.current().getSpanContext().getSpanId());
    assertEquals(TracingUtil.UNSAMPLED_SPAN_AS_STRING, exportCurrentSpan());
  }

  @Test
  public void testImportAndCreateSpanFollowsUnsampledParent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("unsampled-parent")) {
      Span span = TracingUtil.importAndCreateSpan("server", carrier("00"), SpanKind.SERVER);
      assertFalse(span.isRecording());
      assertEquals(TRACE_ID, span.getSpanContext().getTraceId());
      assertEquals(PARENT_SPAN_ID, span.getSpanContext().getSpanId());
      try (Scope ignored = span.makeCurrent()) {
        assertCurrentIsUnsampledParent();
        TracingUtil.executeInNewSpan("skipped", TestTracingUtil::assertCurrentIsUnsampledParent);
        Span child = TracingUtil.createInternalSpan("child");
        assertFalse(child.isRecording());
        assertEquals(PARENT_SPAN_ID, child.getSpanContext().getSpanId());
        child.end();
      } finally {
        span.end();
      }
      assertTrue(collector.getSpans().isEmpty(), () -> "spans: " + collector.getSpans());
    }
  }

  @Test
  public void testImportAndCreateSpanRecordsSampledParent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("sampled-parent")) {
      Span span = TracingUtil.importAndCreateSpan("server", carrier("01") + "tracestate=k=v;", SpanKind.SERVER);
      assertTrue(span.isRecording());
      span.end();
      SpanData data = collector.onlySpan("server");
      assertEquals(TRACE_ID, data.getTraceId());
      assertEquals(PARENT_SPAN_ID, data.getParentSpanId());
    }
  }

  @Test
  public void testShouldCreateNewSpan() {
    assertFalse(TracingUtil.shouldCreateNewSpan(), "tracing not initialized");
    try (InMemorySpanCollectorForTesting ignored = InMemorySpanCollectorForTesting.install("should-create")) {
      assertTrue(TracingUtil.shouldCreateNewSpan(), "no parent: a new trace may start");
      try (Scope sampled = spanContext(PARENT_SPAN_ID).makeCurrent()) {
        assertTrue(TracingUtil.shouldCreateNewSpan(), "sampled parent");
      }
      try (Scope unsampled = unsampledContext().makeCurrent()) {
        assertFalse(TracingUtil.shouldCreateNewSpan(), "unsampled parent");
      }
    }
  }

  @Test
  public void testExecuteInternalSpanFollowsUnsampledParent() throws Exception {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("unsampled-internal")) {
      try (Scope ignored = unsampledContext().makeCurrent()) {
        TracingUtil.executeInternalSpan("internal", TestTracingUtil::assertCurrentIsUnsampledParent);
      }
      assertTrue(collector.getSpans().isEmpty(), () -> "spans: " + collector.getSpans());
    }
  }

  @Test
  public void testW3cHttpHeadersFollowUnsampledParent() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("unsampled-http")) {
      Map<String, String> headers = Collections.singletonMap("traceparent",
          "00-" + TRACE_ID + "-" + PARENT_SPAN_ID + "-00");
      try (TracingUtil.TraceCloseable ignored =
          TracingUtil.createActivatedSpanFromW3cHttpHeaders("s3g", headers::get, tracingEnabled())) {
        assertCurrentIsUnsampledParent();
      }
      assertFalse(Span.current().getSpanContext().isValid());
      assertTrue(collector.getSpans().isEmpty(), () -> "spans: " + collector.getSpans());
    }
  }

  @Test
  public void testExportUnsampledSpanAsConstant() {
    try (Scope ignored = unsampledContext().makeCurrent()) {
      assertEquals(TracingUtil.UNSAMPLED_SPAN_AS_STRING, exportCurrentSpan());
    }
    try (Scope ignored = spanContext(PARENT_SPAN_ID).makeCurrent()) {
      assertEquals(carrier("01"), exportCurrentSpan());
    }
  }

  @Test
  public void testImportUnsampledConstantReturnsSharedSpan() {
    try (InMemorySpanCollectorForTesting collector = InMemorySpanCollectorForTesting.install("unsampled-constant")) {
      Span span = TracingUtil.importAndCreateSpan("server", TracingUtil.UNSAMPLED_SPAN_AS_STRING, SpanKind.SERVER);
      assertSame(span, TracingUtil.importAndCreateSpan("other", TracingUtil.UNSAMPLED_SPAN_AS_STRING));
      assertTrue(span.getSpanContext().isValid());
      assertFalse(span.getSpanContext().isSampled());
      assertFalse(span.isRecording());
      try (Scope ignored = span.makeCurrent()) {
        TracingUtil.executeInNewSpan("skipped", () -> assertSame(span, Span.current()));
        assertSame(span, TracingUtil.createInternalSpan("child"));
        assertEquals(TracingUtil.UNSAMPLED_SPAN_AS_STRING, exportCurrentSpan());
      } finally {
        span.end();
      }
      assertTrue(collector.getSpans().isEmpty(), () -> "spans: " + collector.getSpans());
    }
  }

  @Test
  public void testUnsampledConstantIsNeverSampledByTraceIdRatio() {
    Context parent = W3CTraceContextPropagator.getInstance()
        .extract(Context.root(), TracingUtil.UNSAMPLED_SPAN_AS_STRING, TracingUtil.TextExtractor.INSTANCE);
    SpanContext parentContext = Span.fromContext(parent).getSpanContext();
    assertTrue(parentContext.isValid());
    assertFalse(parentContext.isSampled());
    SamplingResult result = Sampler.traceIdRatioBased(1.0).shouldSample(parent, parentContext.getTraceId(),
        "child", SpanKind.INTERNAL, Attributes.empty(), Collections.emptyList());
    assertEquals(SamplingDecision.DROP, result.getDecision());
  }

  @Test
  public void testCreateSpanUnderUnsampledParentKeepsRecordingParentOpen() {
    Sampler recordOnly = new Sampler() {
      @Override
      public SamplingResult shouldSample(Context parentContext, String traceId, String name, SpanKind spanKind,
          Attributes attributes, List<LinkData> parentLinks) {
        return SamplingResult.recordOnly();
      }

      @Override
      public String getDescription() {
        return "recordOnly";
      }
    };
    try (SdkTracerProvider provider = SdkTracerProvider.builder().setSampler(recordOnly)
        .addSpanProcessor(SimpleSpanProcessor.create(SpanExporter.composite())).build()) {
      Span parent = provider.get("app").spanBuilder("app").startSpan();
      assertTrue(parent.isRecording());
      assertFalse(parent.getSpanContext().isSampled());
      try (Scope ignored = parent.makeCurrent()) {
        Span child = TracingUtil.createInternalSpan("child");
        assertNotSame(parent, child);
        assertFalse(child.isRecording());
        assertEquals(parent.getSpanContext().getSpanId(), child.getSpanContext().getSpanId());
        child.end();
      }
      assertTrue(parent.isRecording(), "ending the child must not end the parent");
      parent.end();
    }
  }
}
