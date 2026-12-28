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

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextStorage;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.ratis.util.function.CheckedRunnable;
import org.apache.ratis.util.function.CheckedSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Utility class to collect all the tracing helper methods.
 */
public final class TracingUtil {
  private static final Logger LOG = LoggerFactory.getLogger(TracingUtil.class);
  private static final String NULL_SPAN_AS_STRING = "";

  /** Last 16 hex digits are {@link Long#MAX_VALUE}, so {@link Sampler#traceIdRatioBased} never samples it. */
  private static final String UNSAMPLED_TRACE_ID = "00000000000000017fffffffffffffff";
  private static final String UNSAMPLED_SPAN_ID = "0000000000000001";
  static final String UNSAMPLED_SPAN_AS_STRING = "traceparent=00-" + UNSAMPLED_TRACE_ID + "-" + UNSAMPLED_SPAN_ID
      + "-00;";
  private static final Span UNSAMPLED_SPAN = Span.wrap(SpanContext.createFromRemoteParent(UNSAMPLED_TRACE_ID,
      UNSAMPLED_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault()));

  private static volatile boolean isInit = false;
  private static volatile boolean tracingEnabled;
  private static volatile boolean applicationAware;
  private static volatile boolean internalTracingEnabled;
  private static Tracer tracer = OpenTelemetry.noop().getTracer("noop");
  private static volatile SdkTracerProvider sdkTracerProvider;
  private static BatchSpanProcessor batchSpanProcessor;
  private static boolean mdcContextStorageInstalled;
  // Application-aware mode without an application GlobalOpenTelemetry: the SDK is built for the first span with a
  // valid parent (initPendingSdk), not at start-up. Set together under the class lock; written before being cleared.
  private static volatile TracingConfig pendingSdkConfig;
  private static String pendingSdkServiceName;
  public static final String GLOBAL_TRACER_NAME = "ozone";

  private TracingUtil() {
  }

  /**
   * Adds the current trace and span IDs to the logging MDC.
   * Only for Ozone services and CLIs, not the client library, so applications keep their own MDC.
   * Must be called before OpenTelemetry {@link Context} is first used in the JVM.
   */
  public static synchronized void installMdcContextStorage() {
    if (mdcContextStorageInstalled) {
      return;
    }
    mdcContextStorageInstalled = true;
    ContextStorage.addWrapper(MdcContextStorage::new);
    if (!(ContextStorage.get() instanceof MdcContextStorage)) {
      LOG.warn("OpenTelemetry context is already initialized, {} and {} will not be added to the logging MDC",
          MdcContextStorage.MDC_TRACE_ID, MdcContextStorage.MDC_SPAN_ID);
    }
  }

  /**
   * Initialize the tracing with the given service name.
   */
  public static synchronized void initTracing(
      String serviceName, TracingConfig tracingConfig) {
    initTracing(serviceName, tracingConfig, false);
  }

  private static synchronized void initTracing(
      String serviceName, TracingConfig tracingConfig, boolean isReconfig) {
    if (isInit) {
      return;
    }

    try {
      initialize(serviceName, tracingConfig, isReconfig);
      isInit = true;
      LOG.info("Initialized tracing service: {} (enabled={}, applicationAware={})",
          serviceName, tracingEnabled, applicationAware);
    } catch (Exception e) {
      LOG.error("Failed to initialize tracing", e);
    }
  }

  /**
   * Receives serviceName and configurationSource.
   * Delegates tracing initiation to {@link #initTracing(String, TracingConfig)}.
   */
  public static synchronized void initTracing(
      String serviceName, ConfigurationSource conf) {
    initTracing(serviceName, conf.getObject(TracingConfig.class));
  }

  /**
   * Shuts down and re-initializes tracing.
   * Called after tracing-related keys are reconfigured on OM/SCM/DN.
   */
  public static synchronized void reconfigureTracing(
      String serviceName, TracingConfig tracingConfig) {
    shutdownTracing();
    initTracing(serviceName, tracingConfig, true);
  }

  /**
   * Drain the BatchSpanProcessor queue without shutting down.
   * Call from short-lived CLIs before the JVM exits.
   */
  public static synchronized void flushTracing() {
    if (batchSpanProcessor == null) {
      return;
    }
    try {
      // Best-effort: wait up to 10s for span export; remaining spans may be dropped on exit.
      batchSpanProcessor.forceFlush().join(10, TimeUnit.SECONDS);
    } catch (Exception e) {
      LOG.warn("Tracing flush: forceFlush failed", e);
    }
  }

  /**
   * This function initializes tracing, runs the command in a span, and exports spans before returning for CLI spans.
   * Only for Ozone CLIs: it also installs the MDC context storage, see {@link #installMdcContextStorage()}.
   */
  public static <R, E extends Exception> R execute(
      String serviceName,
      String spanName,
      ConfigurationSource conf,
      CheckedSupplier<R, E> supplier) throws E {
    return execute(serviceName, spanName, SpanKind.INTERNAL, conf, supplier);
  }

  public static <R, E extends Exception> R execute(
      String serviceName,
      String spanName,
      SpanKind spanKind,
      ConfigurationSource conf,
      CheckedSupplier<R, E> supplier) throws E {
    installMdcContextStorage();
    initTracing(serviceName, conf);
    try {
      return executeInNewSpan(spanName, spanKind, supplier);
    } finally {
      flushTracing();
    }
  }

  static void shutdownTracing() {
    try {
      if (sdkTracerProvider != null) {
        sdkTracerProvider.shutdown().join(10L, TimeUnit.SECONDS);
      }
    } catch (Exception e) {
      LOG.warn("Tracing shutdown failed", e);
    } finally {
      sdkTracerProvider = null;
      batchSpanProcessor = null;
      pendingSdkConfig = null;
      pendingSdkServiceName = null;
      tracer = OpenTelemetry.noop().getTracer("noop");
      tracingEnabled = false;
      applicationAware = false;
      internalTracingEnabled = false;
      isInit = false;
    }
  }

  private static void initialize(String serviceName, TracingConfig cfg, boolean isReconfig) {
    tracingEnabled = cfg.isTracingEnabled();
    applicationAware = cfg.isApplicationAware();
    internalTracingEnabled = cfg.isInternalTracingEnabled();

    if (!tracingEnabled && !applicationAware) {
      tracer = OpenTelemetry.noop().getTracer(GLOBAL_TRACER_NAME);
      return;
    }

    // Server reconfiguration reprioritizes Ozone's SDK over any adopted global,
    // and re-registers the global name and tracer.
    if (isReconfig && tracingEnabled) {
      initOzoneSdk(serviceName, cfg, true);
      return;
    }

    // Global first: adopt an application-registered GlobalOpenTelemetry when present.
    if (GlobalOpenTelemetry.isSet() && isRealGlobal(GlobalOpenTelemetry.get())) {
      tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
      LOG.debug("Tracing: adopted application GlobalOpenTelemetry");
      return;
    }

    if (!tracingEnabled) {
      // Application-aware only: spans are created only under a valid parent, which most client processes never have.
      // Build Ozone's SDK (exporter, export thread, global registration) when the first such span needs it.
      // Check its configuration now, so that a bad one leaves tracing inactive as an eager build would.
      try {
        validateSdkConfig(cfg);
      } catch (RuntimeException e) {
        LOG.error("Failed to initialize tracing", e);
        pendingSdkServiceName = null;
        pendingSdkConfig = null;
        return;
      }
      pendingSdkServiceName = serviceName;
      pendingSdkConfig = cfg;
      return;
    }

    // No app-supplied global — build Ozone's SDK and always register it as the JVM global,
    // so any co-resident library observes the same tracer whenever tracing is valid.
    initOzoneSdk(serviceName, cfg, true);
  }

  /**
   * Completes application-aware initialization left pending by {@link #initialize}: adopts an application
   * GlobalOpenTelemetry registered since then, or builds Ozone's SDK. Called before creating a span with a parent.
   */
  private static void initPendingSdk() {
    if (pendingSdkConfig == null) {
      return;
    }
    synchronized (TracingUtil.class) {
      final TracingConfig cfg = pendingSdkConfig;
      if (cfg == null) {
        return;
      }
      try {
        if (GlobalOpenTelemetry.isSet() && isRealGlobal(GlobalOpenTelemetry.get())) {
          tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
          LOG.debug("Tracing: adopted application GlobalOpenTelemetry");
        } else {
          initOzoneSdk(pendingSdkServiceName, cfg, true);
          LOG.debug("Tracing: built Ozone's OpenTelemetry SDK for {}", pendingSdkServiceName);
        }
      } catch (RuntimeException e) {
        LOG.error("Failed to initialize tracing", e);
      } finally {
        pendingSdkServiceName = null;
        pendingSdkConfig = null;
      }
    }
  }

  private static void initOzoneSdk(String serviceName, TracingConfig cfg, boolean registerGlobal) {
    if (registerGlobal && GlobalOpenTelemetry.isSet() && isRealGlobal(GlobalOpenTelemetry.get())) {
      tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
      LOG.debug("Tracing: adopted application GlobalOpenTelemetry");
      return;
    }
    SdkTracerProvider tracerProvider = buildSdkTracerProvider(serviceName, cfg);
    if (registerGlobal && GlobalOpenTelemetry.isSet() && isRealGlobal(GlobalOpenTelemetry.get())) {
      shutdownUnusedOzoneSdk(tracerProvider);
      tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
      LOG.debug("Tracing: adopted application GlobalOpenTelemetry");
      return;
    }
    try {
      if (registerGlobal) {
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
            .build();
        if (!GlobalOpenTelemetry.isSet() && trySetGlobal(sdk)) {
          tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
          sdkTracerProvider = tracerProvider;
        } else if (isRealGlobal(GlobalOpenTelemetry.get())) {
          shutdownUnusedOzoneSdk(tracerProvider);
          tracer = GlobalOpenTelemetry.get().getTracer(GLOBAL_TRACER_NAME);
          LOG.debug("Tracing: adopted application GlobalOpenTelemetry");
        } else {
          // A global was set already, e.g. OpenTelemetry's default after an early GlobalOpenTelemetry.get(); it can't
          // be replaced, so Ozone uses its SDK without registering it.
          LOG.debug("Tracing: GlobalOpenTelemetry is already set to a no-op, using Ozone's SDK without registering it");
          tracer = sdk.getTracer(GLOBAL_TRACER_NAME);
          sdkTracerProvider = tracerProvider;
        }
      } else {
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .build();
        tracer = sdk.getTracer(GLOBAL_TRACER_NAME);
        sdkTracerProvider = tracerProvider;
      }
    } catch (RuntimeException e) {
      shutdownUnusedOzoneSdk(tracerProvider);
      throw e;
    }
  }

  /** Shut down an Ozone SdkTracerProvider that is not kept as {@link #sdkTracerProvider}. */
  private static void shutdownUnusedOzoneSdk(SdkTracerProvider tracerProvider) {
    try {
      tracerProvider.shutdown().join(10L, TimeUnit.SECONDS);
    } catch (Exception e) {
      LOG.warn("Failed to shut down unused Ozone tracing SDK", e);
    } finally {
      batchSpanProcessor = null;
    }
  }

  /** Sets the global, unless another thread has set one first. */
  private static boolean trySetGlobal(OpenTelemetrySdk sdk) {
    try {
      GlobalOpenTelemetry.set(sdk);
      return true;
    } catch (IllegalStateException e) {
      return false;
    }
  }

  /**
   * Distinguish an application-registered GlobalOpenTelemetry from the OTel built-in noop.
   * OpenTelemetry.noop() returns a singleton. GlobalOpenTelemetry.get() without a registered global installs it wrapped
   * in another object, which delegates to the same no-op tracer provider, so that is compared too.
   */
  private static boolean isRealGlobal(OpenTelemetry global) {
    return global != null && global != OpenTelemetry.noop()
        && global.getTracerProvider() != OpenTelemetry.noop().getTracerProvider()
        && global.getTracerProvider() != TracerProvider.noop();
  }

  /**
   * Whether to wrap the delegate in a JDK tracing proxy.
   * Fully enabled: always wrap. App-aware: wrap only when parent span is valid
   */
  private static boolean shouldCreateTracingProxy(ConfigurationSource conf) {
    TracingConfig tc = conf.getObject(TracingConfig.class);
    if (tc.isTracingEnabled()) {
      return true;
    }
    if (!tc.isApplicationAware() || !hasUsableTracer()) {
      return false;
    }
    return Span.current().getSpanContext().isValid();
  }

  private static boolean canStartInternalRootSpan() {
    return tracingEnabled && internalTracingEnabled && hasUsableTracer();
  }

  /**
   * Fails like {@link #buildSdkTracerProvider} would on an invalid endpoint, without building the exporter or its
   * export thread. (The sampler ratio needs no check: {@link TracingConfig} keeps it in range.)
   */
  private static void validateSdkConfig(TracingConfig tracingConfig) {
    OtlpGrpcSpanExporter.builder().setEndpoint(tracingConfig.getTracingEndpoint());
  }

  /**
   * Build the SdkTracerProvider using the configured OTLP endpoint and sampler.
   * Extracted so both enabled and application-aware modes share exporter/sampler setup.
   */
  private static SdkTracerProvider buildSdkTracerProvider(
      String serviceName, TracingConfig tracingConfig) {
    //Fetch and log the right tracing parameters based on config, environment variable and default value priority.
    String otelEndPoint = tracingConfig.getTracingEndpoint();
    double samplerRatio = tracingConfig.getTraceSamplerRatio();
    LOG.info("Sampling Trace Config = '{}'", samplerRatio);
    String spanSamplingConfig = tracingConfig.getSpanSampling();
    LOG.info("Sampling Span Config = '{}'", spanSamplingConfig);

    Map<String, LoopSampler> spanMap = parseSpanSamplingConfig(spanSamplingConfig);

    Resource resource = Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), serviceName));
    SpanExporter spanExporter = OtlpGrpcSpanExporter.builder()
        .setEndpoint(otelEndPoint)
        .build();

    batchSpanProcessor = BatchSpanProcessor.builder(spanExporter).build();

    // Choose sampler based on span sampling config. If it is empty use trace based sampling only.
    // else use custom SpanSampler.
    Sampler sampler;
    if (spanMap.isEmpty()) {
      sampler = Sampler.traceIdRatioBased(samplerRatio);
    } else {
      Sampler rootSampler = Sampler.traceIdRatioBased(samplerRatio);
      sampler = new SpanSampler(rootSampler, spanMap);
    }

    return SdkTracerProvider.builder()
        .addSpanProcessor(batchSpanProcessor)
        .setResource(resource)
        .setSampler(sampler)
        .build();
  }

  private static boolean isTracingEnabled() {
    return tracingEnabled;
  }

  public static boolean isCurrentSpanSampled() {
    return Span.current().getSpanContext().isSampled();
  }

  /**
   * Exports the current span as a W3C trace context, for {@link #importAndCreateSpan} on the receiving side.
   * Returns an empty string, meaning no context to propagate, when there is no valid current span: tracing is
   * disabled, not initialized, or no span is in scope. Returns {@link #UNSAMPLED_SPAN_AS_STRING} when the current span
   * is not sampled.
   *
   * @return encoded W3C trace context, {@link #UNSAMPLED_SPAN_AS_STRING}, or an empty string.
   */
  public static String exportCurrentSpan() {
    Span currentSpan = Span.current();
    if (!currentSpan.getSpanContext().isValid()) {
      return NULL_SPAN_AS_STRING;
    }
    if (!currentSpan.getSpanContext().isSampled()) {
      return UNSAMPLED_SPAN_AS_STRING;
    }
    StringBuilder builder = new StringBuilder();
    W3CTraceContextPropagator propagator = W3CTraceContextPropagator.getInstance();
    propagator.inject(Context.current(), builder,
        (carrier, key, value) -> carrier.append(key).append('=').append(value).append(';'));
    return builder.toString();
  }

  /**
   * Creates a span as a child of the parent exported by {@link #exportCurrentSpan()}.
   * Returns an invalid span when there is no usable tracer: tracing was never initialized, or application-aware mode
   * is on but no application SDK was adopted. Under an unsampled parent, returns a non-recording span with the
   * parent's context. Without a parent, starts a new trace only when {@code ozone.tracing.enabled=true}.
   *
   * @param name               name of the new span
   * @param parentTraceContext W3C trace context of the parent, as returned by {@link #exportCurrentSpan()}
   *                           (may be null or empty)
   * @return the new span
   */
  public static Span importAndCreateSpan(String name, String parentTraceContext) {
    return importAndCreateSpan(name, parentTraceContext, SpanKind.INTERNAL);
  }

  public static Span importAndCreateSpan(String name, String parentTraceContext, SpanKind spanKind) {
    if (!hasUsableTracer()) {
      return Span.getInvalid();
    }

    if (UNSAMPLED_SPAN_AS_STRING.equals(parentTraceContext)) {
      return UNSAMPLED_SPAN;
    }

    if (parentTraceContext == null || parentTraceContext.isEmpty()) {
      if (!isTracingEnabled()) {
        return Span.getInvalid();
      }
      initPendingSdk();
      return tracer.spanBuilder(name)
          .setNoParent()
          .setSpanKind(spanKind)
          .startSpan();
    }

    initPendingSdk();
    W3CTraceContextPropagator propagator = W3CTraceContextPropagator.getInstance();
    Context extract = propagator.extract(Context.current(), parentTraceContext, TextExtractor.INSTANCE);
    Span remote = Span.fromContext(extract);
    if (remote.getSpanContext().isValid() && !remote.getSpanContext().isSampled()) {
      return remote;
    }
    return tracer.spanBuilder(name)
        .setParent(extract)
        .setSpanKind(spanKind)
        .startSpan();
  }

  /**
   * True when a span started now could be recorded: the current span is sampled, or there is no current span and
   * tracing may start a new trace. Lets callers skip the span and the context switch for a span that would record
   * nothing. Mirrors {@link #buildSpan}.
   */
  static boolean shouldCreateNewSpan() {
    SpanContext parent = Span.current().getSpanContext();
    if (parent.isValid()) {
      return parent.isSampled();
    }
    return isTracingEnabled() && hasUsableTracer();
  }

  /**
   * True when the current tracer can actually build spans — an Ozone-owned SDK is configured or pending,
   * or an adopted GlobalOpenTelemetry provides a non-noop tracer.
   */
  private static boolean hasUsableTracer() {
    if (sdkTracerProvider != null || pendingSdkConfig != null) {
      return true;
    }
    return GlobalOpenTelemetry.isSet() && isRealGlobal(GlobalOpenTelemetry.get());
  }

  /**
   * Creates a proxy of the implementation and trace all the method calls.
   *
   * @param delegate the original class instance
   * @param itf the interface which should be implemented by the proxy
   * @param <T> the type of the interface
   * @param conf configuration
   *
   * @return A new interface which implements interface but delegate all the
   * calls to the delegate and also enables tracing.
   */
  public static <T> T createInternalProxy(
      T delegate, Class<T> itf, ConfigurationSource conf) {
    return createProxy(delegate, itf, conf, SpanKind.INTERNAL);
  }

  /** Same as {@link #createInternalProxy(Object, Class, ConfigurationSource)}, with CLIENT spans for an RPC delegate.*/
  public static <T> T createClientProxy(T delegate, Class<T> itf, ConfigurationSource conf) {
    return createProxy(delegate, itf, conf, SpanKind.CLIENT);
  }

  /** Creates a proxy with spans named {@code <delegate class>.<method>}, also usable at startup without a span. */
  public static <T> T createProxy(T delegate, Class<T> itf, SpanKind spanKind) {
    if (!tracingEnabled && !applicationAware) {
      return delegate;
    }
    if (!hasUsableTracer()) {
      return delegate;
    }
    return newProxy(delegate, itf, spanKind);
  }

  private static <T> T createProxy(T delegate, Class<T> itf, ConfigurationSource conf, SpanKind spanKind) {
    if (!shouldCreateTracingProxy(conf)) {
      return delegate;
    }
    return newProxy(delegate, itf, spanKind);
  }

  private static <T> T newProxy(T delegate, Class<T> itf, SpanKind spanKind) {
    Class<?> aClass = delegate.getClass();
    return itf.cast(Proxy.newProxyInstance(aClass.getClassLoader(),
        new Class<?>[] {itf},
        new TraceAllMethod<>(delegate, spanKind)));
  }

  public static boolean isTracingEnabled(ConfigurationSource conf) {
    return conf.getObject(TracingConfig.class).isTracingEnabled();
  }

  /**
   * Returns true when tracing may actually produce spans:
   *   - fully enabled (ozone.tracing.enabled=true), or
   *   - application-aware AND an SDK is configured (either Ozone-owned or an adopted global);
   *     without an SDK, application-aware is a passthrough that would emit noop spans anyway.
   */
  public static boolean isTracingActive(ConfigurationSource conf) {
    TracingConfig tc = conf.getObject(TracingConfig.class);
    if (tc.isTracingEnabled()) {
      return true;
    }
    return tc.isApplicationAware() && hasUsableTracer();
  }

  /**
   * Function to parse span sampling config. The input is in the form <span_name>:<sample_rate>.
   * The sample rate must be a number between 0 and 1. Any value other than that will LOG an error.
   */
  static Map<String, LoopSampler> parseSpanSamplingConfig(String configStr) {
    Map<String, LoopSampler> result = new HashMap<>();
    if (configStr == null || configStr.isEmpty()) {
      return Collections.emptyMap();
    }

    for (String entry : configStr.split(",")) {
      String trimmed = entry.trim();
      int colon = trimmed.indexOf(':');

      if (colon <= 0 || colon >= trimmed.length() - 1) {
        continue;
      }

      String name = trimmed.substring(0, colon).trim();
      String val = trimmed.substring(colon + 1).trim();

      try {
        double rate = Double.parseDouble(val);
        //if the rate  is less than or equal to zero , no sampling config is taken for that key value pair.
        if (rate > 0) {
          // cap it at 1.0 when a number greater than 1 is entered
          double effectiveRate = Math.min(rate, 1.0);
          result.put(name, new LoopSampler(effectiveRate));
        } else {
          LOG.warn("rate for span '{}' is 0 or less, ignoring sample configuration", name);
        }
      } catch (NumberFormatException e) {
        LOG.error("Invalid rate '{}' for span '{}', ignoring sample configuration", val, name);
      }
    }
    return result;
  }

  /**
   * Runs {@code runnable} inside a new activated span, a child of the current span when there is one. When the span
   * would record nothing ({@link #shouldCreateNewSpan()} is false), runs {@code runnable} directly, with no span and
   * no context switch.
   */
  public static <E extends Exception> void executeInNewSpan(String spanName,
      CheckedRunnable<E> runnable) throws E {
    executeInNewSpan(spanName, SpanKind.INTERNAL, runnable);
  }

  public static <E extends Exception> void executeInNewSpan(String spanName,
      SpanKind spanKind, CheckedRunnable<E> runnable) throws E {
    if (!shouldCreateNewSpan()) {
      runnable.run();
      return;
    }
    Span span = buildSpan(spanName, spanKind);
    executeInSpan(span, runnable);
  }

  /**
   * Execute {@code supplier} inside an activated new span.
   */
  public static <R, E extends Exception> R executeInNewSpan(String spanName,
      CheckedSupplier<R, E> supplier) throws E {
    return executeInNewSpan(spanName, SpanKind.INTERNAL, supplier);
  }

  public static <R, E extends Exception> R executeInNewSpan(String spanName,
      SpanKind spanKind, CheckedSupplier<R, E> supplier) throws E {
    if (!shouldCreateNewSpan()) {
      return supplier.get();
    }
    Span span = buildSpan(spanName, spanKind);
    return executeInSpan(span, supplier);
  }

  /**
   * Execute timer-driven internal work in a span gated by {@code ozone.tracing.internal.enabled}.
   * Without a current span and with internal tracing disabled, runs under {@link Span#getInvalid()}.
   */
  public static <E extends Exception> void executeInternalSpan(String spanName,
      CheckedRunnable<E> runnable) throws E {
    executeInSpan(buildInternalSpan(spanName), runnable);
  }

  /** Same as {@link #executeInternalSpan(String, CheckedRunnable)}, returning the value of {@code supplier}. */
  public static <R, E extends Exception> R executeInternalSpan(String spanName,
      CheckedSupplier<R, E> supplier) throws E {
    return executeInSpan(buildInternalSpan(spanName), supplier);
  }

  /**
   * Execute {@code supplier} in the given {@code span}.
   *
   * @return the value returned by {@code supplier}
   */
  private static <R, E extends Exception> R executeInSpan(Span span,
      CheckedSupplier<R, E> supplier) throws E {
    try (Scope ignored = span.makeCurrent()) {
      return supplier.get();
    } catch (Exception ex) {
      recordError(span, ex);
      throw ex;
    } finally {
      span.end();
    }
  }

  /**
   * Execute {@code runnable} in the given {@code span}.
   */
  private static <E extends Exception> void executeInSpan(Span span,
      CheckedRunnable<E> runnable) throws E {
    try (Scope ignored = span.makeCurrent()) {
      runnable.run();
    } catch (Exception ex) {
      recordError(span, ex);
      throw ex;
    } finally {
      span.end();
    }
  }

  /**
   * Create an active span with auto-close at finish.
   * <p>
   * This is a simplified way to use span as there is no way to add any tag
   * in case of Exceptions.
   */
  public static TraceCloseable createActivatedSpan(String spanName) {
    return createActivatedSpan(spanName, SpanKind.INTERNAL);
  }

  @SuppressWarnings("MustBeClosedChecker")
  public static TraceCloseable createActivatedSpan(String spanName, SpanKind spanKind) {
    Span span = buildSpan(spanName, spanKind);
    Scope scope = span.makeCurrent();
    // The returned TraceCloseable closes the Scope and ends the Span.
    return () -> {
      scope.close();
      span.end();
    };
  }

  public static Span getActiveSpan() {
    return Span.current();
  }

  public static Span createInternalSpan(String spanName) {
    return createSpan(spanName, SpanKind.INTERNAL);
  }

  public static Span createSpan(String spanName, SpanKind spanKind) {
    return buildSpan(spanName, spanKind);
  }

  public static void recordErrorInCurrentSpan(Throwable t) {
    recordError(Span.current(), t);
  }

  public static void recordError(Span span, Throwable t) {
    if (!span.isRecording()) {
      return;
    }
    if (t == null) {
      span.setStatus(StatusCode.ERROR);
      return;
    }
    span.recordException(t);
    span.setStatus(StatusCode.ERROR, t.getMessage());
  }

  public static void addAttributesToCurrentSpan(String key, String value) {
    Span span = Span.current();
    if (value != null && span.isRecording()) {
      span.setAttribute(key, value);
    }
  }

  public static void addAttributesToCurrentSpan(String key, long value) {
    Span span = Span.current();
    if (span.isRecording()) {
      span.setAttribute(key, value);
    }
  }

  public static void addAttributesToCurrentSpan(String key, boolean value) {
    Span span = Span.current();
    if (span.isRecording()) {
      span.setAttribute(key, value);
    }
  }

  public static void addAttributesToCurrentSpan(Map<String, String> attributes) {
    Span span = Span.current();
    if (attributes == null || !span.isRecording()) {
      return;
    }
    attributes.forEach((key, value) -> {
      if (value != null) {
        span.setAttribute(key, value);
      }
    });
  }

  public static void addEventToCurrentSpan(String name, String key, String value) {
    Span span = Span.current();
    if (!span.isRecording()) {
      return;
    }
    if (value == null) {
      span.addEvent(name);
    } else {
      span.addEvent(name, Attributes.of(AttributeKey.stringKey(key), value));
    }
  }

  /**
   * AutoCloseable interface for tracing span but no exception is thrown in close.
   */
  public interface TraceCloseable extends AutoCloseable {
    @Override
    void close();
  }

  /**
   * A TextMapGetter implementation to extract tracing info from String.
   * The carrier has the form {@code key1=value1;key2=value2;} as written by {@link #exportCurrentSpan()}.
   * A value is everything after the first '=' of its entry, so W3C {@code tracestate} values keep their '='.
   * Entries are not trimmed or validated here; the propagator validates the values it reads.
   * Stateless: each lookup scans the carrier instead of building a map, so one instance is shared.
   */
  public static class TextExtractor implements io.opentelemetry.context.propagation.TextMapGetter<String> {
    static final TextExtractor INSTANCE = new TextExtractor();

    @Override
    public Iterable<String> keys(String carrier) {
      Set<String> keys = new LinkedHashSet<>();
      if (carrier == null) {
        return keys;
      }
      int len = carrier.length();
      int start = 0;
      while (start < len) {
        int end = carrier.indexOf(';', start);
        if (end < 0) {
          end = len;
        }
        int eq = carrier.indexOf('=', start);
        if (eq >= 0 && eq < end) {
          keys.add(carrier.substring(start, eq));
        }
        start = end + 1;
      }
      return keys;
    }

    @Override
    public String get(String carrier, String key) {
      if (carrier == null || key == null) {
        return null;
      }
      int len = carrier.length();
      int start = 0;
      while (start < len) {
        int end = carrier.indexOf(';', start);
        if (end < 0) {
          end = len;
        }
        int eq = start + key.length();
        if (eq < end && carrier.charAt(eq) == '=' && carrier.startsWith(key, start)) {
          return carrier.substring(eq + 1, end);
        }
        start = end + 1;
      }
      return null;
    }
  }

  /**
   * Creates a span as a child of the current span when it is valid. Under an unsampled current span, returns a
   * non-recording span with its context instead of asking the sampler. Without a current span, starts a new trace
   * only when {@code ozone.tracing.enabled=true}, and otherwise returns an invalid span, so application-aware mode
   * never starts a new trace.
   */
  private static Span buildSpan(String spanName, SpanKind spanKind) {
    Context currentContext = Context.current();
    Span parentSpan = Span.fromContext(currentContext);

    if (parentSpan.getSpanContext().isValid()) {
      if (!parentSpan.getSpanContext().isSampled()) {
        return nonRecordingSpanOf(parentSpan);
      }
      initPendingSdk();
      return tracer.spanBuilder(spanName)
          .setParent(currentContext)
          .setSpanKind(spanKind)
          .startSpan();
    }
    if (!isTracingEnabled()) {
      return Span.getInvalid();
    }
    return tracer.spanBuilder(spanName)
        .setNoParent()
        .setSpanKind(spanKind)
        .startSpan();
  }

  /**
   * Creates a span for timer-driven internal work, as a child of the current span when it is valid. Under an
   * unsampled current span, returns a non-recording span with its context. Without a current span, starts a new trace
   * only when {@code ozone.tracing.internal.enabled=true}, and otherwise returns {@link Span#getInvalid()}.
   */
  private static Span buildInternalSpan(String spanName) {
    Span parentSpan = Span.current();
    SpanContext parent = parentSpan.getSpanContext();
    if (!parent.isValid() && !canStartInternalRootSpan()) {
      return Span.getInvalid();
    }
    if (parent.isValid() && !parent.isSampled()) {
      return nonRecordingSpanOf(parentSpan);
    }
    return tracer.spanBuilder(spanName).setSpanKind(SpanKind.INTERNAL).startSpan();
  }

  /**
   * Returns {@code parent} itself when it does not record, so ending the returned span or adding to it has no effect;
   * otherwise a non-recording span with the parent's context, so the caller cannot end or change the parent.
   */
  private static Span nonRecordingSpanOf(Span parent) {
    return parent.isRecording() ? Span.wrap(parent.getSpanContext()) : parent;
  }

  /**
   * A TextMapGetter implementation to extract tracing info from getHeader.
   */
  public static class HttpHeaderGetter implements TextMapGetter<Function<String, String>> {

    @Override
    public Iterable<String> keys(Function<String, String> carrier) {
      // Not used during the extract call, so returning an empty list.
      return Collections.emptyList();
    }

    @Override
    public String get(Function<String, String> carrier, String key) {
      return carrier == null ? null : carrier.apply(key);
    }
  }

  @SuppressWarnings("MustBeClosedChecker")
  public static TraceCloseable createActivatedSpanFromW3cHttpHeaders(
      String spanName, Function<String, String> getHeader, ConfigurationSource conf) {
    if (conf == null || !isTracingActive(conf)) {
      return () -> { };
    }

    Context remote = W3CTraceContextPropagator.getInstance()
        .extract(Context.current(), getHeader, new HttpHeaderGetter());

    if (!Span.fromContext(remote).getSpanContext().isValid()) {
      if (!isTracingEnabled()) {
        return () -> { };
      }
      return createActivatedSpan(spanName);
    }
    if (!Span.fromContext(remote).getSpanContext().isSampled()) {
      Scope scope = remote.makeCurrent();
      return scope::close;
    }

    initPendingSdk();
    Span span = tracer.spanBuilder(spanName)
        .setParent(remote)
        .setSpanKind(SpanKind.SERVER)
        .startSpan();

    Scope scope = span.makeCurrent();

    // The returned TraceCloseable closes the Scope and ends the Span.
    return () -> {
      scope.close();
      span.end();
    };
  }

  /**
   * {@link ContextStorage} that keeps the logging MDC in sync with the current span.
   * Installed through {@link #installMdcContextStorage()} by Ozone services and CLIs only,
   * so applications using the Ozone client keep their own MDC and context storage.
   * Every {@code makeCurrent()} / {@code Context.wrap(...)} goes through {@link #attach(Context)},
   * so trace and span IDs are available to log patterns without changes at the call sites.
   * The MDC is always derived from the current context (never saved and restored),
   * so values inherited by child threads through the MDC are overwritten on the next attach or close.
   */
  static final class MdcContextStorage implements ContextStorage {
    static final String MDC_TRACE_ID = "trace_id";
    static final String MDC_SPAN_ID = "span_id";

    private final ContextStorage delegate;

    MdcContextStorage(ContextStorage delegate) {
      this.delegate = delegate;
    }

    @Override
    public Scope attach(Context toAttach) {
      Scope scope = delegate.attach(toAttach);
      updateMdc(delegate.current());
      return () -> {
        scope.close();
        updateMdc(delegate.current());
      };
    }

    @Override
    public Context current() {
      return delegate.current();
    }

    @Override
    public Context root() {
      return delegate.root();
    }

    private static void updateMdc(Context context) {
      SpanContext spanContext = context == null ? SpanContext.getInvalid()
          : Span.fromContext(context).getSpanContext();
      if (spanContext.isValid()) {
        MDC.put(MDC_TRACE_ID, spanContext.getTraceId());
        MDC.put(MDC_SPAN_ID, spanContext.getSpanId());
      } else {
        MDC.remove(MDC_TRACE_ID);
        MDC.remove(MDC_SPAN_ID);
      }
    }
  }
}
