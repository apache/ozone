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

package org.apache.hadoop.hdds.scm.ha;

import static org.apache.hadoop.hdds.protocol.proto.SCMRatisProtocol.RequestType.PIPELINE;
import static org.apache.ratis.util.Preconditions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Scope;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMRatisProtocol;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.tracing.InMemorySpanCollectorForTesting;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.thirdparty.com.google.protobuf.UnsafeByteOperations;
import org.junit.jupiter.api.Test;

/**
 * Test for SCMRatisRequest.
 */
public class TestSCMRatisRequest {

  @Test
  public void testEncodeAndDecodeSuccess() throws Exception {
    PipelineID pipelineID = PipelineID.randomId();
    Object[] args = new Object[] {pipelineID.getProtobuf()};
    String operation = "test";
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, operation,
        new Class[]{pipelineID.getProtobuf().getClass()}, args);
    assertEquals(operation, SCMRatisRequest.decode(request.encode()).getOperation());
    assertEquals(args[0], SCMRatisRequest.decode(request.encode()).getArguments()[0]);
  }

  @Test
  public void testEncodeAndDecodeTraceID() throws Exception {
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, "test", new Class[0]);
    try (InMemorySpanCollectorForTesting ignored = InMemorySpanCollectorForTesting.install("test")) {
      TracingUtil.buildAndRunInSpan("submit", () -> {
        String traceID = TracingUtil.exportCurrentSpan();
        Message message = request.encode();
        assertEquals(traceID, SCMRatisProtocol.SCMRatisRequestProto.parseFrom(
            message.getContent().asReadOnlyByteBuffer()).getTraceID());
        assertEquals(traceID, SCMRatisRequest.decode(message).getTraceID());
      });
    }
  }

  @Test
  public void testEncodeSkipsTraceIDOfUnsampledSpan() throws Exception {
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, "test", new Class[0]);
    Span unsampled = Span.wrap(SpanContext.create("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331",
        TraceFlags.getDefault(), TraceState.getDefault()));
    try (Scope ignored = unsampled.makeCurrent()) {
      assertEquals("", SCMRatisRequest.decode(request.encode()).getTraceID());
    }
  }

  @Test
  public void testEncodeWithNonProto() {
    PipelineID pipelineID = PipelineID.randomId();
    // Non proto args
    Object[] args = new Object[] {pipelineID};
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, "test",
        new Class[]{pipelineID.getClass()}, args);
    // Should throw exception there.
    assertThrows(InvalidProtocolBufferException.class,
        request::encode);
  }

  @Test
  public void testDecodeWithNonProto() {
    // Non proto message
    Message message = Message.valueOf("randomMessage");
    // Should throw exception there.
    assertThrows(InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(message));
  }

  @Test
  public void testEncodeAndDecodeWithList() throws Exception {
    List<HddsProtos.PipelineID> pids = new ArrayList<>();
    pids.add(PipelineID.randomId().getProtobuf());
    pids.add(PipelineID.randomId().getProtobuf());
    pids.add(PipelineID.randomId().getProtobuf());
    Object[] args = new Object[] {pids};
    String operation = "test";
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, operation,
        new Class[]{pids.getClass()}, args);
    assertEquals(operation, SCMRatisRequest.decode(request.encode()).getOperation());
    assertEquals(args[0], SCMRatisRequest.decode(request.encode()).getArguments()[0]);
  }

  @Test
  public void testEncodeAndDecodeOfLong() throws Exception {
    final Long value = 10L;
    String operation = "test";
    SCMRatisRequest request = SCMRatisRequest.of(PIPELINE, operation,
        new Class[]{value.getClass()}, value);
    assertEquals(operation, SCMRatisRequest.decode(request.encode()).getOperation());
    assertEquals(value, SCMRatisRequest.decode(request.encode()).getArguments()[0]);
  }

  @Test
  public void testDecodeMissingRequestTypeShouldFail() throws Exception {
    SCMRatisProtocol.SCMRatisRequestProto proto =
        SCMRatisProtocol.SCMRatisRequestProto.newBuilder()
            // no type
            .setMethod(SCMRatisProtocol.Method.newBuilder()
                .setName("test")
                .build())
            .build();

    Message msg = Message.valueOf(
        UnsafeByteOperations.unsafeWrap(proto.toByteString().asReadOnlyByteBuffer()));

    InvalidProtocolBufferException ex = assertThrows(
        InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(msg));

    assertTrue(ex.getMessage().contains("Missing request type"));
  }

  @Test
  public void testDecodeMissingMethodShouldFail() throws Exception {
    SCMRatisProtocol.SCMRatisRequestProto proto =
        SCMRatisProtocol.SCMRatisRequestProto.newBuilder()
            .setType(SCMRatisProtocol.RequestType.PIPELINE)
            // no method
            .build();

    Message msg = Message.valueOf(
        UnsafeByteOperations.unsafeWrap(proto.toByteString().asReadOnlyByteBuffer()));

    InvalidProtocolBufferException ex = assertThrows(
        InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(msg));

    assertTrue(ex.getMessage().contains("Missing method"));
  }

  @Test
  public void testDecodeMissingMethodNameShouldFail() throws Exception {
    SCMRatisProtocol.SCMRatisRequestProto proto =
        SCMRatisProtocol.SCMRatisRequestProto.newBuilder()
            .setType(SCMRatisProtocol.RequestType.PIPELINE)
            .setMethod(SCMRatisProtocol.Method.newBuilder()
                // no name
                .build())
            .build();

    Message msg = Message.valueOf(
        UnsafeByteOperations.unsafeWrap(proto.toByteString().asReadOnlyByteBuffer()));

    InvalidProtocolBufferException ex = assertThrows(
        InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(msg));

    assertTrue(ex.getMessage().contains("Missing method name"));
  }

  @Test
  public void testDecodeMissingArgumentTypeShouldFail() throws Exception {
    SCMRatisProtocol.MethodArgument arg =
        SCMRatisProtocol.MethodArgument.newBuilder()
            // no type
            .setValue(ByteString.copyFromUtf8("v"))
            .build();

    SCMRatisProtocol.SCMRatisRequestProto proto =
        SCMRatisProtocol.SCMRatisRequestProto.newBuilder()
            .setType(SCMRatisProtocol.RequestType.PIPELINE)
            .setMethod(SCMRatisProtocol.Method.newBuilder()
                .setName("test")
                .addArgs(arg)
                .build())
            .build();

    Message msg = Message.valueOf(
        UnsafeByteOperations.unsafeWrap(proto.toByteString().asReadOnlyByteBuffer()));

    InvalidProtocolBufferException ex = assertThrows(
        InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(msg));

    assertTrue(ex.getMessage().contains("Missing argument type"));
  }

  @Test
  public void testDecodeMissingArgumentValueShouldFail() throws Exception {
    SCMRatisProtocol.MethodArgument arg =
        SCMRatisProtocol.MethodArgument.newBuilder()
            .setType("java.lang.String")
            // no value
            .build();

    SCMRatisProtocol.SCMRatisRequestProto proto =
        SCMRatisProtocol.SCMRatisRequestProto.newBuilder()
            .setType(SCMRatisProtocol.RequestType.PIPELINE)
            .setMethod(SCMRatisProtocol.Method.newBuilder()
                .setName("test")
                .addArgs(arg)
                .build())
            .build();

    Message msg = Message.valueOf(
        UnsafeByteOperations.unsafeWrap(proto.toByteString().asReadOnlyByteBuffer()));

    InvalidProtocolBufferException ex = assertThrows(
        InvalidProtocolBufferException.class,
        () -> SCMRatisRequest.decode(msg));

    assertTrue(ex.getMessage().contains("Missing argument value"));
  }
}
