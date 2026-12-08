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

package org.apache.hadoop.hdds.scm;

import com.google.common.annotations.VisibleForTesting;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.ratis.util.function.CheckedBiConsumer;

/**
 * A Client for the storageContainer protocol.
 */
public abstract class XceiverClientSpi implements Closeable {
  private final AtomicInteger referenceCount;
  private boolean isEvicted;

  /**
   * Validator for container command request/response.
   */
  public interface Validator extends
      CheckedBiConsumer<ContainerCommandRequestProto,
          ContainerCommandResponseProto, IOException> {
    // just a shortcut to avoid having to repeat long list of generic parameters
  }

  /**
   * Validator for container read chunk through short-circuit local reads.
   */
  public interface ShortCircuitValidator extends
      CheckedBiConsumer<List<ByteBuffer>, ContainerProtos.ChunkInfo, IOException> {
    // just a shortcut to avoid having to repeat long list of generic parameters
  }

  public XceiverClientSpi() {
    this.referenceCount = new AtomicInteger(0);
    this.isEvicted = false;
  }

  void incrementReference() {
    this.referenceCount.incrementAndGet();
  }

  /** @return true if the caller should now close this client. */
  boolean decrementReference() {
    this.referenceCount.decrementAndGet();
    return shouldClose();
  }

  /** @return true if the caller should now close this client. */
  boolean setEvicted() {
    isEvicted = true;
    return shouldClose();
  }

  // close the xceiverClient only if,
  // 1) there is no refcount on the client
  // 2) it has been evicted from the cache.
  private boolean shouldClose() {
    return referenceCount.get() == 0 && isEvicted;
  }

  @VisibleForTesting
  public int getRefcount() {
    return referenceCount.get();
  }

  /**
   * Connects to the leader in the pipeline.
   */
  public abstract void connect() throws Exception;

  @Override
  public abstract void close();

  public boolean isClosed() {
    return false;
  }

  /**
   * Returns the pipeline of machines that host the container used by this
   * client.
   *
   * @return pipeline of machines that host the container
   */
  public abstract Pipeline getPipeline();

  /**
   * Sends a given command to server and gets the reply back.
   * @param request Request
   * @return Response to the command
   */
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request) throws IOException {
    try {
      XceiverClientReply reply = sendCommandAsync(request);
      return reply.getResponse().get();
    } catch (InterruptedException e) {
      // Re-interrupt the thread while catching InterruptedException
      Thread.currentThread().interrupt();
      throw getIOExceptionForSendCommand(request, e);
    } catch (ExecutionException e) {
      throw getIOExceptionForSendCommand(request, e);
    }
  }

  /**
   * Sends a given command to server and gets the reply back along with
   * the server associated info.
   * @param request Request
   * @param validators functions to validate the response
   * @return Response to the command
   */
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request,
      List<Validator> validators)
      throws IOException {
    try {
      XceiverClientReply reply = sendCommandAsync(request);
      ContainerCommandResponseProto responseProto = reply.getResponse().get();
      for (Validator function : validators) {
        function.accept(request, responseProto);
      }
      return responseProto;
    } catch (InterruptedException e) {
      // Re-interrupt the thread while catching InterruptedException
      Thread.currentThread().interrupt();
      throw getIOExceptionForSendCommand(request, e);
    } catch (ExecutionException e) {
      throw getIOExceptionForSendCommand(request, e);
    }
  }

  /**
   * Sends a given command to the given datanode only, without failing over
   * to the other datanodes in the pipeline.
   * Implementations which cannot target a specific datanode fall back to
   * {@link #sendCommand(ContainerCommandRequestProto, List)}.
   * @param request Request
   * @param validators functions to validate the response
   * @param datanode the datanode to send the command to
   * @return Response to the command
   */
  public ContainerCommandResponseProto sendCommand(
      ContainerCommandRequestProto request,
      List<Validator> validators,
      DatanodeDetails datanode)
      throws IOException {
    return sendCommand(request, validators);
  }

  /**
   * Returns the datanodes of the pipeline in the order they should be tried
   * for a command on the given block.
   * @param blockID the block the command operates on
   * @param cmdType type of the command
   * @return datanodes of the pipeline, in the order to try
   */
  public List<DatanodeDetails> getDatanodesInOrder(
      ContainerProtos.DatanodeBlockID blockID, ContainerProtos.Type cmdType)
      throws IOException {
    return getPipeline().getNodesInOrder();
  }

  public void initStreamRead(BlockID blockID, StreamingReaderSpi streamObserver) throws IOException {
    throw new UnsupportedOperationException("Stream read is not supported");
  }

  public void streamRead(ContainerCommandRequestProto request,
      StreamingReadResponse streamObserver) throws IOException {
    throw new UnsupportedOperationException("Stream read is not supported");
  }

  public void completeStreamRead() {
    throw new UnsupportedOperationException("Stream read is not supported");
  }

  public static IOException getIOExceptionForSendCommand(
      ContainerCommandRequestProto request, Exception e) {
    return new IOException("Failed to execute command "
        + HddsUtils.processForDebug(request), e);
  }

  /** Adds the container, block and chunk or range of {@code request} to the current span, to tell the calls apart. */
  public static void addRequestAttributesToCurrentSpan(ContainerCommandRequestProto request) {
    TracingUtil.addAttributesToCurrentSpan("hdds.container.id", request.getContainerID());
    final BlockID blockID = HddsUtils.getBlockID(request);
    if (blockID != null) {
      TracingUtil.addAttributesToCurrentSpan("hdds.block.local_id", blockID.getLocalID());
    }
    final ContainerProtos.ChunkInfo chunk = request.hasReadChunk() ? request.getReadChunk().getChunkData()
        : request.hasWriteChunk() ? request.getWriteChunk().getChunkData() : null;
    if (chunk != null) {
      TracingUtil.addAttributesToCurrentSpan("hdds.chunk.offset", chunk.getOffset());
      TracingUtil.addAttributesToCurrentSpan("hdds.chunk.length", chunk.getLen());
    }
    if (request.hasReadBlock()) {
      TracingUtil.addAttributesToCurrentSpan("hdds.read.offset", request.getReadBlock().getOffset());
      TracingUtil.addAttributesToCurrentSpan("hdds.read.length", request.getReadBlock().getLength());
    }
  }

  /**
   * Sends a given command to server gets a waitable future back.
   *
   * @param request Request
   * @return Response to the command
   */
  public abstract XceiverClientReply
      sendCommandAsync(ContainerCommandRequestProto request)
      throws IOException, ExecutionException, InterruptedException;

  /**
   * Returns pipeline Type.
   *
   * @return - {Stand_Alone, Ratis or Chained}
   */
  public abstract HddsProtos.ReplicationType getPipelineType();

  /**
   * Check if an specific commitIndex is replicated to majority/all servers.
   * @param index index to watch for
   * @return reply containing the min commit index replicated to all or majority
   *         servers in case of a failure
   */
  public CompletableFuture<XceiverClientReply> watchForCommit(long index) {
    return CompletableFuture.completedFuture(null);
  }

  /**
   * returns the min commit index replicated to all servers.
   * @return min commit index replicated to all servers.
   */
  public abstract long getReplicatedMinCommitIndex();

  /**
   * Sends command to all nodes in the pipeline.
   * @return a map containing datanode as the key and
   * the command response from that datanode
   */
  public abstract Map<DatanodeDetails, ContainerCommandResponseProto>
      sendCommandOnAllNodes(ContainerCommandRequestProto request)
      throws IOException, InterruptedException;
}
