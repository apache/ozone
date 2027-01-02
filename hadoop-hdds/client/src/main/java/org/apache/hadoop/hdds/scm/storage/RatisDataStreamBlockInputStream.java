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

package org.apache.hadoop.hdds.scm.storage;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ReadBlockResponseProto;
import org.apache.hadoop.hdds.ratis.ContainerCommandRequestMessage;
import org.apache.hadoop.hdds.ratis.RatisHelper;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientRatis;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenIdentifier;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.security.token.Token;
import org.apache.ratis.client.api.DataStreamInput;
import org.apache.ratis.client.impl.ClientProtoUtils;
import org.apache.ratis.proto.RaftProtos.DataStreamPacketHeaderProto.Type;
import org.apache.ratis.protocol.DataStreamReply;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.util.ReferenceCountedObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads RATIS blocks exclusively through the Ratis data stream read-only API. The reading, seeking and buffering are
 * those of {@link StreamBlockInputStream}; this class replaces its gRPC stream with Ratis read-only streams.
 * <p>
 * A datanode sends the whole range of a ReadBlock request, and closing a read-only stream does not stop it. So a
 * sequential reader requests at most {@code ozone.client.ratis.stream.read.window-size} bytes ahead of its position,
 * as two pipelined requests of half the window each: the datanode keeps sending the second while the reader consumes
 * the first. This bounds both the bytes wasted when the reader stops or seeks and the replies buffered per stream.
 * Read-ahead starts only once the reader has read, since its last seek, whole requests adding up to
 * {@link #INITIAL_READ_AHEAD} bytes. So a few small reads before a seek (such as Parquet reading an index and then a
 * page header) and a single large read the reader then seeks away from request only what they read. Read-ahead then
 * starts at {@link #INITIAL_READ_AHEAD} and doubles with each request the reader consumes, so a long scan (such as
 * HBase reading 64 KB blocks) soon reads ahead the full half window.
 * A reader of larger pieces (S3 Gateway copies a key in 4 MB reads) gets a read-ahead request of what is left of the
 * window after the request it consumes.
 * A reader that asks for at least the window in one read (Parquet reads a run of column chunks in 8 MB buffers)
 * leaves no room for read-ahead, so it gets exactly what it asks for until its next seek.
 */
public class RatisDataStreamBlockInputStream extends StreamBlockInputStream {
  private static final Logger LOG =
      LoggerFactory.getLogger(RatisDataStreamBlockInputStream.class);
  /**
   * The bytes a reader reads in a row before read-ahead starts, and the first read-ahead request, which then doubles up
   * to {@link #readAheadRequestSize}.
   */
  static final long INITIAL_READ_AHEAD = 128 << 10;

  private final long readAheadRequestSize;
  /** The bytes the request being consumed and the read-ahead request cover together, at most. */
  private final long windowSize;
  /** {@link #INITIAL_READ_AHEAD}, at most {@link #readAheadRequestSize}. */
  private final long initialReadAhead;

  private XceiverClientRatis xceiverClient;
  /** The request being consumed. */
  private ReadRequest current;
  /** The read-ahead request for the bytes right after {@link #current}. */
  private ReadRequest next;
  /** The buffered data, released as soon as it is consumed or dropped. */
  private DataReply dataReply;
  /** Bytes of the requests read to their end since the last seek; read-ahead starts at {@link #initialReadAhead}. */
  private long sequentialBytes;
  /** Set when a read since the last seek asked for at least {@link #windowSize}: no read-ahead then. */
  private boolean largeReads;
  /** The size of the next read-ahead request; 0 until read-ahead starts. */
  private long readAheadSize;

  public RatisDataStreamBlockInputStream(BlockLocationInfo blockInfo, Pipeline pipeline,
      Token<OzoneBlockTokenIdentifier> token, XceiverClientFactory xceiverClientFactory,
      Function<BlockID, BlockLocationInfo> refreshFunction, OzoneClientConfig config) throws IOException {
    super(blockInfo, pipeline, token, xceiverClientFactory, refreshFunction, config);
    this.readAheadRequestSize = Math.max(1L, config.getRatisStreamReadWindowSize() / 2);
    this.windowSize = 2 * readAheadRequestSize;
    this.initialReadAhead = Math.min(INITIAL_READ_AHEAD, readAheadRequestSize);
  }

  /** Keeps the RATIS pipeline, which the data stream is opened on, instead of converting it for standalone reads. */
  @Override
  protected Pipeline setPipeline(Pipeline pipeline) {
    return Objects.requireNonNull(pipeline, "pipeline == null");
  }

  @Override
  synchronized ReadBuffer readNext(int length, boolean preRead) throws IOException {
    releaseDataReply();
    int leaderRedirects = 0;
    largeReads |= length >= windowSize;
    while (getPos() < getLength()) {
      final boolean readAhead = preRead && !largeReads && sequentialBytes >= initialReadAhead;
      if (readAhead && readAheadSize == 0) {
        readAheadSize = initialReadAhead;
      }
      if (current == null) {
        current = openRequest(getPos(),
            requestLength(getLength(), getPos(), length, readAhead, readAheadSize));
      }
      if (readAhead && next == null && current.end < getLength()) {
        next = openRequest(current.end, requestLength(getLength(), current.end, 0, true,
            Math.min(readAheadSize, windowSize - current.length)));
      }

      final ReferenceCountedObject<DataStreamReply> ref = readReply(current);
      final DataStreamReply reply = ref.get();
      if (reply.getType() == Type.STREAM_DATA) {
        current.dataSeen = true;
        dataReply = readDataReply(ref);
        if (dataReply != null) {
          return dataReply;
        }
      } else if (reply.getType() == Type.STREAM_HEADER) {
        final RaftPeer leader = handleTerminalReply(ref, current.dataSeen);
        if (leader != null) {
          redirectToLeader(leader, ++leaderRedirects);
          continue;
        }
        if (!current.dataSeen && getPos() < getLength()) {
          throw new EOFException("ReadBlock stream returned no data for "
              + getBlockID() + " at position " + getPos());
        }
        finishCurrent();
      } else {
        try {
          throw new IOException("Unexpected data stream reply type "
              + reply.getType() + " for " + getBlockID());
        } finally {
          ref.release();
        }
      }
    }
    return null;
  }

  @Override
  synchronized void advancePosition(long delta) {
    super.advancePosition(delta);
    if (dataReply != null && !dataReply.getByteBuffer().hasRemaining() && !dataReply.nextBuffer()) {
      releaseDataReply();
      if (current != null && getPos() >= current.end) {
        // All data of the request is consumed: close it now instead of waiting for its terminal reply, which would
        // keep the stream and the netty buffer holding that reply until the next read or seek.
        finishCurrent();
      }
    }
  }

  /**
   * Reads at {@code blockOffset} through this stream: seeks there, reads what {@code dst} has room for and seeks back.
   * The positioned read of {@link StreamBlockInputStream} needs a gRPC client, which the RATIS pipeline does not give.
   */
  @Override
  public synchronized int readPositioned(long blockOffset, ByteBuffer dst) throws IOException {
    checkOpen();
    if (!dst.hasRemaining()) {
      return 0;
    }
    updateBlockLength();
    if (blockOffset < 0 || blockOffset >= getLength()) {
      return ExtendedInputStream.EOF;
    }
    final long position = getPos();
    try {
      seek(blockOffset);
      return readFully(dst, false);
    } finally {
      seek(position);
    }
  }

  /**
   * A seek within the buffered reply keeps reading from it: a reply starts and ends at checksum boundaries around the
   * requested range, so a reader stepping back a little often finds its data there. Any other seek closes the requests
   * in flight, so the first read after it requests exactly what the reader asks for.
   */
  @Override
  synchronized ReadBuffer seekReader(ReadBuffer buffered, long pos) {
    if (dataReply != null && dataReply == buffered && dataReply.seek(pos)) {
      return buffered;
    }
    closeReads("seek");
    return null;
  }

  @Override
  synchronized void closeReads(String reason) {
    releaseDataReply();
    closeRequests();
    sequentialBytes = 0;
    largeReads = false;
    readAheadSize = 0;
  }

  /** Closes the consumed request and moves on to the read-ahead request, if any. */
  private void finishCurrent() {
    current.close(getBlockID());
    sequentialBytes += current.length;
    current = next;
    next = null;
    if (readAheadSize > 0) {
      readAheadSize = Math.min(2 * readAheadSize, readAheadRequestSize);
    }
  }

  private ReadRequest openRequest(long offset, long length) throws IOException {
    acquireClient();
    // Name the datanode the client streams to (the closest node of the client's pipeline): a datanode serves a
    // closed-container read only when the request names it, see ClosedContainerReadResolver.
    final ContainerCommandRequestProto request =
        ContainerProtocolCalls.buildReadBlockCommandProto(getBlockID(), offset,
            length, getResponseDataSize(), isVerifyChecksum(), getToken(), xceiverClient.getPipeline());
    final ContainerCommandRequestMessage message =
        ContainerCommandRequestMessage.toMessage(request,
            TracingUtil.exportCurrentSpan());
    return new ReadRequest(offset, length, xceiverClient.getReadStreamApi()
        .streamReadOnly(message.getContent().asReadOnlyByteBuffer()));
  }

  private ReferenceCountedObject<DataStreamReply> readReply(ReadRequest request) throws IOException {
    try {
      return request.input.readAsync().get(getReadTimeout().toMillis(),
          TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted Ratis read-only data stream request",
          e);
    } catch (ExecutionException e) {
      releaseClient(true);
      final Throwable cause = e.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      throw new IOException("Failed Ratis read-only data stream request",
          cause != null ? cause : e);
    } catch (TimeoutException e) {
      releaseClient(true);
      throw new IOException("Timed out waiting for Ratis read-only data "
          + "stream reply", e);
    }
  }

  /** @return the data of the reply from the reader's position, or null when the reply has no data there */
  private DataReply readDataReply(ReferenceCountedObject<DataStreamReply> ref)
      throws IOException {
    final DataStreamReply reply = ref.get();
    boolean releaseReply = true;
    try {
      final ReadBlockData readBlockData = ReadBlockData.parse(reply);
      final ContainerCommandResponseProto response =
          readBlockData.getResponse();
      ContainerProtocolCalls.validateContainerResponse(response);
      if (!response.hasReadBlock()) {
        throw new IOException("Missing ReadBlock response: " + response);
      }

      final ReadBlockResponseProto readBlock = response.getReadBlock();
      final List<ByteBuffer> data = readBlockData.getData();
      validateChecksums(readBlock, data);

      final long blockOffset = readBlock.getOffset();
      if (getPos() < blockOffset) {
        throw new IOException("ReadBlock response is ahead of requested "
            + "position " + getPos() + ", response offset " + blockOffset);
      }
      final DataReply read = new DataReply(readBlock, data, ref);
      if (!read.seek(getPos())) {
        return null;
      }
      releaseReply = false;
      return read;
    } catch (InvalidProtocolBufferException e) {
      releaseClient(true);
      throw new IOException("Failed to parse ReadBlock response", e);
    } finally {
      if (releaseReply) {
        ref.release();
      }
    }
  }

  /**
   * @return the suggested leader when a follower refused the read before sending data (reads of open containers
   *     are served by the Raft leader), or null when the stream completed successfully
   */
  private RaftPeer handleTerminalReply(ReferenceCountedObject<DataStreamReply> ref, boolean dataSeen)
      throws IOException {
    try {
      final RaftClientReply raftReply =
          ClientProtoUtils.getRaftClientReply(ref.get());
      if (raftReply.isSuccess()) {
        return null;
      }
      final NotLeaderException notLeader = raftReply.getNotLeaderException();
      if (notLeader != null && notLeader.getSuggestedLeader() != null && !dataSeen) {
        return notLeader.getSuggestedLeader();
      }
      throw new IOException("Failed Ratis read-only data stream request",
          raftReply.getException());
    } finally {
      ref.release();
    }
  }

  /** Moves the suggested leader to the front of the pipeline, so the next stream is opened on it. */
  private void redirectToLeader(RaftPeer leader, int attempt) throws IOException {
    final Pipeline pipeline = getPipeline();
    final DatanodeDetails target = pipeline.getNodes().stream()
        .filter(dn -> RatisHelper.toRaftPeerId(dn).equals(leader.getId()))
        .findFirst()
        .orElse(null);
    if (target == null || attempt > pipeline.getNodes().size()) {
      throw new IOException("Failed Ratis read-only data stream request for " + getBlockID()
          + ": not leader, suggested leader " + leader + ", attempt " + attempt + ", " + pipeline);
    }
    final List<DatanodeDetails> nodes = new ArrayList<>(pipeline.getNodes());
    nodes.remove(target);
    nodes.add(0, target);
    releaseClient(false);
    updatePipeline(pipeline.copyWithNodesInOrder(nodes));
    LOG.debug("Redirecting Ratis read-only data stream for {} to leader {}", getBlockID(), target);
  }

  @Override
  protected synchronized void acquireClient() throws IOException {
    checkOpen();
    if (xceiverClient == null) {
      // Topology aware: one cached client per target datanode (the pipeline's closest node), so a stream can be
      // redirected to the Raft leader.
      final XceiverClientSpi client =
          getXceiverClientFactory().acquireClient(getPipeline(), true);
      if (!(client instanceof XceiverClientRatis)) {
        getXceiverClientFactory().releaseClient(client, false, true);
        throw new IOException("Unexpected client class: "
            + client.getClass().getName() + ", " + getPipeline());
      }
      xceiverClient = (XceiverClientRatis) client;
    }
  }

  @Override
  protected synchronized void releaseClient() {
    releaseClient(false);
  }

  private synchronized void releaseClient(boolean invalidateClient) {
    closeReader("releaseClient");
    if (xceiverClient != null) {
      getXceiverClientFactory().releaseClient(xceiverClient, invalidateClient, true);
      xceiverClient = null;
    }
  }

  private synchronized void closeRequests() {
    if (current != null) {
      current.close(getBlockID());
      current = null;
    }
    if (next != null) {
      next.close(getBlockID());
      next = null;
    }
  }

  private void releaseDataReply() {
    if (dataReply != null) {
      dataReply.release();
      dataReply = null;
    }
  }

  /**
   * @return the length of a request at {@code offset}: exactly the {@code length} the caller asked for, since a read
   *     after a seek may be followed by another seek; at least {@code readAheadSize} when reading ahead
   */
  static long requestLength(long blockLength, long offset, int length, boolean readAhead,
      long readAheadSize) {
    final long wanted = readAhead ? Math.max(length, readAheadSize) : Math.max(1L, length);
    return Math.min(blockLength - offset, wanted);
  }

  /** A ReadBlock request for the block range ending at {@link #end}, served over its own read-only stream. */
  private static final class ReadRequest {
    private final long length;
    private final long end;
    private final DataStreamInput input;
    private boolean dataSeen;

    ReadRequest(long offset, long length, DataStreamInput input) {
      this.length = length;
      this.end = offset + length;
      this.input = input;
    }

    void close(BlockID blockID) {
      try {
        input.close();
      } catch (IOException e) {
        LOG.debug("Failed to close Ratis read-only stream for {}", blockID, e);
      }
    }
  }

  /**
   * The data of a reply, in the netty buffers the reply was received in, which it keeps until it is released. The
   * reader reads them in turn: {@link #getByteBuffer()} is the current one.
   */
  private static final class DataReply extends ReadBuffer {
    private final ReferenceCountedObject<DataStreamReply> reply;
    /** Each from position 0. */
    private final List<ByteBuffer> buffers;
    private int current;

    DataReply(ReadBlockResponseProto readBlock, List<ByteBuffer> buffers,
        ReferenceCountedObject<DataStreamReply> reply) {
      super(readBlock, null);
      this.reply = reply;
      this.buffers = buffers;
    }

    void release() {
      reply.release();
    }

    @Override
    ByteBuffer getByteBuffer() {
      return buffers.get(current);
    }

    /** Moves to the next buffer, if any. */
    boolean nextBuffer() {
      if (current + 1 >= buffers.size()) {
        return false;
      }
      current++;
      return true;
    }

    /** Moves to {@code pos}, when the reply has data there. */
    boolean seek(long pos) {
      long offset = getProto().getOffset();
      if (pos < offset) {
        return false;
      }
      for (int i = 0; i < buffers.size(); i++) {
        final ByteBuffer buffer = buffers.get(i);
        if (pos < offset + buffer.limit()) {
          buffer.position(Math.toIntExact(pos - offset));
          current = i;
          // Rewind the buffers after it, which a seek back leaves read
          for (int j = i + 1; j < buffers.size(); j++) {
            buffers.get(j).position(0);
          }
          return true;
        }
        offset += buffer.limit();
      }
      return false;
    }

    @Override
    public String toString() {
      return "DataReply: offset=" + getProto().getOffset() + ", buffer " + current + " of " + buffers.size();
    }
  }
}
