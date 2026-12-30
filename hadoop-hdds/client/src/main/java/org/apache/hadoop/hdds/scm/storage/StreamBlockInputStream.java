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

import static org.apache.ratis.thirdparty.io.grpc.Status.Code.CANCELLED;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.hadoop.fs.FSExceptionMessages;
import org.apache.hadoop.hdds.StringUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ReadBlockResponseProto;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamingReadResponse;
import org.apache.hadoop.hdds.scm.StreamingReaderSpi;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientGrpc;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenIdentifier;
import org.apache.hadoop.hdds.utils.ConnectionFailureUtils;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.OzoneChecksumException;
import org.apache.hadoop.security.token.Token;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.ClientCallStreamObserver;
import org.apache.ratis.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An {@link java.io.InputStream} called from KeyInputStream to read a block from the
 * container.
 */
public class StreamBlockInputStream extends BlockExtendedInputStream {
  private static final Logger LOG = LoggerFactory.getLogger(StreamBlockInputStream.class);
  private static final int EOF = -1;
  private static final String STREAM_CLOSE_REASON = "StreamBlockInputStream closed";
  private static final String STREAM_FAILED_REASON = "StreamBlockInputStream stream failed";
  private static final AtomicInteger STREAM_ID = new AtomicInteger(0);
  private static final AtomicInteger READER_ID = new AtomicInteger(0);

  private final String name = "stream" + STREAM_ID.getAndIncrement();
  private final BlockID blockID;
  private long blockLength;
  // The block is under construction, so its length from OM may be stale; fetch it from the datanode once.
  private boolean needUpdateBlockLength;
  private final int responseDataSize;
  private final long minPreReadSize;
  private final long maxPreReadSize;
  private final Duration readTimeout;
  private final long readTimeoutNanos;
  private final AtomicReference<Pipeline> pipelineRef = new AtomicReference<>();
  private final AtomicReference<Token<OzoneBlockTokenIdentifier>> tokenRef = new AtomicReference<>();
  private XceiverClientFactory xceiverClientFactory;
  private XceiverClientGrpc xceiverClient;

  private ReadBuffer readBuffer;
  private long position = 0;
  private long requestedLength = 0;
  private long preReadSize;
  private StreamingReader streamingReader;

  private final boolean verifyChecksum;
  private final Function<BlockID, BlockLocationInfo> refreshFunction;
  private final RetryPolicy retryPolicy;
  private int retries = 0;
  // Shared by sequential and positioned reads; must be thread-safe for concurrent access.
  private final Set<DatanodeID> failedStreamingDatanodes = ConcurrentHashMap.newKeySet();

  public StreamBlockInputStream(
      BlockLocationInfo blockInfo, Pipeline pipeline,
      Token<OzoneBlockTokenIdentifier> token,
      XceiverClientFactory xceiverClientFactory,
      Function<BlockID, BlockLocationInfo> refreshFunction,
      OzoneClientConfig config) throws IOException {
    this.blockID = blockInfo.getBlockID();
    this.blockLength = blockInfo.getLength();
    this.needUpdateBlockLength = blockInfo.isUnderConstruction();
    pipelineRef.set(setPipeline(pipeline));
    tokenRef.set(token);
    this.xceiverClientFactory = xceiverClientFactory;
    this.verifyChecksum = config.isChecksumVerify();
    this.retryPolicy = getReadRetryPolicy(config);
    this.refreshFunction = refreshFunction;
    this.minPreReadSize = config.getStreamReadMinPreReadSize();
    this.maxPreReadSize = config.getStreamReadMaxPreReadSize();
    Preconditions.assertTrue(minPreReadSize <= maxPreReadSize,
        () -> "minPreReadSize = " + minPreReadSize + " > maxPreReadSize = " + maxPreReadSize);
    this.responseDataSize = config.getStreamReadResponseDataSize();
    this.readTimeout = config.getStreamReadTimeout();
    this.readTimeoutNanos = readTimeout.toNanos();

    LOG.debug("{}: new StreamBlockInputStream", name);
  }

  @Override
  public BlockID getBlockID() {
    return blockID;
  }

  @Override
  public long getLength() {
    return blockLength;
  }

  @Override
  public synchronized long getPos() {
    return position;
  }

  @Override
  public synchronized int read() throws IOException {
    checkOpen();
    if (!dataAvailableToRead(1, true)) {
      return EOF;
    }
    final int value = Byte.toUnsignedInt(readBuffer.getByteBuffer().get());
    advancePosition(1);
    return value;
  }

  @Override
  public synchronized int read(byte[] b, int off, int len) throws IOException {
    ByteBuffer tmpBuffer = ByteBuffer.wrap(b, off, len);
    return read(tmpBuffer);
  }

  @Override
  public synchronized int read(ByteBuffer targetBuf) throws IOException {
    return readFully(targetBuf, true);
  }

  synchronized int readFully(ByteBuffer targetBuf, boolean preRead) throws IOException {
    checkOpen();
    if (!targetBuf.hasRemaining()) {
      return 0;
    }
    int read = 0;
    while (targetBuf.hasRemaining()) {
      if (!dataAvailableToRead(targetBuf.remaining(), preRead)) {
        break;
      }

      final ByteBuffer buffer = readBuffer.getByteBuffer();
      int toCopy = Math.min(buffer.remaining(), targetBuf.remaining());
      ByteBuffer tmpBuf = buffer.duplicate();
      tmpBuf.limit(tmpBuf.position() + toCopy);
      targetBuf.put(tmpBuf);
      buffer.position(tmpBuf.position());
      advancePosition(toCopy);
      read += toCopy;
    }
    return read > 0 ? read : EOF;
  }

  /**
   * Positioned read served by a dedicated one-shot streaming read which never touches the
   * cursor, the pre-read buffer or the sequential reader.
   *
   * @param blockOffset the offset within the block to read from.
   * @param dst the buffer to read into.
   * @return the number of bytes copied into {@code dst}, or -1 at EOF.
   */
  @Override
  public int readPositioned(long blockOffset, ByteBuffer dst) throws IOException {
    if (!dst.hasRemaining()) {
      return 0;
    }
    updateBlockLength();
    if (blockOffset < 0 || blockOffset >= blockLength) {
      return EOF;
    }
    final XceiverClientFactory factory;
    synchronized (this) {
      checkOpen();
      factory = xceiverClientFactory;
    }
    final int length = Math.toIntExact(Math.min(dst.remaining(), blockLength - blockOffset));
    final int startPosition = dst.position();
    int callRetries = 0;
    while (true) {
      final Pipeline pipeline = pipelineRef.get();
      final XceiverClientGrpc client = acquireGrpcClientForReadData(factory, pipeline);
      final StreamingReader reader = new StreamingReader(client);
      try {
        // On failure initStreamRead releases its own permit, so the reader is closed only after it succeeds.
        client.initStreamRead(blockID, reader, failedStreamingDatanodes);
        try {
          return preadOnce(client, reader, pipeline, blockOffset, length, dst);
        } catch (IOException | RuntimeException e) {
          reader.abandon(e);
          throw e;
        } finally {
          closeStream(reader);
        }
      } catch (IOException e) {
        dst.position(startPosition);
        handlePreadException(e, reader, blockOffset, callRetries++);
      } finally {
        factory.releaseClientForReadData(client, false);
      }
    }
  }

  private int preadOnce(XceiverClientGrpc client, StreamingReader reader, Pipeline pipeline,
      long blockOffset, int length, ByteBuffer dst) throws IOException {
    final StreamingReadResponse response = reader.getResponse();
    if (response == null) {
      throw new IOException("Uninitialized StreamingReadResponse: " + blockID);
    }
    client.streamRead(ContainerProtocolCalls.buildReadBlockCommandProto(
        blockID, blockOffset, length, responseDataSize, verifyChecksum, tokenRef.get(), pipeline), response);

    int copied = 0;
    while (copied < length) {
      final ReadBlockResponseProto proto = reader.poll();
      if (proto == null) {
        break;
      }
      final ByteBuffer buffer = getByteBuffer(proto, blockOffset + copied);
      if (buffer == null || !buffer.hasRemaining()) {
        continue;
      }
      buffer.limit(buffer.position() + Math.min(buffer.remaining(), length - copied));
      copied += buffer.remaining();
      dst.put(buffer);
    }
    return copied > 0 ? copied : EOF;
  }

  private void handlePreadException(IOException cause, StreamingReader reader, long blockOffset,
      int callRetries) throws IOException {
    final IOException root = ConnectionFailureUtils.unwrapCause(cause);
    if (Status.fromThrowable(cause).getCode() == Status.Code.OUT_OF_RANGE) {
      final EOFException eof = new EOFException("Failed to read block " + blockID + " at offset "
          + blockOffset + ": " + cause.getMessage());
      eof.initCause(cause);
      throw eof;
    }
    final boolean retriable = root instanceof StorageContainerException || isConnectivityIssue(root)
        || root instanceof TimeoutIOException;
    if (!retriable || !shouldRetryRead(root, retryPolicy, callRetries)) {
      throw cause;
    }
    recordFailedStreamingDatanode(reader);
    refreshBlockInfo(root);
    LOG.warn("Refreshing block data to pread block {} due to {}", blockID, cause.getMessage());
  }

  private synchronized boolean dataAvailableToRead(int length, boolean preRead) throws IOException {
    updateBlockLength();
    if (position >= blockLength) {
      return false;
    }
    if (!hasRemaining(readBuffer)) {
      readBuffer = readNext(length, preRead);
    }
    return hasRemaining(readBuffer);
  }

  /**
   * Reads the next data at {@link #getPos()} from the datanode, for a reader asking for {@code length} bytes;
   * {@code preRead} allows requesting more ahead of them. The gRPC read retries on another datanode on failure.
   *
   * @return the data read, positioned at {@link #getPos()}, or null when there is no more data
   */
  synchronized ReadBuffer readNext(int length, boolean preRead) throws IOException {
    while (true) {
      try {
        initialize();
        final ReadBuffer read = streamingReader.read(length);
        retries = 0;
        return read;
      } catch (IOException ex) {
        // The datanode may still be serving the requests of the failed read: cancel the call before
        // handleExceptions waits to retry, and let the next read start a fresh stream from the current position.
        final StreamingReader failed = streamingReader;
        if (failed != null) {
          failed.abandon(ex);
          closeReader("failed read");
        }
        handleExceptions(ex, failed);
      }
    }
  }

  synchronized void advancePosition(long delta) {
    LOG.trace("{}: advance {} -> {}", getName(streamingReader), position, position + delta);
    position += delta;
    if (position >= blockLength) {
      closeReader("advancePosition");
    }
  }

  private static boolean hasRemaining(ReadBuffer read) {
    return read != null && read.getByteBuffer().hasRemaining();
  }

  @Override
  protected int readWithStrategy(ByteReaderStrategy strategy) throws IOException {
    throw new NotImplementedException("readWithStrategy is not implemented.");
  }

  @Override
  public synchronized void seek(long pos) throws IOException {
    checkOpen();
    if (pos < 0) {
      throw new IOException("Cannot seek to negative offset");
    }
    if (pos > blockLength) {
      throw new EOFException("Failed to seek to position " + pos + " > block length = " + blockLength);
    }
    if (pos == position) {
      return;
    }
    LOG.debug("{}: seek {} -> {}", getName(streamingReader), position, pos);
    readBuffer = seekReader(readBuffer, pos);
    position = pos;
  }

  /**
   * Prepares the reads in flight for reading from {@code pos} after a seek.
   *
   * @return the buffered data to keep reading from {@code pos}, or null to drop it
   */
  synchronized ReadBuffer seekReader(ReadBuffer buffered, long pos) {
    final ReadBuffer reused = reuseReadBuffer(buffered, pos);
    if (reused == null) {
      // Only rewind the request high-watermark when the buffered (already requested/served) data cannot be reused;
      // otherwise we would re-request data that is still buffered.
      requestedLength = pos;
      preReadSize = 0;
    }
    return reused;
  }

  static ReadBuffer reuseReadBuffer(ReadBuffer previous, long blockOffset) {
    if (previous != null) {
      final ByteBuffer buffer = getByteBuffer(previous.getProto(), blockOffset);
      if (buffer != null && buffer.hasRemaining()) {
        previous.getByteBuffer().position(buffer.position());
        Preconditions.assertSame(buffer.remaining(), previous.getByteBuffer().remaining(), "remaining");
        return previous;
      }
    }
    return null;
  }

  static ByteBuffer getByteBuffer(ReadBlockResponseProto proto, long blockOffset) {
    final ByteBuffer buffer = proto.getData().asReadOnlyByteBuffer();
    // Adjust buffer position: with checksums sent or verified, the response may start at an earlier checksum boundary.
    final long protoOffset = proto.getOffset();
    if (blockOffset < protoOffset) {
      // This can happen after seek, just drop it for now
      // TODO: consider to cache the proto, which will be useful when seeking back.
      return null;
    }
    final long offset = blockOffset - protoOffset;
    if (offset > 0) {
      buffer.position(Math.toIntExact(Math.min(offset, buffer.limit())));
    }
    return buffer;
  }

  @Override
  // The seekable interface indicates that seekToNewSource should seek to a new source of the data,
  // ie a different datanode. This is not supported for now.
  public synchronized boolean seekToNewSource(long l) throws IOException {
    return false;
  }

  @Override
  public synchronized void unbuffer() {
    releaseClient();
  }

  /** Drops the buffered data and closes the reads in flight. */
  final synchronized void closeReader(String reason) {
    readBuffer = null;
    closeReads(reason);
  }

  /** Closes the reads in flight: completes the gRPC stream of the {@link StreamingReader}. */
  synchronized void closeReads(String reason) {
    // Requested-but-unreceived data dies with the stream; a fresh stream must re-request from position.
    requestedLength = position;
    if (streamingReader == null) {
      return;
    }

    final StreamingReader reader = streamingReader;
    streamingReader = null;
    LOG.debug("{} closeReader for {}", getName(reader), reason);
    closeStream(reader);
  }

  private static void closeStream(StreamingReader reader) {
    final boolean failed = reader.isFailed();
    if (failed) {
      reader.releaseResources();
    } else {
      reader.onCompleted();
    }

    final StreamingReadResponse response = reader.getResponse();
    if (response != null) {
      final ClientCallStreamObserver<ContainerProtos.ContainerCommandRequestProto> requestObserver =
          response.getRequestObserver();
      if (failed) {
        // A half-close leaves the call open until the datanode finishes the request it is stuck on,
        // and the datanode then still sends its reply to this abandoned reader: cancel the call instead.
        try {
          requestObserver.cancel(STREAM_FAILED_REASON, null);
        } catch (RuntimeException e) {
          LOG.warn("Failed to cancel gRPC request stream for {}", reader, e);
        }
        return;
      }
      try {
        requestObserver.onCompleted();
      } catch (RuntimeException e) {
        LOG.warn("Failed to close gRPC request stream for {}", reader, e);
        try {
          requestObserver.cancel(STREAM_CLOSE_REASON, e);
        } catch (RuntimeException cancelEx) {
          LOG.warn("Failed to cancel gRPC request stream for {}", reader, cancelEx);
        }
      }
    }
  }

  protected synchronized void checkOpen() throws IOException {
    if (xceiverClientFactory == null) {
      throw new IOException(FSExceptionMessages.STREAM_IS_CLOSED + " Block: " + blockID);
    }
  }

  protected synchronized void acquireClient() throws IOException {
    checkOpen();
    if (xceiverClient == null) {
      xceiverClient = acquireGrpcClientForReadData(xceiverClientFactory, pipelineRef.get());
    }
  }

  private XceiverClientGrpc acquireGrpcClientForReadData(XceiverClientFactory factory, Pipeline pipeline)
      throws IOException {
    final XceiverClientSpi acquired;
    try {
      acquired = factory.acquireClientForReadData(pipeline);
    } catch (IOException ioe) {
      LOG.warn("Failed to acquire client for pipeline {}, block {}", pipeline, blockID);
      throw ioe;
    }
    if (acquired == null) {
      throw new IOException("Failed to acquire client for " + pipeline);
    }
    if (!(acquired instanceof XceiverClientGrpc)) {
      factory.releaseClientForReadData(acquired, false);
      throw new IOException("Unexpected client class: " + acquired.getClass().getName() + ", " + pipeline);
    }
    return (XceiverClientGrpc) acquired;
  }

  /**
   * Use the block length from the datanode if the block is under construction,
   * since the length from OM may be stale (e.g. the last block of an hsync-ed file).
   */
  public synchronized void updateBlockLength() throws IOException {
    while (needUpdateBlockLength) {
      checkOpen();
      // GetBlock uses a standalone gRPC client even when the data is read over a RATIS pipeline.
      final Pipeline pipeline = super.setPipeline(pipelineRef.get());
      try {
        final XceiverClientGrpc client = acquireGrpcClientForReadData(xceiverClientFactory, pipeline);
        try {
          blockLength = getBlockDataUsingGRPCClient(client, pipeline, tokenRef.get()).getSize();
          needUpdateBlockLength = false;
          retries = 0;
          LOG.debug("{}: Updated block length to {} for block {}", name, blockLength, blockID);
        } finally {
          xceiverClientFactory.releaseClientForReadData(client, false);
        }
      } catch (IOException ioe) {
        handleExceptions(ioe);
      }
    }
  }

  private synchronized void initialize() throws IOException {
    if (streamingReader != null) {
      return;
    }
    // A single attempt: the caller owns the retry loop, so a failed start is handled exactly once.
    acquireClient();
    final StreamingReader reader = new StreamingReader(xceiverClient);
    LOG.debug("{}: new StreamingReader", getName(reader));
    xceiverClient.initStreamRead(blockID, reader, failedStreamingDatanodes);
    streamingReader = reader;
  }

  synchronized void readBlock(int length) throws IOException {
    final long outstanding = requestedLength - position;  // bytes requested from the datanode but not yet consumed
    final long required = length - outstanding;           // bytes required to fulfill this call
    if (required <= 0 && outstanding >= getPreReadRefillThreshold(preReadSize)) {
      // Safe to skip: already has the required bytes and exceeded the refill threshold
      return;
    }
    final long preReadLength = nextPreReadSize();
    // Clamp so requestedLength never exceeds blockLength: requesting past the end
    // produces an offset the DataNode cannot serve, causing a read timeout.
    final long readLength = Math.min(required + preReadLength, blockLength - requestedLength);

    if (readLength > 0) {
      LOG.debug("position {}, length {}, requested {}, diff {}, readLength {}, preReadSize={}",
          position, length, requestedLength, required, readLength, preReadLength);
      readBlockImpl(readLength);
      requestedLength += readLength;
      preReadSize = preReadLength;
    }
  }

  private long nextPreReadSize() {
    return preReadSize == 0 ? minPreReadSize : Math.min(2 * preReadSize, maxPreReadSize);
  }

  synchronized void readBlockImpl(long length) throws IOException {
    if (streamingReader == null) {
      throw new IOException("Uninitialized StreamingReader: " + blockID);
    }
    final StreamingReadResponse r = streamingReader.getResponse();
    if (r == null) {
      throw new IOException("Uninitialized StreamingReadResponse: " + blockID);
    }
    xceiverClient.streamRead(ContainerProtocolCalls.buildReadBlockCommandProto(
        blockID, requestedLength, length, responseDataSize, verifyChecksum, tokenRef.get(), pipelineRef.get()), r);
  }

  /**
   * A stream killed by a gRPC deadline is a transport failure of the long-lived call, not a data error:
   * fail over to another datanode the same way as UNAVAILABLE. The classic per-request path is unaffected.
   */
  @Override
  protected boolean isConnectivityIssue(IOException ex) {
    return super.isConnectivityIssue(ex) || Status.fromThrowable(ex).getCode() == Status.DEADLINE_EXCEEDED.getCode();
  }

  private void handleExceptions(IOException cause) throws IOException {
    handleExceptions(cause, null);
  }

  /** @param failedReader the already closed reader of the failed read, if any, whose datanode a retry excludes. */
  private void handleExceptions(IOException cause, StreamingReader failedReader) throws IOException {
    final IOException root = ConnectionFailureUtils.unwrapCause(cause);
    try {
      final boolean retriable = root instanceof StorageContainerException || isConnectivityIssue(root) ||
          root instanceof TimeoutIOException;
      if (!retriable || !shouldRetryRead(root, retryPolicy, retries++)) {
        throw cause;
      }
      recordFailedStreamingDatanode(failedReader);
      releaseClient();
      refreshBlockInfo(root);
      requestedLength = position;
      LOG.warn("Refreshing block data to read block {} due to {}", blockID, cause.getMessage());
    } catch (IOException | RuntimeException e) {
      // Any way out other than a retry is a give-up: do not leave the failed stream, the excluded datanodes or
      // the used retry budget behind for the next read.
      resetAfterTerminalFailure();
      throw e;
    }
  }

  /**
   * Tear down the failed stream and forget the excluded datanodes and the used retry budget, so the next read
   * starts a fresh stream with a full set of datanodes and retries instead of replaying the stale failure.
   */
  private void resetAfterTerminalFailure() {
    releaseClient();
    failedStreamingDatanodes.clear();
    retries = 0;
  }

  private void recordFailedStreamingDatanode(StreamingReader reader) {
    if (reader == null) {
      return;
    }
    final StreamingReadResponse response = reader.getResponse();
    if (response == null) {
      return;
    }
    final DatanodeDetails dn = response.getDatanodeDetails();
    if (failedStreamingDatanodes.add(dn.getID())) {
      LOG.warn("Excluding DataNode {} from streaming read retries for block {}",
          dn, blockID);
    }
  }

  protected synchronized void releaseClient() {
    if (xceiverClientFactory != null && xceiverClient != null) {
      closeReader("releaseClient");
      xceiverClientFactory.releaseClientForReadData(xceiverClient, false);
      xceiverClient = null;
    }
  }

  @Override
  public synchronized void close() throws IOException {
    releaseClient();
    xceiverClientFactory = null;
  }

  private void refreshBlockInfo(IOException cause) throws IOException {
    refreshBlockInfo(cause, blockID, pipelineRef, tokenRef, refreshFunction);
  }

  @Override
  public String toString() {
    return name;
  }

  public long getMaxPreReadSize() {
    return maxPreReadSize;
  }

  /** Refill the pre-read window in bulk once it drains below this, instead of after every response. */
  static long getPreReadRefillThreshold(long preRead) {
    return preRead / 2;
  }

  public int getResponseDataSize() {
    return responseDataSize;
  }

  /** Visible for testing: returns the configured streaming read timeout. */
  public Duration getReadTimeout() {
    return readTimeout;
  }

  XceiverClientFactory getXceiverClientFactory() {
    return xceiverClientFactory;
  }

  Pipeline getPipeline() {
    return pipelineRef.get();
  }

  /** Reads from {@code pipeline} from now on, for example with another datanode moved to the front. */
  void updatePipeline(Pipeline pipeline) {
    pipelineRef.set(pipeline);
  }

  Token<OzoneBlockTokenIdentifier> getToken() {
    return tokenRef.get();
  }

  boolean isVerifyChecksum() {
    return verifyChecksum;
  }

  /** Verifies the checksums of the data of a ReadBlock response when checksum verification is enabled. */
  void validateChecksums(ReadBlockResponseProto readBlock, List<ByteBuffer> data) throws OzoneChecksumException {
    if (verifyChecksum) {
      Checksum.validateChecksums(data, readBlock.getOffset(), 0, readBlock.getChunkInfoListList());
    }
  }

  private Object getName(StreamingReader reader) {
    return reader != null ? reader : name;
  }

  static class ReadBuffer {
    private final ReadBlockResponseProto proto;
    private final ByteBuffer buffer;

    ReadBuffer(ReadBlockResponseProto proto, ByteBuffer buffer) {
      this.proto = proto;
      this.buffer = buffer;
    }

    ReadBlockResponseProto getProto() {
      return proto;
    }

    ByteBuffer getByteBuffer() {
      return buffer;
    }

    @Override
    public String toString() {
      return "ReadBuffer: offset=" + proto.getOffset()
          + ", dataSize=" + proto.getData().size()
          + ", buffer=" + buffer;
    }
  }

  /**
   * StreamObserver used for sequential reads and for one-shot positioned reads.
   */
  public class StreamingReader implements StreamingReaderSpi {
    private final String name = StreamBlockInputStream.this.name + "-reader" + READER_ID.getAndIncrement();
    private final XceiverClientGrpc client;

    /** Response queue: poll is blocking while offer is non-blocking. */
    private final BlockingQueue<ReadBlockResponseProto> responseQueue = new LinkedBlockingQueue<>();

    private final CompletableFuture<Void> future = new CompletableFuture<>();
    private final AtomicBoolean semaphoreReleased = new AtomicBoolean(false);
    private final AtomicReference<StreamingReadResponse> response = new AtomicReference<>();

    StreamingReader(XceiverClientGrpc client) {
      this.client = client;
    }

    boolean isFailed() {
      return future.isCompletedExceptionally();
    }

    /**
     * Marks a reader that is given up after a failure which did not fail it (e.g. a request that could not be sent),
     * so that closing it cancels the call. No effect on a reader that has already completed.
     */
    void abandon(Throwable cause) {
      future.completeExceptionally(cause);
    }

    void checkError() throws IOException {
      if (future.isCompletedExceptionally()) {
        try {
          future.get();
        } catch (InterruptedException | ExecutionException e) {
          throw new IOException("Streaming read failed", e);
        }
      }
    }

    ReadBlockResponseProto poll() throws IOException {
      final long startTime = System.nanoTime();
      final long pollTimeoutNanos = Math.min(readTimeoutNanos / 10, 100_000_000);

      while (true) {
        checkError();

        final ReadBlockResponseProto proto;
        try {
          proto = responseQueue.poll(pollTimeoutNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("Interrupted while waiting for response", e);
        }
        if (proto != null) {
          return proto;
        }

        // Check isDone only after confirming the queue is empty. If isDone() were
        // checked first, an item delivered by onNext() just before onCompleted()
        // fired would be silently dropped, causing data corruption.
        if (future.isDone()) {
          // The stream may have failed while waiting above; surface the error instead of returning EOF.
          checkError();
          return null; // Stream ended, queue is empty
        }

        final long elapsedNanos = System.nanoTime() - startTime;
        if (elapsedNanos >= readTimeoutNanos && !future.isDone()) {
          final TimeoutIOException e = new TimeoutIOException(
              this + ": Failed to poll a response, timed out " + readTimeout);
          if (setFailed(e)) {
            throw e;
          }
          // The stream completed concurrently: re-check for an error or a queued response instead of returning EOF.
          continue;
        }
      }
    }

    private ReadBuffer read(int length) throws IOException {
      checkError();
      if (future.isDone()) {
        // Don't return null while items remain in the queue. onNext() may have delivered items just before
        // onCompleted() fired.
        if (responseQueue.isEmpty()) {
          return null;
        }
      } else {
        // send gRPC onNext(..)
        readBlock(length);
      }

      // poll buffer from queue
      while (true) {
        final ReadBlockResponseProto proto = poll();
        if (proto == null) {
          return null;
        }
        final ByteBuffer buffer = getByteBuffer(proto, getPos());
        final ReadBuffer read = buffer != null ? new ReadBuffer(proto, buffer) : null;
        if (hasRemaining(read)) {
          LOG.debug("{}: read(length={}) returns {}", name, length, read);
          return read;
        }
      }
    }

    private void releaseResources() {
      if (semaphoreReleased.compareAndSet(false, true)) {
        client.completeStreamRead();
      }
    }

    @Override
    public void onNext(ContainerProtos.ContainerCommandResponseProto containerCommandResponseProto) {
      if (containerCommandResponseProto.getResult() != ContainerProtos.Result.SUCCESS) {
        // The datanode streamed back an error (e.g. CONTAINER_NOT_FOUND or a token failure);
        // fail the stream now instead of waiting for the read timeout.
        failOnErrorResponse(containerCommandResponseProto);
        return;
      }
      final ReadBlockResponseProto readBlock = containerCommandResponseProto.getReadBlock();
      try {
        validateChecksums(readBlock, readBlock.getData().asReadOnlyByteBufferList());
        offerToQueue(readBlock);
      } catch (Exception e) {
        // Record the failure first: the log and observer calls below must not mask it.
        setFailed(e);
        final ByteString data = readBlock.getData();
        final long offset = readBlock.getOffset();
        final StreamingReadResponse r = getResponse();
        LOG.warn("Failed to process block {} response at offset={}, size={}: {}, {}",
            getBlockID().getContainerBlockID(),
            offset, data.size(), StringUtils.bytes2Hex(data.asReadOnlyByteBuffer(), 10),
            readBlock.getChunkInfoListList(), e);
        if (r != null) {
          r.getRequestObserver().onError(e);
        }
        releaseResources();
      }
    }

    private void failOnErrorResponse(ContainerProtos.ContainerCommandResponseProto errorResponse) {
      try {
        ContainerProtocolCalls.validateContainerResponse(errorResponse);
      } catch (StorageContainerException e) {
        // Record the failure first: the log and observer calls below must not mask it.
        setFailed(e);
        LOG.warn("Failed to read block {}: result={}",
            getBlockID().getContainerBlockID(), errorResponse.getResult(), e);
        final StreamingReadResponse r = getResponse();
        if (r != null) {
          r.getRequestObserver().onError(e);
        }
        releaseResources();
      }
    }

    @Override
    public void onError(Throwable throwable) {
      if (throwable instanceof StatusRuntimeException
          && ((StatusRuntimeException) throwable).getStatus().getCode() == CANCELLED) {
        // This is expected when the client cancels the stream, including a failed stream it tears down.
        if (!isFailed()) {
          setCompleted();
        }
      } else {
        setFailed(throwable);
      }
      releaseResources();
    }

    @Override
    public void onCompleted() {
      setCompleted();
      releaseResources();
    }

    StreamingReadResponse getResponse() {
      return response.get();
    }

    private boolean setFailed(Throwable throwable) {
      final boolean completed = future.completeExceptionally(throwable);
      if (!completed) {
        LOG.warn("{}: Already completed, suppress ", this, throwable);
      }
      return completed;
    }

    private void setCompleted() {
      final boolean changed = future.complete(null);
      if (changed) {
        LOG.debug("{} setCompleted success", this);
      } else {
        try {
          future.get();
          LOG.debug("{} Failed to setCompleted: Already completed", this);
        } catch (InterruptedException e) {
          LOG.warn("{}: Interrupted setCompleted", this, e);
        } catch (ExecutionException e) {
          LOG.warn("{}: Failed to setCompleted: already completed exceptionally", this, e);
        }
      }

      releaseResources();
    }

    private void offerToQueue(ReadBlockResponseProto item) {
      if (LOG.isTraceEnabled()) {
        LOG.trace("{}: enqueue response offset {}, length {}, chunks {}",
            name, item.getOffset(), item.getData().size(), item.getChunkInfoListCount());
      }
      final boolean offered = responseQueue.offer(item);
      Preconditions.assertTrue(offered, () -> "Failed to offer " + item);
    }

    @Override
    public void setStreamingReadResponse(StreamingReadResponse streamingReadResponse) {
      final boolean set = response.compareAndSet(null, streamingReadResponse);
      Preconditions.assertTrue(set, () -> "Failed to set streamingReadResponse");
    }

    @Override
    public String toString() {
      return name;
    }
  }
}
