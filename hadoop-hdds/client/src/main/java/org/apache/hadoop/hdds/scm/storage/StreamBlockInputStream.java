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

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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

  private final boolean preadReuseEnabled;
  private final int maxIdlePreadReaders;
  private final long preadIdleTimeoutNanos;
  // Open positioned-read streams waiting for the next positioned read, most recently used first.
  private final ConcurrentLinkedDeque<IdlePreadReader> idlePreadReaders = new ConcurrentLinkedDeque<>();
  private final AtomicInteger idlePreadReaderCount = new AtomicInteger();
  private final AtomicBoolean idlePreadTrimScheduled = new AtomicBoolean();
  // Set by close() before it closes the idle readers, so that a positioned read ending later closes its reader.
  private volatile boolean closed;
  // Advanced by unbuffer() and refreshBlockInfo() before they close the idle readers, so that a positioned read that
  // started before closes its reader instead of keeping it.
  private final AtomicLong idlePreadGeneration = new AtomicLong();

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
    this.preadReuseEnabled = config.isStreamReadPreadReuseEnabled();
    this.maxIdlePreadReaders = config.getStreamReadPreadMaxIdleReaders();
    this.preadIdleTimeoutNanos = config.getStreamReadPreadIdleTimeout().toNanos();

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
    if (!dataAvailableToRead(1)) {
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
    checkOpen();
    int read = 0;
    while (targetBuf.hasRemaining()) {
      if (!dataAvailableToRead(targetBuf.remaining())) {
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
   * Positioned read served by a dedicated streaming read which never touches the
   * cursor, the pre-read buffer or the sequential reader.
   * With {@code ozone.client.stream.read.pread.reuse.enabled}, the stream of a positioned read that read everything
   * it asked for stays open for the next positioned read of this block; otherwise each positioned read opens a stream
   * and closes it at the end. A stream serves one positioned read at a time, so concurrent positioned reads use
   * different streams.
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
    boolean retriedIdleReader = false;
    while (true) {
      final long generation = idlePreadGeneration.get();
      final Pipeline pipeline = pipelineRef.get();
      // Acquired for every positioned read, also when an idle reader serves it, so the client cache sees the client
      // in use and does not evict it. This reference is released at the end; an idle reader holds its own.
      final XceiverClientGrpc client = acquireGrpcClientForReadData(factory, pipeline);
      // after an idle reader failed, retry on a new stream: the other idle readers may be just as stale
      final IdlePreadReader idle;
      try {
        idle = preadReuseEnabled && !retriedIdleReader ? leaseIdlePreadReader(pipeline, client) : null;
      } catch (IOException e) {
        factory.releaseClientForReadData(client, false);
        // Waiting for a stream permit timed out or was interrupted: retried like the same failure in initStreamRead.
        handlePreadException(e, null, blockOffset, callRetries++);
        continue;
      }
      final StreamingReader reader = idle != null ? idle.reader : new StreamingReader(client);
      boolean reuse = false;
      try {
        if (idle == null) {
          // On failure initStreamRead releases its own permit, so the reader is closed only after it succeeds.
          client.initStreamRead(blockID, reader, failedStreamingDatanodes);
        }
        try {
          final int read = preadOnce(client, reader, pipeline, blockOffset, length, dst);
          // The datanode has sent every response for the request, so nothing more arrives on the stream for it.
          reuse = preadReuseEnabled && read == length && reader.isReusable();
          return read;
        } finally {
          if (!reuse) {
            closeStream(reader);
          }
        }
      } catch (IOException e) {
        dst.position(startPosition);
        if (idle != null && !retriedIdleReader && mayBeStaleStream(e)) {
          // The stream may have broken while it was idle, which says nothing about the datanode: retry once on a
          // new stream before the failure counts. The other idle readers share the channel, so drop them too.
          retriedIdleReader = true;
          closeIdlePreadReaders();
          LOG.debug("{}: retry positioned read at {} on a new stream after {} failed", name, blockOffset, reader, e);
          continue;
        }
        handlePreadException(e, reader, blockOffset, callRetries++);
      } finally {
        if (reuse && idle == null) {
          // this read's client reference becomes the new idle reader's
          returnIdlePreadReader(new IdlePreadReader(reader, client, factory, pipeline), generation);
        } else {
          if (reuse) {
            returnIdlePreadReader(idle, generation);
          } else if (idle != null) {
            // the stream is closed already; release the idle reader's own client reference
            factory.releaseClientForReadData(idle.client, false);
          }
          factory.releaseClientForReadData(client, false);
        }
      }
    }
  }

  /**
   * Whether the failure of a positioned read on an idle reader may come from the stream having broken while it was
   * idle. A broken stream fails fast. A timeout means the datanode did not answer on a live stream, and an interrupt
   * comes from the caller, so neither is retried on a new stream: they count as usual.
   */
  private static boolean mayBeStaleStream(IOException e) {
    return !(ConnectionFailureUtils.unwrapCause(e) instanceof TimeoutIOException)
        && !Thread.currentThread().isInterrupted();
  }

  /**
   * Takes an idle reader that can serve a positioned read on {@code pipeline} with {@code client}, closing the ones
   * that cannot, and takes a stream permit back for it. A reader of another client, for example one that the client
   * cache evicted, is closed.
   *
   * @return the reader, or null if there is none
   */
  private IdlePreadReader leaseIdlePreadReader(Pipeline pipeline, XceiverClientGrpc client) throws IOException {
    for (IdlePreadReader idle = idlePreadReaders.poll(); idle != null; idle = idlePreadReaders.poll()) {
      idlePreadReaderCount.decrementAndGet();
      if (idle.generation == idlePreadGeneration.get() && idle.pipeline == pipeline && idle.client == client
          && idle.reader.isReusable()
          && !failedStreamingDatanodes.contains(idle.reader.getResponse().getDatanodeDetails().getID())) {
        try {
          idle.reader.resumePermit();
        } catch (IOException e) {
          closeIdlePreadReader(idle);
          throw e;
        }
        return idle;
      }
      closeIdlePreadReader(idle);
    }
    return null;
  }

  /**
   * Keeps the reader of a successful positioned read open for the next one, or closes it if it cannot be kept.
   *
   * @param generation {@link #idlePreadGeneration} when the positioned read started
   */
  private void returnIdlePreadReader(IdlePreadReader idle, long generation) {
    // An idle reader must not hold one of the client's stream permits, which bound the streams in use.
    idle.reader.releasePermitWhileIdle();
    if (closed || generation != idlePreadGeneration.get() || !reserveIdlePreadReaderSlot()) {
      closeIdlePreadReader(idle);
      return;
    }
    idle.idleSinceNanos = System.nanoTime();
    idle.generation = generation;
    idlePreadReaders.push(idle);
    if (closed || generation != idlePreadGeneration.get()) {
      // close(), unbuffer() or refreshBlockInfo() may have closed the idle readers before this one was added.
      closeIdlePreadReaders();
    } else {
      scheduleIdlePreadTrim(preadIdleTimeoutNanos);
    }
  }

  private boolean reserveIdlePreadReaderSlot() {
    while (true) {
      final int count = idlePreadReaderCount.get();
      if (count >= maxIdlePreadReaders) {
        return false;
      }
      if (idlePreadReaderCount.compareAndSet(count, count + 1)) {
        return true;
      }
    }
  }

  private void scheduleIdlePreadTrim(long delayNanos) {
    if (idlePreadTrimScheduled.compareAndSet(false, true)) {
      IdlePreadReaderTrimmer.EXECUTOR.schedule(this::trimIdlePreadReaders, delayNanos, TimeUnit.NANOSECONDS);
    }
  }

  /** Closes the readers idle for longer than the idle timeout. */
  private void trimIdlePreadReaders() {
    idlePreadTrimScheduled.set(false);
    final long now = System.nanoTime();
    // the least recently used readers are at the tail
    for (IdlePreadReader oldest = idlePreadReaders.pollLast(); oldest != null; oldest = idlePreadReaders.pollLast()) {
      final long idleNanos = now - oldest.idleSinceNanos;
      if (idleNanos < preadIdleTimeoutNanos) {
        idlePreadReaders.offerLast(oldest);
        if (closed || oldest.generation != idlePreadGeneration.get()) {
          // close(), unbuffer() or refreshBlockInfo() may have closed the idle readers while this one was taken out.
          closeIdlePreadReaders();
        } else {
          scheduleIdlePreadTrim(preadIdleTimeoutNanos - idleNanos);
        }
        return;
      }
      idlePreadReaderCount.decrementAndGet();
      closeIdlePreadReader(oldest);
    }
  }

  private void closeIdlePreadReaders() {
    for (IdlePreadReader idle = idlePreadReaders.poll(); idle != null; idle = idlePreadReaders.poll()) {
      idlePreadReaderCount.decrementAndGet();
      closeIdlePreadReader(idle);
    }
  }

  /**
   * Closes an idle reader and releases its client. Never throws: it runs from close(), unbuffer(), the trimmer, the
   * error path of a read and the end of a successful read, none of which must fail because of an idle reader.
   */
  private void closeIdlePreadReader(IdlePreadReader idle) {
    try {
      closeStream(idle.reader);
      idle.factory.releaseClientForReadData(idle.client, false);
    } catch (RuntimeException e) {
      LOG.warn("{}: failed to close idle positioned-read reader {}", name, idle.reader, e);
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

  private synchronized boolean dataAvailableToRead(int length) throws IOException {
    updateBlockLength();
    if (position >= blockLength) {
      return false;
    }

    while (true) {
      try {
        initialize();
        if (!hasRemaining(readBuffer)) {
          readBuffer = streamingReader.read(length);
        }
        retries = 0;
        return hasRemaining(readBuffer);
      } catch (IOException ex) {
        handleExceptions(ex);
      }
    }
  }

  private synchronized void advancePosition(long delta) {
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
    readBuffer = reuseReadBuffer(readBuffer, pos);
    position = pos;
    if (readBuffer == null) {
      // Only rewind the request high-watermark when the buffered (already requested/served) data cannot be reused;
      // otherwise we would re-request data that is still buffered.
      requestedLength = pos;
      preReadSize = 0;
    }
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
    idlePreadGeneration.incrementAndGet();
    closeIdlePreadReaders();
  }

  private synchronized void closeReader(String reason) {
    readBuffer = null;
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
    reader.onCompleted();

    final StreamingReadResponse response = reader.getResponse();
    if (response != null) {
      final ClientCallStreamObserver<ContainerProtos.ContainerCommandRequestProto> requestObserver =
          response.getRequestObserver();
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
      try {
        acquireClient();
        blockLength = getBlockDataUsingGRPCClient(xceiverClient, pipelineRef.get(), tokenRef.get()).getSize();
        needUpdateBlockLength = false;
        retries = 0;
        LOG.debug("{}: Updated block length to {} for block {}", name, blockLength, blockID);
      } catch (IOException ioe) {
        handleExceptions(ioe);
      } finally {
        releaseClient();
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
    final IOException root = ConnectionFailureUtils.unwrapCause(cause);
    try {
      final boolean retriable = root instanceof StorageContainerException || isConnectivityIssue(root) ||
          root instanceof TimeoutIOException;
      if (!retriable || !shouldRetryRead(root, retryPolicy, retries++)) {
        throw cause;
      }
      recordFailedStreamingDatanode();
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

  private void recordFailedStreamingDatanode() {
    recordFailedStreamingDatanode(streamingReader);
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
    closed = true;
    closeIdlePreadReaders();
    releaseClient();
    xceiverClientFactory = null;
  }

  private void refreshBlockInfo(IOException cause) throws IOException {
    // The idle readers, and those of positioned reads in progress, belong to the old pipeline.
    idlePreadGeneration.incrementAndGet();
    closeIdlePreadReaders();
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

  private Object getName(StreamingReader reader) {
    return reader != null ? reader : name;
  }

  /**
   * An open positioned-read stream, with the client reference it holds, between two positioned reads.
   * It keeps that reference while idle, so the client, and the channel the stream runs on, stay open: the client
   * cache does not close a referenced client, even after evicting it. The idle timeout bounds how long.
   */
  private static final class IdlePreadReader {
    private final StreamingReader reader;
    private final XceiverClientGrpc client;
    private final XceiverClientFactory factory;
    private final Pipeline pipeline;
    // set before each push into the idle deque, which publishes them to the thread that takes it out
    private long idleSinceNanos;
    private long generation;

    IdlePreadReader(StreamingReader reader, XceiverClientGrpc client, XceiverClientFactory factory, Pipeline pipeline) {
      this.reader = reader;
      this.client = client;
      this.factory = factory;
      this.pipeline = pipeline;
    }
  }

  /** Closes the idle positioned-read streams of all block streams; a single daemon thread created on first use. */
  private static final class IdlePreadReaderTrimmer {
    private static final ScheduledExecutorService EXECUTOR = Executors.newSingleThreadScheduledExecutor(
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat("StreamBlockInputStream-idle-pread-trimmer").build());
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

    /** Whether the stream can serve another request: it is still open and no response is left unread. */
    boolean isReusable() {
      return !future.isDone() && responseQueue.isEmpty();
    }

    /** Gives the stream permit back while this open reader waits for its next request, see {@link #resumePermit}. */
    void releasePermitWhileIdle() {
      releaseResources();
    }

    /** Takes a stream permit again before this reader sends another request. */
    void resumePermit() throws IOException {
      client.resumeStreamRead(blockID);
      // Only after the permit is taken: a release in between, e.g. when the stream fails, must not release it.
      semaphoreReleased.set(false);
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
        ByteBuffer data = readBlock.getData().asReadOnlyByteBuffer();
        if (verifyChecksum) {
          Checksum.validateChecksums(data, readBlock.getOffset(), 0, readBlock.getChunkInfoListList());
        }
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
        // This is expected when the client cancels the stream.
        setCompleted();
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
