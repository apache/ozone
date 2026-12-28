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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.GetBlockRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.GetBlockResponseProto;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientShortCircuit;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.security.exception.SCMSecurityException;
import org.apache.hadoop.hdds.security.token.OzoneBlockTokenIdentifier;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.security.token.Token;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An {@link InputStream} called from KeyInputStream to read a block from the
 * container.
 * This class encapsulates all state management for iterating
 * through the sequence of chunks through {@link ChunkInputStream}.
 */
public class BlockInputStream extends BlockExtendedInputStream {

  public static final Logger LOG = LoggerFactory.getLogger(BlockInputStream.class);

  private final BlockID blockID;
  private long length;
  private final BlockLocationInfo blockInfo;
  private final AtomicReference<Pipeline> pipelineRef =
      new AtomicReference<>();
  private final AtomicReference<Token<OzoneBlockTokenIdentifier>> tokenRef =
      new AtomicReference<>();
  private final boolean verifyChecksum;
  private XceiverClientFactory xceiverClientFactory;
  private XceiverClientSpi xceiverClientGrpc;
  private XceiverClientShortCircuit xceiverClientShortCircuit;
  private final AtomicBoolean fallbackToGrpc = new AtomicBoolean(false);
  private volatile FileInputStream blockFileInputStream;
  // Set when blockFileInputStream is owned by the short-circuit block cache instead of this stream.
  private ShortCircuitStreamCache.Replica cachedReplica;
  // Only a complete chunk list can serve sequential reads. A positioned read may have loaded just a range.
  private volatile boolean initialized = false;
  // TODO: do we need to change retrypolicy based on exception.
  private final RetryPolicy retryPolicy;

  private int retries;

  // List of ChunkInputStreams, one for each chunk in the block
  private List<ChunkInputStream> chunkStreams;

  // chunkOffsets[i] stores the index of the first data byte in
  // chunkStream i w.r.t the block data.
  // Let’s say we have chunk size as 40 bytes. And let's say the parent
  // block stores data from index 200 and has length 400.
  // The first 40 bytes of this block will be stored in chunk[0], next 40 in
  // chunk[1] and so on. But since the chunkOffsets are w.r.t the block only
  // and not the key, the values in chunkOffsets will be [0, 40, 80,....].
  private long[] chunkOffsets = null;
  private long chunkEnd;

  // Index of the chunkStream corresponding to the current position of the
  // BlockInputStream i.e offset of the data to be read next from this block
  private int chunkIndex;

  // Position of the BlockInputStream is maintained by this variable till
  // the stream is initialized. This position is w.r.t to the block only and
  // not the key.
  // For the above example, if we seek to position 240 before the stream is
  // initialized, then value of blockPosition will be set to 40.
  // Once, the stream is initialized, the position of the stream
  // will be determined by the current chunkStream and its position.
  private long blockPosition = 0;

  // Tracks the chunkIndex corresponding to the last blockPosition so that it
  // can be reset if a new position is seeked.
  private int chunkIndexOfPrevPosition;

  private final Function<BlockID, BlockLocationInfo> refreshFunction;

  private BlockData blockData;

  public BlockInputStream(
      BlockLocationInfo blockInfo,
      Pipeline pipeline,
      Token<OzoneBlockTokenIdentifier> token,
      XceiverClientFactory xceiverClientFactory,
      Function<BlockID, BlockLocationInfo> refreshFunction,
      OzoneClientConfig config) throws IOException {
    this.blockInfo = blockInfo;
    this.blockID = blockInfo.getBlockID();
    this.length = blockInfo.getLength();
    pipelineRef.set(setPipeline(pipeline));
    tokenRef.set(token);
    this.verifyChecksum = config.isChecksumVerify();
    this.xceiverClientFactory = xceiverClientFactory;
    this.refreshFunction = refreshFunction;
    this.retryPolicy = getReadRetryPolicy(config);
  }

  /**
   * Initialize the BlockInputStream. Get the BlockData (list of chunks) from
   * the Container and create the ChunkInputStreams for each Chunk in the Block.
   */
  public synchronized void initialize() throws IOException {
    initialize(0, 0);
  }

  private void initialize(long offset, long readLength) throws IOException {
    // Pre-check that the stream has not been intialized already
    if (initialized) {
      return;
    }
    // A closed stream has no client to get the block with.
    checkOpen();

    List<ChunkInfo> chunks = null;
    IOException catchEx = null;
    do {
      try {
        blockData = getBlockData(offset, readLength);
        chunks = blockData.getChunksList();
        if (blockInfo.isUnderConstruction()) {
          // use the block length from DN if block is under construction.
          length = blockData.getSize();
          LOG.debug("Updated block length to {} for block {}", length, blockID);
        }
        break;
        // If we get a StorageContainerException or an IOException due to
        // datanodes are not reachable, refresh to get the latest pipeline
        // info and retry.
        // Otherwise, just retry according to the retry policy.
      } catch (SCMSecurityException ex) {
        throw ex;
      } catch (StorageContainerException ex) {
        refreshBlockInfo(ex);
        catchEx = ex;
      } catch (IOException ex) {
        LOG.debug("Retry to get chunk info fail", ex);
        if (isConnectivityIssue(ex)) {
          refreshBlockInfo(ex);
        }
        catchEx = ex;
      }
    } while (shouldRetryRead(catchEx, retryPolicy, ++retries));

    if (chunks == null) {
      throw catchEx;
    } else {
      // Reset retry count if we get chunks successfully.
      retries = 0;
    }

    if (!chunks.isEmpty()) {
      // For each chunk in the block, create a ChunkInputStream and compute
      // its chunkOffset
      this.chunkOffsets = new long[chunks.size()];
      chunkEnd = readLength > 0 ? chunks.get(0).getOffset() : 0;

      this.chunkStreams = new ArrayList<>(chunks.size());
      for (int i = 0; i < chunks.size(); i++) {
        addStream(chunks.get(i));
        chunkOffsets[i] = chunkEnd;
        chunkEnd += chunks.get(i).getLen();
      }

      // Older datanodes ignore the range and return all chunks. Reuse such a response for every read.
      if (readLength > 0 && (chunkOffsets[0] != 0 || chunkEnd < length)) {
        return;
      }
      initialized = true;
      this.chunkIndex = 0;

      if (blockPosition > 0) {
        // Stream was seeked to blockPosition before initialization. Seek to the
        // blockPosition now.
        seek(blockPosition);
      }
    }
  }

  /**
   * Use the block length from the datanode if the block is under construction,
   * since the length from OM may be stale (e.g. the last block of an hsync-ed file).
   */
  public synchronized void updateBlockLength() throws IOException {
    if (blockInfo.isUnderConstruction()) {
      initialize();
    }
  }

  private synchronized void refreshBlockInfo(IOException cause) throws IOException {
    refreshBlockInfo(cause, blockID, pipelineRef, tokenRef, refreshFunction);
  }

  /**
   * Send RPC call to get the block info from the container.
   * @return BlockData.
   */
  protected BlockData getBlockData(long offset, long readLength) throws IOException {
    releaseCachedReplica();
    final ShortCircuitStreamCache cache = getShortCircuitStreamCache();
    if (cache != null) {
      final ShortCircuitStreamCache.Replica replica = cache.acquire(blockID, length);
      if (replica != null) {
        cachedReplica = replica;
        blockFileInputStream = replica.getStream();
        return replica.getBlockData();
      }
    }
    acquireClient();
    try {
      final BlockData data = getBlockDataUsingClient(offset, readLength);
      if (cache != null && blockFileInputStream != null && data.getSize() >= length) {
        cachedReplica = cache.put(blockID, data, blockFileInputStream);
      }
      return data;
    } finally {
      releaseClient();
    }
  }

  /** @return the short-circuit stream cache if this block may be served from or added to it, otherwise null. */
  private ShortCircuitStreamCache getShortCircuitStreamCache() {
    if (xceiverClientFactory == null || fallbackToGrpc.get() || blockInfo == null || blockInfo.isUnderConstruction()) {
      return null;
    }
    return xceiverClientFactory.getShortCircuitStreamCache();
  }

  private synchronized void invalidateCachedReplica(ChunkInputStream failed) {
    if (cachedReplica != null && xceiverClientFactory != null && chunkStreams.contains(failed)) {
      xceiverClientFactory.getShortCircuitStreamCache().invalidate(cachedReplica);
    }
  }

  private synchronized void releaseCachedReplica() {
    if (cachedReplica != null) {
      xceiverClientFactory.getShortCircuitStreamCache().release(cachedReplica);
      cachedReplica = null;
      blockFileInputStream = null;
    }
  }

  /**
   * Send RPC call to get the block info from the container.
   * @return BlockData.
   */
  protected BlockData getBlockDataUsingClient(long offset, long readLength) throws IOException {
    if (xceiverClientShortCircuit != null) {
      try {
        return getBlockDataUsingSCClient();
      } catch (IOException e) {
        if (e instanceof StorageContainerException) {
          // getBlock may return exceptions like
          // "StorageContainerException: Unable to find the block with bcsID 3275. Container 1 bcsId is 3261."
          // when local datanode is not the leader of pipeline and hasn't finished the putBlock execution
          // with the expected bcsID
          if (LOG.isDebugEnabled()) {
            LOG.debug("Failed to get blockData using short-circuit client", e);
          }
        } else {
          LOG.warn("Failed to get blockData using short-circuit client", e);
        }
        // acquire client again if xceiverClientGrpc is not acquired.
        acquireClient();
      }
    }
    return getBlockDataUsingGRPCClient(xceiverClientGrpc, pipelineRef.get(), tokenRef.get(), offset, readLength);
  }

  @VisibleForTesting
  protected BlockData getBlockDataUsingSCClient() throws IOException {
    final Pipeline pipeline = pipelineRef.get();

    if (LOG.isDebugEnabled()) {
      LOG.debug("Initializing BlockInputStream for get key to access {}",
          blockID.getContainerID());
    }

    int replicaIndex = pipeline.getReplicaIndex(xceiverClientShortCircuit.getDn());
    final GetBlockRequestProto.Builder getBlockRequest = GetBlockRequestProto.newBuilder()
        .setBlockID(blockID.getDatanodeBlockIDProtobufBuilder(replicaIndex))
        .setRequestShortCircuitAccess(true);
    ContainerProtos.ContainerCommandRequestProto.Builder builder =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.GetBlock)
            .setContainerID(blockID.getContainerID())
            .setGetBlock(getBlockRequest)
            .setClientId(xceiverClientShortCircuit.getClientId())
            .setCallId(xceiverClientShortCircuit.getCallId());
    if (tokenRef.get() != null) {
      builder.setEncodedToken(tokenRef.get().encodeToUrlString());
    }
    GetBlockResponseProto response = ContainerProtocolCalls.getBlock(xceiverClientShortCircuit,
        VALIDATORS, builder, xceiverClientShortCircuit.getDn());

    blockFileInputStream = xceiverClientShortCircuit.getFileInputStream(builder.getCallId(), blockID.getLocalID());
    if (blockFileInputStream == null) {
      throw new IOException("Failed to get file InputStream for block " + blockID);
    } else {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Get the FileInputStream of block {}", blockID);
      }
    }
    return response.getBlockData();
  }

  private void acquireClient() throws IOException {
    final Pipeline pipeline = pipelineRef.get();
    // xceiverClientGrpc not-null indicates there is fall back to GRPC reads
    if (xceiverClientFactory != null && xceiverClientFactory.isShortCircuitReady() && !fallbackToGrpc.get()
        && xceiverClientShortCircuit == null) {
      try {
        XceiverClientSpi newClient = xceiverClientFactory.acquireClientForReadData(pipeline, true);
        if (newClient instanceof XceiverClientShortCircuit) {
          xceiverClientShortCircuit = (XceiverClientShortCircuit) newClient;
          if (LOG.isDebugEnabled()) {
            LOG.debug("acquired short-circuit client {} for block {}", xceiverClientShortCircuit.toString(), blockID);
          }
        } else {
          xceiverClientGrpc = newClient;
          fallbackToGrpc.set(true);
        }
        return;
      } catch (Exception e) {
        LOG.warn("Failed to acquire {} client for pipeline {}, block {}. Fallback to Grpc client.",
            DomainSocketFactory.FEATURE, pipeline, blockID, e);
        fallbackToGrpc.set(true);
      }
    }

    // fall back to acquire GRPC client
    if (xceiverClientFactory != null && xceiverClientGrpc == null) {
      try {
        xceiverClientGrpc = xceiverClientFactory.acquireClientForReadData(pipeline);
      } catch (IOException ioe) {
        LOG.warn("Failed to acquire client for pipeline {}, block {}", pipeline, blockID);
        throw ioe;
      }
    }
  }

  /**
   * Append another ChunkInputStream to the end of the list. Note that the
   * ChunkInputStream is only created here. The chunk will be read from the
   * Datanode only when a read operation is performed on for that chunk.
   */
  protected synchronized void addStream(ChunkInfo chunkInfo) {
    chunkStreams.add(createChunkInputStream(chunkInfo));
  }

  protected ChunkInputStream createChunkInputStream(ChunkInfo chunkInfo) {
    if (blockFileInputStream != null) {
      // a non-empty blockFileInputStream means we have a direct local block replica to read from
      return new LocalChunkInputStream(chunkInfo, blockID, xceiverClientFactory, pipelineRef::get,
          verifyChecksum, tokenRef::get, xceiverClientShortCircuit, blockFileInputStream.getChannel());
    } else {
      return new ChunkInputStream(chunkInfo, blockID,
          xceiverClientFactory, pipelineRef::get, verifyChecksum, tokenRef::get);
    }
  }

  @Override
  protected synchronized int readWithStrategy(ByteReaderStrategy strategy)
      throws IOException {
    Preconditions.checkArgument(strategy != null);
    if (!initialized) {
      initialize();
    }

    checkOpen();
    int totalReadLen = 0;
    int len = strategy.getTargetLength();
    while (len > 0) {
      // if we are at the last chunk and have read the entire chunk, return
      if (chunkStreams.isEmpty() ||
          (chunkStreams.size() - 1 <= chunkIndex &&
              chunkStreams.get(chunkIndex)
                  .getRemaining() == 0)) {
        return totalReadLen == 0 ? EOF : totalReadLen;
      }

      // Get the current chunkStream and read data from it
      ChunkInputStream current = chunkStreams.get(chunkIndex);
      int readLength = Math.min(len, (int)current.getRemaining());
      int numBytesRead;
      try {
        numBytesRead = strategy.readFromBlock(current, readLength);
        retries = 0;
        // If we get a StorageContainerException or an IOException due to
        // datanodes are not reachable, refresh to get the latest pipeline
        // info and retry.
        // Otherwise, just retry according to the retry policy.
      } catch (SCMSecurityException ex) {
        throw ex;
      } catch (StorageContainerException e) {
        invalidateCachedReplica(current);
        if (shouldRetryRead(e, retryPolicy, ++retries)) {
          handleReadError(e);
          continue;
        } else {
          throw e;
        }
      } catch (IOException ex) {
        invalidateCachedReplica(current);
        checkInterrupted(ex);
        if (shouldRetryRead(ex, retryPolicy, ++retries)) {
          if (isNonInterruptedChannelClose(ex) && cachedReplica != null) {
            resetAllShortCircuitStream();
          } else if (isConnectivityIssue(ex)) {
            handleReadError(ex);
          } else {
            current.releaseClient();
          }
          continue;
        } else {
          throw ex;
        }
      }

      if (numBytesRead != readLength) {
        // This implies that there is either data loss or corruption in the
        // chunk entries. Even EOF in the current stream would be covered in
        // this case.
        throw new IOException(String.format(
            "Inconsistent read for chunkName=%s length=%d readLength= %d " +
                "numBytesRead=%d", current.getChunkName(), current.getLength(),
            readLength, numBytesRead));
      }
      totalReadLen += numBytesRead;
      len -= numBytesRead;
      if (current.getRemaining() <= 0 &&
          ((chunkIndex + 1) < chunkStreams.size())) {
        chunkIndex += 1;
      }
    }
    return totalReadLen;
  }

  /** Load metadata once for a positioned read, including one split into several cells of an EC internal block. */
  public synchronized void preparePositionedRead(long offset, long size) throws IOException {
    checkOpen();
    if (initialized) {
      return;
    }
    if (blockInfo.isUnderConstruction()) {
      initialize();
    } else if (offset < length) {
      long readLength = Math.min(size, length - offset);
      if (chunkStreams == null) {
        initialize(offset, readLength);
      } else if (offset < chunkOffsets[0] || offset + readLength > chunkEnd) {
        // Fetch the full list on the first miss so repeated random reads need at most two GetBlock calls.
        initialize();
      }
    }
  }

  /**
   * Stateless positioned read across this block's chunks. Fills up to
   * {@code dst.remaining()} bytes starting from {@code blockRelativePosition}
   * without mutating this stream's cursor ({@code chunkIndex},
   * {@code blockPosition}) or the sequential chunk streams' buffered state.
   * Reuses each chunk's range reader, whose buffers and client references belong to the request.
   *
   * @return bytes copied into {@code dst}, or {@link #EOF} at EOF
   */
  @Override
  public int readPositioned(long blockRelativePosition, ByteBuffer dst) throws IOException {
    if (!dst.hasRemaining()) {
      return 0;
    }
    if (blockRelativePosition < 0) {
      return EOF;
    }

    final long[] offsets;
    final List<ChunkInputStream> streams;
    final long blockLength;
    synchronized (this) {
      preparePositionedRead(blockRelativePosition, dst.remaining());
      if (chunkOffsets == null || blockRelativePosition >= length) {
        return EOF;
      }

      offsets = chunkOffsets;
      streams = chunkStreams;
      blockLength = length;
    }

    int index = MultipartInputStream.binarySearchOffsetIndex(offsets, blockRelativePosition);

    long pos = blockRelativePosition;
    int totalReadLen = 0;
    while (dst.hasRemaining() && pos < blockLength && index < streams.size()) {
      final ChunkInputStream chunk = streams.get(index);
      final long chunkOffset = pos - offsets[index];
      final long readLength = Math.min(Math.min(dst.remaining(), chunk.getLength() - chunkOffset), blockLength - pos);
      if (readLength > 0) {
        final int numBytesRead = readChunkAt(offsets[index], chunk, chunkOffset, (int) readLength, dst);
        totalReadLen += numBytesRead;
        pos += numBytesRead;
      }
      index++;
    }
    return totalReadLen == 0 ? EOF : totalReadLen;
  }

  /** Read a chunk range with a request-local retry counter and buffer position. */
  private int readChunkAt(long chunkStart, ChunkInputStream initial, long chunkOffset, int readLength, ByteBuffer dst)
      throws IOException {
    ChunkInputStream chunk = initial;
    int preadRetries = 0;
    while (true) {
      checkOpen();
      final ByteBuffer target = dst.duplicate();
      target.limit(target.position() + readLength);
      final int numBytesRead;
      try {
        numBytesRead = chunk.readPositioned(chunkOffset, target);
      } catch (SCMSecurityException ex) {
        throw ex;
      } catch (StorageContainerException ex) {
        invalidateCachedReplica(chunk);
        if (!shouldRetryRead(ex, retryPolicy, ++preadRetries)) {
          throw ex;
        }
        refreshBlockInfo(ex);
        continue;
      } catch (IOException ex) {
        invalidateCachedReplica(chunk);
        checkInterrupted(ex);
        if (!shouldRetryRead(ex, retryPolicy, ++preadRetries)) {
          throw ex;
        }
        if (isNonInterruptedChannelClose(ex)) {
          chunk = resetShortCircuitStream(chunkStart, chunk);
        } else if (isConnectivityIssue(ex)) {
          refreshBlockInfo(ex);
        }
        continue;
      }

      if (numBytesRead != readLength) {
        throw new IOException(String.format(
            "Inconsistent read for chunkName=%s length=%d readLength=%d numBytesRead=%d",
            chunk.getChunkName(), chunk.getLength(), readLength, numBytesRead));
      }
      dst.position(target.position());
      return numBytesRead;
    }
  }

  /**
   * Seeks the BlockInputStream to the specified position. If the stream is
   * not initialized, save the seeked position via blockPosition. Otherwise,
   * update the position in 2 steps:
   *    1. Updating the chunkIndex to the chunkStream corresponding to the
   *    seeked position.
   *    2. Seek the corresponding chunkStream to the adjusted position.
   *
   * Let’s say we have chunk size as 40 bytes. And let's say the parent block
   * stores data from index 200 and has length 400. If the key was seeked to
   * position 90, then this block will be seeked to position 90.
   * When seek(90) is called on this blockStream, then
   *    1. chunkIndex will be set to 2 (as indices 80 - 120 reside in chunk[2]).
   *    2. chunkStream[2] will be seeked to position 10
   *       (= 90 - chunkOffset[2] (= 80)).
   */
  @Override
  public synchronized void seek(long pos) throws IOException {
    if (!initialized) {
      // Stream has not been initialized yet. Save the position so that it
      // can be seeked when the stream is initialized.
      blockPosition = pos;
      return;
    }

    checkOpen();
    if (pos < 0 || pos > length) {
      if (pos == 0) {
        // It is possible for length and pos to be zero in which case
        // seek should return instead of throwing exception
        return;
      }
      throw new EOFException(
          "EOF encountered at pos: " + pos + " for block: " + blockID);
    }

    if (chunkIndex >= chunkStreams.size()) {
      chunkIndex = Arrays.binarySearch(chunkOffsets, pos);
    } else if (pos < chunkOffsets[chunkIndex]) {
      chunkIndex =
          Arrays.binarySearch(chunkOffsets, 0, chunkIndex, pos);
    } else if (pos >= chunkOffsets[chunkIndex] + chunkStreams
        .get(chunkIndex).getLength()) {
      chunkIndex = Arrays.binarySearch(chunkOffsets,
          chunkIndex + 1, chunkStreams.size(), pos);
    }
    if (chunkIndex < 0) {
      // Binary search returns -insertionPoint - 1  if element is not present
      // in the array. insertionPoint is the point at which element would be
      // inserted in the sorted array. We need to adjust the chunkIndex
      // accordingly so that chunkIndex = insertionPoint - 1
      chunkIndex = -chunkIndex - 2;
    }

    // Reset the previous chunkStream's position
    chunkStreams.get(chunkIndexOfPrevPosition).resetPosition();

    // Reset all the chunkStreams above the chunkIndex. We do this to reset
    // any previous reads which might have updated the chunkPosition.
    for (int index =  chunkIndex + 1; index < chunkStreams.size(); index++) {
      chunkStreams.get(index).seek(0);
    }
    // seek to the proper offset in the ChunkInputStream
    chunkStreams.get(chunkIndex).seek(pos - chunkOffsets[chunkIndex]);
    chunkIndexOfPrevPosition = chunkIndex;
  }

  @Override
  public synchronized long getPos() {
    if (length == 0) {
      return 0;
    }

    if (!initialized) {
      // The stream is not initialized yet. Return the blockPosition
      return blockPosition;
    } else {
      return chunkOffsets[chunkIndex] + chunkStreams.get(chunkIndex).getPos();
    }
  }

  @Override
  public boolean seekToNewSource(long targetPos) throws IOException {
    return false;
  }

  @Override
  public synchronized void close() {
    releaseClient();
    releaseCachedReplica();
    xceiverClientFactory = null;

    final List<ChunkInputStream> inputStreams = this.chunkStreams;
    if (inputStreams != null) {
      for (ChunkInputStream is : inputStreams) {
        is.close();
      }
    }
    if (blockFileInputStream != null) {
      try {
        blockFileInputStream.close();
      } catch (IOException e) {
        LOG.error("Failed to close file InputStream for block " + blockID, e);
      }
    }
  }

  private void releaseClient() {
    if (xceiverClientFactory != null && xceiverClientGrpc != null) {
      xceiverClientFactory.releaseClientForReadData(xceiverClientGrpc, false);
      xceiverClientGrpc = null;
    }
    if (xceiverClientFactory != null && xceiverClientShortCircuit != null) {
      xceiverClientFactory.releaseClientForReadData(xceiverClientShortCircuit, false);
      xceiverClientShortCircuit = null;
    }
  }

  /**
   * Checks if the stream is open.  If not, throw an exception.
   *
   * @throws IOException if stream is closed
   */
  protected synchronized void checkOpen() throws IOException {
    if (xceiverClientFactory == null) {
      throw new IOException("BlockInputStream has been closed.");
    }
  }

  @Override
  public BlockID getBlockID() {
    return blockID;
  }

  @Override
  public long getLength() {
    return length;
  }

  public synchronized int getChunkIndex() {
    return chunkIndex;
  }

  @VisibleForTesting
  synchronized long getBlockPosition() {
    return blockPosition;
  }

  public FileInputStream getBlockFileInputStream() {
    return blockFileInputStream;
  }

  @Override
  public synchronized void unbuffer() {
    storePosition();
    releaseClient();

    final List<ChunkInputStream> inputStreams = this.chunkStreams;
    if (inputStreams != null) {
      for (ChunkInputStream is : inputStreams) {
        is.unbuffer();
      }
    }
  }

  private synchronized void storePosition() {
    blockPosition = getPos();
  }

  private synchronized void handleReadError(IOException cause) throws IOException {
    releaseClient();
    final List<ChunkInputStream> inputStreams = this.chunkStreams;
    if (inputStreams != null) {
      for (ChunkInputStream is : inputStreams) {
        is.releaseClient();
      }
    }

    refreshBlockInfo(cause);
  }

  public synchronized List<ChunkInputStream> getChunkStreams() {
    return chunkStreams;
  }

  public BlockData getStreamBlockData() {
    return blockData;
  }

  private synchronized void resetAllShortCircuitStream() throws IOException {
    // initialize() seeks back to blockPosition, so keep the sequential read position across the reset.
    storePosition();
    releaseCachedReplica();
    if (chunkStreams != null) {
      for (ChunkInputStream stream : chunkStreams) {
        stream.close();
      }
      chunkStreams = null;
    }
    initialized = false;
    initialize();
  }

  /**
   * Reset a closed channel only once. Another reader may have replaced a partial chunk list with the full one,
   * so locate the chunk by its offset in the block, even if its index has changed.
   */
  private synchronized ChunkInputStream resetShortCircuitStream(long chunkStart, ChunkInputStream failed)
      throws IOException {
    checkOpen();
    if (cachedReplica != null && chunkStreams.contains(failed)) {
      resetAllShortCircuitStream();
    }
    int index = Arrays.binarySearch(chunkOffsets, chunkStart);
    if (chunkStreams == null || index < 0) {
      throw new IOException("Missing chunk at offset " + chunkStart + " in block " + blockID);
    }
    return chunkStreams.get(index);
  }

  private void checkInterrupted(IOException e) throws IOException {
    if (Thread.currentThread().isInterrupted() &&
        (e instanceof ClosedByInterruptException ||
            e instanceof InterruptedIOException)) {
      LOG.debug("The reading thread has been interrupted.", e);
      throw e;
    }
  }

  private static boolean isNonInterruptedChannelClose(IOException ex) {
    return ex instanceof ClosedChannelException && !Thread.currentThread().isInterrupted();
  }
}
