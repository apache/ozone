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

import com.google.common.base.Preconditions;
import java.time.Duration;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configuration values for Ozone Client.
 */
@ConfigGroup(prefix = "ozone.client")
public class OzoneClientConfig {

  private static final Logger LOG = LoggerFactory.getLogger(OzoneClientConfig.class);
  public static final String OZONE_READ_SHORT_CIRCUIT = "ozone.client.read.short-circuit";
  public static final boolean OZONE_READ_SHORT_CIRCUIT_DEFAULT = false;
  public static final String OZONE_DOMAIN_SOCKET_PATH = "ozone.domain.socket.path";
  public static final String SHORT_CIRCUIT_PREFIX = OZONE_READ_SHORT_CIRCUIT + ".";
  public static final short DATA_TRANSFER_VERSION = 28;
  public static final byte DATA_TRANSFER_MAGIC_CODE = 99;

  @Config(key = "ozone.client.read.short-circuit",
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      description = "Whether read short-circuit is enabled or not",
      tags = { ConfigTag.CLIENT, ConfigTag.DATANODE })
  private boolean shortCircuitEnabled = OZONE_READ_SHORT_CIRCUIT_DEFAULT;

  @Config(key = SHORT_CIRCUIT_PREFIX + "buffer.size",
      defaultValue = "128KB",
      type = ConfigType.SIZE,
      description = "Buffer size of reader/writer.",
      tags = { ConfigTag.CLIENT, ConfigTag.DATANODE })
  private int shortCircuitBufferSize = 128 * 1024;

  @Config(key = SHORT_CIRCUIT_PREFIX + "disable.interval",
      defaultValue = "600",
      type = ConfigType.LONG,
      description = "If some unknown IO error happens on Domain socket read, short circuit read will be disabled " +
          "temporarily for this period of time(seconds).",
      tags = { ConfigTag.CLIENT })
  private long shortCircuitReadDisableInterval = 60 * 10;

  @Config(key = SHORT_CIRCUIT_PREFIX + "streams.cache.size",
      defaultValue = "256",
      type = ConfigType.INT,
      description = "Maximum number of local block replicas (block metadata and open file descriptor) cached by " +
          "a client for short-circuit read, so that reopening a cached block does not send GetBlock to the " +
          "datanode again. Set to 0 will disable the stream cache. Only used when short-circuit read is enabled.",
      tags = { ConfigTag.CLIENT })
  private int shortCircuitBlockCacheSize = 256;

  @Config(key = SHORT_CIRCUIT_PREFIX + "streams.cache.expiry",
      defaultValue = "5m",
      type = ConfigType.TIME,
      description = "Time after it has been cached when a local block replica is removed from the short-circuit " +
          "block cache. Set to 0 will disable the stream cache. Only used when short-circuit read is enabled.",
      tags = { ConfigTag.CLIENT })
  private Duration shortCircuitBlockCacheExpiry = Duration.ofMinutes(5);
  
  @Config(key = "ozone.client.stream.buffer.flush.size",
      defaultValue = "16MB",
      type = ConfigType.SIZE,
      description = "Size which determines at what buffer position a partial "
          + "flush will be initiated during write. It should be a multiple of"
          + " ozone.client.stream.buffer.size",
      tags = ConfigTag.CLIENT)
  private long streamBufferFlushSize = 16 * 1024 * 1024;

  @Config(key = "ozone.client.stream.buffer.size",
      defaultValue = "4MB",
      type = ConfigType.SIZE,
      description = "The size of chunks the client will send to the server",
      tags = ConfigTag.CLIENT)
  private int streamBufferSize = 4 * 1024 * 1024;

  @Config(key = "ozone.client.datastream.buffer.flush.size",
      defaultValue = "16MB",
      type = ConfigType.SIZE,
      description = "The boundary at which putBlock is executed",
      tags = ConfigTag.CLIENT)
  private long dataStreamBufferFlushSize = 16 * 1024 * 1024;

  @Config(key = "ozone.client.datastream.min.packet.size",
      defaultValue = "1MB",
      type = ConfigType.SIZE,
      description = "The maximum size of the ByteBuffer "
          + "(used via ratis streaming)",
      tags = ConfigTag.CLIENT)
  private int dataStreamMinPacketSize = 1024 * 1024;

  @Config(key = "ozone.client.datastream.window.size",
      defaultValue = "64MB",
      type = ConfigType.SIZE,
      description = "Maximum size of BufferList(used for retry) size per " +
          "BlockDataStreamOutput instance",
      tags = ConfigTag.CLIENT)
  private long streamWindowSize = 64 * 1024 * 1024;

  @Config(key = "ozone.client.datastream.pipeline.mode",
      defaultValue = "true",
      description = "Streaming write support both pipeline mode(datanode1->" +
          "datanode2->datanode3) and star mode(datanode1->datanode2, " +
          "datanode1->datanode3). By default we use pipeline mode.",
      tags = ConfigTag.CLIENT)
  private boolean datastreamPipelineMode = true;

  @Config(key = "ozone.client.datastream.sync.size",
      defaultValue = "0B",
      type = ConfigType.SIZE,
      description = "The minimum size of written data before forcing the datanodes " +
          "in the pipeline to flush the pending data to underlying storage." +
          " If set to zero or negative, the client will not force the datanodes to flush.",
      tags = ConfigTag.CLIENT)
  private int dataStreamSyncSize = 0;

  @Config(key = "ozone.client.stream.buffer.increment",
      defaultValue = "0B",
      type = ConfigType.SIZE,
      description = "Buffer (defined by ozone.client.stream.buffer.size) "
          + "will be incremented with this steps. If zero, the full buffer "
          + "will "
          + "be created at once. Setting it to a variable between 0 and "
          + "ozone.client.stream.buffer.size can reduce the memory usage for "
          + "very small keys, but has a performance overhead.",
      tags = ConfigTag.CLIENT)
  private int bufferIncrement = 0;

  @Config(key = "ozone.client.stream.buffer.flush.delay",
      defaultValue = "true",
      description = "Default true, when call flush() and determine whether "
          + "the data in the current buffer is greater than ozone.client"
          + ".stream.buffer.size, if greater than then send buffer to the "
          + "datanode. You can  turn this off by setting this configuration "
          + "to false.", tags = ConfigTag.CLIENT)
  private boolean streamBufferFlushDelay = true;

  @Config(key = "ozone.client.stream.buffer.max.size",
      defaultValue = "32MB",
      type = ConfigType.SIZE,
      description = "Size which determines at what buffer position write call"
          + " be blocked till acknowledgement of the first partial flush "
          + "happens by all servers.",
      tags = ConfigTag.CLIENT)
  private long streamBufferMaxSize = 32 * 1024 * 1024;

  @Config(key = "ozone.client.stream.readblock.enable",
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      description = "Allow ReadBlock to stream all the readChunk in one request.",
      tags = ConfigTag.CLIENT)
  private boolean streamReadBlock = false;

  @Config(key = "ozone.client.max.retries",
      defaultValue = "5",
      description = "Maximum number of retries by Ozone Client on "
          + "encountering exception while writing a key",
      tags = ConfigTag.CLIENT)
  private int maxRetryCount = 5;

  @Config(key = "ozone.client.retry.interval",
      defaultValue = "0",
      description =
          "Indicates the time duration a client will wait before retrying a "
              + "write key request on encountering an exception. By default "
              + "there is no wait",
      tags = ConfigTag.CLIENT)
  private int retryInterval = 0;

  @Config(key = "ozone.client.read.max.retries",
      defaultValue = "3",
      description = "Maximum number of retries by Ozone Client on "
          + "encountering connectivity exception when reading a key.",
      tags = ConfigTag.CLIENT)
  private int maxReadRetryCount = 3;

  @Config(key = "ozone.client.read.retry.interval",
      defaultValue = "1",
      description =
          "Indicates the time duration in seconds a client will wait "
              + "before retrying a read key request on encountering "
              + "a connectivity exception from Datanodes. "
              + "By default the interval is 1 second",
      tags = ConfigTag.CLIENT)
  private int readRetryInterval = 1;

  @Config(key = "ozone.client.checksum.type",
      defaultValue = "CRC32",
      description = "The checksum type [NONE/ CRC32/ CRC32C/ SHA256/ MD5] "
          + "determines which algorithm would be used to compute checksum for "
          + "chunk data. Default checksum type is CRC32.",
      tags = {ConfigTag.CLIENT, ConfigTag.CRYPTO_COMPLIANCE})
  private String checksumType = ChecksumType.CRC32.name();

  @Config(key = "ozone.client.bytes.per.checksum",
      defaultValue = "16KB",
      type = ConfigType.SIZE,
      description = "Checksum will be computed for every bytes per checksum "
          + "number of bytes and stored sequentially. The minimum value for "
          + "this config is 8KB.",
      tags = {ConfigTag.CLIENT, ConfigTag.CRYPTO_COMPLIANCE})
  private int bytesPerChecksum = 16 * 1024;

  @Config(key = "ozone.client.verify.checksum",
      defaultValue = "true",
      description = "Ozone client to verify checksum of the checksum "
          + "blocksize data.",
      tags = ConfigTag.CLIENT)
  private volatile boolean checksumVerify = true;

  @Config(key = "ozone.client.max.ec.stripe.write.retries",
      defaultValue = "10",
      description = "When EC stripe write failed, client will request to allocate new block group "
          + "and write the failed stripe into new block group. If the same stripe failure "
          + "continued in newly acquired block group also, then it will retry by requesting "
          + "to allocate new block group again. This configuration is used to limit these "
          + "number of retries. By default the number of retries are 10.",
      tags = ConfigTag.CLIENT)
  private int maxECStripeWriteRetries = 10;

  @Config(key = "ozone.client.ec.stripe.queue.size",
      defaultValue = "2",
      description = "The max number of EC stripes can be buffered in client " +
          " before flushing into datanodes.",
      tags = ConfigTag.CLIENT)
  private int ecStripeQueueSize = 2;

  @Config(key = "ozone.client.exclude.nodes.expiry.time",
      defaultValue = "600000",
      description = "Time after which an excluded node is reconsidered for" +
          " writes. If the value is zero, the node is excluded for the" +
          " life of the client",
      tags = ConfigTag.CLIENT)
  private long excludeNodesExpiryTime = 10 * 60 * 1000;

  @Config(key = "ozone.client.ec.reconstruct.stripe.read.pool.limit",
      defaultValue = "30",
      description = "Thread pool max size for parallel read" +
          " available ec chunks to reconstruct the whole stripe.",
      tags = ConfigTag.CLIENT)
  // For the largest recommended EC policy rs-10-4-1024k,
  // 10 chunks are required at least for stripe reconstruction,
  // so 1 core thread for each chunk and
  // 3 concurrent stripe read should be enough.
  private int ecReconstructStripeReadPoolLimit = 10 * 3;

  @Config(key = "ozone.client.ec.reconstruct.stripe.write.pool.limit",
      defaultValue = "30",
      description = "Thread pool max size for parallel write" +
          " available ec chunks to reconstruct the whole stripe.",
      tags = ConfigTag.CLIENT)
  private int ecReconstructStripeWritePoolLimit = 10 * 3;

  @Config(key = "ozone.client.ec.parallel.read.enabled",
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      description = "When enabled, a read of an EC block that spans more than one cell reads the cells of different" +
          " data indexes from their datanodes in parallel, instead of one cell at a time. Reads within a single" +
          " cell, and reads that need reconstruction, are not affected.",
      tags = ConfigTag.CLIENT)
  private boolean ecParallelReadEnabled = false;

  @Config(key = "ozone.client.ec.parallel.read.pool.limit",
      defaultValue = "30",
      description = "Thread pool max size for reading the cells of an EC block in parallel, when" +
          " ozone.client.ec.parallel.read.enabled is true. When the pool is saturated, the reading thread reads" +
          " the remaining cells itself.",
      tags = ConfigTag.CLIENT)
  // For the largest recommended EC policy rs-10-4-1024k, a read can span
  // 10 data indexes, so this allows 3 such reads in parallel.
  private int ecParallelReadPoolLimit = 10 * 3;

  @Config(key = "ozone.client.checksum.combine.mode",
      defaultValue = "COMPOSITE_CRC",
      description = "The combined checksum type [MD5MD5CRC / COMPOSITE_CRC] "
          + "determines which algorithm would be used to compute file checksum."
          + "COMPOSITE_CRC calculates the combined CRC of the whole file, "
          + "where the lower-level chunk/block checksums are combined into "
          + "file-level checksum."
          + "MD5MD5CRC calculates the MD5 of MD5 of checksums of individual "
          + "chunks."
          + "Default checksum type is COMPOSITE_CRC.",
      tags = ConfigTag.CLIENT)
  private String checksumCombineMode =
      ChecksumCombineMode.COMPOSITE_CRC.name();

  @Config(key = "ozone.client.fs.default.bucket.layout",
      defaultValue = "FILE_SYSTEM_OPTIMIZED",
      type = ConfigType.STRING,
      description =
          "Default bucket layout value used when buckets are created using OFS. "
          + "Supported values are LEGACY and FILE_SYSTEM_OPTIMIZED. "
          + "FILE_SYSTEM_OPTIMIZED: This layout allows the bucket to support atomic rename/delete operations and "
          + "also allows interoperability between S3 and FS APIs. Keys written via S3 API with a '/' delimiter "
          + "will create intermediate directories.",
      tags = ConfigTag.CLIENT)
  private String fsDefaultBucketLayout = "FILE_SYSTEM_OPTIMIZED";

  @Config(key = "ozone.client.hbase.enhancements.allowed",
      defaultValue = "false",
      description = "When set to false, client-side HBase enhancement-related Ozone (experimental) features " +
          "are disabled (not allowed to be enabled) regardless of whether those configs are set.\n" +
          "\n" +
          "Here is the list of configs and values overridden when this config is set to false:\n" +
          "1. ozone.fs.hsync.enabled = false\n" +
          "2. ozone.client.incremental.chunk.list = false\n" +
          "3. ozone.client.stream.putblock.piggybacking = false\n" +
          "4. ozone.client.key.write.concurrency = 1\n" +
          "\n" +
          "A warning message will be printed if any of the above configs are overridden by this.",
      tags = ConfigTag.CLIENT)
  private boolean hbaseEnhancementsAllowed = false;

  @Config(key = "ozone.client.incremental.chunk.list",
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      description = "Client PutBlock request can choose incremental chunk " +
          "list rather than full chunk list to optimize performance. " +
          "Critical to HBase. EC does not support this feature. " +
          "Can be enabled only when ozone.client.hbase.enhancements.allowed = true",
      tags = ConfigTag.CLIENT)
  private boolean incrementalChunkList = false;

  @Config(key = "ozone.client.stream.putblock.piggybacking",
          defaultValue = "false",
          type = ConfigType.BOOLEAN,
          description = "Allow PutBlock to be piggybacked in WriteChunk requests if the chunk is small. " +
              "Can be enabled only when ozone.client.hbase.enhancements.allowed = true",
          tags = ConfigTag.CLIENT)
  private boolean enablePutblockPiggybacking = false;

  static final String OZONE_CLIENT_DATASTREAM_PUTBLOCK_WITHOUT_RAFT_ENABLED
      = "ozone.client.datastream.putblock.without.raft.enabled";
  @Config(key = OZONE_CLIENT_DATASTREAM_PUTBLOCK_WITHOUT_RAFT_ENABLED,
      experimental = true,
      defaultValue = "false",
      type = ConfigType.BOOLEAN,
      description = "WARNING: This is an experimental feature; use at your own risk. " +
          "When enabled, the PutBlock of a Ratis data stream is committed through the data stream " +
          "instead of a separate WriteAsync PutBlock, so that it does not go through the Raft log: " +
          "StreamInitWithPutBlock is used so that datanodes commit PutBlock when the data stream closes, " +
          "and the PutBlock triggered by a flush in the middle of the stream is sent as a data stream command. " +
          "It takes effect only for pipelines whose datanodes all support committing PutBlock through the data " +
          "stream; otherwise PutBlock goes through the Raft log.",
      tags = ConfigTag.CLIENT)
  private boolean datastreamPutBlockWithoutRaftEnabled = false;

  @Config(key = "ozone.client.key.write.concurrency",
      defaultValue = "1",
      description = "Maximum concurrent writes allowed on each key. " +
          "Defaults to 1 which matches the behavior before HDDS-9844. " +
          "For unlimited write concurrency, set this to -1 or any negative integer value. " +
          "Any value other than 1 is effective only when ozone.client.hbase.enhancements.allowed = true",
      tags = ConfigTag.CLIENT)
  private int maxConcurrentWritePerKey = 1;

  @Config(key = "ozone.client.stream.read.pre-read-size",
      defaultValue = "131072,33554432",
      type = ConfigType.STRING,
      tags = {ConfigTag.CLIENT},
      description = "Size of the pre-read window for streaming reads, as min,max: the number of bytes requested from " +
          "the datanode ahead of the current read position. The window starts at min after open and after a seek. " +
          "It is refilled in bulk once the bytes requested ahead drop below half of its size, and each refill of a " +
          "sequential read doubles it until it reaches max. A single value sets both min and max, which keeps the " +
          "window at that size. Set to 0 to disable pre-read.")
  private String streamReadPreReadSize = "131072,33554432";
  private long streamReadMinPreReadSize = 128L << 10;
  private long streamReadMaxPreReadSize = 32L << 20;

  @Config(key = "ozone.client.stream.read.response-data-size",
      defaultValue = "1048576",
      type = ConfigType.INT,
      tags = {ConfigTag.CLIENT},
      description = "Amount of block data the datanode sends in each streaming read response. "
          + "A response must fit in the 32 MB gRPC message limit, and 1 MB of that is reserved for metadata "
          + "such as checksums, so the datanode caps this value at 31 MB.")
  private int streamReadResponseDataSize = 1 << 20;

  @Config(key = "ozone.client.stream.read.timeout",
      defaultValue = "10s",
      type = ConfigType.TIME,
      tags = {ConfigTag.CLIENT},
      description = "Timeout for receiving streaming read responses.")
  private Duration streamReadTimeout = Duration.ofSeconds(10);

  @Config(key = "ozone.client.stream.read.max-concurrent-streams",
      defaultValue = "-1",
      type = ConfigType.INT,
      tags = {ConfigTag.CLIENT},
      description = "Maximum number of concurrently open streaming read block streams per pipeline client. "
          + "Each open block input stream holds one slot until it is closed; opening a stream beyond the limit "
          + "waits up to ozone.client.stream.read.timeout for a slot; a wait that times out is retried under the "
          + "read retry policy (ozone.client.read.max.retries) before the read fails. A positioned read and every "
          + "block a key input stream has seeked into each hold a slot, so the limit must exceed the number of "
          + "block streams one reader keeps open at once. Each open stream can buffer up to "
          + "ozone.client.stream.read.pre-read-size bytes, so this limit also bounds client memory per pipeline. "
          + "Any non-positive value (the default) makes the limit follow "
          + "hdds.ratis.raft.client.async.outstanding-requests.max, preserving the capacity streaming reads "
          + "had when they were counted against the request limit. Streaming reads no longer consume permits "
          + "from hdds.ratis.raft.client.async.outstanding-requests.max; that limit now applies to unary "
          + "requests only.")
  private int streamReadMaxConcurrentStreams = -1;

  @Config(key = "ozone.client.stream.read.pread.reuse.enabled",
      defaultValue = "true",
      type = ConfigType.BOOLEAN,
      tags = {ConfigTag.CLIENT},
      description = "Reuse the streams of positioned streaming reads: after a positioned read, its stream to the "
          + "datanode stays open for the next positioned read of the same block, instead of a new stream being opened "
          + "for every positioned read. Only applies when ozone.client.stream.readblock.enable is true.")
  private boolean streamReadPreadReuseEnabled = true;

  @Config(key = "ozone.client.stream.read.pread.max-idle-readers",
      defaultValue = "2",
      type = ConfigType.INT,
      tags = {ConfigTag.CLIENT},
      description = "The most idle positioned-read streams kept open per block, when "
          + "ozone.client.stream.read.pread.reuse.enabled is true.")
  private int streamReadPreadMaxIdleReaders = 2;

  @Config(key = "ozone.client.stream.read.pread.idle-timeout",
      defaultValue = "1s",
      type = ConfigType.TIME,
      tags = {ConfigTag.CLIENT},
      description = "How long an idle positioned-read stream is kept open for reuse, when "
          + "ozone.client.stream.read.pread.reuse.enabled is true.")
  private Duration streamReadPreadIdleTimeout = Duration.ofSeconds(1);

  @Config(key = "ozone.client.netty.warmup.enabled",
      defaultValue = "true",
      type = ConfigType.BOOLEAN,
      tags = {ConfigTag.CLIENT},
      description = "When the client is created, initialize Netty, and netty-tcnative (BoringSSL) if gRPC TLS is " +
          "enabled, on a background thread, so the first datanode connection does not wait for them. This takes " +
          "about 0.1 s in a new JVM, so it matters for short-lived clients such as YARN containers and CLI " +
          "commands. It needs a spare CPU core to help.")
  private boolean nettyWarmUpEnabled = true;

  @Config(key = "ozone.client.metrics.mode",
      defaultValue = "AUTO",
      type = ConfigType.STRING,
      tags = {ConfigTag.CLIENT},
      description = "When the client starts the Hadoop metrics system for its metrics. " +
          "ALWAYS: when the first datanode client is created (the behavior before HDDS-17351). " +
          "AUTO: only if a metrics sink is configured for the xceiverclientmetrics prefix in " +
          "hadoop-metrics2-xceiverclientmetrics.properties or hadoop-metrics2.properties. " +
          "NEVER: never. In all modes the client metrics are registered, so a process that starts the metrics " +
          "system itself (any Ozone service) publishes them. Starting it takes about 100 ms, which matters for " +
          "short-lived clients such as YARN containers and CLI commands.")
  private String metricsMode = MetricsMode.AUTO.name();

  @PostConstruct
  public void validate() {
    Preconditions.checkState(streamBufferSize > 0);
    Preconditions.checkState(streamBufferFlushSize > 0);
    Preconditions.checkState(streamBufferMaxSize > 0);

    Preconditions.checkArgument(bufferIncrement < streamBufferSize,
        "Buffer increment should be smaller than the size of the stream "
            + "buffer");
    Preconditions.checkState(streamBufferMaxSize % streamBufferFlushSize == 0,
        "expected max. buffer size (%s) to be a multiple of flush size (%s)",
        streamBufferMaxSize, streamBufferFlushSize);
    Preconditions.checkState(streamBufferFlushSize % streamBufferSize == 0,
        "expected flush size (%s) to be a multiple of buffer size (%s)",
        streamBufferFlushSize, streamBufferSize);

    if (bytesPerChecksum <
        OzoneConfigKeys.OZONE_CLIENT_BYTES_PER_CHECKSUM_MIN_SIZE) {
      LOG.warn("The checksum size ({}) is not allowed to be less than the " +
              "minimum size ({}), resetting to the minimum size.",
          bytesPerChecksum,
          OzoneConfigKeys.OZONE_CLIENT_BYTES_PER_CHECKSUM_MIN_SIZE);
      bytesPerChecksum =
          OzoneConfigKeys.OZONE_CLIENT_BYTES_PER_CHECKSUM_MIN_SIZE;
    }

    if (ecParallelReadPoolLimit < 1) {
      LOG.warn("ozone.client.ec.parallel.read.pool.limit ({}) must be at least 1, resetting to 1.",
          ecParallelReadPoolLimit);
      ecParallelReadPoolLimit = 1;
    }

    // Verify client configs related to HBase enhancements
    // Enforce check on ozone.client.hbase.enhancements.allowed
    if (!hbaseEnhancementsAllowed) {
      // ozone.client.hbase.enhancements.allowed = false
      if (incrementalChunkList) {
        LOG.warn("Ignoring ozone.client.incremental.chunk.list = true " +
            "because HBase enhancements are disallowed. " +
            "To enable it, set ozone.client.hbase.enhancements.allowed = true.");
        incrementalChunkList = false;
        LOG.debug("Final ozone.client.incremental.chunk.list = {}", incrementalChunkList);
      }
      if (enablePutblockPiggybacking) {
        LOG.warn("Ignoring ozone.client.stream.putblock.piggybacking = true " +
            "because HBase enhancements are disallowed. " +
            "To enable it, set ozone.client.hbase.enhancements.allowed = true.");
        enablePutblockPiggybacking = false;
        LOG.debug("Final ozone.client.stream.putblock.piggybacking = {}", enablePutblockPiggybacking);
      }
      if (maxConcurrentWritePerKey != 1) {
        LOG.warn("Ignoring ozone.client.key.write.concurrency = {} " +
            "because HBase enhancements are disallowed. " +
            "To enable it, set ozone.client.hbase.enhancements.allowed = true.",
            maxConcurrentWritePerKey);
        maxConcurrentWritePerKey = 1;
        LOG.debug("Final ozone.client.key.write.concurrency = {}", maxConcurrentWritePerKey);
      }
      // Note: ozone.fs.hsync.enabled is enforced by OzoneFSUtils#canEnableHsync, not here
    }
    // Validate streaming read configurations.
    // Ensure pre-read size is non-negative. If it's invalid, reset to a sane default.
    final String[] preReadSizes = streamReadPreReadSize.split(",");
    Preconditions.checkArgument(preReadSizes.length <= 2,
        "Invalid ozone.client.stream.read.pre-read-size = %s: expected a size or min,max", streamReadPreReadSize);
    streamReadMinPreReadSize = Long.parseLong(preReadSizes[0].trim());
    streamReadMaxPreReadSize = preReadSizes.length == 1 ? streamReadMinPreReadSize
        : Long.parseLong(preReadSizes[1].trim());
    if (streamReadMinPreReadSize < 0 || streamReadMaxPreReadSize < 0) {
      LOG.warn("Invalid ozone.client.stream.read.pre-read-size = {}. " +
              "Resetting to default 128KB,32MB.",
          streamReadPreReadSize);
      setStreamReadPreReadSize(128L << 10, 32L << 20);
    }
    Preconditions.checkArgument(streamReadMinPreReadSize <= streamReadMaxPreReadSize,
        "Invalid ozone.client.stream.read.pre-read-size = %s: min > max", streamReadPreReadSize);
    // The window doubles from min, so it never grows from 0.
    Preconditions.checkArgument(streamReadMinPreReadSize > 0 || streamReadMaxPreReadSize == 0,
        "Invalid ozone.client.stream.read.pre-read-size = %s: min is 0 but max is not", streamReadPreReadSize);

    // Ensure response data size is positive.
    if (streamReadResponseDataSize <= 0) {
      LOG.warn("Invalid ozone.client.stream.read.response-data-size = {}. " +
              "Resetting to default 1MB.",
          streamReadResponseDataSize);
      streamReadResponseDataSize = 1 << 20; // 1MB
    }

    // Ensure stream read timeout is a positive duration.
    Duration defaultTimeout = Duration.ofSeconds(10);
    if (streamReadTimeout == null
        || streamReadTimeout.isZero()
        || streamReadTimeout.isNegative()) {
      LOG.warn("Invalid ozone.client.stream.read.timeout = {}. " +
              "Resetting to default {}.",
          streamReadTimeout, defaultTimeout);
      streamReadTimeout = defaultTimeout;
    }

    if (streamReadPreadMaxIdleReaders < 0) {
      LOG.warn("Invalid ozone.client.stream.read.pread.max-idle-readers = {}. Resetting to 0.",
          streamReadPreadMaxIdleReaders);
      streamReadPreadMaxIdleReaders = 0;
    }

    Duration defaultPreadIdleTimeout = Duration.ofSeconds(1);
    if (streamReadPreadIdleTimeout == null
        || streamReadPreadIdleTimeout.isZero()
        || streamReadPreadIdleTimeout.isNegative()) {
      LOG.warn("Invalid ozone.client.stream.read.pread.idle-timeout = {}. Resetting to default {}.",
          streamReadPreadIdleTimeout, defaultPreadIdleTimeout);
      streamReadPreadIdleTimeout = defaultPreadIdleTimeout;
    }
  }

  public boolean isShortCircuitEnabled() {
    return shortCircuitEnabled;
  }

  public boolean isNettyWarmUpEnabled() {
    return nettyWarmUpEnabled;
  }

  public void setNettyWarmUpEnabled(boolean nettyWarmUpEnabled) {
    this.nettyWarmUpEnabled = nettyWarmUpEnabled;
  }

  public void setShortCircuit(boolean enabled) {
    shortCircuitEnabled = enabled;
  }

  public int getShortCircuitBufferSize() {
    return shortCircuitBufferSize;
  }

  public void setShortCircuitBufferSize(int size) {
    this.shortCircuitBufferSize = size;
  }

  public long getShortCircuitReadDisableInterval() {
    return shortCircuitReadDisableInterval;
  }

  public void setShortCircuitReadDisableInterval(long value) {
    shortCircuitReadDisableInterval = value;
  }

  public int getShortCircuitBlockCacheSize() {
    return shortCircuitBlockCacheSize;
  }

  public void setShortCircuitBlockCacheSize(int size) {
    this.shortCircuitBlockCacheSize = size;
  }

  public Duration getShortCircuitBlockCacheExpiry() {
    return shortCircuitBlockCacheExpiry;
  }

  public void setShortCircuitBlockCacheExpiry(Duration expiry) {
    this.shortCircuitBlockCacheExpiry = expiry;
  }

  public long getStreamBufferFlushSize() {
    return streamBufferFlushSize;
  }

  public void setStreamBufferFlushSize(long streamBufferFlushSize) {
    this.streamBufferFlushSize = streamBufferFlushSize;
  }

  public int getStreamBufferSize() {
    return streamBufferSize;
  }

  public void setStreamBufferSize(int streamBufferSize) {
    this.streamBufferSize = streamBufferSize;
  }

  public boolean isStreamBufferFlushDelay() {
    return streamBufferFlushDelay;
  }

  public void setStreamBufferFlushDelay(boolean streamBufferFlushDelay) {
    this.streamBufferFlushDelay = streamBufferFlushDelay;
  }

  public long getStreamBufferMaxSize() {
    return streamBufferMaxSize;
  }

  public void setStreamBufferMaxSize(long streamBufferMaxSize) {
    this.streamBufferMaxSize = streamBufferMaxSize;
  }

  public int getDataStreamMinPacketSize() {
    return dataStreamMinPacketSize;
  }

  public void setDataStreamMinPacketSize(int dataStreamMinPacketSize) {
    this.dataStreamMinPacketSize = dataStreamMinPacketSize;
  }

  public long getStreamWindowSize() {
    return streamWindowSize;
  }

  public void setStreamWindowSize(long streamWindowSize) {
    this.streamWindowSize = streamWindowSize;
  }

  public int getMaxRetryCount() {
    return maxRetryCount;
  }

  public void setMaxRetryCount(int maxRetryCount) {
    this.maxRetryCount = maxRetryCount;
  }

  public int getRetryInterval() {
    return retryInterval;
  }

  public void setRetryInterval(int retryInterval) {
    this.retryInterval = retryInterval;
  }

  public int getMaxReadRetryCount() {
    return maxReadRetryCount;
  }

  public void setMaxReadRetryCount(int maxReadRetryCount) {
    this.maxReadRetryCount = maxReadRetryCount;
  }

  public int getReadRetryInterval() {
    return readRetryInterval;
  }

  public void setReadRetryInterval(int readRetryInterval) {
    this.readRetryInterval = readRetryInterval;
  }

  public ChecksumType getChecksumType() {
    return ChecksumType.valueOf(checksumType);
  }

  public void setChecksumType(ChecksumType checksumType) {
    this.checksumType = checksumType.name();
  }

  public int getBytesPerChecksum() {
    return bytesPerChecksum;
  }

  public void setBytesPerChecksum(int bytesPerChecksum) {
    this.bytesPerChecksum = bytesPerChecksum;
  }

  public boolean isChecksumVerify() {
    return checksumVerify;
  }

  public void setChecksumVerify(boolean checksumVerify) {
    this.checksumVerify = checksumVerify;
  }

  public int getMaxECStripeWriteRetries() {
    return this.maxECStripeWriteRetries;
  }

  public int getEcStripeQueueSize() {
    return this.ecStripeQueueSize;
  }

  public long getExcludeNodesExpiryTime() {
    return excludeNodesExpiryTime;
  }

  public int getBufferIncrement() {
    return bufferIncrement;
  }

  public long getDataStreamBufferFlushSize() {
    return dataStreamBufferFlushSize;
  }

  public void setDataStreamBufferFlushSize(long dataStreamBufferFlushSize) {
    this.dataStreamBufferFlushSize = dataStreamBufferFlushSize;
  }

  public ChecksumCombineMode getChecksumCombineMode() {
    try {
      return ChecksumCombineMode.valueOf(checksumCombineMode);
    } catch (IllegalArgumentException iae) {
      LOG.warn("Bad checksum combine mode: {}.",
          checksumCombineMode);
      return null;
    }
  }

  public void setChecksumCombineMode(String checksumCombineMode) {
    this.checksumCombineMode = checksumCombineMode;
  }

  public MetricsMode getMetricsMode() {
    try {
      return MetricsMode.valueOf(metricsMode);
    } catch (IllegalArgumentException iae) {
      LOG.warn("Bad client metrics mode: {}, using {}.", metricsMode, MetricsMode.AUTO);
      return MetricsMode.AUTO;
    }
  }

  public void setMetricsMode(MetricsMode metricsMode) {
    this.metricsMode = metricsMode.name();
  }

  public void setEcReconstructStripeReadPoolLimit(int poolLimit) {
    this.ecReconstructStripeReadPoolLimit = poolLimit;
  }

  public int getEcReconstructStripeReadPoolLimit() {
    return ecReconstructStripeReadPoolLimit;
  }

  public void setEcReconstructStripeWritePoolLimit(int poolLimit) {
    this.ecReconstructStripeWritePoolLimit = poolLimit;
  }

  public int getEcReconstructStripeWritePoolLimit() {
    return ecReconstructStripeWritePoolLimit;
  }

  public boolean isEcParallelReadEnabled() {
    return ecParallelReadEnabled;
  }

  public void setEcParallelReadEnabled(boolean ecParallelReadEnabled) {
    this.ecParallelReadEnabled = ecParallelReadEnabled;
  }

  public int getEcParallelReadPoolLimit() {
    return ecParallelReadPoolLimit;
  }

  public void setEcParallelReadPoolLimit(int poolLimit) {
    this.ecParallelReadPoolLimit = poolLimit;
  }

  public void setFsDefaultBucketLayout(String bucketLayout) {
    if (!bucketLayout.isEmpty()) {
      this.fsDefaultBucketLayout = bucketLayout;
    }
  }

  public String getFsDefaultBucketLayout() {
    return fsDefaultBucketLayout;
  }

  public void setEnablePutblockPiggybacking(boolean enablePutblockPiggybacking) {
    this.enablePutblockPiggybacking = enablePutblockPiggybacking;
  }

  public boolean getEnablePutblockPiggybacking() {
    return enablePutblockPiggybacking;
  }

  public boolean isDatastreamPipelineMode() {
    return datastreamPipelineMode;
  }

  public void setDatastreamPipelineMode(boolean datastreamPipelineMode) {
    this.datastreamPipelineMode = datastreamPipelineMode;
  }

  public int getDataStreamSyncSize() {
    return dataStreamSyncSize;
  }

  public void setHBaseEnhancementsAllowed(boolean isHBaseEnhancementsEnabled) {
    this.hbaseEnhancementsAllowed = isHBaseEnhancementsEnabled;
  }

  public boolean getHBaseEnhancementsAllowed() {
    return this.hbaseEnhancementsAllowed;
  }

  public void setIncrementalChunkList(boolean enable) {
    this.incrementalChunkList = enable;
  }

  public boolean getIncrementalChunkList() {
    return this.incrementalChunkList;
  }

  public void setMaxConcurrentWritePerKey(int maxConcurrentWritePerKey) {
    this.maxConcurrentWritePerKey = maxConcurrentWritePerKey;
  }

  public int getMaxConcurrentWritePerKey() {
    return this.maxConcurrentWritePerKey;
  }

  public boolean isStreamReadBlock() {
    return streamReadBlock;
  }

  public void setStreamReadBlock(boolean streamReadBlock) {
    this.streamReadBlock = streamReadBlock;
  }

  public long getStreamReadMinPreReadSize() {
    return streamReadMinPreReadSize;
  }

  public long getStreamReadMaxPreReadSize() {
    return streamReadMaxPreReadSize;
  }

  public int getStreamReadResponseDataSize() {
    return streamReadResponseDataSize;
  }

  public Duration getStreamReadTimeout() {
    return streamReadTimeout;
  }

  public void setStreamReadPreReadSize(long streamReadPreReadSize) {
    setStreamReadPreReadSize(streamReadPreReadSize, streamReadPreReadSize);
  }

  public void setStreamReadPreReadSize(long min, long max) {
    this.streamReadPreReadSize = min + "," + max;
    this.streamReadMinPreReadSize = min;
    this.streamReadMaxPreReadSize = max;
  }

  public void setStreamReadResponseDataSize(int streamReadResponseDataSize) {
    this.streamReadResponseDataSize = streamReadResponseDataSize;
  }

  public void setStreamReadTimeout(Duration streamReadTimeout) {
    this.streamReadTimeout = streamReadTimeout;
  }

  public int getStreamReadMaxConcurrentStreams() {
    return streamReadMaxConcurrentStreams;
  }

  public void setStreamReadMaxConcurrentStreams(int streamReadMaxConcurrentStreams) {
    this.streamReadMaxConcurrentStreams = streamReadMaxConcurrentStreams;
  }

  public boolean isStreamReadPreadReuseEnabled() {
    return streamReadPreadReuseEnabled;
  }

  public void setStreamReadPreadReuseEnabled(boolean streamReadPreadReuseEnabled) {
    this.streamReadPreadReuseEnabled = streamReadPreadReuseEnabled;
  }

  public int getStreamReadPreadMaxIdleReaders() {
    return streamReadPreadMaxIdleReaders;
  }

  public void setStreamReadPreadMaxIdleReaders(int streamReadPreadMaxIdleReaders) {
    this.streamReadPreadMaxIdleReaders = streamReadPreadMaxIdleReaders;
  }

  public Duration getStreamReadPreadIdleTimeout() {
    return streamReadPreadIdleTimeout;
  }

  public void setStreamReadPreadIdleTimeout(Duration streamReadPreadIdleTimeout) {
    this.streamReadPreadIdleTimeout = streamReadPreadIdleTimeout;
  }

  public boolean isDatastreamPutBlockWithoutRaftEnabled() {
    return datastreamPutBlockWithoutRaftEnabled;
  }

  public void setDatastreamPutBlockWithoutRaftEnabled(boolean datastreamPutBlockWithoutRaftEnabled) {
    this.datastreamPutBlockWithoutRaftEnabled = datastreamPutBlockWithoutRaftEnabled;
  }

  /**
   * Enum for indicating what mode to use when combining chunk and block
   * checksums to define an aggregate FileChecksum. This should be considered
   * a client-side runtime option rather than a persistent property of any
   * stored metadata, which is why this is not part of ChecksumOpt, which
   * deals with properties of files at rest.
   */
  public enum ChecksumCombineMode {
    MD5MD5CRC,  // MD5 of block checksums, which are MD5 over chunk CRCs
    COMPOSITE_CRC  // Block/chunk-independent composite CRC
  }

  /**
   * When the client starts the Hadoop metrics system, see ozone.client.metrics.mode.
   */
  public enum MetricsMode {
    ALWAYS,
    AUTO,
    NEVER
  }

  /**
   * String keys for tests and grep.
   */
  public static final class Keys {
    public static final String OZONE_CLIENT_FS_DEFAULT_BUCKET_LAYOUT =
        "ozone.client.fs.default.bucket.layout";
    public static final String OZONE_CLIENT_MAX_EC_STRIPE_WRITE_RETRIES =
        "ozone.client.max.ec.stripe.write.retries";
  }

  /**
   * Default values for tests.
   */
  public static final class Defaults {
    public static final String OZONE_CLIENT_FS_DEFAULT_BUCKET_LAYOUT =
        OzoneConfigKeys.OZONE_BUCKET_LAYOUT_FILE_SYSTEM_OPTIMIZED;
  }
}
