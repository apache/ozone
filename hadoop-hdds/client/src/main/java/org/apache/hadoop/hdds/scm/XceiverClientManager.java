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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.hadoop.hdds.HDDSVersion.SHORT_CIRCUIT_READS;
import static org.apache.hadoop.hdds.conf.ConfigTag.OZONE;
import static org.apache.hadoop.hdds.conf.ConfigTag.PERFORMANCE;
import static org.apache.hadoop.hdds.scm.exceptions.SCMException.ResultCodes.NO_REPLICA_FOUND;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.client.ClientTrustManager;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.storage.DomainSocketFactory;
import org.apache.hadoop.hdds.scm.storage.ShortCircuitStreamCache;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.ozone.util.CacheMetrics;
import org.apache.hadoop.ozone.util.OzoneNetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.util.ConcurrentUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * XceiverClientManager is responsible for the lifecycle of XceiverClient
 * instances.  Callers use this class to acquire an XceiverClient instance
 * connected to the desired container pipeline.  When done, the caller also uses
 * this class to release the previously acquired XceiverClient instance.
 *
 *
 * This class caches connection to container for reuse purpose, such that
 * accessing same container frequently will be through the same connection
 * without reestablishing connection. But the connection will be closed if
 * not being used for a period of time.
 */
public class XceiverClientManager extends XceiverClientCreator {
  private static final Logger LOG =
      LoggerFactory.getLogger(XceiverClientManager.class);

  private final Cache<String, XceiverClientSpi> clientCache;
  // The cache expires idle clients only while it is used, so this cleans it up periodically to close them anyway.
  private final ScheduledExecutorService cleanupExecutor;
  private final CacheMetrics cacheMetrics;
  private static volatile XceiverClientMetrics metrics;
  private final ConcurrentHashMap<String, DatanodeDetails> localDNCache;
  /** Unreferenced clients evicted by {@link #close()}, to be closed by it; guarded by {@link #clientCache}. */
  private List<XceiverClientSpi> clientsToClose;
  private final ExecutorService closeExecutor;
  private ShortCircuitStreamCache shortCircuitStreamCache = null;

  /**
   * Creates a new XceiverClientManager for non secured ozone cluster.
   * For security enabled ozone cluster, client should use the other constructor
   * with a valid ca certificate in pem string format.
   *
   * @param conf configuration
   */
  public XceiverClientManager(ConfigurationSource conf) throws IOException {
    this(conf, conf.getObject(ScmClientConfig.class), null);
  }

  public XceiverClientManager(ConfigurationSource conf,
      ScmClientConfig clientConf,
      ClientTrustManager trustManager) throws IOException {
    super(conf, trustManager);
    Objects.requireNonNull(clientConf, "clientConf == null");
    Objects.requireNonNull(conf, "conf == null");
    long staleThresholdMs = clientConf.getStaleThreshold(MILLISECONDS);

    // at most one thread, which exits when idle
    this.closeExecutor = new ThreadPoolExecutor(0, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat("XceiverClientManager-close-%d").build());
    this.clientCache = Caffeine.newBuilder()
        .recordStats()
        .expireAfterAccess(staleThresholdMs, MILLISECONDS)
        .maximumSize(clientConf.getMaxSize())
        // run the maintenance and the removal listener on the calling thread, so that close() collects the clients
        .executor(Runnable::run)
        .<String, XceiverClientSpi>removalListener((key, info, cause) -> onRemoval(info))
        .build();
    cleanupExecutor = Executors.newSingleThreadScheduledExecutor(new ThreadFactoryBuilder()
        .setNameFormat("XceiverClientManager-cleanup-%d").setDaemon(true).build());
    if (staleThresholdMs > 0) {
      cleanupExecutor.scheduleWithFixedDelay(this::cleanUpCache, staleThresholdMs, staleThresholdMs, MILLISECONDS);
    }

    cacheMetrics = CacheMetrics.create(clientCache, this);
    this.localDNCache = new ConcurrentHashMap<>();

    OzoneClientConfig ozoneClientConfig = conf.getObject(OzoneClientConfig.class);
    int blockCacheSize = ozoneClientConfig.getShortCircuitBlockCacheSize();
    long blockCacheStaleThresholdMs = ozoneClientConfig.getShortCircuitBlockCacheExpiry().toMillis();
    if (isShortCircuitEnabled() && blockCacheSize > 0 && blockCacheStaleThresholdMs > 0) {
      this.shortCircuitStreamCache = new ShortCircuitStreamCache(blockCacheSize,
          blockCacheStaleThresholdMs, closeExecutor, cleanupExecutor);
    }
  }

  @Override
  public ShortCircuitStreamCache getShortCircuitStreamCache() {
    return shortCircuitStreamCache;
  }

  private void onRemoval(XceiverClientSpi info) {
    synchronized (clientCache) {
      // Mark the entry as evicted
      if (info != null && info.setEvicted()) {
        if (clientsToClose == null) {
          closeAsync(info);
        } else {
          clientsToClose.add(info);
        }
      }
    }
  }

  private void cleanUpCache() {
    try {
      clientCache.cleanUp();
    } catch (RuntimeException e) {
      // keep the task scheduled
      LOG.warn("Failed to close idle clients", e);
    }
  }

  @VisibleForTesting
  public Cache<String, XceiverClientSpi> getClientCache() {
    return clientCache;
  }

  /**
   * Acquires a XceiverClientSpi connected to a container for read.
   *
   * If there is already a cached XceiverClientSpi, simply return
   * the cached otherwise create a new one.
   *
   * @param pipeline the container pipeline for the client connection
   * @param allowShortCircuit create a short-circuit read client or not if applicable;
   *     ignored for EC pipelines and EC replica reads, which always use a gRPC client
   * @return XceiverClientSpi connected to a container
   * @throws IOException if a XceiverClientSpi cannot be acquired
   */
  @Override
  public XceiverClientSpi acquireClientForReadData(Pipeline pipeline, boolean allowShortCircuit)
      throws IOException {
    return acquireClient(pipeline, false, allowShortCircuit);
  }

  /**
   * Acquires a XceiverClientSpi connected to a container capable of
   * storing the specified key.
   *
   * If there is already a cached XceiverClientSpi, simply return
   * the cached otherwise create a new one.
   *
   * @param pipeline the container pipeline for the client connection
   * @return XceiverClientSpi connected to a container
   * @throws IOException if a XceiverClientSpi cannot be acquired
   */
  @Override
  public XceiverClientSpi acquireClient(Pipeline pipeline,
      boolean topologyAware, boolean allowShortCircuit) throws IOException {
    Objects.requireNonNull(pipeline, "pipeline == null");
    Preconditions.checkArgument(pipeline.getNodes() != null);
    Preconditions.checkArgument(!pipeline.getNodes().isEmpty(),
        NO_REPLICA_FOUND);

    synchronized (clientCache) {
      XceiverClientSpi info = getClient(pipeline, topologyAware, allowShortCircuit);
      info.incrementReference();
      return info;
    }
  }

  @Override
  public XceiverClientSpi acquireClient(Pipeline pipeline, boolean topologyAware) throws IOException {
    return acquireClient(pipeline, topologyAware, false);
  }

  @Override
  public void releaseClient(XceiverClientSpi client, boolean invalidateClient,
      boolean topologyAware) {
    Objects.requireNonNull(client, "client == null");
    synchronized (clientCache) {
      if (client.decrementReference()) {
        closeAsync(client);
      }
      if (invalidateClient) {
        Pipeline pipeline = client.getPipeline();
        String key = getPipelineCacheKey(pipeline, topologyAware, client instanceof XceiverClientShortCircuit);
        XceiverClientSpi cachedClient = clientCache.getIfPresent(key);
        if (cachedClient == client) {
          clientCache.invalidate(key);
        }
      }
    }
  }

  /**
   * Closes the client on a background thread. Closing can wait several seconds for channel termination,
   * so it should not run on the caller thread, which holds the clientCache lock.
   */
  private void closeAsync(XceiverClientSpi client) {
    try {
      closeExecutor.execute(() -> closeAndLog(client));
    } catch (RejectedExecutionException e) {
      // this manager is already closed
      closeAndLog(client);
    }
  }

  private static void closeAndLog(XceiverClientSpi client) {
    try {
      client.close();
    } catch (RuntimeException e) {
      LOG.warn("Failed to close client for pipeline {}", client.getPipeline(), e);
    }
  }

  protected XceiverClientSpi getClient(Pipeline pipeline, boolean topologyAware, boolean allowShortCircuit)
      throws IOException {
    try {
      // create different client different pipeline node based on network topology
      String key = getPipelineCacheKey(pipeline, topologyAware, allowShortCircuit);
      return clientCache.get(key, k -> {
        try {
          return newClient(pipeline, localDNCache.get(k));
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      });
    } catch (Exception e) {
      throw new IOException(
          "Exception getting XceiverClient: " + e, e);
    }
  }

  private static boolean isECReplica(Pipeline pipeline) {
    return pipeline.getType() == HddsProtos.ReplicationType.STAND_ALONE
        && pipeline.getReplicaIndexes().values().stream().anyMatch(index -> index > 0);
  }

  private String getPipelineCacheKey(Pipeline pipeline, boolean topologyAware, boolean allowShortCircuit) {
    StringBuilder key = new StringBuilder()
        .append(pipeline.getId().getId()).append('-').append(pipeline.getType());
    boolean isEC = pipeline.getType() == HddsProtos.ReplicationType.EC;
    DatanodeDetails localDN = null;
    boolean shortCircuitPipeline = false;

    // Short-circuit reads are not supported for EC keys. EC key reads use a single-node STAND_ALONE pipeline per
    // replica, which is recognized by its non-zero replica index.
    if (allowShortCircuit && !isEC && isShortCircuitReady() && !isECReplica(pipeline)) {
      int port = 0;
      InetSocketAddress localAddr = null;
      for (DatanodeDetails dn : pipeline.getNodes()) {
        // read port from the data node, on failure use default configured port.
        port = dn.getPort(DatanodeDetails.Port.Name.STANDALONE).getValue();
        InetSocketAddress addr = NetUtils.createSocketAddr(HddsUtils.getHostPortString(dn.getIpAddress(), port));
        if (OzoneNetUtils.isAddressLocal(addr) && SHORT_CIRCUIT_READS.isSupportedBy(dn.getCurrentVersion())) {
          localAddr = addr;
          localDN = dn;
          break;
        }
      }
      if (localAddr != null) {
        // Find a local DN and short circuit read is enabled
        key.append('@').append(localAddr.getHostString()).append(':').append(port);
        shortCircuitPipeline = true;
      }
    }

    if (localDN == null && (topologyAware || isEC)) {
      try {
        DatanodeDetails closestNode = pipeline.getClosestNode();
        // Pipeline cache key uses host:port suffix to handle
        // both EC, Ratis, and Standalone client.
        //
        // For EC client, the host:port cache key is needed
        // so that there is a different cache key for each node in
        // a block group.
        //
        // For Ratis and Standalone client, the host:port cache key is needed
        // to handle the possibility of two datanodes sharing the same machine.
        // While normally one machine only hosts one datanode service,
        // this situation might arise in tests.
        //
        // Standalone port is chosen since all datanodes should have a
        // standalone port regardless of version and this port should not
        // have any collisions.
        key.append('@').append(closestNode.getHostName())
            .append(':').append(closestNode.getStandalonePort());
      } catch (IOException e) {
        LOG.error("Failed to get closest node to create pipeline cache key:" +
            e.getMessage());
      }
    }

    if (isSecurityEnabled()) {
      // Append user short name to key to prevent a different user
      // from using same instance of xceiverClient.
      try {
        key.append('|').append(UserGroupInformation.getCurrentUser().getShortUserName());
      } catch (IOException e) {
        LOG.error("Failed to get current user to create pipeline cache key:" +
            e.getMessage());
      }
    }

    if (shortCircuitPipeline) {
      key.append('|').append(DomainSocketFactory.FEATURE_FLAG);
    }

    String keyString = key.toString();
    if (localDN != null) {
      localDNCache.put(keyString, localDN);
    }
    return keyString;
  }

  /**
   * Close and remove all the cached clients.
   */
  @Override
  public void close() {
    super.close();
    if (shortCircuitStreamCache != null) {
      shortCircuitStreamCache.close();
    }
    cleanupExecutor.shutdown();
    final List<XceiverClientSpi> unreferenced = new ArrayList<>();
    synchronized (clientCache) {
      // the RemovalListener collects the unreferenced clients instead of closing them one by one
      clientsToClose = unreferenced;
      try {
        clientCache.invalidateAll();
        clientCache.cleanUp();
      } finally {
        clientsToClose = null;
      }
    }
    closeInParallel(unreferenced);
    ConcurrentUtils.shutdownAndWait(closeExecutor);
    if (LOG.isDebugEnabled()) {
      LOG.debug("XceiverClient cache stats: {}", clientCache.stats());
    }
    localDNCache.clear();
    cacheMetrics.unregister();
  }

  /**
   * Close the clients concurrently. Closing a Ratis client can wait seconds for its gRPC channels to shut down
   * gracefully, and closing the clients one after another adds those waits up (HDDS-15255).
   */
  private static void closeInParallel(List<XceiverClientSpi> clients) {
    if (clients.size() <= 1) {
      clients.forEach(XceiverClientManager::closeAndLog);
      return;
    }
    // one thread per client, so all the waits overlap; the cache size bounds the number of clients
    final ExecutorService executor = Executors.newFixedThreadPool(clients.size(),
        new ThreadFactoryBuilder().setNameFormat("XceiverClientManager-close-%d").setDaemon(true).build());
    try {
      CompletableFuture.allOf(clients.stream()
          .map(client -> CompletableFuture.runAsync(() -> closeAndLog(client), executor))
          .toArray(CompletableFuture[]::new)).join();
    } finally {
      executor.shutdown();
    }
  }

  /**
   * Get xceiver client metrics shared by all managers for the lifetime of the JVM.
   * {@link XceiverClientCreator} creates them before its first client. A client built without a creator falls back
   * to creating them from a new {@link org.apache.hadoop.hdds.conf.OzoneConfiguration}.
   */
  public static XceiverClientMetrics getXceiverClientMetrics() {
    return initXceiverClientMetrics(null);
  }

  /**
   * Create the shared metrics if no client created them yet. Only {@link XceiverClientCreator} passes a configuration,
   * so the first creator that builds a client decides the percentile intervals.
   *
   * @param conf where to read the percentile intervals from, or null to load a new
   *             {@link org.apache.hadoop.hdds.conf.OzoneConfiguration}
   */
  static XceiverClientMetrics initXceiverClientMetrics(ConfigurationSource conf) {
    final XceiverClientMetrics existing = metrics;
    return existing != null ? existing : createXceiverClientMetrics(conf);
  }

  private static synchronized XceiverClientMetrics createXceiverClientMetrics(ConfigurationSource conf) {
    if (metrics == null) {
      metrics = XceiverClientMetrics.create(conf);
    }
    return metrics;
  }

  /**
   * Configuration for HDDS client.
   */
  @ConfigGroup(prefix = "scm.container.client")
  public static class ScmClientConfig {

    @Config(key = "scm.container.client.max.size",
        defaultValue = "256",
        tags = {OZONE, PERFORMANCE},
        description =
            "Controls the maximum number of connections that are cached via"
                + " client connection pooling. If the number of connections"
                + " exceed this count, then the oldest idle connection is "
                + "evicted."
    )
    private int maxSize;

    @Config(key = "scm.container.client.idle.threshold",
        type = ConfigType.TIME, timeUnit = MILLISECONDS,
        defaultValue = "10s",
        tags = {OZONE, PERFORMANCE},
        description =
            "In the standalone pipelines, the SCM clients use netty to "
                + " communicate with the container. It also uses connection "
                + "pooling"
                + " to reduce client side overheads. This allows a connection"
                + " to"
                + " stay idle for a while before the connection is closed."
    )
    private long staleThreshold;

    public long getStaleThreshold(TimeUnit unit) {
      return unit.convert(staleThreshold, MILLISECONDS);
    }

    public int getMaxSize() {
      return maxSize;
    }

    @VisibleForTesting
    public void setMaxSize(int maxSize) {
      this.maxSize = maxSize;
    }

    public void setStaleThreshold(long threshold) {
      this.staleThreshold = threshold;
    }

  }

  /**
   * Builder of ScmClientConfig.
   */
  public static class XceiverClientManagerConfigBuilder {

    private int maxCacheSize;
    private long staleThresholdMs;

    public XceiverClientManagerConfigBuilder setMaxCacheSize(int maxCacheSize) {
      this.maxCacheSize = maxCacheSize;
      return this;
    }

    public XceiverClientManagerConfigBuilder setStaleThresholdMs(
        long staleThresholdMs) {
      this.staleThresholdMs = staleThresholdMs;
      return this;
    }

    public ScmClientConfig build() {
      ScmClientConfig clientConfig = new ScmClientConfig();
      clientConfig.setMaxSize(this.maxCacheSize);
      clientConfig.setStaleThreshold(this.staleThresholdMs);
      return clientConfig;
    }
  }

}
