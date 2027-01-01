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

package org.apache.hadoop.ozone.conf;

import static org.apache.hadoop.hdds.conf.ConfigTag.CLIENT;
import static org.apache.hadoop.hdds.conf.ConfigTag.OM;
import static org.apache.hadoop.hdds.conf.ConfigTag.OZONE;
import static org.apache.hadoop.hdds.conf.ConfigTag.PERFORMANCE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;
import org.apache.ratis.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Config for OM Client.
 */
@ConfigGroup(prefix = "ozone.om.client")
public class OMClientConfig {
  private static final Logger LOG = LoggerFactory.getLogger(OMClientConfig.class);
  private static final int DEFAULT_METRICS_PERCENTILES_INTERVAL = 60;

  @Config(key = "ozone.om.client.rpc.timeout",
      defaultValue = "15m",
      type = ConfigType.TIME,
      tags = {OZONE, OM, CLIENT},
      timeUnit = TimeUnit.MILLISECONDS,
      description = "RpcClient timeout on waiting for the response from " +
          "OzoneManager. The default value is set to 15 minutes. " +
          "If ipc.client.ping is set to true and this rpc-timeout " +
          "is greater than the value of ipc.ping.interval, the effective " +
          "value of the rpc-timeout is rounded up to multiple of " +
          "ipc.ping.interval."
  )
  private long rpcTimeOut = 15 * 60 * 1000;

  @Config(key = "ozone.om.client.trash.core.pool.size",
      defaultValue = "5",
      type = ConfigType.INT,
      tags = {OZONE, OM, CLIENT},
      description = "Total number of threads in pool for the Trash Emptier")
  private int trashEmptierPoolSize = 5;

  @Config(key = "ozone.om.client.metrics.percentiles.intervals.seconds",
      defaultValue = "60",
      type = ConfigType.STRING,
      tags = {OM, CLIENT, PERFORMANCE},
      description = "Comma-separated positive, distinct rollover intervals in seconds for OM client latency " +
          "percentiles. An empty value disables percentiles. Invalid values use the default interval of 60 seconds. " +
          "The first active RpcClient in a process supplies the intervals until the last client closes.")
  private String metricsPercentilesIntervals = "60";
  private int[] parsedMetricsPercentilesIntervals = {DEFAULT_METRICS_PERCENTILES_INTERVAL};

  public int getTrashEmptierPoolSize() {
    return trashEmptierPoolSize;
  }

  public void setTrashEmptierPoolSize(int trashEmptierPoolSize) {
    this.trashEmptierPoolSize = trashEmptierPoolSize;
  }

  public long getRpcTimeOut() {
    return rpcTimeOut;
  }

  public void setRpcTimeOut(long timeOut) {
    // As at the end this value should not exceed MAX_VALUE, as underlying
    // Rpc layer SocketTimeout parameter is int.
    if (rpcTimeOut > Integer.MAX_VALUE) {
      this.rpcTimeOut = Integer.MAX_VALUE;
    }
    this.rpcTimeOut = timeOut;
  }

  public int[] getMetricsPercentilesIntervals() {
    return parsedMetricsPercentilesIntervals;
  }

  public void setMetricsPercentilesIntervals(String intervals) {
    metricsPercentilesIntervals = intervals;
    validate();
  }

  @PostConstruct
  public void validate() {
    parsedMetricsPercentilesIntervals = parseMetricsPercentilesIntervals();
  }

  private int[] parseMetricsPercentilesIntervals() {
    if (StringUtils.isBlank(metricsPercentilesIntervals)) {
      return new int[0];
    }
    int[] intervals;
    try {
      intervals = Arrays.stream(ConfigurationSource.getTrimmedStringsFromValue(metricsPercentilesIntervals))
          .mapToInt(Integer::parseInt)
          .toArray();
    } catch (NumberFormatException e) {
      intervals = new int[0];
    }
    if (intervals.length > 0 && Arrays.stream(intervals).allMatch(interval -> interval > 0)
        && Arrays.stream(intervals).distinct().count() == intervals.length) {
      return intervals;
    }
    LOG.warn("Invalid ozone.om.client.metrics.percentiles.intervals.seconds: {}. The default interval is {} seconds.",
        metricsPercentilesIntervals, DEFAULT_METRICS_PERCENTILES_INTERVAL);
    return new int[] {DEFAULT_METRICS_PERCENTILES_INTERVAL};
  }

  /** OM read settings under the ozone.client prefix. */
  public static final class ReadConfig {
    private final ConfigurationSource conf;

    public ReadConfig(ConfigurationSource conf) {
      this.conf = conf;
    }

    public boolean isFollowerReadEnabled() {
      return conf.getBoolean(OZONE_CLIENT_FOLLOWER_READ_ENABLED_KEY, OZONE_CLIENT_FOLLOWER_READ_ENABLED_DEFAULT);
    }

    public ReadConsistencyHint getFollowerReadHint() {
      final ReadConsistency value = conf.getEnum(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_KEY,
          ReadConsistency.valueOf(OZONE_CLIENT_FOLLOWER_READ_DEFAULT_CONSISTENCY_DEFAULT));
      Preconditions.assertTrue(value.allowFollowerRead(), "Invalid follower read consistency " + value);
      return value.getHint();
    }

    public ReadConsistencyHint getLeaderReadHint() {
      final ReadConsistency value = conf.getEnum(OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_KEY,
          ReadConsistency.valueOf(OZONE_CLIENT_LEADER_READ_DEFAULT_CONSISTENCY_DEFAULT));
      Preconditions.assertTrue(!value.allowFollowerRead(), "Invalid leader read consistency " + value);
      return value.getHint();
    }
  }
}
