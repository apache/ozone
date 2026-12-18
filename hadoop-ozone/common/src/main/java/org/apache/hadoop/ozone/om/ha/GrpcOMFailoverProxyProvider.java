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

package org.apache.hadoop.ozone.om.ha;

import static org.apache.hadoop.hdds.HddsUtils.getHostNameFromConfigKeys;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.SSL_CONNECTION_FAILURE;

import com.google.protobuf.RpcController;
import com.google.protobuf.ServiceException;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.conf.ConfigurationException;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.ipc_.RemoteException;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.ha.ConfUtils;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMLeaderNotReadyException;
import org.apache.hadoop.ozone.om.exceptions.OMNotLeaderException;
import org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OzoneManagerProtocolPB;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OMGrpcError;
import org.apache.hadoop.ozone.om.protocolPB.grpc.OzoneManagerServiceGrpcBinding;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.protocol.exceptions.ReadException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.thirdparty.io.grpc.Channel;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Grpc s3gateway om transport failover proxy provider implementation
 * extending the ozone client OM failover proxy provider.  This implementation
 * allows the Grpc OMTransport reuse OM failover retry policies and
 * getRetryAction methods.  In case of OM failover, client can try
 * connecting to another OM node from the list of proxies.
 */
public class GrpcOMFailoverProxyProvider extends OMFailoverProxyProviderBase<OzoneManagerProtocolPB> {
  private static final Logger LOG =
      LoggerFactory.getLogger(GrpcOMFailoverProxyProvider.class);

  private static final int SHUTDOWN_MAX_WAIT_SECONDS = 5;
  private static final Set<String> OLD_OM_ERROR_CLASS_NAMES = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
      OMNotLeaderException.class.getName(), OMLeaderNotReadyException.class.getName(),
      ReadIndexException.class.getName(), ReadException.class.getName())));
  private final Function<InetSocketAddress, Channel> channelFactory;
  private volatile boolean closed;

  public GrpcOMFailoverProxyProvider(ConfigurationSource configuration,
                                     UserGroupInformation ugi,
                                     String omServiceId,
                                     Function<InetSocketAddress, Channel> channelFactory) throws IOException {
    super(configuration, ugi, omServiceId, OzoneManagerProtocolPB.class);
    this.channelFactory = channelFactory;
  }

  @Override
  protected List<OMProxyInfo<OzoneManagerProtocolPB>> initOmProxiesFromConfigs(ConfigurationSource config,
      String omSvcId) throws IOException {

    Collection<String> omNodeIds = OmUtils.getActiveNonListenerOMNodeIds(config, omSvcId);
    final List<OMProxyInfo<OzoneManagerProtocolPB>> omProxies = new ArrayList<>();

    for (String nodeId : OmUtils.emptyAsSingletonNull(omNodeIds)) {
      String rpcAddrKey = ConfUtils.addKeySuffixes(OZONE_OM_ADDRESS_KEY,
          omSvcId, nodeId);
      Optional<String> hostAddr = getHostNameFromConfigKeys(config,
          rpcAddrKey);
      OptionalInt hostport = HddsUtils.getNumberFromConfigKeys(config,
          ConfUtils.addKeySuffixes(OMConfigKeys.OZONE_OM_GRPC_PORT_KEY,
              omSvcId, nodeId),
          OMConfigKeys.OZONE_OM_GRPC_PORT_KEY);
      if (hostAddr.isPresent()) {
        int port = hostport
            .orElse(config.getObject(GrpcOmTransport.GrpcOmTransportConfig.class).getPort());
        String rpcAddrStr = HddsUtils.getHostPortString(hostAddr.get(), port);
        omProxies.add(OMProxyInfo.newInstance(null, omSvcId, nodeId, rpcAddrStr));
      } else {
        LOG.error("expected host address not defined for: {}", rpcAddrKey);
        throw new ConfigurationException(rpcAddrKey + "is not defined");
      }
    }

    if (omProxies.isEmpty()) {
      throw new IllegalArgumentException("Could not find any configured " +
          "addresses for OM. Please configure the system with "
          + OZONE_OM_ADDRESS_KEY);
    }
    Collections.shuffle(omProxies);
    return omProxies;
  }

  @Override
  protected OzoneManagerProtocolPB createOMProxy(InetSocketAddress omAddress) {
    if (closed) {
      throw new IllegalStateException("The gRPC OM failover proxy provider is closed");
    }
    return new GrpcOMProxy(channelFactory.apply(omAddress));
  }

  public void setChannelForTesting(String nodeId, Channel channel) {
    getOMProxyMap().get(nodeId).createProxyIfNeeded(address -> new GrpcOMProxy(channel));
  }

  @Override
  protected synchronized boolean shouldFailover(Exception ex) {
    final Throwable cause = ex instanceof ServiceException ? ex.getCause() : ex;
    if (cause instanceof StatusRuntimeException) {
      StatusRuntimeException srexp = (StatusRuntimeException) cause;
      Status status = srexp.getStatus();
      if (status.getCode() == Status.Code.RESOURCE_EXHAUSTED) {
        LOG.debug("Grpc response has invalid length, {}", srexp.getMessage());
        return false;
      } else if (status.getCode() == Status.Code.DATA_LOSS) {
        LOG.debug("Grpc unrecoverable data loss or corruption, {}",
                srexp.getMessage());
        return false;
      }
    } else if (isSslConnectionFailure(cause)) {
      return false;
    }
    return super.shouldFailover(ex);
  }

  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    closed = true;
    for (OMProxyInfo<OzoneManagerProtocolPB> info : getOMProxies()) {
      final GrpcOMProxy proxy = (GrpcOMProxy) info.getProxy();
      if (proxy != null) {
        proxy.close();
      }
    }

    // All channels share one shutdown deadline, regardless of the number of OMs.
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_MAX_WAIT_SECONDS);
    for (OMProxyInfo<OzoneManagerProtocolPB> info : getOMProxies()) {
      final GrpcOMProxy proxy = (GrpcOMProxy) info.getProxy();
      try {
        if (proxy != null && !proxy.awaitTermination(deadline - System.nanoTime())) {
          LOG.warn("Channel for OM {} did not terminate within timeout.", info.getNodeId());
        }
      } catch (InterruptedException e) {
        LOG.error("Interrupted while waiting for channels to terminate", e);
        Thread.currentThread().interrupt();
        break;
      }
    }
  }

  /**
   * An {@link OzoneManagerProtocolPB} over the gRPC channel of an OM.
   * A gRPC failure is thrown as a {@link ServiceException},
   * whose cause is the OM exception if the failure comes from OM.
   */
  private static final class GrpcOMProxy implements OzoneManagerProtocolPB, Closeable {
    private final Channel channel;

    private GrpcOMProxy(Channel channel) {
      this.channel = channel;
    }

    @Override
    public OMResponse submitRequest(RpcController controller, OMRequest request) throws ServiceException {
      try {
        return OzoneManagerServiceGrpcBinding.submitRequest(channel, request);
      } catch (StatusRuntimeException e) {
        throw toServiceException(e);
      }
    }

    private static ServiceException toServiceException(StatusRuntimeException e) {
      final OMGrpcError omError = OMGrpcError.fromStatusRuntimeException(e);
      if (omError != null) {
        return new ServiceException(omError.toException());
      }
      final RemoteException oldOmError = getOldOmError(e.getStatus());
      if (oldOmError != null) {
        return new ServiceException(oldOmError);
      }
      if (e.getStatus().getCode() == Status.Code.UNAVAILABLE && e.getCause() instanceof SSLHandshakeException) {
        return new ServiceException(new OMException(e, SSL_CONNECTION_FAILURE));
      }
      // a failure generated by gRPC, e.g. a connection failure
      return new ServiceException(e);
    }

    /**
     * @return the error sent by an OM before HDDS-17462, described as "&lt;class name&gt;: &lt;message&gt;", if it is
     *     one that {@link OMGrpcError} sends as a structured error, otherwise null.
     */
    private static RemoteException getOldOmError(Status status) {
      final String description = status.getDescription();
      if (status.getCode() != Status.Code.INTERNAL || description == null) {
        return null;
      }
      final int colonIndex = description.indexOf(": ");
      final String className = colonIndex > 0 ? description.substring(0, colonIndex) : null;
      return OLD_OM_ERROR_CLASS_NAMES.contains(className)
          ? new RemoteException(className, description.substring(colonIndex + 2)) : null;
    }

    @Override
    public void close() {
      if (channel instanceof ManagedChannel) {
        ((ManagedChannel) channel).shutdown();
      }
    }

    private boolean awaitTermination(long timeoutNanos) throws InterruptedException {
      return !(channel instanceof ManagedChannel)
          || ((ManagedChannel) channel).awaitTermination(timeoutNanos, TimeUnit.NANOSECONDS);
    }
  }
}
