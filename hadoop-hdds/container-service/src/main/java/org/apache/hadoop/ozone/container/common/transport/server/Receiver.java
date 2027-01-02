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

package org.apache.hadoop.ozone.container.common.transport.server;

import static org.apache.hadoop.hdds.scm.OzoneClientConfig.DATA_TRANSFER_MAGIC_CODE;
import static org.apache.hadoop.hdds.scm.OzoneClientConfig.DATA_TRANSFER_VERSION;
import static org.apache.hadoop.hdds.scm.protocolPB.ContainerCommandResponseBuilders.getContainerCommandResponse;
import static org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils.getBlockMapKey;
import static org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils.getRequestKey;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.storage.DomainPeer;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.net.unix.DomainSocket;
import org.apache.hadoop.ozone.container.common.helpers.ContainerMetrics;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.DispatcherContext;
import org.apache.hadoop.util.Daemon;
import org.apache.hadoop.util.LimitInputStream;
import org.apache.hadoop.util.Time;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class for processing incoming/outgoing requests.
 */
final class Receiver implements Runnable {
  public static final Logger LOG = LoggerFactory.getLogger(Receiver.class);

  private DomainPeer peer;
  private final XceiverServerDomainSocket domainSocketServer;
  private final ContainerDispatcher dispatcher;
  private final ContainerMetrics metrics;
  private final InputStream socketIn;
  private OutputStream socketOut;
  private final int bufferSize;
  private final ThreadPoolExecutor readExecutors;
  private DataInputStream input;
  // Responses wait here for this connection's writer thread, so a client that stops reading holds no executor thread.
  private final BlockingQueue<TaskEntry> responses = new LinkedBlockingQueue<>();
  // Requests of this connection that are on the executor or in responses.
  private final Semaphore inFlight;
  // Shared by all connections of the server; bounds the block files and responses held for clients that do not read.
  private final Semaphore responseSlots;
  private volatile boolean closed;

  public static Receiver create(DomainPeer peer, ConfigurationSource conf, XceiverServerDomainSocket server,
      ContainerDispatcher dispatcher, ThreadPoolExecutor executor, Semaphore responseSlots, ContainerMetrics metrics)
      throws IOException {
    return new Receiver(peer, conf, server, dispatcher, executor, responseSlots, metrics);
  }
  
  private Receiver(DomainPeer peer, ConfigurationSource conf, XceiverServerDomainSocket server,
      ContainerDispatcher dispatcher, ThreadPoolExecutor executor, Semaphore responseSlots, ContainerMetrics metrics)
      throws IOException {
    this.peer = peer;
    this.socketIn = peer.getInputStream();
    this.socketOut = peer.getOutputStream();
    this.domainSocketServer = server;
    this.dispatcher = dispatcher;
    this.readExecutors = executor;
    this.inFlight = new Semaphore(server.getMaxInFlightPerConnection());
    this.responseSlots = responseSlots;
    this.metrics = metrics;
    this.bufferSize = conf.getObject(OzoneClientConfig.class).getShortCircuitBufferSize();
  }

  @Override
  public void run() {
    long opsReceived = 0;
    final AtomicLong opsHandled = new AtomicLong(0);
    TaskEntry entry = null;
    Thread writer = null;
    long establishedTimeMs = -1;
    Throwable closeCause = null;
    try {
      domainSocketServer.addPeer(peer, Thread.currentThread(), this);
      establishedTimeMs = Time.monotonicNow();
      metrics.incLocalConnectionEstablished();
      input = new DataInputStream(new BufferedInputStream(socketIn, bufferSize));
      Thread receiver = Thread.currentThread();
      writer = new Daemon(() -> writeResponses(receiver));
      writer.setName(Thread.currentThread().getName() + "-writer");
      writer.start();

      // We process requests in a loop, and stay around for a short timeout.
      // This optimistic behaviour allows the other end to reuse connections.
      // Setting keepalive timeout to 0 disable this behavior.
      do {
        // Since we optimistically expect the next request, it's quite normal to get EOF here.
        entry = readRequest(input);

        acquire(inFlight, "an in-flight request slot", metrics::addLocalConnectionInFlightWaitNs);
        acquire(responseSlots, "a response slot", metrics::addLocalConnectionResponseSlotWaitNs);
        readExecutors.submit(new ProcessRequestTask(entry, opsHandled));
        ++opsReceived;
        // reset request variable
        entry = null;
      } while (peer != null && !peer.isClosed());
    } catch (Throwable t) {
      closeCause = t;
      // InterruptedException: the server is closing this connection while it waits for an in-flight slot
      if ((!(t instanceof SocketTimeoutException) && !(t instanceof EOFException))
          && !(t instanceof ClosedChannelException) && !(t instanceof InterruptedException)) {
        String s = "Receiver error"
            + ((entry == null) ? ", " : ", processing " + entry.getRequest().getCmdType() + " operation, " +
            "after received " + opsReceived + " ops and handled " + opsHandled.get() + " ops.");
        LOG.warn(s, t);
      }
    } finally {
      closed = true;
      if (writer != null) {
        writer.interrupt();
      }
      if (peer != null) {
        try {
          domainSocketServer.closePeer(peer);
        } catch (IOException e) {
          LOG.warn("Failed to close peer {}", peer, e);
        }
      }
      if (input != null) {
        IOUtils.closeStream(input);
      }
      if (establishedTimeMs >= 0) {
        final long lifetimeMs = Time.monotonicNow() - establishedTimeMs;
        metrics.localConnectionClosed(lifetimeMs, opsReceived);
        if (LOG.isDebugEnabled()) {
          LOG.debug("{} is closed with {} after {} ms, received {} ops and handled {} ops.", peer,
              closeCause == null ? "peer closed" : closeCause.getClass().getName(), lifetimeMs, opsReceived,
              opsHandled.get());
        }
      }
    }
  }

  /** Read the request. **/
  private TaskEntry readRequest(DataInputStream in) throws IOException {
    // first short is DATA_TRANSFER_VERSION
    final short version = in.readShort();
    if (version != DATA_TRANSFER_VERSION) {
      throw new IOException("Version Mismatch (Expected: " +
          DATA_TRANSFER_VERSION  + ", Received: " +  version + " )");
    }
    long startTime = System.nanoTime();
    // second short is ContainerProtos#Type
    final short typeNumber = in.readShort();
    ContainerProtos.Type type = ContainerProtos.Type.forNumber(typeNumber);

    ContainerCommandRequestProto requestProto =
        ContainerCommandRequestProto.parseFrom(vintPrefixed(in));
    if (requestProto.getCmdType() != type) {
      throw new IOException("Type mismatch, " + type + " in header while " + requestProto.getCmdType() +
          " in request body");
    }
    TaskEntry entry = new TaskEntry(requestProto, startTime);
    return entry;
  }

  public static InputStream vintPrefixed(final DataInputStream input)
      throws IOException {
    final int firstByte = input.read();
    int size = CodedInputStream.readRawVarint32(firstByte, input);
    assert size >= 0;
    return new LimitInputStream(input, size);
  }

  /** Process the request. **/
  public class ProcessRequestTask implements Runnable {
    private final TaskEntry entry;
    private final ContainerCommandRequestProto request;
    private final AtomicLong counter;

    ProcessRequestTask(TaskEntry entry, AtomicLong counter) {
      this.entry = entry;
      this.request = entry.getRequest();
      this.counter = counter;
      this.entry.setInQueueStartTimeNs();
    }

    @Override
    public void run() {
      entry.setOutQueueStartTimeNs();
      ContainerProtos.Type type = request.getCmdType();
      if (isSupportedCmdType(type)) {
        metrics.incContainerLocalOpsMetrics(type);
        metrics.incContainerLocalOpsInQueueLatencies(type, entry.getInQueueTimeNs());
      }
      Span span = TracingUtil.importAndCreateSpan("Receiver." + type.name(),
          request.getTraceID());
      try (Scope ignore = span.makeCurrent()) {
        ContainerCommandResponseProto responseProto;
        final DispatcherContext context =
            DispatcherContext.newBuilder(DispatcherContext.Op.HANDLE_SHORT_CIRCUIT_READ).build();
        if (isSupportedCmdType(type)) {
          responseProto = dispatcher.dispatch(request, context);
        } else {
          responseProto = getContainerCommandResponse(request, ContainerProtos.Result.UNSUPPORTED_REQUEST,
              "This command is not supported through DomainSocket channel.")
              .build();
        }
        if (responseProto.getResult() == ContainerProtos.Result.SUCCESS && type == ContainerProtos.Type.GetBlock
            && responseProto.getGetBlock().getShortCircuitAccessGranted()) {
          // get FileDescriptor
          RandomAccessFile file = context.getShortCircuitBlockFile();
          Objects.requireNonNull(file,
              "Failed to get block file for block " + request.getGetBlock().getBlockID());
          entry.setFile(file);
        }
        entry.setResponse(responseProto);
        queueResponse(entry);
      } catch (Throwable e) {
        LOG.error("Failed to processRequest {} {} {}", type, request.getClientId(), request.getCallId(), e);
        // no response is sent for this request
        closeFile(entry);
        releaseSlot();
      } finally {
        span.end();
        counter.incrementAndGet();
      }
    }
  }

  private void queueResponse(TaskEntry entry) {
    responses.add(entry);
    if (closed) {
      // the writer may have exited already
      closeQueued();
    }
  }

  /** Runs on this connection's writer thread until the connection is closed. **/
  private void writeResponses(Thread receiver) {
    try {
      while (!closed) {
        TaskEntry entry = responses.take();
        try {
          if (closed || peer.isClosed()) {
            closeFile(entry);
          } else {
            sendResponse(entry);
          }
        } finally {
          releaseSlot();
        }
      }
    } catch (InterruptedException e) {
      // the connection is closed
    } finally {
      if (!closed) {
        // the writer failed on a live connection; close it, or the Receiver would wait for slots that never return
        IOUtils.closeStream(peer);
        receiver.interrupt();
      }
      closeQueued();
    }
  }

  private void closeQueued() {
    TaskEntry entry;
    while ((entry = responses.poll()) != null) {
      closeFile(entry);
      releaseSlot();
    }
  }

  private void acquire(Semaphore semaphore, String slot, LongConsumer waitNs) throws InterruptedException {
    if (!semaphore.tryAcquire()) {
      final long startNs = System.nanoTime();
      semaphore.acquire();
      final long elapsedNs = System.nanoTime() - startNs;
      waitNs.accept(elapsedNs);
      domainSocketServer.warnIfSlowSlotWait(slot, peer, elapsedNs);
    }
  }

  private void releaseSlot() {
    responseSlots.release();
    inFlight.release();
  }

  void sendResponse(TaskEntry entry) {
    byte[] buf = new byte[1];
    buf[0] = DATA_TRANSFER_MAGIC_CODE;
    ContainerCommandResponseProto responseProto = entry.getResponse();
    ContainerProtos.Type type = responseProto.getCmdType();
    try {
      entry.setSendStartTimeNs();
      RandomAccessFile file = entry.getFile();
      DataOutputStream output = new DataOutputStream(new BufferedOutputStream(socketOut, bufferSize));
      output.writeShort(DATA_TRANSFER_VERSION);
      output.writeShort(type.getNumber());
      responseProto.writeDelimitedTo(output);
      if (LOG.isDebugEnabled()) {
        LOG.debug("send response size {} for request {} through {}", responseProto.getSerializedSize(),
            getRequestKey(entry.getRequest()), peer.getDomainSocket());
      }
      output.flush();
      if (file != null) {
        // send FileDescriptor
        FileDescriptor[] fds = new FileDescriptor[1];
        fds[0] = file.getFD();
        DomainSocket sock = peer.getDomainSocket();
        // this API requires send at least one byte buf.
        sock.sendFileDescriptors(fds, buf, 0, buf.length);
        if (LOG.isDebugEnabled()) {
          LOG.debug("{} send fd for {}", peer.getDomainSocket(), getBlockMapKey(entry.getRequest()));
        }
      }
    } catch (Throwable e) {
      LOG.error("Failed to send response {} {}", responseProto.getCmdType(), peer.getDomainSocket(), e);
      // A partial response frame may already be on the wire; close the peer so the next response is not appended to it.
      IOUtils.closeStream(peer);
    } finally {
      entry.setSendFinishTimeNs();
      closeFile(entry);
      if (LOG.isDebugEnabled()) {
        LOG.debug("Request {} {}, receive {} ns, in queue {} ns, " +
                " handle {} ns, send out {} ns, total {} ns", type, getRequestKey(entry.getRequest()),
            entry.getReceiveTimeNs(), entry.getInQueueTimeNs(),
            entry.getProcessTimeNs(), entry.getSendTimeNs(), entry.getTotalTimeNs());
      }
      if (isSupportedCmdType(type)) {
        metrics.incContainerLocalOpsLatencies(type, entry.getTotalTimeNs());
      }
    }
  }

  private static void closeFile(TaskEntry entry) {
    if (entry.getFile() != null) {
      try {
        entry.getFile().close();
      } catch (IOException e) {
        LOG.warn("Failed to close block file for {}", getBlockMapKey(entry.getRequest()), e);
      }
    }
  }

  private boolean isSupportedCmdType(ContainerProtos.Type type) {
    return type == ContainerProtos.Type.GetBlock || type == ContainerProtos.Type.Echo;
  }

  static class TaskEntry {
    private ContainerCommandRequestProto request;
    private ContainerCommandResponseProto response;
    private RandomAccessFile file;
    private long receiveStartTimeNs;
    private long inQueueStartTimeNs;
    private long outQueueStartTimeNs;
    private long sendStartTimeNs;
    private long sendFinishTimeNs;

    TaskEntry(ContainerCommandRequestProto requestProto, long startTimeNs) {
      this.request = requestProto;
      this.receiveStartTimeNs = startTimeNs;
    }

    public ContainerCommandResponseProto getResponse() {
      return response;
    }

    public RandomAccessFile getFile() {
      return file;
    }

    public ContainerCommandRequestProto getRequest() {
      return request;
    }

    public void setInQueueStartTimeNs() {
      inQueueStartTimeNs = System.nanoTime();
    }

    public void setOutQueueStartTimeNs() {
      outQueueStartTimeNs = System.nanoTime();
    }

    public long getReceiveTimeNs() {
      return inQueueStartTimeNs - receiveStartTimeNs;
    }

    public long getInQueueTimeNs() {
      return outQueueStartTimeNs - inQueueStartTimeNs;
    }

    public long getProcessTimeNs() {
      return sendStartTimeNs - outQueueStartTimeNs;
    }

    public long getSendTimeNs() {
      return sendFinishTimeNs - sendStartTimeNs;
    }

    public void setResponse(ContainerCommandResponseProto responseProto) {
      this.response = responseProto;
    }

    public void setFile(RandomAccessFile f) {
      this.file = f;
    }

    public void setSendStartTimeNs() {
      this.sendStartTimeNs = System.nanoTime();
    }

    public void setSendFinishTimeNs() {
      this.sendFinishTimeNs = System.nanoTime();
    }

    public long getTotalTimeNs() {
      return this.sendFinishTimeNs - this.receiveStartTimeNs;
    }
  }
}
