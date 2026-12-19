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

package org.apache.hadoop.hdds;

import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type.GetBlock;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type.ReadChunk;
import static org.apache.hadoop.hdds.scm.XceiverClientShortCircuit.vintPrefixed;
import static org.apache.hadoop.hdds.scm.protocolPB.ContainerCommandResponseBuilders.MAX_ECHO_PAYLOAD_SIZE;
import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.google.common.collect.Maps;
import com.google.common.primitives.Bytes;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.XceiverClientShortCircuit;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.protocolPB.ContainerCommandResponseBuilders;
import org.apache.hadoop.hdds.scm.storage.DomainSocketFactory;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.net.unix.DomainSocket;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.ChunkBuffer;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.checksum.ContainerChecksumTreeManager;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.hadoop.ozone.container.common.helpers.ContainerMetrics;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.impl.HddsDispatcher;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.common.interfaces.Handler;
import org.apache.hadoop.ozone.container.common.interfaces.VolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.transport.server.XceiverServerDomainSocket;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.DispatcherContext;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.StorageVolume;
import org.apache.hadoop.ozone.container.common.volume.VolumeChoosingPolicyFactory;
import org.apache.hadoop.ozone.container.common.volume.VolumeSet;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.utils.FaultInjectorImpl;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.slf4j.LoggerFactory;

/**
 * Tests the XceiverServerDomainSocket class.
 * Add Environment variables
 *   LD_LIBRARY_PATH=$PROJECT_DIR$/target/native-lib
 *   DYLD_LIBRARY_PATH=$PROJECT_DIR$/target/native-lib
 *   to intellij run configuration to run it locally.
 *   Dynamically set the java.library.path in java code doesn't affect the library loading
 */
@Timeout(300)
public class TestXceiverServerDomainSocket {
  private final InetSocketAddress localhost = InetSocketAddress.createUnresolved("localhost", 10000);
  @TempDir
  private File dir;

  private final ThreadPoolExecutor readExecutors = new ThreadPoolExecutor(1, 1,
      60, TimeUnit.SECONDS,
      new LinkedBlockingQueue<>());

  private static OzoneConfiguration conf;
  private static ContainerMetrics metrics;
  private static int readTimeout;
  private static int writeTimeout;
  private static VolumeChoosingPolicy volumeChoosingPolicy;

  @BeforeAll
  public static void setup() {
    // enable short-circuit read
    conf = new OzoneConfiguration();
    OzoneClientConfig clientConfig = conf.getObject(OzoneClientConfig.class);
    clientConfig.setShortCircuit(true);
    clientConfig.setShortCircuitReadDisableInterval(1000);
    DomainSocket.disableBindPathValidation();
    conf.setFromObject(clientConfig);
    DefaultMetricsSystem.setMiniClusterMode(true);
    metrics = ContainerMetrics.create(conf);
    readTimeout = 5 * 1000;
    writeTimeout = 5 * 1000;
    volumeChoosingPolicy = VolumeChoosingPolicyFactory.getPolicy(conf);
  }

  @Test
  public void testIllegalDomainPathConfiguration() {
    // empty domain path
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, "");
    try {
      DomainSocketFactory.getInstance(conf);
      fail("Domain path is empty.");
    } catch (Throwable e) {
      assertTrue(e instanceof IllegalArgumentException);
      assertTrue(e.getMessage().contains("ozone.domain.socket.path is not set"));
    }

    // non-existing domain parent path
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir.getAbsolutePath() + System.nanoTime(), "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    try {
      new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
      fail("non-existing domain parent path.");
    } catch (Throwable e) {
      assertTrue(e.getCause() instanceof IOException);
      assertTrue(e.getMessage().contains("No such file or directory"));
    } finally {
      factory.close();
    }
  }

  @Test
  public void testExistingDomainPath() {
    // an existing domain path, the existing file is override and changed from a normal file to a socket file
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    try {
      File file = new File(dir, "ozone-socket");
      assertTrue(file.createNewFile());
      new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
    } catch (Throwable e) {
      fail("an existing domain path is supported but not recommended.");
    } finally {
      factory.close();
    }
  }

  /**
   * This can be run locally instead of CI, without call DomainSocket.disableBindPathValidation().
   */
  public void testDomainPathPermission() {
    // write from everyone is not allowed (permission too open)
    assertTrue(dir.setWritable(true, false));
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    try {
      new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
      fail("write from everyone is not allowed.");
    } catch (Throwable e) {
      assertTrue(e.getCause() instanceof IOException);
      assertTrue(e.getMessage().contains("It is not protected because it is world-writable"));
    } finally {
      factory.close();
    }

    // write from owner is required
    assertTrue(dir.setWritable(false, false));
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir, "ozone-socket").getAbsolutePath());
    factory = DomainSocketFactory.getInstance(conf);
    try {
      new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
      fail("write from owner is required.");
    } catch (Throwable e) {
      assertTrue(e.getCause() instanceof IOException);
      assertTrue(e.getMessage().contains("Permission denied"));
    } finally {
      factory.close();
    }

    // write from owner is required
    assertTrue(dir.setWritable(true, true));
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir, "ozone-socket-write").getAbsolutePath());
    factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = null;
    try {
      server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
    } catch (Throwable e) {
      fail("write from owner is required.");
    } finally {
      factory.close();
      if (server != null) {
        server.stop();
      }
    }

    // execute from owner is required
    assertTrue(dir.setExecutable(false, true));
    assertTrue(dir.setWritable(true, true));
    assertTrue(dir.setReadable(true, true));
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir, "ozone-socket-execute").getAbsolutePath());
    factory = DomainSocketFactory.getInstance(conf);
    try {
      new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
      fail("execute from owner is required.");
    } catch (Throwable e) {
      assertTrue(e.getCause() instanceof IOException);
      assertTrue(e.getMessage().contains("Permission denied"));
    } finally {
      factory.close();
      dir.setExecutable(true, true);
    }

    // read from owner is not required
    assertTrue(dir.setExecutable(true, true));
    assertTrue(dir.setWritable(true, true));
    assertTrue(dir.setReadable(false, true));
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH,
        new File(dir, "ozone-socket-read").getAbsolutePath());
    factory = DomainSocketFactory.getInstance(conf);
    try {
      server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
          conf, null, readExecutors, metrics, factory);
    } catch (Throwable e) {
      fail("read from owner is not required.");
    } finally {
      factory.close();
      dir.setReadable(true, true);
      if (server != null) {
        server.stop();
      }
    }
  }

  /**
   * Test connection and read/write.
   * On Linux, when there is still open file handle of a deleted file, the file handle remains open and can still
   * be used to read and write the file.
   */
  @ParameterizedTest
  @CsvSource({
      "true, true",
      "true, false",
      "false, true",
      "false, false",
  })
  public void testReadWrite(boolean deleteFileBeforeRead, boolean deleteFileDuringRead) throws IOException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    ContainerMetrics containerMetrics = ContainerMetrics.create(conf);
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, containerMetrics, factory);
    DomainSocket sock = null;
    try {
      File volume = new File(dir, "dn-volume");
      server.setContainerDispatcher(createDispatcherAndPrepareData(volume, server, containerMetrics));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      assertTrue(sock.isOpen());

      // send request
      final DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
      outputStream.writeShort(GetBlock.getNumber());
      getBlockRequest().writeDelimitedTo(outputStream);
      outputStream.flush();

      // receive response
      final DataInputStream inputStream = new DataInputStream(sock.getInputStream());
      short ret = inputStream.readShort();
      assertEquals(OzoneClientConfig.DATA_TRANSFER_VERSION, ret);
      ret = inputStream.readShort();
      assertEquals(ContainerProtos.Type.GetBlock.getNumber(), ret);
      ContainerProtos.ContainerCommandResponseProto responseProto =
          ContainerProtos.ContainerCommandResponseProto.parseFrom(vintPrefixed(inputStream));

      assertEquals(ContainerProtos.Type.GetBlock.getNumber(), responseProto.getCmdType().getNumber());
      ContainerProtos.GetBlockResponseProto getBlockResponseProto = responseProto.getGetBlock();
      assertEquals(ContainerProtos.Result.SUCCESS, responseProto.getResult());
      assertTrue(getBlockResponseProto.getShortCircuitAccessGranted());

      // read FSD from domainSocket
      FileInputStream[] fis = new FileInputStream[1];
      byte[] buf = new byte[1];
      sock.recvFileInputStreams(fis, buf, 0, buf.length);
      assertNotNull(fis[0]);

      if (deleteFileBeforeRead) {
        FileUtils.deleteDirectory(volume);
      }
      // read file content
      FileChannel dataIn = fis[0].getChannel();
      int chunkSize = 1024 * 1024;
      dataIn.position(0);
      ByteBuffer dataBuf = ByteBuffer.allocate(chunkSize / 2);
      // a closed socket doesn't impact file stream
      sock.close();
      int readSize = dataIn.read(dataBuf);
      assertEquals(chunkSize / 2, readSize);
      if (deleteFileDuringRead) {
        FileUtils.deleteDirectory(volume);
      }
      dataBuf.flip();
      readSize = dataIn.read(dataBuf);
      assertEquals(chunkSize / 2, readSize);
      dataBuf.flip();
      readSize = dataIn.read(dataBuf);
      assertEquals(-1, readSize);

      // check metrics
      assertEquals(1, containerMetrics.getContainerLocalOpsMetrics(ContainerProtos.Type.GetBlock));
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * Test concurrent read/write.
   */
  @Test
  public void testConcurrentReadWrite() throws IOException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    ContainerMetrics containerMetrics = ContainerMetrics.create(conf);
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, containerMetrics, factory);
    try {
      File volume = new File(dir, "dn-volume");
      server.setContainerDispatcher(createDispatcherAndPrepareData(volume, server, containerMetrics));
      server.start();
      int count = 5;

      Runnable task = () -> {
        DomainSocket sock = null;
        try {
          sock = factory.createSocket(readTimeout, writeTimeout, localhost);
          assertTrue(sock.isOpen());

          // send request
          final DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
          outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
          outputStream.writeShort(GetBlock.getNumber());
          getBlockRequest().writeDelimitedTo(outputStream);
          outputStream.flush();

          // receive response
          final DataInputStream inputStream = new DataInputStream(sock.getInputStream());
          short ret = inputStream.readShort();
          assertEquals(OzoneClientConfig.DATA_TRANSFER_VERSION, ret);
          ret = inputStream.readShort();
          assertEquals(ContainerProtos.Type.GetBlock.getNumber(), ret);
          ContainerProtos.ContainerCommandResponseProto responseProto =
              ContainerProtos.ContainerCommandResponseProto.parseFrom(vintPrefixed(inputStream));

          assertEquals(ContainerProtos.Type.GetBlock.getNumber(), responseProto.getCmdType().getNumber());
          ContainerProtos.GetBlockResponseProto getBlockResponseProto = responseProto.getGetBlock();
          assertEquals(ContainerProtos.Result.SUCCESS, responseProto.getResult());
          assertTrue(getBlockResponseProto.getShortCircuitAccessGranted());

          // read FSD from domainSocket
          FileInputStream[] fis = new FileInputStream[1];
          byte[] buf = new byte[1];
          sock.recvFileInputStreams(fis, buf, 0, buf.length);
          assertNotNull(fis[0]);

          // read file content
          FileChannel dataIn = fis[0].getChannel();
          int chunkSize = 1024 * 1024;
          dataIn.position(0);
          ByteBuffer dataBuf = ByteBuffer.allocate(chunkSize / 2);
          // a closed socket doesn't impact file stream
          sock.close();
          int readSize = dataIn.read(dataBuf);
          assertEquals(chunkSize / 2, readSize);

          dataBuf.flip();
          readSize = dataIn.read(dataBuf);
          assertEquals(chunkSize / 2, readSize);
          dataBuf.flip();
          readSize = dataIn.read(dataBuf);
          assertEquals(-1, readSize);
        } catch (IOException e) {
          e.printStackTrace();
          fail("should fail due to IOException");
        } finally {
          IOUtils.closeQuietly(sock);
        }
      };

      Thread[] threads = new Thread[count];
      for (int i = 0; i < count; i++) {
        threads[i] = new Thread(task);
      }
      for (int i = 0; i < count; i++) {
        threads[i].start();
      }
      for (int i = 0; i < count; i++) {
        try {
          threads[i].join();
        } catch (InterruptedException e) {
        }
      }

      // check metrics
      assertEquals(count, containerMetrics.getContainerLocalOpsMetrics(ContainerProtos.Type.GetBlock));
    } finally {
      factory.close();
      server.stop();
    }
  }

  /**
   * Test server is not listening.
   */
  @Test
  public void testServerNotListening() {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    DomainSocket sock = null;
    try {
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
    } catch (IOException e) {
      assertTrue(e instanceof ConnectException);
      assertTrue(e.getMessage().contains("connect(2) error: No such file or directory"));
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
    }
  }

  /**
   * Test server is not started to accept new connection.
   * Although socket can be created, read will fail, write can succeed.
   */
  @Test
  public void testServerNotStart() {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    DataOutputStream outputStream = null;
    DataInputStream inputStream = null;
    try {
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      assertTrue(sock.isOpen());
      // send request
      outputStream = new DataOutputStream(sock.getOutputStream());
      outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
      outputStream.writeShort(GetBlock.getNumber());
      getBlockRequest().writeDelimitedTo(outputStream);
      outputStream.flush();

      inputStream = new DataInputStream(sock.getInputStream());
      inputStream.readShort();
    } catch (IOException e) {
      assertTrue(e instanceof SocketTimeoutException);
      assertTrue(e.getMessage().contains("read(2) error: Resource temporarily unavailable"));
    } finally {
      factory.close();
      IOUtils.closeQuietly(outputStream);
      IOUtils.closeQuietly(inputStream);
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  @Test
  public void testReadTimeout() throws InterruptedException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    conf.set(OzoneConfigKeys.OZONE_CLIENT_READ_TIMEOUT, "2s");
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    try {
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      assertTrue(sock.isOpen());

      // server will close the DomainSocket if there is no message from client in OZONE_CLIENT_READ_TIMEOUT
      Thread.sleep(2 * 1000);
      // send request
      final DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
      outputStream.writeShort(GetBlock.getNumber());
      getBlockRequest().writeDelimitedTo(outputStream);
      outputStream.flush();
    } catch (IOException e) {
      assertTrue(e instanceof SocketException);
      assertTrue(e.getMessage().contains("write(2) error: Broken pipe"));
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * When Domain Socket is created but Receiver thread is not started, client read will block until
   * read timeout happens.
   */
  @Test
  public void testReceiverDaemonStartSlow() {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    FaultInjectorImpl injector = new FaultInjectorImpl();
    server.setInjector(injector);
    DomainSocket sock = null;
    DataInputStream dataIn = null;
    try {
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      dataIn = new DataInputStream(sock.getInputStream());
      dataIn.read();
      fail("should fail due to Receiver thread is not started");
    } catch (IOException e) {
      assertTrue(e instanceof SocketTimeoutException);
      assertTrue(e.getMessage().contains("read(2) error: Resource temporarily unavailable"));
    } finally {
      factory.close();
      IOUtils.closeQuietly(dataIn);
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  @Test
  public void testMaxXceiverCount() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DatanodeConfiguration datanodeConfiguration = conf.getObject(DatanodeConfiguration.class);
    datanodeConfiguration.setNumReadThreadPerVolume(1);
    conf.setFromObject(datanodeConfiguration);
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    List<DomainSocket> list = new ArrayList<>();
    GenericTestUtils.LogCapturer logCapturer =
        GenericTestUtils.LogCapturer.captureLogs(XceiverServerDomainSocket.LOG);
    final long establishedBefore = metrics.getLocalConnectionEstablished();
    final long rejectedBefore = metrics.getLocalConnectionRejected();
    final int openBefore = metrics.getLocalConnectionOpen();
    try {
      server.start();
      // test max allowed xceiver count(5)
      int count = 6;
      for (int i = 1; i <= count; i++) {
        DomainSocket sock = factory.createSocket(readTimeout, writeTimeout, localhost);
        list.add(sock);
      }

      Thread.sleep(5000);
      assertTrue(logCapturer.getOutput().contains("Xceiver count exceeds the limit " + (count - 1)));
      assertEquals(count - 1, metrics.getLocalConnectionEstablished() - establishedBefore);
      assertEquals(1, metrics.getLocalConnectionRejected() - rejectedBefore);
      assertEquals(count - 1, metrics.getLocalConnectionOpen() - openBefore);
      DomainSocket lastSock = list.get(list.size() - 1);
      // although remote peer is already closed due to limit exhausted, sock.isOpen() is still true.
      // Only when client read/write socket stream, there will be exception or -1 returned.
      assertTrue(lastSock.isOpen());

      // write to first 5 sockets should be OK
      for (int i = 0; i <= count - 2; i++) {
        DomainSocket sock = list.get(i);
        assertTrue(sock.isOpen());
        sock.getOutputStream().write(1);
        sock.getOutputStream().flush();
        sock.close();
        assertFalse(sock.isOpen());
      }

      // read a broken pipe will return -1
      int data = lastSock.getInputStream().read();
      assertEquals(-1, data);

      // write the last socket should fail
      try {
        lastSock.getOutputStream().write(1);
        lastSock.getOutputStream().flush();
        fail("Write to a peer closed socket should fail");
      } catch (Exception e) {
        assertTrue(e instanceof SocketException);
        assertTrue(e.getMessage().contains("write(2) error: Broken pipe"));
      }
      lastSock.close();
      assertFalse(lastSock.isOpen());

      // the rejected connection must not hold a slot once every accepted connection is closed
      GenericTestUtils.waitFor(() -> Thread.getAllStackTraces().keySet().stream()
          .noneMatch(t -> t.getName().contains(XceiverServerDomainSocket.class.getSimpleName() + "@")), 100, 10000);
      assertThat(server.getXceiverCount()).isZero();
      GenericTestUtils.waitFor(() -> metrics.getLocalConnectionOpen() == openBefore, 100, 10000);
    } finally {
      factory.close();
      server.stop();
    }
  }

  /**
   * A failed accept(), for example with no file descriptor left, is retried after a pause instead of at once.
   */
  @Test
  public void testAcceptFailureIsRetriedAfterPause() throws Exception {
    conf.set(ScmConfigKeys.HDDS_DATANODE_DIR_KEY, dir.getAbsolutePath());
    AtomicInteger accepts = new AtomicInteger();
    DomainSocket listener = mock(DomainSocket.class, RETURNS_DEEP_STUBS);
    when(listener.accept()).thenAnswer(invocation -> {
      accepts.incrementAndGet();
      throw new SocketException("accept(2) error: Too many open files");
    });
    DomainSocketFactory factory = mock(DomainSocketFactory.class);
    when(factory.isServiceEnabled()).thenReturn(true);
    when(factory.isServiceReady()).thenReturn(true);
    XceiverServerDomainSocket server;
    try (MockedStatic<DomainSocket> domainSocket = mockStatic(DomainSocket.class)) {
      domainSocket.when(() -> DomainSocket.bindAndListen(any())).thenReturn(listener);
      server = new XceiverServerDomainSocket(randomDatanodeDetails(), conf, null, readExecutors, metrics, factory);
    }
    try {
      server.start();
      GenericTestUtils.waitFor(() -> accepts.get() > 0, 10, 5000);
      Thread.sleep(500);
      assertTrue(accepts.get() <= 2, "accept() was called " + accepts.get() + " times");
    } finally {
      server.stop();
    }
  }

  /**
   * When server receives any message which doesn't follow the version, request type, request body sequence, server
   * will treat it as a critical error, close the connection.
   */
  @Test
  public void testSendIrrelevantMessage() {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    DataOutputStream outputStream = null;
    String data = "hello world";
    try {
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      outputStream = new DataOutputStream(sock.getOutputStream());
      outputStream.write(data.getBytes(StandardCharsets.UTF_8));
      outputStream.flush();
      sock.getInputStream().read();
    } catch (IOException e) {
      assertTrue(e instanceof EOFException);
    } finally {
      factory.close();
      IOUtils.closeQuietly(outputStream);
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  @Test
  public void testSendUnsupportedRequest() throws IOException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    try {
      File volume = new File(dir, "dn-volume");
      server.setContainerDispatcher(createDispatcherAndPrepareData(volume, server, metrics));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      final DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
      outputStream.writeShort(ReadChunk.getNumber());
      ContainerTestHelper.getDummyCommandRequestProto(ReadChunk).writeDelimitedTo(outputStream);
      outputStream.flush();

      // receive response
      final DataInputStream inputStream = new DataInputStream(sock.getInputStream());
      short ret = inputStream.readShort();
      assertEquals(OzoneClientConfig.DATA_TRANSFER_VERSION, ret);
      ret = inputStream.readShort();
      assertEquals(ContainerProtos.Type.ReadChunk.getNumber(), ret);
      ContainerProtos.ContainerCommandResponseProto responseProto =
          ContainerProtos.ContainerCommandResponseProto.parseFrom(vintPrefixed(inputStream));
      assertSame(ContainerProtos.Result.UNSUPPORTED_REQUEST, responseProto.getResult());
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * If a response send fails partway, the server closes the connection instead of writing the next response after
   * the truncated frame.
   */
  @Test
  public void testConnectionClosedAfterFailedResponse() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    conf.set(OzoneConfigKeys.OZONE_CLIENT_READ_TIMEOUT, "1m");
    conf.set(OzoneConfigKeys.OZONE_CLIENT_WRITE_TIMEOUT, "1s");
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    GenericTestUtils.LogCapturer logCapturer = GenericTestUtils.LogCapturer.captureLogs(
        LoggerFactory.getLogger(XceiverServerDomainSocket.class.getPackage().getName() + ".Receiver"));
    try {
      server.setContainerDispatcher(createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      // Do not read from the socket until the first send hits the 1 s write timeout with a full kernel buffer.
      int payloadSize = 4 * 1024 * 1024;
      ContainerProtos.ContainerCommandRequestProto second = getEchoRequest(0);
      sendRequest(outputStream, getEchoRequest(payloadSize));
      sendRequest(outputStream, second);
      GenericTestUtils.waitFor(() -> logCapturer.getOutput().contains("Failed to send response"), 100, 30000);

      ByteArrayOutputStream received = new ByteArrayOutputStream();
      IOUtils.copy(sock.getInputStream(), received);
      ByteArrayOutputStream secondFrame = new ByteArrayOutputStream();
      DataOutputStream frameOutput = new DataOutputStream(secondFrame);
      frameOutput.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
      frameOutput.writeShort(ContainerProtos.Type.Echo.getNumber());
      ContainerCommandResponseBuilders.getEchoResponse(second).writeDelimitedTo(frameOutput);
      assertThat(received.toByteArray()).hasSizeLessThan(payloadSize);
      assertThat(Bytes.indexOf(received.toByteArray(), secondFrame.toByteArray()))
          .as("position of the second response").isEqualTo(-1);
    } finally {
      logCapturer.stopCapturing();
      conf.unset(OzoneConfigKeys.OZONE_CLIENT_READ_TIMEOUT);
      conf.unset(OzoneConfigKeys.OZONE_CLIENT_WRITE_TIMEOUT);
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * Echo and a failed GetBlock carry no block file. Their responses are sent without an error on the datanode.
   */
  @Test
  public void testResponseWithoutBlockFile() throws IOException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    // Receiver is package-private, so its logger is looked up by name
    GenericTestUtils.LogCapturer logCapturer = GenericTestUtils.LogCapturer.captureLogs(
        LoggerFactory.getLogger(XceiverServerDomainSocket.class.getPackage().getName() + ".Receiver"));
    DomainSocket sock = null;
    try {
      server.setContainerDispatcher(createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      DataInputStream inputStream = new DataInputStream(sock.getInputStream());

      sendRequest(outputStream, getEchoRequest());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(inputStream).getResult());
      sendRequest(outputStream, getBlockRequest(2, true));
      assertEquals(ContainerProtos.Result.NO_SUCH_BLOCK, receiveResponse(inputStream).getResult());

      // the single read thread handles requests in order, so the ones above are done once this one is answered
      sendRequest(outputStream, getBlockRequest(1, true));
      assertTrue(receiveResponse(inputStream).getGetBlock().getShortCircuitAccessGranted());
      receiveBlockFile(sock);
      assertFalse(logCapturer.getOutput().contains("Failed to processRequest"), logCapturer.getOutput());
    } finally {
      logCapturer.stopCapturing();
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * A GetBlock without the short-circuit flag gets a SUCCESS response that grants no access and carries no file.
   */
  @Test
  public void testGetBlockWithoutShortCircuitAccess() throws IOException {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    try {
      server.setContainerDispatcher(createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      DataInputStream inputStream = new DataInputStream(sock.getInputStream());

      sendRequest(outputStream, getBlockRequest(1, false));
      ContainerProtos.ContainerCommandResponseProto responseProto = receiveResponse(inputStream);
      assertEquals(ContainerProtos.Result.SUCCESS, responseProto.getResult());
      assertTrue(responseProto.getGetBlock().hasBlockData());
      assertFalse(responseProto.getGetBlock().getShortCircuitAccessGranted());

      // no file descriptor was sent above, so the next response on the same connection is read in sync
      sendRequest(outputStream, getBlockRequest(1, true));
      assertTrue(receiveResponse(inputStream).getGetBlock().getShortCircuitAccessGranted());
      receiveBlockFile(sock);
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * The short-circuit client closes the block file stream of a GetBlock that its caller gave up on,
   * whether the caller stops waiting before the response arrives or rejects the response after it arrived.
   */
  @Test
  public void testClientReleasesStreamOfAbandonedRequest() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    XceiverClientShortCircuit client = null;
    try {
      server.setContainerDispatcher(createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics));
      server.start();
      XceiverClientShortCircuit c = new XceiverClientShortCircuit(MockPipeline.createSingleNodePipeline(), conf,
          MockDatanodeDetails.randomDatanodeDetails());
      List<FileInputStream> received = Collections.synchronizedList(new ArrayList<>());
      FieldUtils.writeField(c, "blockStreamCache", new ConcurrentHashMap<Object, FileInputStream>() {
        @Override
        public FileInputStream put(Object key, FileInputStream value) {
          received.add(value);
          return super.put(key, value);
        }
      }, true);
      c.connect();
      // close() fails on a client that never connected, so only a connected client is closed in finally
      client = c;

      // the server answers in order on its single read thread, so this delays the responses of the next requests
      client.sendCommandInternal(getEchoRequest().toBuilder()
          .setClientId(client.getClientId())
          .setCallId(client.getCallId())
          .setEcho(ContainerProtos.EchoRequestProto.newBuilder().setSleepTimeMs(500))
          .build());

      // the caller stops waiting before the response arrives
      ContainerProtos.ContainerCommandRequestProto interrupted = getBlockRequestFor(client);
      Thread.currentThread().interrupt();
      assertThatThrownBy(() -> c.sendCommand(interrupted, null)).isInstanceOf(InterruptedIOException.class);
      assertThat(Thread.interrupted()).isTrue();

      // the caller rejects the response after it arrived
      ContainerProtos.ContainerCommandRequestProto rejected = getBlockRequestFor(client);
      assertThatThrownBy(() -> c.sendCommand(rejected, Collections.singletonList((request, response) -> {
        throw new IOException("rejected");
      }))).isInstanceOf(IOException.class).hasMessage("rejected");

      // responses arrive in order, so the ones above are handled once this one returns
      ContainerProtos.ContainerCommandRequestProto claimed = getBlockRequestFor(client);
      assertThat(client.sendCommand(claimed, null).getResult()).isEqualTo(ContainerProtos.Result.SUCCESS);
      assertThat(received).hasSize(3);
      long localID = claimed.getGetBlock().getBlockID().getLocalID();
      try (FileInputStream in = client.getFileInputStream(claimed.getCallId(), localID)) {
        assertThat(in).isSameAs(received.get(2));
        assertThat(in.getFD().valid()).isTrue();
      }
      assertThat(client.getFileInputStream(interrupted.getCallId(), localID)).isNull();
      assertThat(client.getFileInputStream(rejected.getCallId(), localID)).isNull();
      assertThat(received.get(0).getFD().valid()).isFalse();
      assertThat(received.get(1).getFD().valid()).isFalse();
    } finally {
      Thread.interrupted();
      if (client != null) {
        client.close();
      }
      factory.close();
      server.stop();
    }
  }

  /**
   * One short-circuit GetBlock is one container operation. The domain-socket read goes through Receiver and the
   * dispatcher, and NumOps, numGetBlock, and numLocalGetBlock each increase by 1.
   */
  @Test
  public void testShortCircuitGetBlockIncrementsNumOpsOnce() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    XceiverClientShortCircuit client = null;
    try {
      server.setContainerDispatcher(createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics));
      server.start();
      XceiverClientShortCircuit c = new XceiverClientShortCircuit(MockPipeline.createSingleNodePipeline(), conf,
          MockDatanodeDetails.randomDatanodeDetails());
      c.connect();
      client = c;

      long numOps = storageContainerCounter("NumOps");
      long numGetBlock = storageContainerCounter("numGetBlock");
      long numLocalGetBlock = storageContainerCounter("numLocalGetBlock");

      ContainerProtos.ContainerCommandRequestProto request = getBlockRequestFor(client);
      ContainerProtos.ContainerCommandResponseProto response = client.sendCommand(request, null);
      assertEquals(ContainerProtos.Result.SUCCESS, response.getResult());
      assertTrue(response.getGetBlock().getShortCircuitAccessGranted());
      long localID = request.getGetBlock().getBlockID().getLocalID();
      try (FileInputStream in = client.getFileInputStream(request.getCallId(), localID)) {
        assertNotNull(in);
      }

      assertEquals(numOps + 1, storageContainerCounter("NumOps"));
      assertEquals(numGetBlock + 1, storageContainerCounter("numGetBlock"));
      assertEquals(numLocalGetBlock + 1, storageContainerCounter("numLocalGetBlock"));
    } finally {
      if (client != null) {
        client.close();
      }
      factory.close();
      server.stop();
    }
  }

  /**
   * A connection whose responses are not read holds only its own threads. Requests of other connections are still
   * answered, and the connection gets no more requests dispatched than its in-flight limit.
   */
  @Test
  public void testUnreadResponsesDoNotDelayOtherConnections() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    conf.setInt(DatanodeConfiguration.DOMAIN_SOCKET_INFLIGHT_REQUESTS_PER_CONNECTION_KEY, 1);
    ContainerMetrics containerMetrics = ContainerMetrics.create(conf);
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, containerMetrics, factory);
    DomainSocket unread = null;
    DomainSocket other = null;
    try {
      server.setContainerDispatcher(
          createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, containerMetrics));
      server.start();
      // larger than the socket buffers, so writing a response waits until the client reads it
      unread = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream unreadOutput = new DataOutputStream(unread.getOutputStream());
      sendRequest(unreadOutput, getEchoRequest(MAX_ECHO_PAYLOAD_SIZE));
      sendRequest(unreadOutput, getEchoRequest(MAX_ECHO_PAYLOAD_SIZE));
      GenericTestUtils.waitFor(() -> containerMetrics.getContainerLocalOpsMetrics(ContainerProtos.Type.Echo) > 0,
          10, 5000);

      other = factory.createSocket(readTimeout, writeTimeout, localhost);
      sendRequest(new DataOutputStream(other.getOutputStream()), getBlockRequest(1, false));
      assertEquals(ContainerProtos.Result.SUCCESS,
          receiveResponse(new DataInputStream(other.getInputStream())).getResult());
      // the in-flight limit is one, so the second request waits until the first response is read
      assertThat(containerMetrics.getContainerLocalOpsMetrics(ContainerProtos.Type.Echo)).isEqualTo(1);

      DataInputStream unreadInput = new DataInputStream(unread.getInputStream());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(unreadInput).getResult());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(unreadInput).getResult());
    } finally {
      conf.unset(DatanodeConfiguration.DOMAIN_SOCKET_INFLIGHT_REQUESTS_PER_CONNECTION_KEY);
      factory.close();
      IOUtils.closeQuietly(unread);
      IOUtils.closeQuietly(other);
      server.stop();
    }
  }

  /**
   * The requests of one connection are dispatched at the same time, up to the number of executor threads.
   */
  @Test
  public void testRequestsOfOneConnectionAreDispatchedInParallel() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    ThreadPoolExecutor executor = new ThreadPoolExecutor(2, 2, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, executor, metrics, factory);
    // each dispatch waits, for less than the client read timeout, until both are being dispatched
    CountDownLatch dispatching = new CountDownLatch(2);
    ContainerDispatcher dispatcher = mock(ContainerDispatcher.class);
    when(dispatcher.dispatch(any(), any())).thenAnswer(invocation -> {
      ContainerProtos.ContainerCommandRequestProto request = invocation.getArgument(0);
      dispatching.countDown();
      return dispatching.await(3, TimeUnit.SECONDS) ? ContainerCommandResponseBuilders.getEchoResponse(request)
          : ContainerCommandResponseBuilders.getContainerCommandResponse(request,
              ContainerProtos.Result.IO_EXCEPTION, "dispatched alone").build();
    });
    DomainSocket sock = null;
    try {
      server.setContainerDispatcher(dispatcher);
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      DataInputStream inputStream = new DataInputStream(sock.getInputStream());
      sendRequest(outputStream, getEchoRequest());
      sendRequest(outputStream, getEchoRequest());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(inputStream).getResult());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(inputStream).getResult());
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
      executor.shutdownNow();
    }
  }

  /**
   * A block file opened for a response that is still waiting to be sent is closed when the connection closes.
   */
  @Test
  public void testQueuedBlockFileClosedWithConnection() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    ThreadPoolExecutor executor = new ThreadPoolExecutor(2, 2, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, executor, metrics, factory);
    DomainSocket sock = null;
    try {
      List<RandomAccessFile> files = Collections.synchronizedList(new ArrayList<>());
      server.setContainerDispatcher(recordBlockFiles(
          createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics), files, () -> null));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      DataOutputStream outputStream = new DataOutputStream(sock.getOutputStream());
      // the server is writing this response, which is larger than the socket buffers, once part of it is readable
      sendRequest(outputStream, getEchoRequest(MAX_ECHO_PAYLOAD_SIZE));
      DomainSocket echoSock = sock;
      GenericTestUtils.waitFor(() -> available(echoSock) > 0, 10, 5000);
      sendRequest(outputStream, getBlockRequest(1, true));
      GenericTestUtils.waitFor(() -> files.size() == 1, 10, 5000);

      FileDescriptor fd = files.get(0).getFD();
      sock.close();
      GenericTestUtils.waitFor(() -> !fd.valid(), 10, 5000);
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
      executor.shutdownNow();
    }
  }

  /**
   * A block file opened by a GetBlock whose connection closes while it is being dispatched is closed as well.
   */
  @Test
  public void testBlockFileClosedWhenDispatchOutlivesConnection() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, metrics, factory);
    DomainSocket sock = null;
    try {
      List<RandomAccessFile> files = Collections.synchronizedList(new ArrayList<>());
      CountDownLatch entered = new CountDownLatch(1);
      CountDownLatch proceed = new CountDownLatch(1);
      server.setContainerDispatcher(recordBlockFiles(
          createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, metrics), files, () -> {
            entered.countDown();
            return proceed.await(10, TimeUnit.SECONDS);
          }));
      server.start();
      sock = factory.createSocket(readTimeout, writeTimeout, localhost);
      sendRequest(new DataOutputStream(sock.getOutputStream()), getBlockRequest(1, true));
      assertTrue(entered.await(5, TimeUnit.SECONDS));

      // the connection's threads are gone before the dispatch finishes
      sock.close();
      GenericTestUtils.waitFor(() -> Thread.getAllStackTraces().keySet().stream()
          .noneMatch(t -> t.getName().contains(XceiverServerDomainSocket.class.getSimpleName() + "@")), 10, 5000);
      proceed.countDown();
      GenericTestUtils.waitFor(() -> files.size() == 1, 10, 5000);
      FileDescriptor fd = files.get(0).getFD();
      GenericTestUtils.waitFor(() -> !fd.valid(), 10, 5000);
    } finally {
      factory.close();
      IOUtils.closeQuietly(sock);
      server.stop();
    }
  }

  /**
   * The responses held for connections that do not read are bounded for the whole server, at the max connection count
   * times the response slots factor. Once they take every slot, other connections wait until one of those responses
   * is read.
   */
  @Test
  public void testResponsesHeldForUnreadConnectionsAreBounded() throws Exception {
    conf.set(OzoneClientConfig.OZONE_DOMAIN_SOCKET_PATH, new File(dir, "ozone-socket").getAbsolutePath());
    conf.setInt(DatanodeConfiguration.DOMAIN_SOCKET_MAX_CONNECTIONS_FACTOR_KEY, 2);
    conf.setInt(DatanodeConfiguration.DOMAIN_SOCKET_RESPONSE_SLOTS_FACTOR_KEY, 1);
    ContainerMetrics containerMetrics = ContainerMetrics.create(conf);
    DomainSocketFactory factory = DomainSocketFactory.getInstance(conf);
    XceiverServerDomainSocket server = new XceiverServerDomainSocket(MockDatanodeDetails.randomDatanodeDetails(),
        conf, null, readExecutors, containerMetrics, factory);
    List<DomainSocket> socks = new ArrayList<>();
    try {
      server.setContainerDispatcher(
          createDispatcherAndPrepareData(new File(dir, "dn-volume"), server, containerMetrics));
      server.start();
      // the executor has one thread, so the server allows two connections and two slots. A connection that does not
      // read takes both slots, still within its own in-flight limit.
      DomainSocket unread = factory.createSocket(readTimeout, writeTimeout, localhost);
      socks.add(unread);
      DataOutputStream unreadOutput = new DataOutputStream(unread.getOutputStream());
      sendRequest(unreadOutput, getEchoRequest(MAX_ECHO_PAYLOAD_SIZE));
      sendRequest(unreadOutput, getEchoRequest(MAX_ECHO_PAYLOAD_SIZE));
      GenericTestUtils.waitFor(() -> containerMetrics.getContainerLocalOpsMetrics(ContainerProtos.Type.Echo) == 2,
          10, 5000);

      DomainSocket other = factory.createSocket(readTimeout, writeTimeout, localhost);
      socks.add(other);
      sendRequest(new DataOutputStream(other.getOutputStream()), getBlockRequest(1, false));
      DataInputStream otherInput = new DataInputStream(other.getInputStream());
      assertThatThrownBy(() -> receiveResponse(otherInput)).isInstanceOf(SocketTimeoutException.class);
      assertEquals(ContainerProtos.Result.SUCCESS,
          receiveResponse(new DataInputStream(socks.get(0).getInputStream())).getResult());
      assertEquals(ContainerProtos.Result.SUCCESS, receiveResponse(otherInput).getResult());
    } finally {
      conf.unset(DatanodeConfiguration.DOMAIN_SOCKET_MAX_CONNECTIONS_FACTOR_KEY);
      conf.unset(DatanodeConfiguration.DOMAIN_SOCKET_RESPONSE_SLOTS_FACTOR_KEY);
      factory.close();
      socks.forEach(IOUtils::closeQuietly);
      server.stop();
    }
  }

  /** Wraps a dispatcher to collect the block files it opens, running beforeDispatch first. */
  private static ContainerDispatcher recordBlockFiles(ContainerDispatcher dispatcher, List<RandomAccessFile> files,
      Callable<?> beforeDispatch) {
    ContainerDispatcher recording = mock(ContainerDispatcher.class);
    when(recording.dispatch(any(), any())).thenAnswer(invocation -> {
      beforeDispatch.call();
      DispatcherContext context = invocation.getArgument(1);
      ContainerProtos.ContainerCommandResponseProto response = dispatcher.dispatch(invocation.getArgument(0), context);
      if (context.getShortCircuitBlockFile() != null) {
        files.add(context.getShortCircuitBlockFile());
      }
      return response;
    });
    return recording;
  }

  private static int available(DomainSocket sock) {
    try {
      return sock.getInputStream().available();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void sendRequest(DataOutputStream outputStream, ContainerProtos.ContainerCommandRequestProto request)
      throws IOException {
    outputStream.writeShort(OzoneClientConfig.DATA_TRANSFER_VERSION);
    outputStream.writeShort(request.getCmdType().getNumber());
    request.writeDelimitedTo(outputStream);
    outputStream.flush();
  }

  private static ContainerProtos.ContainerCommandResponseProto receiveResponse(DataInputStream inputStream)
      throws IOException {
    assertEquals(OzoneClientConfig.DATA_TRANSFER_VERSION, inputStream.readShort());
    short type = inputStream.readShort();
    ContainerProtos.ContainerCommandResponseProto responseProto =
        ContainerProtos.ContainerCommandResponseProto.parseFrom(vintPrefixed(inputStream));
    assertEquals(responseProto.getCmdType().getNumber(), type);
    return responseProto;
  }

  private static long storageContainerCounter(String name) {
    return getLongCounter(name, getMetrics(ContainerMetrics.STORAGE_CONTAINER_METRICS));
  }

  private static void receiveBlockFile(DomainSocket sock) throws IOException {
    FileInputStream[] fis = new FileInputStream[1];
    byte[] buf = new byte[1];
    sock.recvFileInputStreams(fis, buf, 0, buf.length);
    assertNotNull(fis[0]);
    fis[0].close();
  }

  private ContainerProtos.ContainerCommandRequestProto getEchoRequest() {
    return getEchoRequest(0);
  }

  private ContainerProtos.ContainerCommandRequestProto getEchoRequest(int responsePayloadSize) {
    return ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.Echo)
        .setContainerID(1)
        .setEcho(ContainerProtos.EchoRequestProto.newBuilder().setPayloadSizeResp(responsePayloadSize))
        .setDatanodeUuid(UUID.randomUUID().toString())
        .build();
  }

  private ContainerProtos.ContainerCommandRequestProto getBlockRequest() {
    return getBlockRequest(1, true);
  }

  private ContainerProtos.ContainerCommandRequestProto getBlockRequestFor(XceiverClientShortCircuit client) {
    return getBlockRequest().toBuilder().setClientId(client.getClientId()).setCallId(client.getCallId()).build();
  }

  private ContainerProtos.ContainerCommandRequestProto getBlockRequest(long localID, boolean shortCircuit) {
    long value = 1;
    String datanodeUUID = UUID.randomUUID().toString();
    ContainerProtos.GetBlockRequestProto.Builder getBlock =
        ContainerProtos.GetBlockRequestProto.newBuilder()
            .setBlockID(new BlockID(value, localID).getDatanodeBlockIDProtobuf())
            .setRequestShortCircuitAccess(shortCircuit);
    return ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(GetBlock)
        .setContainerID(value)
        .setGetBlock(getBlock)
        .setDatanodeUuid(datanodeUUID)
        .build();
  }

  private ContainerDispatcher createDispatcherAndPrepareData(File volume,
      XceiverServerDomainSocket domainSocketServer, ContainerMetrics containerMetrics) throws IOException {
    DatanodeDetails datanodeDetails = randomDatanodeDetails();
    conf.set(ScmConfigKeys.HDDS_DATANODE_DIR_KEY, volume.getAbsolutePath());
    conf.set(OzoneConfigKeys.OZONE_METADATA_DIRS, volume.getAbsolutePath());
    VolumeSet volumeSet = new MutableVolumeSet(datanodeDetails.getUuidString(), conf,
        null, StorageVolume.VolumeType.DATA_VOLUME, null);
    String cID = UUID.randomUUID().toString();
    HddsVolume dataVolume = (HddsVolume) volumeSet.getVolumesList().get(0);
    dataVolume.format(cID);
    dataVolume.setDbParentDir(volume);
    assertNotNull(dataVolume.getDbParentDir());
    ContainerSet containerSet = ContainerSet.newReadOnlyContainerSet(1000);

    // create HddsDispatcher
    StateContext context = ContainerTestUtils.getMockContext(datanodeDetails, conf);
    Map<ContainerProtos.ContainerType, Handler> handlers = Maps.newHashMap();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    when(ozoneContainer.getReadDomainSocketChannel()).thenReturn(domainSocketServer);
    for (ContainerProtos.ContainerType containerType :
        ContainerProtos.ContainerType.values()) {
      handlers.put(containerType,
          Handler.getHandlerForContainerType(containerType, conf,
              context.getParent().getDatanodeDetails().getUuidString(),
              containerSet, volumeSet, volumeChoosingPolicy, metrics,
              c -> { }, new ContainerChecksumTreeManager(conf), ozoneContainer));
    }
    HddsDispatcher dispatcher =
        new HddsDispatcher(conf, containerSet, volumeSet, handlers, context, containerMetrics, null);
    dispatcher.setClusterId(cID);
    // create container
    long value = 1L;
    String pipelineID = UUID.randomUUID().toString();
    final ContainerProtos.ContainerCommandRequestProto createContainer =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CreateContainer)
            .setDatanodeUuid(datanodeDetails.getUuidString()).setCreateContainer(
                ContainerProtos.CreateContainerRequestProto.newBuilder()
                    .setContainerType(ContainerProtos.ContainerType.KeyValueContainer).build())
            .setContainerID(value).setPipelineID(pipelineID)
            .build();
    dispatcher.dispatch(createContainer, null);

    // write chunk
    long id = 1;
    int chunkSize = 1024 * 1024;
    byte[] rawData = RandomStringUtils.randomAscii(chunkSize).getBytes(StandardCharsets.UTF_8);
    Checksum checksum = new Checksum(ContainerProtos.ChecksumType.CRC32, chunkSize);
    ContainerProtos.ChecksumData checksumProtobuf = checksum.computeChecksum(rawData).getProtoBufMessage();
    ContainerProtos.DatanodeBlockID blockId = ContainerProtos.DatanodeBlockID.newBuilder()
        .setContainerID(id).setLocalID(id).setBlockCommitSequenceId(id).build();
    ContainerProtos.BlockData.Builder blockData = ContainerProtos.BlockData.newBuilder().setBlockID(blockId);
    ContainerProtos.ChunkInfo.Builder chunkInfo = ContainerProtos.ChunkInfo.newBuilder()
        .setChunkName("chunk_" + value).setOffset(0).setLen(chunkSize).setChecksumData(checksumProtobuf);
    blockData.addChunks(chunkInfo);
    Pipeline pipeline = MockPipeline.createSingleNodePipeline();
    ContainerProtos.WriteChunkRequestProto.Builder writeChunk =
        ContainerProtos.WriteChunkRequestProto.newBuilder()
            .setBlockID(blockId).setChunkData(chunkInfo)
            .setData(ChunkBuffer.wrap(ByteBuffer.wrap(rawData)).toByteString());

    ContainerProtos.ContainerCommandRequestProto writeChunkRequest =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.WriteChunk)
            .setContainerID(blockId.getContainerID())
            .setWriteChunk(writeChunk)
            .setDatanodeUuid(pipeline.getFirstNode().getUuidString()).build();
    dispatcher.dispatch(writeChunkRequest, null);

    ContainerProtos.PutBlockRequestProto.Builder putBlock = ContainerProtos.PutBlockRequestProto
        .newBuilder().setBlockData(blockData);
    ContainerProtos.ContainerCommandRequestProto putBlockRequest =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.PutBlock)
            .setContainerID(blockId.getContainerID())
            .setDatanodeUuid(datanodeDetails.getUuidString())
            .setPutBlock(putBlock)
            .build();

    dispatcher.dispatch(putBlockRequest, null);
    return dispatcher;
  }
}
