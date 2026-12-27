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

package org.apache.ozone.testcontainers;

import java.time.Duration;
import org.apache.hadoop.hdds.annotation.InterfaceStability;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Testcontainers wrapper for a single-node Ozone with S3 Gateway, so JVM
 * integration tests can start Ozone the way they use the MinIO or LocalStack
 * modules. Wraps the all-in-one quickstart image,
 * which runs SCM, OM, datanode, S3 Gateway, Recon and HttpFS in one container
 * and exposes S3G on 9878.
 *
 * <p>Credentials: in non-secure mode S3G does not verify request signatures, so any secret / region is
 * accepted. The access key is still passed to OM as the Ozone user name, so it decides the owner of the
 * buckets and keys a test creates. {@link #getAccessKey()} / {@link #getSecretKey()} / {@link #getRegion()}
 * provide a consistent set for the caller to sign requests with. With {@link #withSecurityEnabled()}, the
 * access key and secret come from OM after a Kerberos login.
 *
 * <p>Readiness: the container waits for the S3 Gateway port, then retries {@code ozone admin safemode wait}
 * until SCM leaves safe mode. This wait defaults to four minutes and can be changed with
 * {@link #withStartupTimeout(Duration)}.
 */
@InterfaceStability.Evolving
public class OzoneContainer extends GenericContainer<OzoneContainer> {

  public static final int S3G_PORT = 9878;

  private static final String ACCESS_KEY = "testuser";
  private static final String SECRET_KEY = "testsecret";
  private static final String REGION = "us-east-1";

  private OzoneKerberos kerberos;
  private boolean starting;

  public OzoneContainer(DockerImageName image) {
    super(image);
    withExposedPorts(S3G_PORT);
    waitingFor(new OzoneWaitStrategy().withStartupTimeout(Duration.ofMinutes(4)));
  }

  /** @return S3 Gateway endpoint reachable from the host, e.g. http://localhost:32773 */
  public String getS3Endpoint() {
    return "http://" + getHost() + ":" + getMappedPort(S3G_PORT);
  }

  /**
   * Enables Kerberos and native ACLs for S3 tests. KDC startup and S3 credential setup have separate
   * timeouts from the Ozone readiness check.
   * Call this before {@link #start()}. The credentials are available only while the container is running.
   *
   * @return this container
   */
  public OzoneContainer withSecurityEnabled() {
    if (getContainerId() != null) {
      throw new IllegalStateException("Enable security before starting Ozone");
    }
    if (kerberos == null) {
      kerberos = new OzoneKerberos(this);
    }
    return this;
  }

  @Override
  protected boolean canBeReused() {
    return kerberos == null && super.canBeReused();
  }

  @Override
  protected void doStart() {
    if (kerberos == null) {
      super.doStart();
      return;
    }

    starting = true;
    boolean started = false;
    try {
      kerberos.start(this);
      super.doStart();
      started = true;
    } finally {
      starting = false;
      kerberos.clearKeytab();
      if (!started) {
        kerberos.close();
      }
    }
  }

  @Override
  protected void waitUntilContainerStarted() {
    super.waitUntilContainerStarted();
    if (kerberos != null) {
      kerberos.createS3Credentials(this);
    }
  }

  @Override
  public void stop() {
    try {
      super.stop();
    } finally {
      // Testcontainers also calls stop between startup attempts. The next attempt still needs the KDC.
      if (kerberos != null && !starting) {
        kerberos.close();
      }
    }
  }

  public String getAccessKey() {
    return kerberos == null ? ACCESS_KEY : kerberos.getAccessKey();
  }

  public String getSecretKey() {
    return kerberos == null ? SECRET_KEY : kerberos.getSecretKey();
  }

  public String getRegion() {
    return REGION;
  }

}
