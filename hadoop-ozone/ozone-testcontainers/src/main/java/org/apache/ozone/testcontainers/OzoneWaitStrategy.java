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

import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.wait.strategy.AbstractWaitStrategy;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Waits for the S3 Gateway port, then retries {@code ozone admin safemode wait} until SCM leaves safe mode.
 * On timeout, the exception shows the output of the last safe mode check.
 */
class OzoneWaitStrategy extends AbstractWaitStrategy {

  @Override
  protected void waitUntilReady() {
    long deadline = System.nanoTime() + startupTimeout.toNanos();
    waitForS3gPort();

    ExecResult last;
    try {
      do {
        last = getRateLimiter().getWhenReady(() -> waitStrategyTarget.execInContainer(
            "ozone", "admin", "safemode", "wait", "-t", "5"));
        if (last.getExitCode() == 0) {
          return;
        }
      } while (System.nanoTime() < deadline);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ContainerLaunchException("Interrupted while waiting for SCM to leave safe mode", e);
    } catch (Exception e) {
      throw new ContainerLaunchException("Failed to check whether SCM left safe mode", e);
    }
    throw new ContainerLaunchException("SCM did not leave safe mode within " + startupTimeout
        + ". Last check exited with " + last.getExitCode() + ", stdout: " + last.getStdout()
        + ", stderr: " + last.getStderr());
  }

  /** Tests override this to skip the port check, which needs a real container. */
  void waitForS3gPort() {
    Wait.forListeningPorts(OzoneContainer.S3G_PORT).withStartupTimeout(startupTimeout)
        .waitUntilReady(waitStrategyTarget);
  }
}
