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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.wait.strategy.WaitStrategy;
import org.testcontainers.containers.wait.strategy.WaitStrategyTarget;

/** Tests the safe mode wait of {@link OzoneWaitStrategy} without Docker. */
class TestOzoneWaitStrategy {

  private final WaitStrategyTarget container = mock(WaitStrategyTarget.class);
  private final ExecResult inSafeMode = result(1, "SCM is in safe mode");
  private final ExecResult outOfSafeMode = result(0, "");

  @Test
  void retriesUntilSafeModeWaitSucceeds() throws Exception {
    when(container.execInContainer("ozone", "admin", "safemode", "wait", "-t", "5"))
        .thenReturn(inSafeMode, outOfSafeMode);

    strategy(Duration.ofMinutes(1)).waitUntilReady(container);

    verify(container, times(2)).execInContainer("ozone", "admin", "safemode", "wait", "-t", "5");
  }

  @Test
  void timeoutShowsLastSafeModeWaitOutput() throws Exception {
    when(container.execInContainer("ozone", "admin", "safemode", "wait", "-t", "5"))
        .thenReturn(inSafeMode);

    ContainerLaunchException e = assertThrows(ContainerLaunchException.class,
        () -> strategy(Duration.ofSeconds(1)).waitUntilReady(container));

    assertThat(e).hasMessageContaining("stderr: SCM is in safe mode");
  }

  private static WaitStrategy strategy(Duration timeout) {
    return new OzoneWaitStrategy() {
      @Override
      void waitForS3gPort() {
      }
    }.withStartupTimeout(timeout);
  }

  private static ExecResult result(int exitCode, String stderr) {
    ExecResult result = mock(ExecResult.class);
    when(result.getExitCode()).thenReturn(exitCode);
    when(result.getStderr()).thenReturn(stderr);
    return result;
  }
}
