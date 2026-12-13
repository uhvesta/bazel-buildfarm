// Copyright 2026 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.common;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.protobuf.util.Durations;
import io.grpc.Deadline;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PollerTest {
  @Test
  public void constructor_throwsIfPeriodTooShort() {
    assertThrows(IllegalArgumentException.class, () -> new Poller(Durations.fromNanos(500)));
  }

  @Test
  public void resumeAndPause() throws InterruptedException {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Poller poller = new Poller(Durations.fromMillis(10));
    CountDownLatch polled = new CountDownLatch(1);
    Deadline deadline = Deadline.after(1, TimeUnit.SECONDS);

    try {
      poller.resume(
          () -> {
            polled.countDown();
            return false;
          },
          () -> {},
          deadline,
          executor);

      assertThat(polled.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      poller.pause();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void pollUntilFalse() throws InterruptedException {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Poller poller = new Poller(Durations.fromMillis(10));
    AtomicInteger count = new AtomicInteger(0);
    CountDownLatch done = new CountDownLatch(1);
    Deadline deadline = Deadline.after(5, TimeUnit.SECONDS);

    try {
      poller.resume(
          () -> {
            if (count.incrementAndGet() >= 3) {
              done.countDown();
              return false;
            }
            return true;
          },
          () -> {},
          deadline,
          executor);

      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(count.get()).isAtLeast(3);
    } finally {
      poller.pause();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void pollUntilExpiration() throws InterruptedException {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Poller poller = new Poller(Durations.fromMillis(10));
    CountDownLatch expired = new CountDownLatch(1);
    Deadline deadline = Deadline.after(200, TimeUnit.MILLISECONDS);

    try {
      poller.resume(() -> true, expired::countDown, deadline, executor);

      assertThat(expired.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      poller.pause();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
