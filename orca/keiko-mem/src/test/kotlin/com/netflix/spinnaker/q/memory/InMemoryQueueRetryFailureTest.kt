/*
 * Licensed under the Apache License, Version 2.0 (the "License")
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.netflix.spinnaker.q.memory

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.netflix.spinnaker.q.TestMessage
import com.netflix.spinnaker.q.metrics.EventPublisher
import com.netflix.spinnaker.q.metrics.MessageRetried
import com.netflix.spinnaker.q.metrics.MessageRetryFailed
import com.netflix.spinnaker.q.metrics.QueueEvent
import com.netflix.spinnaker.time.MutableClock
import java.time.Duration
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory

class InMemoryQueueRetryFailureTest {

  private val logger = LoggerFactory.getLogger(InMemoryQueue::class.java) as Logger
  private val appender = ListAppender<ILoggingEvent>()

  @BeforeEach
  fun attachAppender() {
    appender.start()
    logger.addAppender(appender)
  }

  @AfterEach
  fun detachAppender() {
    logger.detachAppender(appender)
    appender.stop()
  }

  @Test
  fun `logs a readable error when retrying an unacked message fails`() {
    val clock = MutableClock()
    val events = mutableListOf<QueueEvent>()
    val queue = InMemoryQueue(
      clock = clock,
      deadMessageHandlers = emptyList(),
      publisher = object : EventPublisher {
        override fun publishEvent(event: QueueEvent) {
          events.add(event)
          if (event == MessageRetried) throw IllegalStateException("publisher failed")
        }
      }
    )

    queue.push(TestMessage("a"))
    queue.poll { _, _ -> }
    clock.incrementBy(Duration.ofMinutes(2))
    queue.retry()

    assertThat(events).contains(MessageRetryFailed)
    val errors = appender.list.filter { it.level == Level.ERROR }
    assertThat(errors).hasSize(1)
    assertThat(errors[0].formattedMessage)
      .matches("Caught unhandled exception while retrying unacked message \\S+\\. " +
        "Ignoring it and proceeding with the rest of the messages in the unacked queue\\.")
  }
}
