/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.h2o.sparkling.backend.utils

import java.io.IOException
import java.net.{InetSocketAddress, ServerSocket}

import org.eclipse.jetty.server.Server
import org.junit.runner.RunWith
import org.scalatest.{FunSuite, Matchers}
import org.scalatest.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class ProxyStarterTestSuite extends FunSuite with Matchers {

  private val basePort = 28321

  private def startJetty(port: Int): Server = {
    val server = new Server(port)
    server.start()
    server
  }

  /** Starts Jetty after another process has taken the first port that looked free. */
  private def withFirstPortTaken(body: (Int => Server) => Unit): Unit = {
    val blocker = new ServerSocket()
    try {
      body { port =>
        if (!blocker.isBound) blocker.bind(new InetSocketAddress(port))
        startJetty(port)
      }
    } finally {
      blocker.close()
    }
  }

  test("Flow proxy moves to the next port when its port is taken before it starts") {
    withFirstPortTaken { start =>
      var triedPorts = Seq.empty[Int]
      val (server, port) = ProxyStarter.startOnFreePort(clientWebPort = -1, basePort) { port =>
        triedPorts = triedPorts :+ port
        start(port)
      }
      try {
        triedPorts should have size 2
        port shouldBe triedPorts.last
        port should be > triedPorts.head
        server.isStarted shouldBe true
      } finally {
        server.stop()
      }
    }
  }

  test("Flow proxy doesn't move away from a port set by the user") {
    withFirstPortTaken { start =>
      an[IOException] should be thrownBy ProxyStarter.startOnFreePort(clientWebPort = basePort + 100, basePort)(start)
    }
  }

  test("Flow proxy doesn't retry when the failure isn't about the port") {
    var attempts = 0
    an[IOException] should be thrownBy ProxyStarter.startOnFreePort(clientWebPort = -1, basePort) { _ =>
      attempts += 1
      throw new IOException("Keystore is missing")
    }
    attempts shouldBe 1
  }
}
