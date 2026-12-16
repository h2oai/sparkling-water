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

import java.net._
import ai.h2o.sparkling.{H2OConf, H2OContext}
import ai.h2o.sparkling.utils.SparkSessionUtils
import org.apache.spark.SparkEnv
import org.apache.spark.expose.Logging
import org.eclipse.jetty.server.Server
import water.H2O
import water.init.NetworkInit
import water.webserver.H2OHttpViewImpl
import water.webserver.jetty9.SparklingWaterJettyHelper

import scala.annotation.tailrec
import scala.util.{Failure, Success, Try}

private[sparkling] object ProxyStarter extends Logging {
  private var server: Server = _
  def startFlowProxy(hc: H2OContext, conf: H2OConf): URI = {
    val (startedServer, port) = startOnFreePort(conf.clientWebPort, findFlowProxyBasePort(conf)) { freePort =>
      val config = NetworkInit.webServerConfig(confToH2OArgs(conf))
      val h2oHttpView = new H2OHttpViewImpl(config)
      new SparklingWaterJettyHelper(hc, conf, conf.getCredentials(), h2oHttpView).startServer(freePort)
    }
    server = startedServer
    new URI(
      s"${conf.getScheme()}://${SparkEnv.get.blockManager.blockManagerId.host}:$port${conf.contextPath.getOrElse("")}")
  }

  /** Another process can take the port after we check that it's free, so try the next one if binding fails. */
  @tailrec
  private[utils] def startOnFreePort(clientWebPort: Int, basePort: Int)(start: Int => Server): (Server, Int) = {
    val port = findNextFreeFlowPort(clientWebPort, basePort)
    Try(start(port)) match {
      case Success(startedServer) => (startedServer, port)
      case Failure(e) if clientWebPort == -1 && isBindFailure(e) =>
        logWarning(s"Port $port was taken before Flow proxy could use it, trying the next one.")
        startOnFreePort(clientWebPort, port + 1)(start)
      case Failure(e) => throw e
    }
  }

  // Jetty wraps BindException in an IOException
  private def isBindFailure(e: Throwable): Boolean =
    e.isInstanceOf[BindException] || e.getCause.isInstanceOf[BindException]

  private def confToH2OArgs(conf: H2OConf): H2O.OptArgs = {
    val args = new H2O.OptArgs
    args.jks = conf.jks.orNull
    args.jks_pass = conf.jksPass.orNull
    args.jks_alias = conf.jksAlias.orNull
    args.login_conf = conf.loginConf.orNull
    args.user_name = conf.userName.getOrElse(System.getProperty("user.name"))
    args.context_path = conf.contextPath.orNull
    args.hash_login = conf.hashLogin
    args.ldap_login = conf.ldapLogin
    args.pam_login = conf.pamLogin
    args.kerberos_login = conf.kerberosLogin
    args.embedded = true
    args
  }

  def stopFlowProxy(): Unit =
    try {
      server.stop()
    } catch {
      case _: Throwable =>
    }

  /**
    * In several scenarios we know that the port is likely to be occupied by H2O, so we can
    * start from higher port number right away
    */
  private def findFlowProxyBasePort(conf: H2OConf): Int = {
    // Regular expression used for local[N] and local[*] master formats
    val LOCAL_N_REGEX = """local\[([0-9]+|\*)\]""".r
    // Regular expression for local[N, maxRetries], used in tests with failing tasks
    val LOCAL_N_FAILURES_REGEX = """local\[([0-9]+|\*)\s*,\s*([0-9]+)\]""".r
    // Regular expression for simulating a Spark cluster of [N, cores, memory] locally
    val LOCAL_CLUSTER_REGEX = """local-cluster\[\s*([0-9]+)\s*,\s*([0-9]+)\s*,\s*([0-9]+)\s*]""".r
    val LOCAL = "local"
    val master = SparkSessionUtils.active.sparkContext.master
    val numSkipped = if (conf.runsInInternalClusterMode && conf.internalPortOffset == 1) {
      master match {
        // In local mode of internal backend, we always run H2O in Spark driver and the base port is
        // always occupied by that node. In local-cluster mode of internal backend, we always run
        // several H2O nodes on the same machine and the ports are always occupied
        case LOCAL => 2
        case LOCAL_N_REGEX(_) => 2
        case LOCAL_N_FAILURES_REGEX(_, _) => 2
        case LOCAL_CLUSTER_REGEX(nodes, _, _) => nodes.toInt * 2
        case _ => 0
      }
    } else {
      0
    }
    conf.basePort + numSkipped
  }

  private def isTcpPortAvailable(port: Int): Boolean = {
    val tryBinding = Try {
      val serverSocket = new ServerSocket()
      serverSocket.setReuseAddress(false)
      logInfo(s"Trying to bind on port $port using wildcard ip address")
      val socketAddress = new InetSocketAddress(port)
      serverSocket.bind(socketAddress, 1)
      serverSocket.close()
    }
    tryBinding match {
      case Failure(e) => log.trace(s"could not bind the port $port", e); false
      case Success(_) => true
    }
  }

  private def findNextFreeFlowPort(clientWebPort: Int, clientBasePort: Int): Int = {
    if (clientWebPort == -1) {
      var port = clientBasePort
      while (!isTcpPortAvailable(port)) {
        logWarning(s"Tried using port $port for Flow proxy, but port was already occupied!")
        port = port + 1
      }
      port
    } else {
      val port = clientWebPort
      if (!isTcpPortAvailable(port)) {
        throw new RuntimeException(
          s"Explicitly specified client web port $port is already occupied, please specify a free port!")
      } else {
        port
      }
    }
  }
}
