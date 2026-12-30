/*
 * Copyright 2022 ABSA Group Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package za.co.absa.pramen.core.utils

import za.co.absa.pramen.core.exceptions.ThreadStackTrace

import java.lang.management.ManagementFactory
import scala.collection.JavaConverters._
import scala.util.Try

object JvmUtils {
  // Caching JVM name. In some cases this method can take some time to complete.
  lazy val jvmName: String = ManagementFactory.getRuntimeMXBean.getName

  private val MAX_SHORT_MESSAGE_NAME = 256

  /**
    * Builds a short, human-readable description of an exception, including up to two levels of its cause chain.
    *
    * The message of each exception in the chain is used, or the fully qualified class name if the message is `null`.
    * Depending on the depth of the cause chain, the description has one of the following forms:
    *  - `message` if the exception has no cause,
    *  - `message (cause message)` if the exception has a cause without a further cause,
    *  - `message (cause message caused by root cause message)` if the cause has its own cause.
    *
    * Causes deeper than two levels are not included. If the resulting description exceeds
    * `MAX_SHORT_MESSAGE_NAME` characters, it is truncated to that length and suffixed with `...`.
    *
    * @param ex The exception to describe.
    * @return A short description of the exception and its causes, truncated if it exceeds the maximum allowed length.
    */
  def getShortExceptionDescription(ex: Throwable): String = {
    def getExceptionMessage(e: Throwable): String = {
      if (e.getMessage == null)
        e.getClass.getName
      else
        e.getMessage
    }

    val fullMessage = if (ex.getCause == null) {
      getExceptionMessage(ex)
    } else {
      val cause = ex.getCause
      if (cause.getCause == null) {
        s"${getExceptionMessage(ex)} (${getExceptionMessage(ex.getCause)})"
      } else {
        s"${getExceptionMessage(ex)} (${getExceptionMessage(cause)} caused by ${getExceptionMessage(cause.getCause)})"
      }
    }
    if (fullMessage.length > MAX_SHORT_MESSAGE_NAME) {
      s"${fullMessage.take(MAX_SHORT_MESSAGE_NAME)}..."
    } else {
      fullMessage
    }
  }

  /**
    * Safely removes a previously registered JVM shutdown hook.
    *
    * Any exception thrown during removal is silently ignored. This includes
    * `java.lang.IllegalStateException`, which is thrown when the JVM is already
    * shutting down. The method can therefore be called at any point in the
    * application lifecycle, including from within the shutdown sequence itself.
    *
    * @param hook The shutdown hook thread to unregister from the JVM runtime.
    */
  def safeRemoveShutdownHook(hook: Thread): Unit = {
    Try {
      // Ignore runtime exceptions, including "java.lang.IllegalStateException: Shutdown in progress"
      Runtime.getRuntime.removeShutdownHook(hook)
    }
  }

  /**
    * Returns stack traces of all current non-daemon threads of the JVM.
    *
    * Includes the stack trace that called this method even if it is inside a daemon thread.
    * @return Stack traces of all threads in the JVM.
    */
  def getStackTraces: Seq[ThreadStackTrace] = {
    val stackTraces = Thread.getAllStackTraces.asScala

    val current = Thread.currentThread()
    stackTraces.collect {
      case (t, s) if t == current || !t.isDaemon => ThreadStackTrace(t.getName, s)
    }.toSeq
  }

  /**
    * Renders stack traces of multiple threads into a readable string format.
    *
    * Each stack trace is prefixed with the thread index and thread name, and formatted
    * with appropriate indentation for improved readability.
    *
    * @param stackTraces A sequence of `ThreadStackTrace` instances, where each instance
    *                    contains the thread name and its corresponding stack trace.
    * @return A formatted string representation of the provided stack traces.
    */
  def renderStackTraces(stackTraces: Seq[ThreadStackTrace]): String = {
    val threadTitlePadding = "  "
    val stackTracePadding = "    "

    stackTraces.zipWithIndex.map {
      case (threadStackTrace, index) =>
        val threadTitle = s"${threadTitlePadding}Thread $index (${threadStackTrace.threadName}): \n"
        val stackTrace = threadStackTrace.stackTrace
        val stackTraceStr = s"""${stackTrace.map(s => s"$stackTracePadding$s").mkString("", "\n", "\n")}""".stripMargin
        threadTitle + stackTraceStr
    }.mkString("\n")
  }

  /**
    * The major version number of the running JVM.
    *
    * The value is derived from the `java.specification.version` system property, falling back to
    * `java.version` if the former is not available. Both legacy version strings (e.g. "1.8", where
    * the major version follows the "1." prefix) and modern version strings (e.g. "11", "17.0.2")
    * are supported. Only the leading digits of the major portion are taken into account.
    *
    * If neither system property is defined, or the major version cannot be parsed, the value
    * defaults to 5.
    */
  lazy val jvmMajorVersion: Int = {
    val raw = sys.props.get("java.specification.version")
      .orElse(sys.props.get("java.version"))
      .getOrElse("5")
    val majorPortion = if (raw.startsWith("1.")) raw.drop(2) else raw
    val digits = majorPortion.takeWhile(_.isDigit)
    if (digits.nonEmpty) digits.toInt else 5
  }

  /** Returns JVM version */
  lazy val jvmVersion: String = Option(System.getProperty("java.version")).getOrElse("UNKNOWN")

  /**
    * Returns a human-readable description of the JVM version.
    *
    * The version is taken from the `java.vendor.version` system property if it is defined,
    * otherwise it falls back to the `java.version` system property.
    *
    * @return A string containing the JVM version.
    */
  lazy val jvmVendorVersion: String = {
    val javaVendorVersion = System.getProperty("java.vendor.version")
    if (javaVendorVersion == null) {
      val vendor = System.getProperty("java.vendor")
      val version = Option(System.getProperty("java.version")).getOrElse("UNKNOWN")
      if (vendor == null) {
        version
      } else {
        s"$vendor $version"
      }
    } else
      javaVendorVersion
  }

  /**
    * Returns a human-readable description of the JVM version, including the CPU architecture when available.
    *
    * The version is taken from the `java.vendor.version` system property if it is defined,
    * otherwise it falls back to the `java.version` system property. If the `os.arch` system
    * property is defined, the CPU architecture is appended in parentheses.
    *
    * @return A string containing the JVM version, optionally followed by the CPU architecture in parentheses.
    */
  lazy val jvmFullVersion: String = {
    val cpu = cpuArchitecture.map(s => s" ($s)").getOrElse("")
    val version = jvmVendorVersion
    s"$version$cpu"
  }

  /** The CPU architecture of the machine running the JVM, as reported by the `os.arch` system property. */
  lazy val cpuArchitecture: Option[String] = Option(System.getProperty("os.arch"))

}
