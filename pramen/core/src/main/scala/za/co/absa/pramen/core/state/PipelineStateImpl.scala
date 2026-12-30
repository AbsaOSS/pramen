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

package za.co.absa.pramen.core.state

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.github.yruslan.channel.Channel
import com.typesafe.config.Config
import org.slf4j.{Logger, LoggerFactory}
import sun.misc.Signal
import za.co.absa.pramen.api.event.{PramenEvent, PramenEventListener}
import za.co.absa.pramen.api.notification.{NotificationEntry, Style, TextElement}
import za.co.absa.pramen.api.status.RunStatus.{NoData, NotRan, Succeeded}
import za.co.absa.pramen.api.status._
import za.co.absa.pramen.api.{NotificationBuilder, PipelineInfo, PipelineNotificationTarget, RunMode}
import za.co.absa.pramen.core.app.config.RuntimeConfig.{DRY_RUN, EMAIL_IF_NO_CHANGES, UNDERCOVER}
import za.co.absa.pramen.core.app.config.{HookConfig, RuntimeConfig}
import za.co.absa.pramen.core.config.Keys.{GOOD_THROUGHPUT_RPS, PIPELINE_DEFINITION_ID, WARN_THROUGHPUT_RPS}
import za.co.absa.pramen.core.event.PramenEventListenerFactory
import za.co.absa.pramen.core.exceptions.OsSignalException
import za.co.absa.pramen.core.journal.Journal
import za.co.absa.pramen.core.journal.model.Execution
import za.co.absa.pramen.core.lock.TokenLockRegistry
import za.co.absa.pramen.core.metastore.peristence.{TransientJobManager, TransientTableManager}
import za.co.absa.pramen.core.notify.PipelineNotificationTargetFactory
import za.co.absa.pramen.core.notify.pipeline.{PipelineNotification, PipelineNotificationEmail}
import za.co.absa.pramen.core.pipeline.PipelineDef._
import za.co.absa.pramen.core.utils.{BuildPropertyUtils, ConfigUtils, JvmUtils, SparkUtils, TimeUtils}

import java.time.Instant
import java.util.UUID
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

class PipelineStateImpl(implicit conf: Config, notificationBuilder: NotificationBuilder) extends PipelineState {
  import PipelineStateImpl._

  protected val log: Logger = LoggerFactory.getLogger(this.getClass)

  // Config
  private val runtimeConfig = RuntimeConfig.fromConfig(conf)
  private val pipelineId = java.util.UUID.randomUUID
  private val pipelineName = conf.getString(PIPELINE_NAME_KEY)
  private val environmentName = conf.getString(ENVIRONMENT_NAME)
  private val tenant = ConfigUtils.getOptionString(conf, TENANT_KEY)
  private val country = ConfigUtils.getOptionString(conf, COUNTRY_KEY)
  private val sendEmailIfNoNewData: Boolean = conf.getBoolean(EMAIL_IF_NO_CHANGES)
  private val hookConfig = HookConfig.fromConfig(conf)
  private var pipelineNotificationTargets: Seq[PipelineNotificationTarget] = Seq.empty
  private var pramenEventListeners: Seq[PramenEventListener] = Seq.empty
  private val batchId = Instant.now().toEpochMilli
  private val strictFailures = ConfigUtils.getOptionBoolean(conf, NOTIFICATION_STRICT_FAILURES_KEY).getOrElse(true)

  // State
  private val startedInstant = Instant.now
  private var finishedInstant: Option[Instant] = None
  @volatile private var isClosed = false
  @volatile private var exitCode = EXIT_CODE_SUCCESS
  private val taskResults = new ListBuffer[TaskResult]
  private val pipelineNotificationFailures = new ListBuffer[PipelineNotificationFailure]
  private val pramenEventListenerFailures = new ListBuffer[PramenEventListenerFailure]
  private val signalHandlers = new ListBuffer[PramenSignalHandler]
  private val executionAdditionalOptions: mutable.Map[String, String] = new mutable.HashMap[String, String] ++ runtimeConfig.executionOptions
  @volatile private var failureException: Option[Throwable] = None
  @volatile private var signalException: Option[Throwable] = None
  @volatile private var exitedNormally = false
  @volatile private var isFinished = false
  @volatile private var customShutdownHookCanRun = false
  @volatile private var sparkAppId: Option[String] = None
  @volatile private var warningFlag: Boolean = false
  @volatile private var journalOpt: Option[Journal] = None
  @volatile private var computeEngineId: Option[String] = None
  @volatile private var numberOfExecutorsMin: Option[Int] = None
  @volatile private var numberOfExecutorsMax: Option[Int] = None
  @volatile private var executorType: Option[String] = None
  @volatile private var numberOfRecordsIngested: Option[Long] = None
  @volatile private var maxNumberOfColumns: Option[Long] = None
  @volatile private var jobsTotal: Int = 0
  @volatile private var jobsFinished: Int = 0

  // Event processing
  private val eventChannel = Channel.make[(PipelineStateSnapshot, PramenEvent)](MAXIMUM_EVENTS_IN_QUEUE)
  private val eventThread = new Thread(new Runnable {
    override def run(): Unit = pramenEventLoop()
  }, "peamen-event-loop")

  init()

  private def init(): Unit = {
    ensureOpened()
    Runtime.getRuntime.addShutdownHook(shutdownHook)

    setSignalHandler(new Signal("INT"), "SIGINT (Ctrl + C)")
    setSignalHandler(new Signal("TERM"), "SIGTERM (kill)")
    setSignalHandler(new Signal("HUP"), "SIGHUP (network connection to the terminal has been lost)")
  }

  private[core] def initNotificationTargets(): Unit = {
    ensureOpened()
    val failedNotificationTargets = new ListBuffer[PipelineNotificationTarget]
    pipelineNotificationTargets = PipelineNotificationTargetFactory.fromConfig(conf)

    pipelineNotificationTargets.foreach { t =>
      Try {
        t.connect()
      }.recover {
        case NonFatal(ex) =>
          log.error(s"Unable to initialize the pipeline notification target: ${t.getClass.getName}", ex)
          pipelineNotificationFailures += PipelineNotificationFailure(t.getClass.getName, ex)
          failedNotificationTargets += t
          setWarningFlag()
      }
    }

    pipelineNotificationTargets = pipelineNotificationTargets.filterNot(t => failedNotificationTargets.exists(_ eq t))
  }

  private[core] def initEventListeners(): Unit = {
    ensureOpened()
    val failedEventListeners = new ListBuffer[PramenEventListener]
    
    pramenEventListeners = PramenEventListenerFactory.fromConfig(conf)

    pramenEventListeners.foreach { l =>
      Try {
        l.connect()
      }.recover {
        case NonFatal(ex) =>
          log.error(s"Unable to initialize the event listener: ${l.getClass.getName}", ex)
          pramenEventListenerFailures += PramenEventListenerFailure.PramenEventConnectFailure(l.getClass.getName, ex)
          failedEventListeners += l
          setWarningFlag()
      }
    }

    pramenEventListeners = pramenEventListeners.filterNot(l => failedEventListeners.exists(_ eq l))

    if (pramenEventListeners.nonEmpty) {
      eventThread.setDaemon(true) // Make sure event thread does not block application finish
      eventThread.start()
    }
  }

  override def getState: PipelineStateSnapshot = synchronized {
    val notificationBuilderImpl = notificationBuilder.asInstanceOf[NotificationBuilderImpl]
    val customNotification = CustomNotification (
      notificationBuilderImpl.entries,
      notificationBuilderImpl.signature
    )

    PipelineStateSnapshot(
      getPipelineInfo,
      batchId,
      isFinished,
      exitedNormally,
      exitCode,
      customShutdownHookCanRun,
      taskResults.toList,
      pipelineNotificationFailures.toList,
      pramenEventListenerFailures.toList,
      customNotification,
      jobsFinished,
      jobsTotal
    )
  }

  def getPipelineInfo: PipelineInfo = synchronized {
    val appException = if (!exitedNormally && failureException.isEmpty && signalException.isDefined) {
      signalException
    } else
      failureException

    val pipelineDefinitionId = ConfigUtils.getOptionString(conf, PIPELINE_DEFINITION_ID).getOrElse("")
    val minRps = ConfigUtils.getOptionInt(conf, WARN_THROUGHPUT_RPS).getOrElse(0)
    val goodRps = ConfigUtils.getOptionInt(conf, GOOD_THROUGHPUT_RPS).getOrElse(0)
    val dryRun = ConfigUtils.getOptionBoolean(conf, DRY_RUN).getOrElse(false)
    val undercover = ConfigUtils.getOptionBoolean(conf, UNDERCOVER).getOrElse(false)
    val pipelineStatus = PipelineStateImpl.pipelineStatus(appException, taskResults.toSeq, pipelineNotificationFailures.toSeq, pramenEventListenerFailures.toSeq, warningFlag, strictFailures)

    val (runDateFrom, runDateTo) = runtimeConfig.bulkLoadCurrent match {
      case Some(bulkLoad) =>
        (bulkLoad.dataDateFrom, Option(bulkLoad.dataDateTo))
      case None =>
        (runtimeConfig.runDate, runtimeConfig.runDateTo)
    }

    PipelineInfo(
      pipelineName,
      pipelineDefinitionId,
      environmentName,
      RuntimeInfo(
        runDateFrom,
        runDateTo,
        runtimeConfig.runDateTo.map(_ => runtimeConfig.historicalRunMode),
        runtimeConfig.isRerun,
        dryRun,
        undercover,
        runtimeConfig.checkOnlyNewData,
        runtimeConfig.checkOnlyLateData,
        minRps,
        goodRps,
        runtimeConfig.attempt,
        runtimeConfig.maxAttempts
      ),
      startedInstant,
      finishedInstant,
      warningFlag,
      sparkAppId,
      pipelineStatus,
      appException,
      pipelineNotificationFailures.toList,
      pramenEventListenerFailures.toList,
      pipelineId,
      tenant,
      country,
      batchId
    )
  }

  override def getBatchId: Long = batchId

  override def getPipelineId: UUID = pipelineId

  override def setShutdownHookCanRun(): Unit = synchronized {
    customShutdownHookCanRun = true
  }

  override def setSuccess(): Unit = {
    var runOnFinish = false
    this.synchronized {
      if (!alreadyFinished()) {
        exitedNormally = true
        runOnFinish = true
      }
    }
    if (runOnFinish)
      onAppFinish()
  }

  override def setWarningFlag(): Unit = synchronized {
    warningFlag = true
  }

  override def setFailure(stage: String, exception: Throwable): Unit = {
    var runOnFinish = false

    this.synchronized {
      if (!alreadyFinished()) {
        setFailureException(exception)
        exitCode |= EXIT_CODE_APP_FAILED
        exitedNormally = false
        runOnFinish = true
      }
    }

    if (runOnFinish)
      onAppFinish()
  }

  override def setSparkAppId(sparkAppId: String): Unit = synchronized {
    this.sparkAppId = Option(sparkAppId)
  }

  override def setJournal(journal: Journal): Unit = synchronized {
    this.journalOpt = Option(journal)
  }

  override def setComputeEngineId(computeEngineIdIn: String): Unit = synchronized {
    computeEngineId = Option(computeEngineIdIn)
  }

  override def setNumberOfExecutorsMin(nIn: Int): Unit = synchronized {
    numberOfExecutorsMin = Option(nIn)
    if (numberOfExecutorsMax.exists(_ < nIn)) {
      numberOfExecutorsMax = Option(nIn)
    }
  }

  override def setNumberOfExecutorsMax(nIn: Int): Unit = synchronized {
    numberOfExecutorsMax = Option(nIn)
    if (numberOfExecutorsMin.exists(_ > nIn)) {
      numberOfExecutorsMin = Option(nIn)
    }
  }

  override def setExecutorType(executorTypeIn: String): Unit = synchronized {
    executorType = Option(executorTypeIn)
  }

  override def setExecutionAdditionalOption(key: String, value: String): Unit = synchronized {
    executionAdditionalOptions.put(key, value)
  }

  override def setNumberOfRecordsIngested(count: Long): Unit = synchronized {
    numberOfRecordsIngested = Option(count)
  }

  override def addNumberOfRecordsIngested(count: Long): Unit = synchronized {
    numberOfRecordsIngested = Option(numberOfRecordsIngested.getOrElse(0L) + count)
  }

  override def setMaximumNumberOfColumns(count: Long): Unit = synchronized {
    maxNumberOfColumns = Option(Math.max(maxNumberOfColumns.getOrElse(0L), count))
  }

  override def getTotalNumberOfJobs: Int = jobsTotal

  override def setTotalNumberOfJobs(count: Int): Unit = jobsTotal = count

  override def getNumberOfFinishedJobs: Int = jobsFinished

  override def setNumberOfFinishedJobs(count: Int): Unit = jobsFinished = count

  override def registerFinishedJob(): Unit = {
    jobsFinished += 1
  }

  override def registerFinishedLazyTask(): Unit = synchronized {
    jobsTotal += 1
    jobsFinished += 1
  }

  override def addTaskCompletion(statuses: Seq[TaskResult]): Unit = synchronized {
    ensureOpened()

    if (isFinished) {
      log.warn("Ignoring task completion because the pipeline is already finishing or finished.")
      return
    }

    taskResults ++= statuses.filter(_.runStatus != NotRan)
    if (statuses.exists(_.runStatus.isFailure)) {
      exitCode |= EXIT_CODE_JOB_FAILED
    }
  }

  override def getExitCode: Int = synchronized {
    exitCode
  }

  private[state] def alreadyFinished(): Boolean = synchronized {
    if (!isFinished) {
      isFinished = true
      false
    } else {
      true
    }
  }

  /* This method should be called from the main thread without holding the monitor for PipelineStateImpl. */
  private[state] def onAppFinish(): Unit = {
    ensureOpened()
    this.synchronized {
      if (!exitedNormally && failureException.isEmpty && signalException.isDefined) {
        failureException = signalException
        exitCode |= EXIT_CODE_SIGNAL_RECEIVED
      }
      finishedInstant = Option(Instant.now())
    }

    waitForEventListenersToFinish()
    sendPipelineNotifications()
    runCustomShutdownHook()
    Try(addJournalEntry()).recover {
      case NonFatal(ex) =>
        log.error("Unable to write pipeline execution journal entry.", ex)
    }
    removeSignalHandlers()
    sendNotificationEmail()
    TokenLockRegistry.releaseAllLocks()
  }

  private lazy val shutdownHook = new Thread() {
    override def run(): Unit = {
      val (exitedNormallyLocal, isFinishedLocal) = PipelineStateImpl.this.synchronized {
        (exitedNormally, isFinished)
      }

      if (!exitedNormallyLocal && !isFinishedLocal) {
        PipelineStateImpl.this.synchronized {
          if (failureException.isEmpty && signalException.isEmpty) {
            val nonDaemonStackTraces = JvmUtils.getStackTraces
            val renderedStackTraces = JvmUtils.renderStackTraces(nonDaemonStackTraces)

            setFailureException(OsSignalException("System.exit()", nonDaemonStackTraces))

            log.error("Stack traces at the moment of the unexpected exit:\n" + renderedStackTraces)
          }

          isFinished = true
        }

        onAppFinish()

        Try {
          // Clean up transient metastore state if any
          TransientTableManager.reset()
          TransientJobManager.reset()
        }.recover {
          case NonFatal(ex) => log.error("Unable to clean up transient metastore tables.", ex)
        }
      }
    }
  }

  private[state] def runCustomShutdownHook(): Unit = {
    if (customShutdownHookCanRun) {
      try {
        hookConfig.shutdownHook.foreach {
          case Success(runnable) =>
            runnable.run()
          case Failure(ex) =>
            // The error should already be thrown at the validation stage. This is just a precaution.
            throw ex
        }
      } catch {
        case ex: Throwable =>
          log.error(s"Unable to run the shutdown hook.", ex)
          this.synchronized {
            // Avoiding call to setFailure because it cal call onAppFinish which can call runCustomShutdownHook() again
            if (failureException.isEmpty) {
              setFailureException(ex)
              exitCode |= EXIT_CODE_APP_FAILED
              exitedNormally = false
            }
          }
      }
    }
  }

  private[state] def sendPipelineNotifications(): Unit = {
    val (stateSnapshot, taskResultsSnapshot, targetsSnapshot) = this.synchronized {
      (getState, taskResults.toList, pipelineNotificationTargets.toList)
    }

    targetsSnapshot.foreach { notificationTarget =>
      sendCustomNotification(notificationTarget, stateSnapshot, taskResultsSnapshot)
    }
  }

  private[state] def sendCustomNotification(pipelineNotificationTarget: PipelineNotificationTarget, pipelineStateSnapshot: PipelineStateSnapshot, taskResults: Seq[TaskResult]): Unit = {
    try {
      pipelineNotificationTarget.sendNotification(
        pipelineStateSnapshot.pipelineInfo,
        taskResults.toSeq,
        pipelineStateSnapshot.customNotification
      )
    } catch {
      case ex: Throwable =>
        log.error(s"Unable to send a notification to the custom notification target: ${pipelineNotificationTarget.getClass.getName}", ex)

        this.synchronized {
          pipelineNotificationFailures += PipelineNotificationFailure(pipelineNotificationTarget.getClass.getName, ex)
        }
    }
  }

  override def sendPramenEvent(event: PramenEvent): Unit = {
    ensureOpened()
    if (pramenEventListeners.nonEmpty) {
      val stateSnapshot = try {
        getState
      } catch {
        case NonFatal(ex) =>
          log.error(s"Unable to get the pipeline state snapshot for the event: ${event.getClass.getName}", ex)
          return
      }

      try {
        val waitingInQueue = eventChannel.length
        if (waitingInQueue >= MAXIMUM_EVENTS_IN_QUEUE) {
          log.warn(s"Pramen event listeners queue is full ($waitingInQueue events are waiting to be processed), waiting for the next event to be processed before continue...")
        }
        eventChannel.send(stateSnapshot, event)
      } catch {
        case NonFatal(ex) =>
          log.warn(s"Received an event ${event.getClass.getName}, but not processing because the event system had an issue and stopped processing events.", ex)
      }
    }
  }

  /**
    * Runs the event processing loop that dispatches Pramen events to all registered event listeners.
    *
    * This method is intended to be executed on a dedicated event thread. It consumes pairs of pipeline
    * state snapshots and events from the event channel, blocking while waiting for new events, and passes
    * each pair to every registered Pramen event listener in turn.
    *
    * Non-fatal exceptions thrown by an individual listener are logged and recorded as event listener
    * failures, so a failing listener does not stop other listeners from receiving the event or stop
    * later events from being processed. Failures are recorded in a synchronized block so they can be
    * safely accessed from other threads.
    *
    * The loop runs until the event channel is closed and drained. If the event thread is interrupted,
    * the interruption is logged and the loop exits.
    */
  @throws[InterruptedException]
  private def pramenEventLoop(): Unit = {
    try {
      eventChannel.foreach { case (stateSnapshot, event) =>
        val listeners = this.synchronized {
          pramenEventListeners.toList
        }

        listeners.foreach { listener =>
          if (Thread.currentThread().isInterrupted) {
            throw new InterruptedException("The Pramen event thread has been interrupted.")
          }

          val eventStr = PramenEventRenderer.renderEventWithListener(listener, event)

          try {
            TimeUtils.withTooLongElapsedTimeLogged(s"$eventStr elapsed time:", WARN_EVENT_PROCESSING_TIME_MS) {
              listener.onEvent(stateSnapshot, event)
            }
          } catch {
            case ex: InterruptedException =>
              log.warn(s"The event thread has been interrupted while processing an event for listener: $eventStr", ex)
              Thread.currentThread().interrupt()
              throw ex

            case NonFatal(ex) =>
              log.error(s"A Pramen event listener has thrown an exception: $eventStr", ex)

              this.synchronized {
                pramenEventListenerFailures += PramenEventListenerFailure.PramenEventTaskFailure(
                  listener.getClass.getName,
                  event,
                  ex
                )
              }
          }
        }
      }
    } catch {
      case ex: InterruptedException =>
        Thread.currentThread().interrupt()
        log.warn("The Pramen event thread has been interrupted. Stopping event processing.", ex)
      case NonFatal(ex) =>
        log.error("The Pramen event thread has stopped because of an unexpected exception.", ex)
    } finally {
      eventChannel.close()      
    }
  }

  protected def addJournalEntry(): Unit = {
    val taskResultsSnapshot = this.synchronized {
      taskResults.toList
    }
    val pipelineInfo = getPipelineInfo
    val failureReason = if (pipelineInfo.status == PipelineStatus.Success || pipelineInfo.status == PipelineStatus.Warning) {
      None
    } else {
      pipelineInfo.failureException match {
        case Some(ex) => Option(RunStatus.getShortExceptionDescription(ex))
        case None =>
          val firstReason = taskResultsSnapshot.map(_.runStatus).find(_.isFailure).map(_.getReason.getOrElse(""))
          firstReason
      }
    }

    val notSkippedTasks = taskResultsSnapshot.count { task =>
      task.runStatus match {
        case _: RunStatus.Succeeded | _: RunStatus.Failed => true
        case _                                            => false
      }
    }


    val sparkVersion = SparkUtils.sparkVersion
    val jvmVersion = Option(JvmUtils.jvmVersion)
    val cpuArchitecture = JvmUtils.cpuArchitecture
    val pramenVersion = Option(BuildPropertyUtils.instance.getFullVersion)

    journalOpt.foreach { journal =>
      val execution = Execution(
        pipelineId.toString,
        pipelineInfo.pipelineDefinitionId,
        pipelineName,
        environmentName,
        batchId,
        sparkAppId.getOrElse(""),
        computeEngineId,
        tenant,
        country,
        runtimeConfig.runDate.toString,
        runtimeConfig.runDateTo.map(_.toString),
        getAdditionalPartitions,
        startedInstant.getEpochSecond,
        finishedInstant.getOrElse(Instant.now()).getEpochSecond,
        numberOfExecutorsMin,
        numberOfExecutorsMax,
        executorType,
        pipelineInfo.status.toString,
        runtimeConfig.isRerun || runtimeConfig.historicalRunMode == RunMode.ForceRun,
        runtimeConfig.attempt,
        runtimeConfig.maxAttempts,
        failureReason.map(_.take(1000)),
        Option(notSkippedTasks),
        numberOfRecordsIngested,
        maxNumberOfColumns,
        pramenVersion,
        jvmVersion,
        sparkVersion,
        cpuArchitecture,
        getExecutionAdditionalOptions
      )

      journal.addPipelineEntry(execution)
    }
  }

  private def getAdditionalPartitions: Option[String] = {
    val nonEmptyAdditionalPartitions = taskResults.map(_.taskDef.outputTable.additionalPartitions).filter(_.nonEmpty)
    if (nonEmptyAdditionalPartitions.isEmpty) {
      None
    } else {
      nonEmptyAdditionalPartitions.sortBy(s => -s.length).headOption
    }
  }

  private def getExecutionAdditionalOptions: Option[String] = {
    if (executionAdditionalOptions.isEmpty)
      None
    else {
      val mapper = new ObjectMapper()
      mapper.registerModule(DefaultScalaModule)
      Some(mapper.writeValueAsString(executionAdditionalOptions.toMap))
    }
  }

  protected def sendNotificationEmail(): Unit = synchronized {
    failureException.foreach(ex => log.error(s"The job has FAILED.", ex))

    try {
      val realTaskResults = if (taskResults.exists(!_.isTransient)) {
        taskResults
      } else {
        taskResults.filterNot(_.isTransient)
      }
      val notificationBuilderImpl = notificationBuilder.asInstanceOf[NotificationBuilderImpl]
      val customEntries = notificationBuilderImpl.entries
      val customSignature = notificationBuilderImpl.signature

      val pipelineInfo = getPipelineInfo
      val finishedAt = pipelineInfo.finishedAt.getOrElse(Instant.now())
      val finishedPipelineInfo = pipelineInfo.copy(finishedAt = Option(finishedAt))

      val notification = PipelineNotification(
        finishedPipelineInfo,
        realTaskResults.toList,
        customEntries.toList,
        customSignature.toList)
      if (realTaskResults.nonEmpty || sendEmailIfNoNewData || failureException.nonEmpty) {
        val email = new PipelineNotificationEmail(notification)
        email.send()
      } else {
        log.info("No tasks were ran. The empty notification email won't be sent.")
      }
    } catch {
      case NonFatal(ex) => log.error(s"Unable to send an email notification.", ex)
    }
  }

  private def removeSignalHandlers(): Unit = synchronized {
    signalHandlers.foreach(handler => handler.unhandle())
    signalHandlers.clear()
  }

  private def waitForEventListenersToFinish(): Unit = {
    val pendingEventsLocal = eventChannel.length
    eventChannel.close()
    if (pramenEventListeners.nonEmpty && eventThread.isAlive) {
      log.info(s"Waiting for the event thread to finish processing events for ${pramenEventListeners.size} listeners ($pendingEventsLocal events are pending)...")
      val start = System.nanoTime()
      try {
        eventThread.join()
      } catch {
        case ex: Throwable =>
          log.warn(s"The event thread has been interrupted while waiting for it to finish processing events.", ex)
      }
      val finish = System.nanoTime()
      val durationMs = (finish - start) / 1000000L
      if (durationMs > 1000L) {
        log.warn(s"The event thread has finished processing events in ${TimeUtils.prettyPrintElapsedTimeShort(durationMs)}.")
      }
      if (durationMs > 60000L) {
        val msg = s"Warning! The event thread has finished processing events in ${TimeUtils.prettyPrintElapsedTimeShort(durationMs)}) ($pendingEventsLocal events were pending)."
        notificationBuilder.addEntries(NotificationEntry.Paragraph(Seq(
          TextElement(msg, Style.Warning)
        )))
        setWarningFlag()
      }
    }
  }

  override def close(): Unit = {
    if (!isFinished) {
      log.error(
        "PipelineState.close() is called before finalizing the job. It is ignored.",
        new IllegalStateException("Stack trace of the premature PipelineState.close() call.")
      )
      return
    }

    // At this point is is guaranteed that no pending events are in `eventChannel` queue.
    // So we can close the channel and clean up the list of event listeners.
    val listenersToClose: Seq[PramenEventListener] = this.synchronized {
      if (isClosed) {
        Seq.empty
      } else {
        eventChannel.close() // Make sure all event listeners finish work no matter the circumstances. Double close is okay for channels
        JvmUtils.safeRemoveShutdownHook(shutdownHook)

        val listeners =
          if (!eventThread.isAlive) {
            val listeners = pramenEventListeners
            pramenEventListeners = Seq.empty
            listeners
          } else {
            Seq.empty
          }

        isClosed = true

        listeners
      }
    }

    listenersToClose.foreach { l =>
      try {
        l.close()
      } catch {
        case NonFatal(ex) => log.error(s"Unable to close pramen event listener.", ex)
      }
    }

    val targetsToClose = this.synchronized {
      val targets = pipelineNotificationTargets
      pipelineNotificationTargets = Seq.empty
      targets
    }

    targetsToClose.foreach { l =>
      try {
        l.close()
      } catch {
        case NonFatal(ex) => log.error(s"Unable to close pipeline notification target.", ex)
      }
    }
  }

  private def ensureOpened(): Unit = synchronized {
    if (isClosed)
      throw new IllegalStateException("Pipeline State has been closed and cannot be used anymore.")
  }

  private def setSignalHandler(signal: Signal, signalName: String): Unit = {
    val newHandler = new PramenSignalHandler(signal, signalName, this)
    val oldHandler = Signal.handle(signal, newHandler)
    newHandler.setOldSignalHandler(oldHandler)
    signalHandlers.append(newHandler)
  }

  private[state] def setFailureException(ex: Throwable): Unit = {
    if (failureException.isEmpty) {
      failureException = Option(ex)
    }
  }

  private[state] def getFailureException: Option[Throwable] = failureException

  private[state] def setSignalException(ex: Throwable): Unit = {
    if (signalException.isEmpty) {
      signalException = Option(ex)
    }
  }

  private[state] def getSignalException: Option[Throwable] = signalException
}

object PipelineStateImpl {
  val MAXIMUM_EVENTS_IN_QUEUE = 10
  val NOTIFICATION_STRICT_FAILURES_KEY = "pramen.notifications.strict.failures"
  val SUPPRESS_WARNING_STARTING_WITH = "Based on outdated tables: "
  val WARN_EVENT_PROCESSING_TIME_MS = 5000

  val EXIT_CODE_SUCCESS = 0
  val EXIT_CODE_APP_FAILED = 1
  val EXIT_CODE_JOB_FAILED = 2
  val EXIT_CODE_SIGNAL_RECEIVED = 4

  def pipelineStatus(appException: Option[Throwable],
                     taskResults: Seq[TaskResult],
                     pipelineNotificationFailures: Seq[PipelineNotificationFailure],
                     eventListenerFailure: Seq[PramenEventListenerFailure],
                     warningFlag: Boolean,
                     strictFailures: Boolean): PipelineStatus = {
    val isCertainFailure = appException.nonEmpty
    val (someTasksSucceeded, someTasksFailed) = getSuccessFlags(appException, taskResults)
    val someCriticalTasksFailed = taskResults.exists(t => t.taskDef.isCritical && t.runStatus.isFailure) || TransientJobManager.hasCriticalLazyJobFailed

    val warningState = warningFlag || hasWarnings(taskResults, pipelineNotificationFailures, eventListenerFailure, warningFlag)

    if (isCertainFailure) {
      PipelineStatus.Failure
    } else if (!someTasksFailed && !warningState) {
      PipelineStatus.Success
    } else if (someTasksSucceeded && someTasksFailed && !strictFailures && !someCriticalTasksFailed) {
      PipelineStatus.PartialSuccess
    } else if (!someTasksFailed && warningState) {
      PipelineStatus.Warning
    } else {
      PipelineStatus.Failure
    }
  }

  private def getSuccessFlags(appException: Option[Throwable], taskResults: Seq[TaskResult]): (Boolean, Boolean) = {
    val hasNotificationFailures = taskResults.exists(t => t.notificationTargetErrors.nonEmpty)
    val someTasksSucceeded = taskResults.exists(_.runStatus.isInstanceOf[Succeeded]) && appException.isEmpty
    val someTasksFailed = taskResults.exists(t => t.runStatus.isFailure) || hasNotificationFailures || appException.nonEmpty
    (someTasksSucceeded, someTasksFailed)
  }

  private def hasWarnings(taskResults: Seq[TaskResult],
                          pipelineNotificationFailures: Seq[PipelineNotificationFailure],
                          eventListenerFailure: Seq[PramenEventListenerFailure],
                          warningFlag: Boolean): Boolean = {
    taskResults.exists { task =>
      val hasTaskWarnings = task.runStatus match {
        case succeeded: Succeeded =>
          val warnings = succeeded.warnings
            .filterNot(_.startsWith(SUPPRESS_WARNING_STARTING_WITH))
          warnings.nonEmpty
        case noData: NoData =>
          // The logic is this: if no data is not a failure, it is a warning.
          !noData.isFailure
        case _ =>
          false
      }

      val hasDependencyWarnings = task.dependencyWarnings.nonEmpty
      val hasNotificationErrors = task.notificationTargetErrors.nonEmpty
      val hasSkippedWithWarnings = task.runStatus.isInstanceOf[RunStatus.Skipped] && task.runStatus.asInstanceOf[RunStatus.Skipped].isWarning
      val hasSchemaChanges = task.schemaChanges.nonEmpty
      val hasPipelineNotificationFailures = pipelineNotificationFailures.nonEmpty
      val hasEventListenerFailures = eventListenerFailure.nonEmpty

      warningFlag || hasDependencyWarnings || hasNotificationErrors || hasTaskWarnings || hasSkippedWithWarnings || hasSchemaChanges || hasPipelineNotificationFailures || hasEventListenerFailures
    }
  }
}
