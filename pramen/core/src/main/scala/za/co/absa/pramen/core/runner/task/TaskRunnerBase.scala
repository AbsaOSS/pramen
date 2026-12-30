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

package za.co.absa.pramen.core.runner.task

import com.typesafe.config.Config
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api._
import za.co.absa.pramen.api.event.PramenEvent
import za.co.absa.pramen.api.jobdef.Schedule
import za.co.absa.pramen.api.lock.TokenLockFactory
import za.co.absa.pramen.api.status._
import za.co.absa.pramen.bulkload.BulkLoadStateManager
import za.co.absa.pramen.bulkload.model.BulkLoadPhase
import za.co.absa.pramen.core.app.config.RuntimeConfig
import za.co.absa.pramen.core.bookkeeper.Bookkeeper
import za.co.absa.pramen.core.config.Keys.SQL_QUERY_CANCELLATION_TIMEOUT
import za.co.absa.pramen.core.exceptions.{FatalErrorWrapper, LazyJobErrorWrapper, ReasonException}
import za.co.absa.pramen.core.journal.Journal
import za.co.absa.pramen.core.journal.model.TaskCompleted
import za.co.absa.pramen.core.lock.TokenLockFactoryAllow
import za.co.absa.pramen.core.metastore.MetaTableStats
import za.co.absa.pramen.core.metastore.model.MetaTable
import za.co.absa.pramen.core.metastore.peristence.TransientJobManager
import za.co.absa.pramen.core.pipeline.JobPreRunStatus._
import za.co.absa.pramen.core.pipeline.PipelineDef.{COUNTRY_KEY, ENVIRONMENT_NAME, PIPELINE_NAME_KEY, TENANT_KEY}
import za.co.absa.pramen.core.pipeline._
import za.co.absa.pramen.core.runner.splitter.ScheduleStrategyUtils
import za.co.absa.pramen.core.state.{PipelineState, WorkerStatusManager}
import za.co.absa.pramen.core.utils.Emoji._
import za.co.absa.pramen.core.utils.SparkUtils._
import za.co.absa.pramen.core.utils.hive.HiveHelper
import za.co.absa.pramen.core.utils.{ConfigUtils, SparkUtils, StringUtils, ThreadUtils, TimeUtils}

import java.sql.Date
import java.time.{Instant, LocalDate}
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

abstract class TaskRunnerBase(conf: Config,
                              bookkeeper: Bookkeeper,
                              journal: Journal,
                              bulkLoadStateManager: BulkLoadStateManager,
                              lockFactory: TokenLockFactory,
                              runtimeConfig: RuntimeConfig,
                              pipelineState: PipelineState,
                              applicationId: String) extends TaskRunner {
  import TaskRunnerBase._

  implicit private val ecDefault: ExecutionContext = ExecutionContext.global
  implicit val localDateOrdering: Ordering[LocalDate] = Ordering.by(_.toEpochDay)

  private val log = LoggerFactory.getLogger(this.getClass)
  private val sqlCancellationTimeoutSeconds = ConfigUtils.getOptionInt(conf, SQL_QUERY_CANCELLATION_TIMEOUT).getOrElse(300)

  /**
    * Runs tasks in parallel (if possible) and returns their futures. Subclasses should override this method.
    *
    * @param tasks Tasks to run.
    * @return A sequence of futures - one for each task.
    */
  def runParallel(tasks: Seq[Task]): Seq[Future[RunStatus]]

  /**
    * Runs tasks only sequentially.
    *
    * @param tasks Tasks to run.
    * @return A sequence of futures - one for each task.
    */
  def runSequential(tasks: Seq[Task]): Future[Seq[RunStatus]]

  override def runJobTasks(job: Job, infoDates: Seq[TaskPreDef]): Future[Seq[RunStatus]] = {
    val tasks = infoDates.map(p => Task(java.util.UUID.randomUUID, job, p.infoDate, p.reason))

    if (job.allowRunningTasksInParallel) {
      val futures = runParallel(tasks)

      Future.sequence(futures)
    } else {
      runSequential(tasks)
    }
  }

  override def runLazyTask(job: Job, infoDate: LocalDate): RunStatus = {
    if (TransientJobManager.hasCriticalLazyJobFailed) {
      RunStatus.NotRan
    } else {
      val started = Instant.now()
      val task = Task(java.util.UUID.randomUUID, job, infoDate, TaskRunReason.OnRequest)

      onTaskStart(task, started)

      val result: TaskResult = validate(task, started) match {
        case Left(failedResult) => failedResult
        case Right(validationResult) => run(task, started, validationResult)
      }

      val runStatus = onTaskCompletion(task, result, isLazy = true)

      if (job.operation.isCritical && result.runStatus.isFailure) {
        // Set the flag that a critical job has failed to fail early
        TransientJobManager.setCriticalLazyJobFailed(true)
      }

      runStatus
    }
  }

  /** Runs multiple tasks in the single thread in the order of info dates. If one task fails, the rest will be skipped. */
  protected def runDependentTasks(tasks: Seq[Task]): Seq[RunStatus] = {
    val sortedTasks = tasks.sortBy(_.infoDate)
    var failedInfoDate: Option[LocalDate] = None

    sortedTasks.map { task =>
      val selfDependent = task.job.isSelfDependent
      failedInfoDate match {
        case Some(failedDate) if selfDependent =>
          skipTask(task, s"Due to failure for $failedDate", isWarning = true)
        case _ =>
          val status = runTask(task)
          if (status.isFailure)
            failedInfoDate = Option(task.infoDate)
          status
      }
    }
  }

  /** Runs a task in the single thread. Performs all task logging and notification sending activities. */
  protected def runTask(task: Task): RunStatus = {
    val started = Instant.now()
    onTaskStart(task, started)

    runtimeConfig.sparkAppDescriptionTemplate.foreach { template =>
      val description = applyAppDescriptionTemplate(template, task, runtimeConfig, conf)
      val spark = SparkSession.builder().getOrCreate()
      spark.sparkContext.setJobDescription(description)
    }

    try {
      task.job.operation.killMaxExecutionTimeSeconds match {
        case Some(timeout) if timeout > 0 =>
          @volatile var runStatus: RunStatus = null

          val taskName = task.job.name.replace(' ', '_')
          val threadName = s"pramen-worker-$taskName-${task.infoDate}"

          try {
            ThreadUtils.runWithTimeout(Duration(timeout, TimeUnit.SECONDS), Duration(sqlCancellationTimeoutSeconds, TimeUnit.SECONDS), threadName = threadName) {
              WorkerStatusManager.setStatus(s"Running '${task.job.name}' for '${task.infoDate}'")
              log.info(s"Running '${task.job.name}' with the hard timeout = $timeout seconds.")
              try {
                runStatus = doValidateOrSkipTask(task)
              } finally {
                WorkerStatusManager.setFinished()
              }
            }
            runStatus
          } catch {
            case NonFatal(ex) =>
              failTask(task, started, ex)
          }
        case Some(timeout)                =>
          log.error(s"Incorrect timeout for the task: ${task.job.name}. Should be bigger than zero, got: $timeout.")
          WorkerStatusManager.setStatus(s"Running '${task.job.name}' for '${task.infoDate}'")
          doValidateOrSkipTask(task)
        case None                         =>
          WorkerStatusManager.setStatus(s"Running '${task.job.name}' for '${task.infoDate}'")
          doValidateOrSkipTask(task)
      }
    } finally {
      WorkerStatusManager.setFinished()
    }
  }

  protected def doValidateOrSkipTask(task: Task): RunStatus = {
    val started = Instant.now()

    task.reason match {
      case TaskRunReason.Skip(reason, isWarning) =>
        // This skips tasks that were skipped based on strong date constraints (e.g. attempt to run before the minimum date)
        skipTask(task, reason, isWarning)
      case _ => doValidateAndRunTask(task, started)
    }
  }

  private def doValidateAndRunTask(task: Task, started: Instant): RunStatus = {
    val isTransient = task.job.outputTable.format.isTransient
    val taskLockFactory = if (isTransient) new TokenLockFactoryAllow else lockFactory
    val lock = taskLockFactory.getLock(getTokenName(task))

    try {
      if (!task.job.operation.doNotWriteOutput) {
        if (!lock.tryAcquire()) {
          if (runtimeConfig.skipLocked) {
            return skipTask(task, "Another instance is already running", isWarning = true)
          } else {
            throw new IllegalStateException(s"Another instance is already running for ${task.job.outputTable.name} for ${task.infoDate}")
          }
        }
      }

      val result: TaskResult = validate(task, started) match {
        case Left(failedResult) => failedResult
        case Right(validationResult) => run(task, started, validationResult)
      }
      onTaskCompletion(task, result, isLazy = false)
    } finally {
      if (!task.job.operation.doNotWriteOutput) {
        lock.release()
      }
    }
  }

  /** Skips a task. Performs all task logging and notification sending activities. */
  protected def skipTask(task: Task, reason: String, isWarning: Boolean): RunStatus = {
    val now = Instant.now()
    val runStatus = RunStatus.Skipped(reason, isWarning)
    val runInfo = RunInfo(task.infoDate, now, now)
    val isTransient = task.job.outputTable.format.isTransient
    val taskResult = TaskResult(
      task.id,
      task.job.taskDef,
      runStatus,
      Option(runInfo),
      applicationId,
      isTransient,
      isRawFilesJob = false,
      newSchemaRegistered = false,
      Nil,
      Nil,
      Nil,
      task.job.operation.extraOptions)

    onTaskCompletion(task, taskResult, isLazy = false)
  }

  /** Fails a task. Performs all task logging and notification sending activities. */
  protected def failTask(task: Task, started: Instant, ex: Throwable): RunStatus = {
    val now = Instant.now()
    val runStatus = RunStatus.Failed(ex)
    val runInfo = RunInfo(task.infoDate, started, now)
    val isTransient = task.job.outputTable.format.isTransient
    val isLazy = task.job.outputTable.format.isLazy
    val taskResult = TaskResult(
      task.id,
      task.job.taskDef,
      runStatus,
      Option(runInfo),
      applicationId,
      isTransient,
      isRawFilesJob = task.job.outputTable.format.isRaw,
      newSchemaRegistered = false,
      Nil,
      Nil,
      Nil,
      task.job.operation.extraOptions)

    onTaskCompletion(task, taskResult, isLazy = isLazy)
  }

  /**
    * Performs a pre-run check. If the check is successful, the job is validated, and then allowed to run.
    *
    * If the check is successful, JobPreRunResult is returned.
    * If the check has failed an instance of TaskResult is returned.
    *
    * @param task    a task to validate.
    * @param started the instant when the job has started executing.
    * @return an instance of TaskResult on the check failure or optional record count on success.
    */
  private[core] def preRunCheck(task: Task, started: Instant): Either[TaskResult, JobPreRunResult] = {
    val outputTableName = task.job.outputTable.name
    val options = task.job.operation.extraOptions
    val isTransient = task.job.outputTable.format.isTransient
    val isRawFileBased = task.job.outputTable.format.isRaw

    Try {
      task.job.preRunCheck(task.infoDate, task.reason, task.id, conf)
    } match {
      case Success(validationResult) =>
        val resultToReturn = validationResult.status match {
          case Ready =>
            log.info(s"Validation of the task: $outputTableName for date: ${task.infoDate} has SUCCEEDED.")
            Right(validationResult)
          case NeedsUpdate =>
            log.info(s"The table needs update: $outputTableName for date: ${task.infoDate}.")
            Right(validationResult)
          case NoData(isFailure) =>
            log.info(s"NO DATA available for the task: $outputTableName for date: ${task.infoDate}. isFailure = $isFailure")
            Left(TaskResult(task.id, task.job.taskDef, RunStatus.NoData(isFailure), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, validationResult.dependencyWarnings, Nil, options))
          case InsufficientData(actual, expected, oldRecordCount) =>
            log.info(s"INSUFFICIENT DATA available for the task: $outputTableName for date: ${task.infoDate}. Expected = $expected, actual = $actual")
            Left(TaskResult(task.id, task.job.taskDef, RunStatus.InsufficientData(actual, expected, oldRecordCount), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, validationResult.dependencyWarnings, Nil, options))
          case AlreadyRan =>
            if (runtimeConfig.isRerun) {
              log.info(s"RE-RUNNING the task: $outputTableName for date: ${task.infoDate}.")
              Right(validationResult)
            } else {
              log.info(s"SKIPPING already ran job: $outputTableName for date: ${task.infoDate}.")
              Left(TaskResult(task.id, task.job.taskDef, RunStatus.NotRan, getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, validationResult.dependencyWarnings, Nil, options))
            }
          case Skip(msg) =>
            log.info(s"SKIPPING job: $outputTableName for date: ${task.infoDate}. Reason: $msg")
            Left(TaskResult(task.id, task.job.taskDef, RunStatus.Skipped(msg), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, validationResult.dependencyWarnings, Nil, options))
          case FailedDependencies(isFailure, failures) =>
            Left(TaskResult(task.id, task.job.taskDef, RunStatus.FailedDependencies(isFailure, failures), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, Nil, Nil, options))
        }
        if (validationResult.dependencyWarnings.nonEmpty) {
          log.warn(s"$WARNING Validation of the task: $outputTableName for date: ${task.infoDate} has " +
            s"optional dependency failure(s) for table(s): ${validationResult.dependencyWarnings.map(_.table).mkString(", ")} ")
        }
        resultToReturn
      case Failure(ex) =>
        Left(TaskResult(task.id, task.job.taskDef, RunStatus.ValidationFailed(ex), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, Nil, Nil, options))
    }
  }

  /**
    * Does pre-run checks and task validations.
    *
    * If validation is successful, in instance of JobPreRunResult is returned.
    * If validation failed an instance of TaskResult is returned.
    *
    * @param task      a task to validate.
    * @param started   the instant when the job has started executing.
    * @return an instance of TaskResult on validation failure or optional record count on success.
    */
  private[core] def validate(task: Task, started: Instant): Either[TaskResult, JobPreRunResult] = {
    val outputTableName = task.job.outputTable.name
    val options = task.job.operation.extraOptions
    val isTransient = task.job.outputTable.format.isTransient
    val isRawFileBased = task.job.outputTable.format.isRaw

    preRunCheck(task, started) match {
      case Left(result) =>
        Left(result)
      case Right(status) =>
        Try {
          task.job.validate(task.infoDate, task.reason, task.id, conf)
        } match {
          case Success(validationResult) =>
            validationResult match {
              case Reason.Ready =>
                log.info(s"VALIDATION is SUCCESSFUL for the task: $outputTableName for date: ${task.infoDate}.")
                Right(status)
              case reason: Reason.Warning =>
                log.info(s"VALIDATION is SUCCESSFUL with WARNINGS for the task: $outputTableName for date: ${task.infoDate}.")
                Right(status.copy(warnings = reason.warnings))
              case Reason.NotReady(msg) =>
                log.info(s"NOT READY validation failure for the task: $outputTableName for date: ${task.infoDate}. Reason: $msg")
                Left(TaskResult(task.id, task.job.taskDef, RunStatus.ValidationFailed(new ReasonException(Reason.NotReady(msg), msg)), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, status.dependencyWarnings, Nil, Map.empty))
              case Reason.Skip(msg) =>
                log.info(s"SKIP validation failure for the task: $outputTableName for date: ${task.infoDate}. Reason: $msg")
                if (bookkeeper.getLatestDataChunk(outputTableName, task.infoDate).isEmpty) {
                  val isTransient = task.job.outputTable.format.isTransient
                  bookkeeper.setRecordCount(outputTableName, task.infoDate, status.inputRecordsCount.getOrElse(0L), 0, None, started.getEpochSecond, Instant.now().getEpochSecond, isTransient)
                }
                Left(TaskResult(task.id, task.job.taskDef, RunStatus.Skipped(msg), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, status.dependencyWarnings, Nil, options))
              case Reason.SkipOnce(msg) =>
                log.info(s"SKIP today validation failure for the task: $outputTableName for date: ${task.infoDate}. Reason: $msg")
                Left(TaskResult(task.id, task.job.taskDef, RunStatus.Skipped(msg), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, status.dependencyWarnings, Nil, options))
            }
          case Failure(ex) =>
            Left(TaskResult(task.id, task.job.taskDef, RunStatus.ValidationFailed(ex), getRunInfo(task.infoDate, started), applicationId, isTransient, isRawFileBased, newSchemaRegistered = false, Nil, status.dependencyWarnings, Nil, options))
        }
    }
  }

  /**
    * Runs a task.
    *
    * Returns an instance of TaskResult.
    *
    * @param task    a task to run.
    * @param started the instant when the job has started executing.
    * @return an instance of TaskResult.
    */
  private[core] def run(task: Task, started: Instant, validationResult: JobPreRunResult): TaskResult = {
    val isTransient = task.job.outputTable.format.isTransient
    val isRawFileBased = task.job.outputTable.format.isRaw

    val attempt = try {
      Try {
        val recordCountOldOpt = bookkeeper.getLatestDataChunk(task.job.outputTable.name, task.infoDate).map(_.outputRecordCount)

        val runResult = task.job.run(task.infoDate, task.reason, task.id, conf)

        val (newSchemaRegistered, schemaChangesBeforeTransform) = handleSchemaChange(runResult.data, task.job.outputTable, task.job.operation, task.infoDate)

        val dfWithTimestamp = task.job.operation.processingTimestampColumn match {
          case Some(timestampCol) => addProcessingTimestamp(runResult.data, timestampCol)
          case None => runResult.data
        }

        val dfWithInfoDate = if (task.job.outputTable.infoDateColumn.isEmpty) {
          dfWithTimestamp
        } else {
          dfWithTimestamp.withColumn(task.job.outputTable.infoDateColumn, lit(Date.valueOf(task.infoDate)))
        }

        val needAddBatchId = (runtimeConfig.alwaysAddBatchIdColumn || task.job.operation.schedule == Schedule.Incremental) && !task.job.outputTable.format.isRaw

        val dfWithBatchIdColumn = if (needAddBatchId) {
          val batchIdColumn = task.job.outputTable.batchIdColumn
          dfWithInfoDate.withColumn(batchIdColumn, lit(pipelineState.getBatchId))
        } else {
          dfWithInfoDate
        }

        val postProcessed = task.job.postProcessing(dfWithBatchIdColumn, task.infoDate, task.id, conf)

        val dfTransformed = applyFilters(
          applyTransformations(postProcessed, task.job.operation.schemaTransformations),
          task.job.operation.filters,
          task.infoDate,
          task.infoDate,
          task.infoDate
        )

        val (newSchemaRegisteredAfterTransform, schemaChangesAfterTransform) = if (task.job.operation.schemaTransformations.nonEmpty) {
          val transformedTable = task.job.outputTable.copy(name = s"${task.job.outputTable.name}_transformed")
          handleSchemaChange(dfTransformed, transformedTable, task.job.operation, task.infoDate)
        } else {
          (false, Nil)
        }

        val saveResult = if (runtimeConfig.isDryRun) {
          log.warn(s"$WARNING DRY RUN mode, no actual writes to ${task.job.outputTable.name} for ${task.infoDate} will be performed.")
          SaveResult(MetaTableStats(Option(dfTransformed.count()), None, None))
        } else if (task.job.operation.doNotWriteOutput) {
          val recordCount = dfTransformed.count()
          log.info(s"The operation does not write to the output table using Pramen's mechanisms. No writes to ${task.job.outputTable.name} for ${task.infoDate} will be performed.")
          bookkeeper.setRecordCount(task.job.outputTable.name, task.infoDate, validationResult.inputRecordsCount.getOrElse(recordCount), recordCount, None, started.getEpochSecond, Instant.now().getEpochSecond, isTransient)
          SaveResult(MetaTableStats(Option(recordCount), None, None))
        } else {
          task.job.save(dfTransformed, task.infoDate, task.reason, task.id, conf, started, validationResult.inputRecordsCount)
        }

        if (!isTransient) {
          task.job.metastore.commitIncrementalTables()
        }

        val hiveWarnings = if (task.job.outputTable.hiveTable.nonEmpty) {
          val updateSchema = schemaChangesBeforeTransform.nonEmpty || schemaChangesAfterTransform.nonEmpty || newSchemaRegisteredAfterTransform
          task.job.createOrRefreshHiveTable(dfTransformed.schema, task.infoDate, updateSchema, runtimeConfig.forceReCreateHiveTables)
        } else {
          Seq.empty
        }

        val outputMetastoreHiveTable = task.job.outputTable.hiveTable.map(table => HiveHelper.getFullTable(task.job.outputTable.hiveConfig.database, table))
        val hiveTableUpdates = (saveResult.hiveTablesUpdates ++ outputMetastoreHiveTable).distinct

        pipelineState.setMaximumNumberOfColumns(SparkUtils.getTotalNumberOfColumns(dfTransformed.schema))

        val stats = saveResult.stats
        val finished = Instant.now()

        val completionReason = if (validationResult.status == NeedsUpdate || (validationResult.status == AlreadyRan && task.reason != TaskRunReason.Rerun))
          TaskRunReason.Update else task.reason

        val warnings = validationResult.warnings ++ runResult.warnings ++ saveResult.warnings ++ hiveWarnings

        runtimeConfig.bulkLoadCurrent.foreach { state =>
          if (!runtimeConfig.isDryRun) {
            ScheduleStrategyUtils.updateBulkLoadCompletion(task.job.outputTable.name, state.outputInfoDate, bulkLoadStateManager, BulkLoadPhase.Processed)
          }
        }

        TaskResult(task.id,
          task.job.taskDef,
          RunStatus.Succeeded(recordCountOldOpt,
            stats.recordCount,
            stats.recordCountAppended,
            stats.dataSizeBytes,
            completionReason,
            runResult.filesRead,
            saveResult.filesSent,
            hiveTableUpdates,
            warnings),
          Some(RunInfo(task.infoDate, started, finished)),
          applicationId,
          isTransient,
          isRawFileBased,
          newSchemaRegistered || newSchemaRegisteredAfterTransform,
          schemaChangesBeforeTransform ::: schemaChangesAfterTransform,
          validationResult.dependencyWarnings,
          Seq.empty,
          task.job.operation.extraOptions)
      }
    } catch {
      case ex: Throwable => Failure(new FatalErrorWrapper("Fatal error has occurred.", ex))
    } finally {
      if (!isTransient) {
        task.job.metastore.rollbackIncrementalTables()
      }
    }

    attempt match {
      case Success(result) =>
        result
      case Failure(ex) =>
        TaskResult(task.id,
          task.job.taskDef,
          RunStatus.Failed(ex),
          getRunInfo(task.infoDate, started),
          applicationId,
          isTransient,
          isRawFileBased,
          newSchemaRegistered = false,
          Nil,
          validationResult.dependencyWarnings,
          Nil,
          task.job.operation.extraOptions)
    }
  }

  private def getTokenName(task: Task): String = {
    s"${task.job.outputTable.name}_${task.infoDate}"
  }

  /** Sends task start events to event listeners. */
  private def onTaskStart(task: Task, started: Instant): Unit = {
    val event = PramenEvent.TaskStartEvent(TaskToRun(task.id, task.job.taskDef, task.infoDate, task.reason), started)

    pipelineState.sendPramenEvent(event)
  }

  /** Logs task completion and sends corresponding notifications. */
  private def onTaskCompletion(task: Task, taskResult: TaskResult, isLazy: Boolean): RunStatus = {
    val notificationTargetErrors = sendNotifications(task, taskResult)
    val updatedResult = taskResult.copy(notificationTargetErrors = notificationTargetErrors)

    logTaskResult(updatedResult, isLazy)
    val wasInterrupted = isTaskInterrupted(task, taskResult)
    val isFailedBecauseOfALazyJob = isFailureOfLazyJob(updatedResult.runStatus)
    if (wasInterrupted) {
      log.warn("Skipping the interrupted exception of the killed task.")
    } else if (isFailedBecauseOfALazyJob) {
      log.warn("Skipping the caller of the lazy task.")
    } else {
      pipelineState.addTaskCompletion(Seq(updatedResult))
      if (taskResult.runStatus != RunStatus.NotRan)
        addJournalEntry(task, updatedResult, pipelineState.getState.pipelineInfo)
    }

    val (started, finished) = taskResult.runInfo match {
      case Some(runInfo) => (runInfo.started, runInfo.finished)
      case None => (Instant.now(), Instant.now().plusMillis(100))
    }

    if (taskResult.runStatus != RunStatus.NotRan) {
      val event = PramenEvent.TaskFinishEvent(updatedResult, started, finished)
      pipelineState.sendPramenEvent(event)
    }

    updatedResult.runStatus
  }

  private def isFailureOfLazyJob(runStatus: RunStatus): Boolean = {
    runStatus match {
      case RunStatus.ValidationFailed(ex) if ex.isInstanceOf[LazyJobErrorWrapper] =>
        true
      case RunStatus.Failed(ex) if ex.isInstanceOf[LazyJobErrorWrapper] =>
        true
      case _ =>
        false
    }
  }

  private def isTaskInterrupted(task: Task, taskResult: TaskResult): Boolean = {
    val hasTimeout = task.job.operation.killMaxExecutionTimeSeconds.nonEmpty

    taskResult.runStatus match {
      case _: RunStatus.Failed if hasTimeout =>
        val failureException = taskResult.runStatus.asInstanceOf[RunStatus.Failed].ex

        failureException match {
          case _: InterruptedException =>
            true
          case _: FatalErrorWrapper =>
            failureException.getCause match {
              case _: InterruptedException =>
                true
              case _ =>
                false
            }
          case _ =>
            false
        }
      case _ =>
        false
    }
  }

  private def addJournalEntry(task: Task, taskResult: TaskResult, pipelineInfo: PipelineInfo): Unit = {
    val taskCompleted = TaskCompleted.fromTaskResult(task, taskResult, pipelineInfo)

    journal.addEntry(taskCompleted)
  }

  private def sendNotifications(task: Task, result: TaskResult): Seq[NotificationFailure] = {
    val pipelineInfo = pipelineState.getState.pipelineInfo
    task.job.notificationTargets.flatMap(notificationTarget => sendNotifications(task, result, notificationTarget, pipelineInfo))
  }

  private def sendNotifications(task: Task, result: TaskResult, notificationTarget: JobNotificationTarget, pipelineInfo: PipelineInfo): Option[NotificationFailure] = {
    Try {
      val target = notificationTarget.target

      val notification = status.TaskResult(
        task.id,
        task.job.taskDef,
        result.runStatus,
        result.runInfo,
        result.applicationId,
        result.isTransient,
        result.isRawFilesJob,
        result.newSchemaRegistered,
        result.schemaChanges,
        result.dependencyWarnings,
        Seq.empty,
        notificationTarget.options
      )

      target.connect()
      try {
        target.sendNotification(pipelineInfo, notification)
      } finally {
        target.close()
      }
    } match {
      case Success(_) =>
        None
      case Failure(ex) =>
        log.error(s"$EXCLAMATION Failed to send notifications to '${notificationTarget.name}' for task: ${result.taskDef.outputTable.name} for '${task.infoDate}'.", ex)
        Option(NotificationFailure(
          task.job.outputTable.name,
          notificationTarget.name,
          task.infoDate,
          ex
        ))
    }
  }

  private[core] def handleSchemaChange(df: DataFrame, table: MetaTable, operationDef: OperationDef, infoDate: LocalDate): (Boolean, List[SchemaDifference]) = {
    if (table.format.isRaw || operationDef.ignoreSchemaChange) {
      // Raw tables do not need schema check
      // When schema changes are explicitly ignored - return no changes
      return (false, List.empty[SchemaDifference])
    }

    val lastSchema = bookkeeper.getLatestSchema(table.name, infoDate)

    lastSchema match {
      case Some((oldSchema, oldInfoDate)) =>
        val diff = compareSchemas(oldSchema, df.schema)
        if (diff.nonEmpty) {
          log.warn(s"$WARNING SCHEMA CHANGE for ${table.name} from $oldInfoDate to $infoDate: ${diff.map(_.toString).mkString("; ")}")
          bookkeeper.saveSchema(table.name, infoDate, df.schema)
          (true, SchemaDifference(table.name, oldInfoDate, infoDate, diff) :: Nil)
        } else {
          (false, Nil)
        }
      case None =>
        bookkeeper.saveSchema(table.name, infoDate, df.schema)
        log.info(s"New schema detected for ${table.name} at $infoDate.")
        (true, Nil)
    }
  }

  private def getRunInfo(infoDate: LocalDate, started: Instant): Option[RunInfo] = {
    Some(RunInfo(infoDate, started, Instant.now()))
  }

  private def logTaskResult(result: TaskResult, isLazy: Boolean): Unit = synchronized {
    val infoDateMsg = result.runInfo match {
      case Some(date) => s" for ${date.infoDate}"
      case None => ""
    }

    val taskStr = if (isLazy) {
      pipelineState.registerFinishedLazyTask()
      "Requested lazy task"
    } else {
      "Task"
    }

    val emoji = if (result.runStatus.isFailure) s"$FAILURE" else s"$WARNING"

    val elapsedTimeStr = result.runInfo match {
      case Some(runInfo) =>
        val elapsedTimeMs = runInfo.finished.toEpochMilli - runInfo.started.toEpochMilli
        s" Elapsed time: ${TimeUtils.prettyPrintElapsedTime(elapsedTimeMs)} seconds."
      case None => ""
    }

    val progressBar = if (isLazy && pipelineState.getTotalNumberOfJobs > 0) {
      StringUtils.renderProgressBar(pipelineState.getNumberOfFinishedJobs.toDouble / pipelineState.getTotalNumberOfJobs.toDouble, 20)
    } else ""

    result.runStatus match {
      case _: RunStatus.Succeeded =>
        log.info(s"$SUCCESS $taskStr '${result.taskDef.name}'$infoDateMsg has SUCCEEDED.$elapsedTimeStr $progressBar")
      case RunStatus.ValidationFailed(ex) =>
        log.error(s"$FAILURE $taskStr '${result.taskDef.name}'$infoDateMsg has FAILED VALIDATION.$elapsedTimeStr $progressBar", ex)
      case RunStatus.Failed(ex) =>
        log.error(s"$FAILURE $taskStr '${result.taskDef.name}'$infoDateMsg has FAILED.$elapsedTimeStr $progressBar", ex)
      case RunStatus.MissingDependencies(_, tables) =>
        log.error(s"$emoji $taskStr '${result.taskDef.name}'$infoDateMsg has MISSING TABLES: ${tables.mkString(", ")}")
      case RunStatus.FailedDependencies(_, deps) =>
        log.error(s"$emoji $taskStr '${result.taskDef.name}'$infoDateMsg has FAILED DEPENDENCIES: ${deps.map(_.renderText).mkString("; ")}")
      case _: RunStatus.NoData =>
        log.warn(s"$emoji $taskStr '${result.taskDef.name}'$infoDateMsg has NO DATA AT SOURCE.")
      case _: RunStatus.InsufficientData =>
        log.error(s"$FAILURE $taskStr '${result.taskDef.name}'$infoDateMsg has INSUFFICIENT DATA AT SOURCE.")
      case RunStatus.Skipped(msg, _) =>
        log.warn(s"$WARNING $taskStr '${result.taskDef.name}'$infoDateMsg is SKIPPED: $msg.")
      case RunStatus.NotRan =>
        log.info(s"$taskStr '${result.taskDef.name}'$infoDateMsg is SKIPPED.")
    }
  }
}

object TaskRunnerBase {
  def applyAppDescriptionTemplate(template: String, task: Task, runtimeConfig: RuntimeConfig, conf: Config): String = {
    val job = task.job
    val pipelineName = conf.getString(PIPELINE_NAME_KEY)
    val environmentName = ConfigUtils.getOptionString(conf, ENVIRONMENT_NAME).getOrElse("UNKNOWN")
    val tenant = ConfigUtils.getOptionString(conf, TENANT_KEY).getOrElse("UNKNOWN")
    val country = ConfigUtils.getOptionString(conf, COUNTRY_KEY).getOrElse("-")
    val dryRun = if (runtimeConfig.isDryRun) "(DRY RUN)" else ""

    template.replaceAll("@jobName", job.name)
      .replaceAll("@infoDate", task.infoDate.toString)
      .replaceAll("@metastoreTable", job.outputTable.name)
      .replaceAll("@outputTable", job.outputTable.name)
      .replaceAll("@table", job.outputTable.name)
      .replaceAll("@pipeline", pipelineName)
      .replaceAll("@tenant", tenant)
      .replaceAll("@country", country)
      .replaceAll("@environment", environmentName)
      .replaceAll("@dryRun", dryRun)
  }
}
