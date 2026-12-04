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

package za.co.absa.pramen.core.pipeline

import com.typesafe.config.Config
import org.apache.spark.sql.{DataFrame, SparkSession}
import za.co.absa.pramen.api.jobdef.SinkTable
import za.co.absa.pramen.api.status.{DependencyWarning, JobType, TaskRunReason}
import za.co.absa.pramen.api.{DataFormat, MetastoreReader, Reason, Sink}
import za.co.absa.pramen.core.bookkeeper.Bookkeeper
import za.co.absa.pramen.core.config.Keys
import za.co.absa.pramen.core.exceptions.LazyJobErrorWrapper
import za.co.absa.pramen.core.metastore.model.{MetaTable, ReaderMode}
import za.co.absa.pramen.core.metastore.{MetaTableStats, Metastore, MetastoreReaderIncremental}
import za.co.absa.pramen.core.pipeline.JobPreRunStatus.Ready
import za.co.absa.pramen.core.runner.splitter.{ScheduleStrategy, ScheduleStrategyIncremental, ScheduleStrategySourcing}
import za.co.absa.pramen.core.utils.ConfigUtils
import za.co.absa.pramen.core.utils.SparkUtils._

import java.time.{Instant, LocalDate}
import java.util.UUID
import scala.util.Try
import scala.util.control.NonFatal

class SinkJob(operationDef: OperationDef,
              metastore: Metastore,
              bookkeeper: Bookkeeper,
              notificationTargets: Seq[JobNotificationTarget],
              latestInfoDate: Option[LocalDate],
              outputTable: MetaTable,
              sinkName: String,
              sink: Sink,
              sinkTable: SinkTable,
              workflowConf: Config)
             (implicit spark: SparkSession)
  extends JobBase(operationDef, metastore, bookkeeper, notificationTargets, outputTable) {
  import JobBase._

  override val jobType: JobType = JobType.Sink(sinkName, sinkTable, sink.config)

  private val inputTables = operationDef.dependencies.flatMap(_.tables).distinct

  override val scheduleStrategy: ScheduleStrategy = {
    if (isIncremental)
      new ScheduleStrategyIncremental(latestInfoDate, true)
    else
      new ScheduleStrategySourcing(true)
  }

  override val outputsToMetastore: Boolean = false

  override def preRunCheckJob(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config, dependencyWarnings: Seq[DependencyWarning]): JobPreRunResult = {
    val alreadyRanStatus = preRunTransformationCheck(infoDate, runReason, dependencyWarnings)
    val readerMode = if (isIncremental) ReaderMode.IncrementalValidation else ReaderMode.Batch
    val metastoreReader = metastore.getMetastoreReader(List(sinkTable.metaTableName) ++ inputTables, outputTable.name, infoDate, runReason, readerMode, taskId)

    alreadyRanStatus.status match {
      case JobPreRunStatus.Ready => JobPreRunResult(Ready, Some(getDataDf(infoDate, metastoreReader).count()), dependencyWarnings, alreadyRanStatus.warnings)
      case _                     => alreadyRanStatus
    }
  }

  override def validate(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config): Reason = {
    val minimumRecordsOpt = ConfigUtils.getOptionInt(sink.config, MINIMUM_RECORDS_KEY)

    minimumRecordsOpt.foreach(n => log.info(s"Minimum records to send: $n"))

    val readerMode = if (isIncremental) ReaderMode.IncrementalValidation else ReaderMode.Batch
    val metastoreReader = metastore.getMetastoreReader(List(sinkTable.metaTableName) ++ inputTables, outputTable.name, infoDate, runReason, readerMode, taskId)
    val isInputTableNull = metastore.getTableDef(sinkTable.metaTableName).format == DataFormat.Null()

    val df = getDataDf(infoDate, metastoreReader)

    val inputRecordCount = df.count()

    minimumRecordsOpt match {
      case Some(min) =>
        if (inputRecordCount >= min) {
          Reason.Ready
        } else {
          Reason.NotReady(s"Not enough records to send. Got $inputRecordCount, expected at least $min records.")
        }
      case None      =>
        if (inputRecordCount > 0 || isInputTableNull) {
          Reason.Ready
        } else {
          Reason.Skip("No records to send")
        }
    }
  }

  override def run(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, conf: Config): RunResult = {
    val readerMode = if (isIncremental) ReaderMode.IncrementalRun else ReaderMode.Batch
    val metastoreReader = metastore.getMetastoreReader(List(sinkTable.metaTableName) ++ inputTables, outputTable.name, infoDate, runReason, readerMode, taskId)

    val result = RunResult(getDataDf(infoDate, metastoreReader))

    if (isIncremental) {
      // This ensures offsets are tracked for the input table used as sink's source.
      metastoreReader.asInstanceOf[MetastoreReaderIncremental].commitIncrementalStage()
    }

    result
  }

  override def postProcessing(df: DataFrame,
                     infoDate: LocalDate,
                     taskId: UUID,
                     conf: Config): DataFrame = {
    try {
      val dfTransformed = applyTransformations(df, sinkTable.transformations)

      val (from, to) = getInfoDateRange(infoDate, sinkTable.rangeFromExpr, sinkTable.rangeToExpr)

      val dfFiltered = applyFilters(dfTransformed, sinkTable.filters, infoDate, from, to)

      val dfFinal = if (sinkTable.columns.nonEmpty) {
        dfFiltered.select(sinkTable.columns.head, sinkTable.columns.tail: _*)
      } else
        dfFiltered

      dfFinal
    } catch {
      case NonFatal(ex) => throw new IllegalStateException("Preprocessing failed on the sink.", ex)
    }
  }

  override def save(df: DataFrame,
                    infoDate: LocalDate,
                    runReason: TaskRunReason,
                    taskId: UUID,
                    conf: Config,
                    jobStarted: Instant,
                    inputRecordCount: Option[Long]): SaveResult = {
    try {
      sink.connect()
    } catch {
      case NonFatal(ex) => throw new IllegalStateException("Unable to connect to the sink.", ex)
    }

    val readerMode = if (isIncremental) ReaderMode.IncrementalRun else ReaderMode.Batch

    val metastoreReader = metastore.getMetastoreReader(List(sinkTable.metaTableName) ++ inputTables, outputTable.name, infoDate, runReason, readerMode, taskId)

    try {
      val sinkResult = sink.send(df,
        sinkTable.metaTableName,
        metastoreReader,
        infoDate,
        sinkTable.options
      )

      val isTransient = outputTable.format.isTransient

      val jobFinished = Instant.now

      val tooLongWarnings = getTookTooLongWarnings(jobStarted, jobFinished, sinkTable.warnMaxExecutionTimeSeconds)

      bookkeeper.setRecordCount(outputTable.name,
        infoDate,
        inputRecordCount.getOrElse(sinkResult.recordsSent),
        sinkResult.recordsSent,
        Option(sinkResult.recordsSent),
        jobStarted.getEpochSecond,
        jobFinished.getEpochSecond,
        isTransient
      )

      if (isIncremental) {
        // This ensures offsets are tracked for all incremental tables used by 'sink.send()'.
        metastoreReader.asInstanceOf[MetastoreReaderIncremental].commitIncrementalOutputTable(sinkTable.metaTableName, s"${sinkTable.metaTableName}->$sinkName")
        metastoreReader.asInstanceOf[MetastoreReaderIncremental].commitIncrementalStage()
      }

      val stats = MetaTableStats(Option(sinkResult.recordsSent))
      SaveResult(stats, sinkResult.filesSent, sinkResult.hiveTables, sinkResult.warnings ++ tooLongWarnings)
    } catch {
      case NonFatal(ex) =>
        throw getSinkException(ex)
    } finally {
      Try {
        sink.close()
      }
    }
  }

  /** The wrapping of the exception here is redundant since users already know that the sink has failed. But
    * the behavior made configurable for backwards compatibility. */
  private def getSinkException(cause: Throwable): Throwable = {
    val wrapException = ConfigUtils.getOptionBoolean(workflowConf, Keys.WRAP_SINK_EXCEPTION).getOrElse(false)
    if (wrapException || cause == null || (cause != null && cause.getStackTrace.isEmpty)) {
      new IllegalStateException("Unable to write to the sink.", cause)
    } else {
      cause
    }
  }

  private def getDataDf(infoDate: LocalDate, metastoreReader: MetastoreReader): DataFrame = {
    try {
      if (isIncremental) {
        metastoreReader.getCurrentBatch(sinkTable.metaTableName)
      } else {
        val (from, to) = getInfoDateRange(infoDate, sinkTable.rangeFromExpr, sinkTable.rangeToExpr)
        metastore.getTable(sinkTable.metaTableName, Option(from), Option(to))
      }
    } catch {
      case ex: LazyJobErrorWrapper => throw new LazyJobErrorWrapper(s"Unable to read input table ${sinkTable.metaTableName} for $infoDate.", ex)
      case NonFatal(ex) => throw new IllegalStateException(s"Unable to read input table ${sinkTable.metaTableName} for $infoDate.", ex)
    }
  }
}
