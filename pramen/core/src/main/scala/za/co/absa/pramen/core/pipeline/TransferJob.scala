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
import za.co.absa.pramen.api.jobdef.{Schedule, TransferTable}
import za.co.absa.pramen.api.status.{DependencyWarning, JobType, TaskRunReason}
import za.co.absa.pramen.api.{Reason, Sink, Source}
import za.co.absa.pramen.core.app.config.BulkRunConfig
import za.co.absa.pramen.core.bookkeeper.Bookkeeper
import za.co.absa.pramen.core.bookkeeper.model.DataOffsetAggregated
import za.co.absa.pramen.core.metastore.Metastore
import za.co.absa.pramen.core.metastore.model.MetaTable
import za.co.absa.pramen.core.runner.splitter.ScheduleStrategy

import java.time.{Instant, LocalDate}
import java.util.UUID

class TransferJob(operationDef: OperationDef,
                  metastore: Metastore,
                  bookkeeper: Bookkeeper,
                  notificationTargets: Seq[JobNotificationTarget],
                  latestOffsetIn: Option[DataOffsetAggregated],
                  batchId: Long,
                  sourceName: String,
                  source: Source,
                  table: TransferTable,
                  bookkeepingMetaTable: MetaTable,
                  sinkName: String,
                  sink: Sink,
                  specialCharacters: String,
                  tempDirectory: Option[String],
                  disableCountQuery: Boolean,
                  bulkLoadCurrent: Option[BulkRunConfig],
                  workflowConf: Config)
                 (implicit spark: SparkSession)
  extends JobBase(operationDef, metastore, bookkeeper, notificationTargets, bookkeepingMetaTable) {

  val latestInfoDate: Option[LocalDate] = latestOffsetIn.map(_.maximumInfoDate)

  val ingestionJob: IngestionJob = {
    if (operationDef.schedule == Schedule.Incremental) {
      new IncrementalIngestionJob(operationDef, metastore, bookkeeper, notificationTargets, latestOffsetIn, batchId, sourceName, source, TransferTableParser.getSourceTable(table), outputTable, specialCharacters, bulkLoadCurrent)
    } else {
      new IngestionJob(operationDef, metastore, bookkeeper, notificationTargets, sourceName, source, TransferTableParser.getSourceTable(table), bookkeepingMetaTable, specialCharacters, tempDirectory, disableCountQuery, bulkLoadCurrent)
    }
  }

  val sinkJob: SinkJob = new SinkJob(operationDef, metastore, bookkeeper, notificationTargets, latestInfoDate, bookkeepingMetaTable, sinkName, sink, TransferTableParser.getSinkTable(table), workflowConf)

  override val scheduleStrategy: ScheduleStrategy = ingestionJob.scheduleStrategy

  override val jobType: JobType = JobType.Transfer(sourceName, source.config, sinkName, sink.config, table)

  override def backfillDays: Int = ingestionJob.backfillDays

  override def trackDays: Int = ingestionJob.trackDays

  override val outputsToMetastore: Boolean = false

  override def preRunCheckJob(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config, dependencyWarnings: Seq[DependencyWarning]): JobPreRunResult = {
    ingestionJob.preRunCheckJob(infoDate, runReason, taskId, jobConfig, dependencyWarnings)
  }

  override def validate(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config): Reason = {
    ingestionJob.validate(infoDate, runReason, taskId, jobConfig)
  }

  override def run(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, conf: Config): RunResult = {
    ingestionJob.run(infoDate, runReason, taskId, conf)
  }

  override def postProcessing(df: DataFrame,
                     infoDate: LocalDate,
                     taskId: UUID,
                     conf: Config): DataFrame = {
    ingestionJob.postProcessing(df, infoDate, taskId, conf)
  }

  override def save(df: DataFrame,
                    infoDate: LocalDate,
                    runReason: TaskRunReason,
                    taskId: UUID,
                    conf: Config,
                    jobStarted: Instant,
                    inputRecordCount: Option[Long]): SaveResult = {
    sinkJob.save(df, infoDate, runReason, taskId, conf, jobStarted, inputRecordCount)
  }
}
