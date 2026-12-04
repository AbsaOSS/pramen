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
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import za.co.absa.pramen.api.status.{DependencyWarning, JobType, TaskRunReason}
import za.co.absa.pramen.api.{DataFormat, Query, Reason, Transformer}
import za.co.absa.pramen.core.bookkeeper.Bookkeeper
import za.co.absa.pramen.core.metastore.model.{MetaTable, ReaderMode}
import za.co.absa.pramen.core.metastore.{Metastore, MetastoreReaderIncremental}
import za.co.absa.pramen.core.runner.splitter.{ScheduleStrategy, ScheduleStrategyIncremental, ScheduleStrategySourcing}

import java.time.{Instant, LocalDate}
import java.util.UUID

class TransformationJob(operationDef: OperationDef,
                        metastore: Metastore,
                        bookkeeper: Bookkeeper,
                        notificationTargets: Seq[JobNotificationTarget],
                        outputTable: MetaTable,
                        transformerFactoryClass: String,
                        transformer: Transformer,
                        latestInfoDate: Option[LocalDate])
                       (implicit spark: SparkSession)
  extends JobBase(operationDef, metastore, bookkeeper, notificationTargets, outputTable) {

  override val jobType: JobType = JobType.Transformation(transformerFactoryClass)

  private val inputTables = operationDef.dependencies.flatMap(_.tables).distinct

  override val scheduleStrategy: ScheduleStrategy = {
    if (isIncremental) {
      new ScheduleStrategyIncremental(latestInfoDate, true)
    } else
      new ScheduleStrategySourcing(true)
  }

  override val outputsToMetastore: Boolean = true

  override def preRunCheckJob(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config, dependencyWarnings: Seq[DependencyWarning]): JobPreRunResult = {
    preRunTransformationCheck(infoDate, runReason, dependencyWarnings)
  }

  override def validate(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config): Reason = {
    val readerMode = if (isIncremental) ReaderMode.IncrementalValidation else ReaderMode.Batch
    transformer.validate(metastore.getMetastoreReader(inputTables, outputTable.name, infoDate, runReason, readerMode, taskId), infoDate, operationDef.extraOptions)
  }

  override def run(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, conf: Config): RunResult = {
    val readerMode = if (isIncremental) ReaderMode.IncrementalRun else ReaderMode.Batch
    val metastoreReader = metastore.getMetastoreReader(inputTables, outputTable.name, infoDate, runReason, readerMode, taskId)
    val runResult = RunResult(transformer.run(metastoreReader, infoDate, operationDef.extraOptions))

    if (isIncremental) {
      // Output tables for transient transformations should not be tracked since they are calculated on-demand.
      if (!outputTable.format.isTransient)
        metastoreReader.asInstanceOf[MetastoreReaderIncremental].commitIncrementalOutputTable(outputTable.name, outputTable.name)
      metastoreReader.asInstanceOf[MetastoreReaderIncremental].commitIncrementalStage()
    }

    runResult
  }

  override def postProcessing(df: DataFrame,
                     infoDate: LocalDate,
                     taskId: UUID,
                     conf: Config): DataFrame = {
    df
  }

  override def save(df: DataFrame,
                    infoDate: LocalDate,
                    runReason: TaskRunReason,
                    taskId: UUID,
                    conf: Config,
                    jobStarted: Instant,
                    inputRecordCount: Option[Long]): SaveResult = {
    val stats = if (isIncremental && runReason != TaskRunReason.Rerun)
      metastore.saveTable(outputTable.name, infoDate, df, None, saveModeOverride = Some(SaveMode.Append))
    else
      metastore.saveTable(outputTable.name, infoDate, df, None)

    val outputCatalogTable = outputTable.format match {
      case iceberg: DataFormat.Iceberg =>
        Seq(iceberg.table.getShortUnescapedTableName)
      case delta: DataFormat.Delta if delta.query.isInstanceOf[Query.Table] =>
        Seq(delta.query.query)
      case _ =>
        Seq.empty[String]
    }

    val saveResults = SaveResult(stats, warnings = stats.warnings, hiveTablesUpdates = outputCatalogTable)

    val readerMode = if (isIncremental) ReaderMode.IncrementalPostProcessing else ReaderMode.Batch
    val metastoreReaderPostProcess = metastore.getMetastoreReader(inputTables :+ outputTable.name, outputTable.name, infoDate, runReason, readerMode, taskId)

    try {
      transformer.postProcess(
        outputTable.name,
        metastoreReaderPostProcess,
        infoDate, operationDef.extraOptions
      )
    } catch {
      case _: AbstractMethodError => log.warn(s"Transformers were built using old version of Pramen that does not support post processing. Ignoring...")
    }

    val jobFinished = Instant.now
    val tooLongWarnings = getTookTooLongWarnings(jobStarted, jobFinished, None)
    val saveWarnings = saveResults.warnings ++ tooLongWarnings

    saveResults.copy(warnings = saveWarnings)
  }
}
