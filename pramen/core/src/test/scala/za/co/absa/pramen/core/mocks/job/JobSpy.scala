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

package za.co.absa.pramen.core.mocks.job

import com.typesafe.config.Config
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType
import za.co.absa.pramen.api.status.{TaskDef, TaskRunReason}
import za.co.absa.pramen.api.{DataFormat, Reason}
import za.co.absa.pramen.core.metastore.model.MetaTable
import za.co.absa.pramen.core.metastore.{MetaTableStats, Metastore}
import za.co.absa.pramen.core.mocks.MetaTableFactory.getDummyMetaTable
import za.co.absa.pramen.core.mocks.metastore.MetastoreSpy
import za.co.absa.pramen.core.pipeline._
import za.co.absa.pramen.core.runner.splitter.{ScheduleStrategy, ScheduleStrategySourcing}
import za.co.absa.pramen.core.{OperationDefFactory, TaskDefFactory}

import java.time.{Instant, LocalDate}
import java.util.UUID

class JobSpy(jobName: String = "Dummy Job",
             outputTableIn: String = "table_out",
             outputTableFormat: DataFormat = DataFormat.Parquet("/tmp/dummy"),
             hiveTable: Option[String] = None,
             operationDef: OperationDef = OperationDefFactory.getDummyOperationDef(),
             outputsToMetastoreIn: Boolean = true,
             preRunCheckFunction: () => JobPreRunResult = () => JobPreRunResult(JobPreRunStatus.Ready, None, Nil, Nil),
             validationFunction: () => Reason = () => Reason.Ready,
             runFunction: () => RunResult = () => null,
             scheduleStrategyIn: ScheduleStrategy = new ScheduleStrategySourcing(true),
             allowParallel: Boolean = true,
             hasSelfDependencies: Boolean = false,
             saveStats: MetaTableStats = MetaTableStats(Some(0)),
             jobNotificationTargets: Seq[JobNotificationTarget] = Seq.empty,
             jobBackfillDays: Int = 0,
             jobTrackDays: Int = 0
            ) extends Job {
  var getDatesToRunCount = 0
  var preRunCheckCount = 0
  var validateCount = 0
  var runCount = 0
  var postProcessingCount = 0
  var saveCount = 0
  var saveDf: DataFrame = _
  var createHiveTableCount = 0
  var updateSchemaHiveTable = false
  var recreateHiveTable = false

  override def taskDef: TaskDef = TaskDefFactory.getDummyTaskNotification(outputTable = MetaTable.getMetaTableDef(outputTable))

  override val name: String = jobName

  override val outputTable: MetaTable = getDummyMetaTable(outputTableIn, format = outputTableFormat, hiveTable = hiveTable)

  override val metastore: Metastore = new MetastoreSpy()

  override val operation: OperationDef = operationDef

  override val scheduleStrategy: ScheduleStrategy = scheduleStrategyIn

  override val outputsToMetastore: Boolean = outputsToMetastoreIn

  override def allowRunningTasksInParallel: Boolean = allowParallel && !hasSelfDependencies

  override def isSelfDependent: Boolean = hasSelfDependencies

  override def notificationTargets: Seq[JobNotificationTarget] = jobNotificationTargets

  override def backfillDays: Int = jobBackfillDays

  override def trackDays: Int = jobTrackDays

  def preRunCheck(infoDate: LocalDate,
                  runReason: TaskRunReason,
                  taskId: UUID,
                  conf: Config): JobPreRunResult = {
    preRunCheckCount += 1
    preRunCheckFunction()
  }

  override def validate(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, conf: Config): Reason = {
    validateCount += 1
    validationFunction()
  }

  override def run(infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, conf: Config): RunResult = {
    runCount += 1
    runFunction()
  }

  override def postProcessing(df: DataFrame, infoDate: LocalDate, taskId: UUID, conf: Config): DataFrame = {
    postProcessingCount += 1
    df
  }

  override def save(df: DataFrame, infoDate: LocalDate, runReason: TaskRunReason, taskId: UUID, jobConfig: Config, jobStarted: Instant, inputRecordCount: Option[Long]): SaveResult = {
    saveDf = df
    saveCount += 1

    SaveResult(saveStats)
  }

  override def createOrRefreshHiveTable(schema: StructType, infoDate: LocalDate, updateSchema: Boolean, recreate: Boolean): Seq[String] = {
    createHiveTableCount += 1
    updateSchemaHiveTable = updateSchema
    recreateHiveTable = recreate
    Nil
  }
}
