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

package za.co.absa.pramen.core.journal.model

import slick.jdbc.JdbcProfile

trait JournalTable {
  val profile: JdbcProfile
  import profile.api._

  class JournalRecords(tag: Tag) extends Table[JournalTask](tag, "journal") {
    def taskId = column[Option[String]]("task_id", O.Length(40))
    def jobName = column[String]("job_name", O.Length(200))
    def pramenTableName = column[String]("watcher_table_name", O.Length(255))
    def periodBegin = column[String]("period_begin", O.Length(20))
    def periodEnd = column[String]("period_end", O.Length(20))
    def informationDate = column[String]("information_date", O.Length(20))
    def inputRecordCount = column[Long]("input_record_count")
    def inputRecordCountOld = column[Long]("input_record_count_old")
    def outputRecordCount = column[Option[Long]]("output_record_count")
    def outputRecordCountOld = column[Option[Long]]("output_record_count_old")
    def appendedRecordCount = column[Option[Long]]("appended_record_count")
    def outputSize = column[Option[Long]]("output_size")
    def startedAt = column[Long]("started_at")
    def finishedAt = column[Long]("finished_at")
    def status = column[String]("status", O.Length(50))
    def failureReason = column[Option[String]]("failure_reason")
    def sparkApplicationId = column[Option[String]]("spark_application_id", O.Length(128))
    def pipelineId = column[Option[String]]("pipelineId", O.Length(40))
    def pipelineName = column[Option[String]]("pipelineName", O.Length(200))
    def environmentName = column[Option[String]]("environmentName", O.Length(128))
    def tenant = column[Option[String]]("tenant", O.Length(200))
    def country = column[Option[String]]("country", O.Length(50))
    def batchId = column[Option[Long]]("batch_id")
    def additionalPartitions = column[Option[String]]("additional_partitions")

    def * = (
      (taskId, jobName, pramenTableName, periodBegin, periodEnd,
        informationDate, inputRecordCount, inputRecordCountOld, outputRecordCount,
        outputRecordCountOld, appendedRecordCount, outputSize, startedAt),
      (finishedAt, status, failureReason, sparkApplicationId, pipelineId, pipelineName,
        environmentName, tenant, country, batchId, additionalPartitions)
    ).<>[JournalTask](
      {
        case ((taskId, jobName, pramenTableName, periodBegin, periodEnd,
        informationDate, inputRecordCount, inputRecordCountOld, outputRecordCount,
        outputRecordCountOld, appendedRecordCount, outputSize, startedAt),
        (finishedAt, status, failureReason, sparkApplicationId, pipelineId, pipelineName,
        environmentName, tenant, country, batchId, additionalPartitions)) =>
          JournalTask(taskId.getOrElse(""), jobName, pramenTableName, periodBegin, periodEnd,
            informationDate, inputRecordCount, inputRecordCountOld, outputRecordCount,
            outputRecordCountOld, appendedRecordCount, outputSize, startedAt,
            finishedAt, status, failureReason, sparkApplicationId, pipelineId, pipelineName,
            environmentName, tenant, country, batchId, additionalPartitions)
      },
      (t: JournalTask) => Some((
        (Option(t.taskId), t.jobName, t.pramenTableName, t.periodBegin, t.periodEnd,
          t.informationDate, t.inputRecordCount, t.inputRecordCountOld, t.outputRecordCount,
          t.outputRecordCountOld, t.appendedRecordCount, t.outputSize, t.startedAt),
        (t.finishedAt, t.status, t.failureReason, t.sparkApplicationId, t.pipelineId, t.pipelineName,
          t.environmentName, t.tenant, t.country, t.batchId, t.additionalPartitions)
      ))
    )

    def idx1 = index("idx_started_at", startedAt, unique = false)
    def idx2 = index("idx_finished_at", finishedAt, unique = false)
  }

  lazy val records = TableQuery[JournalRecords]
}
