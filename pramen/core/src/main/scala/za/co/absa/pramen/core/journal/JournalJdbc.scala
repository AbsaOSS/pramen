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

package za.co.absa.pramen.core.journal

import org.slf4j.LoggerFactory
import slick.jdbc.JdbcBackend.Database
import slick.jdbc.JdbcProfile
import za.co.absa.pramen.core.app.config.InfoDateConfig
import za.co.absa.pramen.core.journal.model._
import za.co.absa.pramen.core.utils.SlickUtils

import java.time.{Instant, LocalDate}
import scala.util.control.NonFatal

class JournalJdbc(db: Database, slickProfile: JdbcProfile) extends Journal {
  import slickProfile.api._
  import za.co.absa.pramen.core.utils.FutureImplicits._

  private val log = LoggerFactory.getLogger(this.getClass)
  private val dateFormatter = InfoDateConfig.defaultDateFormatter
  private val slickUtils = new SlickUtils(slickProfile)

  private val journalTable = new JournalTable {
    override val profile = slickProfile
  }

  private val executionsTable = new ExecutionsTable {
    override val profile = slickProfile
  }

  override def addEntry(entry: TaskCompleted): Unit = {
    val periodBegin = entry.periodBegin.format(dateFormatter)
    val periodEnd = entry.periodEnd.format(dateFormatter)
    val infoDate = entry.informationDate.format(dateFormatter)

    val journalTask = JournalTask(
      entry.taskId,
      entry.jobName,
      entry.tableName,
      periodBegin,
      periodEnd,
      infoDate,
      entry.inputRecordCount.getOrElse(-1L),
      entry.inputRecordCountOld.getOrElse(-1L),
      entry.outputRecordCount,
      entry.outputRecordCountOld,
      entry.appendedRecordCount,
      entry.outputSize,
      entry.startedAt,
      entry.finishedAt,
      entry.status,
      entry.failureReason,
      entry.sparkApplicationId,
      entry.pipelineId,
      entry.pipelineName,
      entry.environmentName,
      entry.tenant,
      entry.country,
      Option(entry.batchId),
      Option(entry.additionalPartitions))

    try {
      slickUtils.ensureDbConnected(db)
      db.run(
        journalTable.records += journalTask
      ).execute()
    } catch {
      case NonFatal(ex) => log.error(s"Unable to write to the journal table.", ex)
    }
  }

  override def addPipelineEntry(execution: Execution): Unit = {
    try {
      slickUtils.ensureDbConnected(db)
      db.run(
        executionsTable.records += execution
      ).execute()
    } catch {
      case NonFatal(ex) => log.error(s"Unable to write to the executions table.", ex)
    }
  }

  override def getEntries(from: Instant, to: Instant): Seq[TaskCompleted] = {
    val fromSec = from.getEpochSecond
    val toSec = to.getEpochSecond

    val entries = slickUtils.executeQuery(db, journalTable.records.filter(d => d.finishedAt >= fromSec && d.finishedAt <= toSec ))

    entries.map(v => {
      val recordCountOpt = if (v.inputRecordCount < 0) None else Option(v.inputRecordCount)
      val recordCountOldOpt = if (v.inputRecordCountOld < 0) None else Option(v.inputRecordCountOld)
      model.TaskCompleted(
        taskId = v.taskId,
        jobName = v.jobName,
        tableName = v.pramenTableName,
        periodBegin = LocalDate.parse(v.periodBegin, dateFormatter),
        periodEnd = LocalDate.parse(v.periodEnd, dateFormatter),
        informationDate = LocalDate.parse(v.informationDate, dateFormatter),
        inputRecordCount = recordCountOpt,
        inputRecordCountOld = recordCountOldOpt,
        outputRecordCount = v.outputRecordCount,
        outputRecordCountOld = v.outputRecordCountOld,
        appendedRecordCount = v.appendedRecordCount,
        outputSize = v.outputSize,
        startedAt = v.startedAt,
        finishedAt = v.finishedAt,
        status = v.status,
        failureReason = v.failureReason,
        sparkApplicationId = v.sparkApplicationId,
        pipelineId = v.pipelineId,
        pipelineName = v.pipelineName,
        environmentName = v.environmentName,
        tenant = v.tenant,
        country = v.country,
        batchId = v.batchId.getOrElse(0L),
        additionalPartitions = v.additionalPartitions.getOrElse("")
      )
    }).toList
  }

}
