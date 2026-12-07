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

package za.co.absa.pramen.core.mocks

import com.typesafe.config.Config
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api.Pramen
import za.co.absa.pramen.api.event.{PramenEvent, PramenEventListener}
import za.co.absa.pramen.api.notification.{NotificationEntry, TextElement}
import za.co.absa.pramen.api.status.PipelineStateSnapshot

import scala.util.Try

class TestEventListener(conf: Config) extends PramenEventListener {
  private val log = LoggerFactory.getLogger(this.getClass.getName)

  private val pramenOpt = Try {
    Pramen.instance
  }.toOption

  override def connect(): Unit = {
    log.info("TestEvent: connected")
    pramenOpt.foreach { pramen =>
      pramen.notificationBuilder.addEntries(
        NotificationEntry.Paragraph(
          Seq(TextElement("Connect method called"))
        )
      )
    }

  }

  override def onEvent(state: PipelineStateSnapshot, event: PramenEvent): Unit = {
    val eventMsg = event match {
      case s: PramenEvent.TaskStartEvent => s"Run started ${s.task.taskId}, ${s.task.taskDef.outputTable.name} for ${s.task.infoDate} started at ${s.startedAt}"
      case f: PramenEvent.TaskFinishEvent => s"Run finished ${f.task.taskId}, ${f.task.taskDef.outputTable.name} for" +
        s" ${f.task.runInfo.map(_.infoDate.toString).getOrElse("")} started at ${f.startedAt}, finished at ${f.finishedAt},"
    }

    log.info(s"TestEvent: got event: $eventMsg")

    pramenOpt.foreach { pramen =>
      pramen.notificationBuilder.addEntries(
        NotificationEntry.Paragraph(
          Seq(TextElement(eventMsg))
        )
      )
    }
  }

  override def config: Config = conf
}
