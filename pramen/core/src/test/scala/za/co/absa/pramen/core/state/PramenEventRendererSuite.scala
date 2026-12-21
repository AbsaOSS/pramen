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

import org.mockito.Mockito.{mock, when}
import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.api.event.{PramenEvent, PramenEventListener}
import za.co.absa.pramen.api.status.{RunInfo, TaskResult, TaskToRun}
import za.co.absa.pramen.core.{MetaTableDefFactory, TaskDefFactory}
import za.co.absa.pramen.core.mocks.TaskResultFactory
import za.co.absa.pramen.core.pipeline.Task

import java.time.{Instant, LocalDate}

/*
  def renderEvent(event: PramenEvent): String = {
    event match {
      case PramenEvent.TaskStartEvent(task, _) =>
        s"task start outputting to '${task.taskDef.outputTable.name}' for '${task.infoDate}'"
      case PramenEvent.TaskFinishEvent(taskResult, _, _) =>
        taskResult.runInfo match {
          case Some(runInfo) =>
            s"task finish outputting to '${taskResult.taskDef.outputTable.name}' for '${runInfo.infoDate}'"
          case None =>
            s"task finish outputting to '${taskResult.taskDef.outputTable.name}'"
        }
    }
  }

  def renderEventWithListener(listener: PramenEventListener, event: PramenEvent): String = {
    val listenerClass = listener.getClass.getName
    val eventStr = renderEvent(event)

    s"$listenerClass for the $eventStr"
  }
}

 */
class PramenEventRendererSuite extends AnyWordSpec {
  private val infoDate = LocalDate.of(2022, 1, 1)
  private val runInfoDate = LocalDate.of(2022, 2, 18)

  private def getTaskDef(tableName: String) =
    TaskDefFactory.getDummyTaskNotification(outputTable = MetaTableDefFactory.getDummyMetaTableDef(name = tableName))

  private def getTaskToRun(tableName: String, date: LocalDate): TaskToRun = {
    val taskDef = getTaskDef(tableName)
    val task = mock(classOf[TaskToRun])

    when(task.taskDef).thenReturn(taskDef)
    when(task.infoDate).thenReturn(date)

    task
  }

  private def getTaskResult(tableName: String, date: LocalDate): TaskResult = {
    val taskDef = getTaskDef(tableName)
    val taskResult = mock(classOf[TaskResult])

    when(taskResult.taskDef).thenReturn(taskDef)
    when(taskResult.runInfo).thenReturn(Some(RunInfo(infoDate, Instant.ofEpochMilli(1000L), Instant.ofEpochMilli(1000L))))

    taskResult
  }

  private def getStartEvent(tableName: String, date: LocalDate): PramenEvent =
    PramenEvent.TaskStartEvent(getTaskToRun(tableName, date), null)

  private def getFinishEvent(tableName: String, runInfo: Option[RunInfo]): PramenEvent = {
    val taskResult = TaskResultFactory.getDummyTaskResult(
      taskDef = getTaskDef(tableName),
      runInfo = runInfo
    )

    PramenEvent.TaskFinishEvent(taskResult, null, null)
  }

  "renderEvent" should {
    "render a task start event with the output table and info date" in {
      val event = getStartEvent("table1", infoDate)

      val actual = PramenEventRenderer.renderEvent(event)

      assert(actual == "task start outputting to 'table1' for '2022-01-01'")
    }

    "render a task finish event with run info including the run info date" in {
      val runInfo = RunInfo(runInfoDate, Instant.ofEpochSecond(1234), Instant.ofEpochSecond(5678))
      val event = getFinishEvent("table2", Some(runInfo))

      val actual = PramenEventRenderer.renderEvent(event)

      assert(actual == "task finish outputting to 'table2' for '2022-02-18'")
    }

    "render a task finish event without run info mentioning only the output table" in {
      val event = getFinishEvent("table3", None)

      val actual = PramenEventRenderer.renderEvent(event)

      assert(actual == "task finish outputting to 'table3'")
    }
  }

  "renderEventWithListener" should {
    "render a task start event prefixed with the listener class name" in {
      val listener = mock(classOf[PramenEventListener])
      val event = getStartEvent("table1", infoDate)

      val actual = PramenEventRenderer.renderEventWithListener(listener, event)

      assert(actual == s"${listener.getClass.getName} for the task start outputting to 'table1' for '2022-01-01'")
    }

    "render a task finish event with run info prefixed with the listener class name" in {
      val listener = mock(classOf[PramenEventListener])
      val runInfo = RunInfo(runInfoDate, Instant.ofEpochSecond(1234), Instant.ofEpochSecond(5678))
      val event = getFinishEvent("table2", Some(runInfo))

      val actual = PramenEventRenderer.renderEventWithListener(listener, event)

      assert(actual == s"${listener.getClass.getName} for the task finish outputting to 'table2' for '2022-02-18'")
    }

    "render a task finish event without run info prefixed with the listener class name" in {
      val listener = mock(classOf[PramenEventListener])
      val event = getFinishEvent("table3", None)

      val actual = PramenEventRenderer.renderEventWithListener(listener, event)

      assert(actual.startsWith(listener.getClass.getName))
      assert(actual == s"${listener.getClass.getName} for the task finish outputting to 'table3'")
    }
  }
}
