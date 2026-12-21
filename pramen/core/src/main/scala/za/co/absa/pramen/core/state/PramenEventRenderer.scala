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

import za.co.absa.pramen.api.event.{PramenEvent, PramenEventListener}

object PramenEventRenderer {
  /**
    * Renders a Pramen event as a short, human-readable description, suitable for log messages.
    *
    * For a task start event, the description includes the name of the output table and the
    * information date of the task. For a task finish event, the description includes the name of
    * the output table and, if run information is available, the information date of the run.
    * Otherwise, only the output table is mentioned.
    *
    * @param event the Pramen event to render, either a task start event or a task finish event.
    * @return a string describing the event, such as "task start outputting to 'table' for '2022-01-01'".
    */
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

  /**
    * Renders a Pramen event together with the event listener that handles it, as a short, human-readable
    * description suitable for log messages.
    *
    * The description starts with the fully qualified class name of the listener, followed by the event
    * description produced by `renderEvent`. This is useful when logging the processing of an event by a
    * specific listener, for example when the listener fails to handle it.
    *
    * @param listener the Pramen event listener that processes the event. Its fully qualified class name is included in the description.
    * @param event    the Pramen event to render, either a task start event or a task finish event.
    * @return a string describing the listener and the event, such as
    *         "com.example.MyListener for the task start outputting to 'table' for '2022-01-01'".
    */
  def renderEventWithListener(listener: PramenEventListener, event: PramenEvent): String = {
    val listenerClass = listener.getClass.getName
    val eventStr = renderEvent(event)

    s"$listenerClass for the $eventStr"
  }
}
