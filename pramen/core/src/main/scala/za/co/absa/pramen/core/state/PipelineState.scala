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

import za.co.absa.pramen.api.event.PramenEvent
import za.co.absa.pramen.api.status.{PipelineStateSnapshot, TaskResult}
import za.co.absa.pramen.core.journal.Journal

import java.util.UUID

trait PipelineState extends AutoCloseable {
  def getState: PipelineStateSnapshot

  def getPipelineId: UUID

  def getBatchId: Long

  def setShutdownHookCanRun(): Unit

  def setSuccess(): Unit

  def setWarningFlag(): Unit

  def setFailure(stage: String, exception: Throwable): Unit

  def setSparkAppId(sparkAppId: String): Unit

  def setJournal(journal: Journal): Unit

  def setComputeEngineId(computeEngineId: String): Unit

  def setNumberOfExecutorsMin(n: Int): Unit

  def setNumberOfExecutorsMax(n: Int): Unit

  def setExecutorType(executorType: String): Unit

  def setExecutionAdditionalOption(key: String, value: String): Unit

  def setNumberOfRecordsIngested(count: Long): Unit

  def getTotalNumberOfJobs: Int

  def setTotalNumberOfJobs(count: Int): Unit

  def getNumberOfFinishedJobs: Int

  def setNumberOfFinishedJobs(count: Int): Unit

  def registerFinishedJob(): Unit

  def registerFinishedLazyTask(): Unit

  def addNumberOfRecordsIngested(count: Long): Unit

  def setMaximumNumberOfColumns(count: Long): Unit

  def addTaskCompletion(statuses: Seq[TaskResult]): Unit

  def getExitCode: Int

  /**
    * Queues a Pramen event for asynchronous delivery to all registered Pramen event listeners.
    *
    * If no event listeners are registered, the event is ignored. Otherwise, a snapshot of the current
    * pipeline state is taken and sent together with the event to the event channel. The event thread
    * then dispatches it to every listener. Delivery is asynchronous, so this method does not wait
    * for listeners to process the event.
    *
    * Failures are handled without interrupting the caller. If the pipeline state snapshot cannot be
    * obtained, the error is logged and the event is dropped. If the event cannot be queued (for
    * example, because the event channel has already been closed), the error is logged as well.
    *
    * @param event the Pramen event to be delivered to the registered event listeners.
    * @return Unit. The event is queued asynchronously rather than delivered immediately.
    */
  def sendPramenEvent(event: PramenEvent): Unit
}
