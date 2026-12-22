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

import za.co.absa.pramen.api.PipelineInfo
import za.co.absa.pramen.api.status._

object PipelineStateSnapshotFactory {
  def getDummyPipelineStateSnapshot(pipelineInfo: PipelineInfo = PipelineInfoFactory.getDummyPipelineInfo(),
                                    batchId: Long = 0L,
                                    isFinished: Boolean = false,
                                    exitedNormally: Boolean = false,
                                    exitCode: Int = 0,
                                    customShutdownHookCanRun: Boolean = false,
                                    taskResults: Seq[TaskResult] = Seq.empty,
                                    pipelineNotificationFailures: Seq[PipelineNotificationFailure] = Seq.empty,
                                    eventListenerFailures: Seq[PramenEventListenerFailure] = Seq.empty,
                                    customNotification: CustomNotification = CustomNotification(Seq.empty, Seq.empty),
                                    jobsFinished: Int = 0,
                                    jobsTotal: Int = 1): PipelineStateSnapshot = {
    PipelineStateSnapshot(pipelineInfo,
      batchId,
      isFinished,
      exitedNormally,
      exitCode,
      customShutdownHookCanRun,
      taskResults,
      pipelineNotificationFailures,
      eventListenerFailures,
      customNotification,
      jobsFinished,
      jobsTotal
    )
  }
}
