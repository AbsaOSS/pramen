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
import za.co.absa.pramen.api.status.{PipelineNotificationFailure, PipelineStatus, PramenEventListenerFailure, RuntimeInfo}

import java.time.{Instant, LocalDate}
import java.util.UUID

object PipelineInfoFactory {
  def getDummyPipelineInfo(pipelineName: String = "Dummy Pipeline",
                           pipelineDefinitionId: String = "",
                           environment: String = "DEV",
                           runtimeInfo: RuntimeInfo = RuntimeInfo(LocalDate.parse("2022-02-18")),
                           startedAt: Instant = Instant.ofEpochSecond(1718609409),
                           finishedAt: Option[Instant] = None,
                           warningFlag: Boolean = false,
                           sparkApplicationId: Option[String] = Some("testid-12345"),
                           pipelineStatus: PipelineStatus = PipelineStatus.Success,
                           failureException: Option[Throwable] = None,
                           pipelineNotificationFailures: Seq[PipelineNotificationFailure] = Seq.empty,
                           eventListenerFailures: Seq[PramenEventListenerFailure] = Seq.empty,
                           pipelineId: UUID = UUID.fromString("00000000-0000-0000-0000-000000000000"),
                           tenant:  Option[String] = Some("Dummy tenant"),
                           country:  Option[String] = Some("noname"),
                           batchId: Long = 123L): PipelineInfo = {
    PipelineInfo(pipelineName, pipelineDefinitionId, environment, runtimeInfo, startedAt, finishedAt, warningFlag, sparkApplicationId, pipelineStatus, failureException, pipelineNotificationFailures, eventListenerFailures, pipelineId, tenant, country, batchId)
  }
}
