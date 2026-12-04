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

package za.co.absa.pramen.core.event

import com.typesafe.config.Config
import za.co.absa.pramen.api.event.PramenEventListener
import za.co.absa.pramen.core.utils.ClassLoaderUtils

import scala.collection.JavaConverters._

object PramenEventListenerFactory {
  val PRAMEN_EVENT_LISTENER_CLASSES_KEY = "pramen.event.listener.classes"

  def fromConfig(conf: Config): Seq[PramenEventListener] = {
    if (conf.hasPath(PRAMEN_EVENT_LISTENER_CLASSES_KEY)) {
      val factories = conf.getStringList(PRAMEN_EVENT_LISTENER_CLASSES_KEY).asScala
      factories.map(clazz => createTaskEventListener(clazz, conf)).toSeq
    } else {
      Seq.empty
    }
  }

  private[core] def createTaskEventListener(clazz: String, appConfig: Config): PramenEventListener = {
    ClassLoaderUtils.loadConfigurableClass[PramenEventListener](clazz, appConfig)
  }

}
