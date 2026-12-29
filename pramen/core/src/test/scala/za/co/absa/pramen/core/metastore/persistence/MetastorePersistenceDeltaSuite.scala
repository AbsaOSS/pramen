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

package za.co.absa.pramen.core.metastore.persistence

import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.core.metastore.peristence.MetastorePersistenceDelta

class MetastorePersistenceDeltaSuite extends AnyWordSpec {
  "getWhereConditionForOverwrite" should {
    "do nothing if additional partitions is empty" in {
      assert(MetastorePersistenceDelta.getWhereConditionForOverwrite("") == "")
    }

    "add a where condition" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2/country=za")
      assert(actual == " AND info_version = 2 AND country = 'za'")
    }

    "add support for equals sign" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2=2")
      assert(actual == " AND info_version = '2=2'")
    }

    "add support for equals sign at the end" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2=2=")
      assert(actual == " AND info_version = '2=2='")
    }

    "add support for single quote sign" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=O'Brien")
      assert(actual == " AND info_version = 'O''Brien'")
    }

    "throw an exception on invalid additionalPartitons syntax" in {
      val ex = intercept[IllegalArgumentException] {
        MetastorePersistenceDelta.getWhereConditionForOverwrite("/")
      }
      assert(ex.getMessage.contains("Invalid partition path syntax in additional_partitions='/'"))
    }

    "throw an exception on incorrect partition syntax" in {
      val ex = intercept[IllegalArgumentException] {
        MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2/country")
      }

      assert(ex.getMessage.contains("Invalid partition path syntax: 'country' in additional_partitions='info_version=2/country'"))
    }
  }
}
