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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.core.base.SparkTestBase
import za.co.absa.pramen.core.fixtures.{TempDirFixture, TextComparisonFixture}
import za.co.absa.pramen.core.metastore.peristence.MetastorePersistence

class MetastorePersistenceUtilsSuite extends AnyWordSpec with SparkTestBase with TempDirFixture with TextComparisonFixture {
  import spark.implicits._

  private val exampleDf: DataFrame = List(("A", 1), ("B", 2), ("C", 3)).toDF("a", "b")

  "getPartitionColumns" should {
    "return an empty list for null input" in {
      assert(MetastorePersistence.getPartitionColumns(null).isEmpty)
    }

    "return an empty list for an empty string" in {
      assert(MetastorePersistence.getPartitionColumns("").isEmpty)
    }

    "return an empty list for a whitespace-only string" in {
      assert(MetastorePersistence.getPartitionColumns("   ").isEmpty)
    }

    "return an empty list for a path consisting only of slashes" in {
      assert(MetastorePersistence.getPartitionColumns("///").isEmpty)
    }

    "return an empty list when no segment contains '='" in {
      assert(MetastorePersistence.getPartitionColumns("path/to/table").isEmpty)
    }

    "return a single column for a single partition segment" in {
      assert(MetastorePersistence.getPartitionColumns("/a=1/") == Seq("a"))
    }

    "return multiple columns for a nested partition path" in {
      assert(MetastorePersistence.getPartitionColumns("a=1/b=2") == Seq("a", "b"))
    }

    "preserve the order of partition columns" in {
      assert(MetastorePersistence.getPartitionColumns("c=3/a=1/b=2") == Seq("c", "a", "b"))
    }

    "ignore segments that do not contain '='" in {
      assert(MetastorePersistence.getPartitionColumns("path/to/a=1/b=2") == Seq("a", "b"))
    }

    "trim whitespace around segments and column names" in {
      assert(MetastorePersistence.getPartitionColumns(" a = 1 / b=2 ") == Seq("a", "b"))
    }

    "ignore empty segments caused by leading, trailing or consecutive slashes" in {
      assert(MetastorePersistence.getPartitionColumns("/a=1//b=2/") == Seq("a", "b"))
    }

    "ignore segments with empty column names" in {
      assert(MetastorePersistence.getPartitionColumns("=1/b=2") == Seq("b"))
      assert(MetastorePersistence.getPartitionColumns(" =1/ = 2").isEmpty)
    }

    "use only the part before the first '=' as the column name" in {
      assert(MetastorePersistence.getPartitionColumns("a=x=y/b==2") == Seq("a", "b"))
    }

    "handle partition segments with empty values" in {
      assert(MetastorePersistence.getPartitionColumns("a=/b=") == Seq("a", "b"))
    }

    "handle typical date partition paths" in {
      assert(MetastorePersistence.getPartitionColumns("pramen_info_date=2022-02-18") == Seq("pramen_info_date"))
      assert(MetastorePersistence.getPartitionColumns("year=2022/month=02/day=18") == Seq("year", "month", "day"))
    }
  }

  "addAdditionalPartitionColumns" should {
    "do nothing if additional partitions is empty" in {
      val df = MetastorePersistence.addAdditionalPartitionColumns(exampleDf, "")

      assert(df.schema.fields.length == 2)
    }

    "add numeric and string fields" in {
      val df = MetastorePersistence.addAdditionalPartitionColumns(exampleDf, "info_version=2/country=za")

      assert(df.schema.fields.length == 4)
      assert(df.schema.fields.map(_.name) sameElements Array("a", "b", "info_version", "country"))
      assert(df.schema.fields.map(_.dataType) sameElements Array(StringType, IntegerType, IntegerType, StringType))
    }

    "ignore additional slashes" in {
      val df = MetastorePersistence.addAdditionalPartitionColumns(exampleDf, "/info_version=2/country=za/")

      assert(df.schema.fields.length == 4)
      assert(df.schema.fields.map(_.name) sameElements Array("a", "b", "info_version", "country"))
      assert(df.schema.fields.map(_.dataType) sameElements Array(StringType, IntegerType, IntegerType, StringType))
    }

    "ignore incorrect fields" in {
      val df = MetastorePersistence.addAdditionalPartitionColumns(exampleDf, "info_version=2/country")

      assert(df.schema.fields.length == 3)
      assert(df.schema.fields.map(_.name) sameElements Array("a", "b", "info_version"))
      assert(df.schema.fields.map(_.dataType) sameElements Array(StringType, IntegerType, IntegerType))
    }

    "overwrite data columns" in {
      val df = MetastorePersistence.addAdditionalPartitionColumns(exampleDf, "b=4")

      val dfOnlyB4Left = df.select("b").distinct()

      assert(dfOnlyB4Left.collect().map(_.getInt(0)).toSet == Set(4))
    }
  }
}
