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

package za.co.absa.pramen.core.sql

import za.co.absa.pramen.api.offset.OffsetValue
import za.co.absa.pramen.api.sql.{SqlColumnType, SqlConfig, SqlGeneratorBase}
import za.co.absa.pramen.core.sql.SqlGeneratorGeneric.isEqualityForSingleDay

import java.time.format.DateTimeFormatter
import java.time.{LocalDate, LocalTime, ZoneId, ZonedDateTime}

class SqlGeneratorSnowflake(sqlConfig: SqlConfig) extends SqlGeneratorBase(sqlConfig) {
  private val dateFormatterApp = DateTimeFormatter.ofPattern(sqlConfig.dateFormatApp)
  private val timestampDbFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSXXX")

  override val beginEndEscapeChars: (Char, Char) = ('\"', '\"')

  override def getDtable(sql: String): String = {
    if (sql.exists(_ == ' ')) {
      s"($sql) AS t"
    } else {
      sql
    }
  }

  override def getCountQuery(tableName: String): String = {
    s"SELECT COUNT(*) AS CNT FROM ${escape(tableName)}"
  }

  override def getCountQuery(tableName: String, infoDateBegin: LocalDate, infoDateEnd: LocalDate): String = {
    val where = getWhere(infoDateBegin, infoDateEnd)
    s"SELECT COUNT(*) AS CNT FROM ${escape(tableName)} WHERE $where"
  }

  override def getCountQueryForSql(filteredSql: String): String = {
    s"SELECT COUNT(*) FROM ($filteredSql) AS query"
  }

  override def getDataQuery(tableName: String, columns: Seq[String], limit: Option[Int]): String = {
    s"SELECT ${columnExpr(columns)} FROM ${escape(tableName)}${getLimit(limit)}"
  }

  override def getDataQuery(tableName: String, infoDateBegin: LocalDate, infoDateEnd: LocalDate, columns: Seq[String], limit: Option[Int]): String = {
    val where = getWhere(infoDateBegin, infoDateEnd)
    s"SELECT ${columnExpr(columns)} FROM ${escape(tableName)} WHERE $where${getLimit(limit)}"
  }

  // Leaving this way of getting timezone as a backup. It seems both ways work. But in case of future discrepencies,
  // it would be possible to return to this and compare
  //override def getServerTimezoneQuery: String = "SELECT CURRENT_TIMESTAMP() AS ts, DATE_PART(EPOCH_SECOND, CURRENT_TIMESTAMP()) AS epoch_sec"
  //override def getServerTimezone(connection: Connection): Try[ZoneId] = {
  //  SqlGeneratorDenodo.getServerTimezone(connection, getServerTimezoneQuery)
  //}

  override def getServerTimezoneQuery: String = "SELECT TO_CHAR(CURRENT_TIMESTAMP(), 'TZH:TZM') AS timezone"


  override def getWhere(dateBegin: LocalDate, dateEnd: LocalDate): String = {
    if (dateBegin == dateEnd && isEqualityForSingleDay(sqlConfig.infoDateType)) {
      val dateBeginLit = getDateLiteral(dateBegin)

      s"$infoDateColumn = $dateBeginLit"
    } else {
      val dateBeginLit = getDateLiteral(dateBegin)
      val dateEndLit = getDateLiteral(dateEnd.plusDays(1))

      s"$infoDateColumn >= $dateBeginLit AND $infoDateColumn < $dateEndLit"
    }
  }

  override def getDateLiteral(date: LocalDate): String = {
    sqlConfig.infoDateType match {
      case SqlColumnType.DATE =>
        val dateStr = DateTimeFormatter.ISO_LOCAL_DATE.format(date)
        s"date'$dateStr'"
      case SqlColumnType.DATETIME =>
        val zdt = ZonedDateTime.of(date, LocalTime.MIDNIGHT, sqlConfig.serverTimeZone)
        val tsLiteral = timestampDbFormatter.format(zdt)
        s"'$tsLiteral'::TIMESTAMP_TZ"
      case SqlColumnType.STRING =>
        val dateStr = dateFormatterApp.format(date)
        s"'$dateStr'"
      case SqlColumnType.NUMBER =>
        val dateStr = dateFormatterApp.format(date)
        s"$dateStr"
    }
  }

  override def getOffsetWhereCondition(column: String, condition: String, offset: OffsetValue, serverTimeZone: Option[ZoneId]): String = {
    offset match {
      case OffsetValue.DateTimeValue(ts) =>
        val zdt = ZonedDateTime.ofInstant(ts, sqlConfig.serverTimeZone)
        val tsLiteral = timestampDbFormatter.format(zdt)
        s"$column $condition '$tsLiteral'::TIMESTAMP_TZ"
      case OffsetValue.IntegralValue(value) =>
        s"$column $condition $value"
      case OffsetValue.StringValue(value) =>
        s"$column $condition '$value'"
      case t =>
        throw new IllegalArgumentException(s"Offset type [${t.dataType.dataTypeString}] is not supported in the Snowflake SQL query generator.")
    }
  }

  private def getLimit(limit: Option[Int]): String = {
    limit.map(n => s" LIMIT $n").getOrElse("")
  }
}
