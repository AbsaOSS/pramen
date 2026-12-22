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

package za.co.absa.pramen.core.utils

import za.co.absa.pramen.core.exceptions.ThreadStackTrace
import za.co.absa.pramen.core.expr.DateExprEvaluator
import za.co.absa.pramen.core.expr.exceptions.SyntaxErrorException

import java.time.format.DateTimeFormatter
import java.util.{Base64, StringTokenizer}
import scala.compat.Platform.EOL
import scala.util.control.NonFatal

object StringUtils {

  /** This is in order to make testing compatible for windows */
  def stripLineEndings(str: String): String = {
    str.stripMargin.linesIterator.mkString("").trim
  }

  /**
    * Substitutes variables in form of \${var} with values in a given string.
    *
    * @param inputString   A String.
    * @param substitutions A list of substitution key value pairs.
    * @return A new string with all substitutions applied.
    */
  def substituteVars(inputString: String, substitutions: Seq[(String, String)]): String = {
    val values = substitutions.map(_._2)
    substitutions.foldLeft(inputString) { case (acc, (key, value)) =>
      val variable = s"$${$key}"
      if (variable == value) {
        throw new IllegalArgumentException(s"Self substitutions are not allowed in $key = $value.")
      }
      if (values.contains(variable)) {
        throw new IllegalArgumentException(s"Recursive substitutions are not allowed in $key = $value.")
      }

      acc.replace(variable, value)
    }
  }

  /**
    * Substitutes variables in form of `\${@var + 1}` with values in a given string.
    *
    * @param inputString A String.
    * @param evaluator   An expression evaluator.
    * @return A new string with all substitutions applied.
    */
  def substituteVarsNew(inputString: String, evaluator: DateExprEvaluator): String = {
    def substituteOneVar(s: String): String = {
      val ind0 = s.indexOf("${")

      if (ind0 >= 0) {
        val ind1 = s.indexOf("}", ind0)
        if (ind1 < 0) {
          throw new IllegalArgumentException(s"Unmatched open '{' at pos $ind0 of expression: $inputString")
        }

        val expr = s.substring(ind0 + 2, ind1)
        try {
          val v = evaluator.evalAny(expr).toString
          s"${s.take(ind0)}$v${s.substring(ind1 + 1)}"
        } catch {
          case NonFatal(ex) => throw new IllegalArgumentException(s"Cannot evaluate expression '$expr' in '$inputString'", ex)
        }
      } else {
        inputString
      }
    }

    var s = inputString
    while (s.contains("${")) {
      s = substituteOneVar(s)
    }
    s
  }

  /**
    * Substitutes non-alphanumeric characters with underscores(_).
    *
    * @param s A String.
    * @return A new string with all substitutions applied.
    */
  def escapeNonAlphanumerics(s: String): String = {
    val allowedCharacters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-.".toCharArray.toSet
    s.map(c => if (allowedCharacters.contains(c)) c else "_").mkString
  }

  /**
    * Split a string by whitespace characters. It follows command line parsing rules.
    *
    * @param s A String.
    * @return An array of tokens.
    */
  def tokenize(s: String): Array[String] = {
    val st = new StringTokenizer(s)
    val array = new Array[String](st.countTokens)
    var i = 0
    while (st.hasMoreTokens) {
      array(i) = st.nextToken
      i += 1
    }
    array
  }

  /** Prettify a value of size in bytes */
  def prettySize(sizeBytes: Long): String = {
    if (sizeBytes < 10L * 1024L) {
      s"$sizeBytes B"
    } else if (sizeBytes < 10L * 1024L * 1024L) {
      s"${sizeBytes / 1024} KiB"
    } else if (sizeBytes < 10L * 1024L * 1024L * 1024L) {
      s"${sizeBytes / (1024L*1024L)} MiB"
    } else {
      s"${sizeBytes / (1024L*1024L*1024L)} GiB"
    }
  }

  /**
    * Trims a string from the left side
    * (The implementation is based on java.lang.String.trim())
    *
    * @param s A string
    * @return The trimmed string
    */
  final def trimLeft(s: String): String = {
    if (s == null) return ""

    val len = s.length
    var st = 0
    val v = s.toCharArray

    while ( {
      (st < len) && (v(st) <= ' ')
    }) st += 1

    if ((st > 0) || (len < s.length))
      s.substring(st, len)
    else s
  }

  /** Wraps in quotes and escape special characters if necessary. */
  def escapeString(s: String): String = {
    if (s.forall(a => !" =<>#*+~`'@!&*()[]{}\\\n\"".contains(a)))
      s"$s"
    else {
      // Escape quotes, back slashed and line ending characters
      val q = "\""
      val str = s
        .replaceAll("\\\\", "\\\\\\\\")
        .replaceAll("\"", "\\\\\"")
        .replaceAll("\n", "\\\\n")
      s"$q$str$q"
    }
  }

  def encodeToBase64(string: String): String = {
    Base64.getEncoder.encodeToString(string.getBytes)
  }

  /** Renders an exception as a string */
  def renderThrowable(ex: Throwable, level: Int = 1, maximumLength: Option[Int] = None, escapeHTML: Boolean = false, maxStackDepth: Int = 256): String = {
    val prefix = " " * (level * 2)

    def renderStack(stack: Array[StackTraceElement]): String = {
      if (stack.length > maxStackDepth) {
        val stackSte = stack.take(maxStackDepth).map(s => s"$prefix$s").mkString("", EOL, EOL)
        val more = stack.length - maxStackDepth
        s"$stackSte$prefix... $more more\n"

      } else {
        stack.map(s => s"$prefix$s").mkString("", EOL, EOL)
      }
    }

    val errMsg = if (escapeHTML) StringUtils.escapeHTML(ex.toString) else ex.toString
    val base = s"""$errMsg\n${renderStack(ex.getStackTrace)}"""

    val suppressed =
      if (ex.getSuppressed.nonEmpty && level < 6)
        ex.getSuppressed.map(s => s"\n${prefix}Suppressed: " + renderThrowable(s, level + 1, maxStackDepth = 5)).mkString
      else
        ""

    val cause = Option(ex.getCause) match {
      case Some(c) if level < 6 => s"\n${prefix}Caused by " + renderThrowable(c, level + 1, None, escapeHTML = false, maxStackDepth)
      case _ => ""
    }

    val fullText = base + suppressed + cause

    maximumLength match {
      case Some(len) if fullText.length > len => fullText.substring(0, len) + "..."
      case _ => fullText
    }
  }

  def renderThreadDumps(threadStackTraces: Seq[ThreadStackTrace]): String = {
    val base = s"""Stack trace of threads at the moment of the interruption:\n"""
    val details = JvmUtils.renderStackTraces(threadStackTraces)

    base + details
  }

  /**
    * Replaces a template with date substitution.
    *
    * For example, given
    * {{{
    *   SELECT * FROM my_table_@date%yyyyMMdd% WHERE a = b
    * }}}
    * and date is '2022-02-18' the result is:
    * {{{
    *   SELECT * FROM my_table_20220218 WHERE a = b
    * }}}
    *
    * and with date substitution:
    * {{{
    *   SELECT * FROM my_table_@{plusMonths(@date, 1)}%yyyyMMdd% WHERE a = b
    * }}}
    * the result is
    * {{{
    *   SELECT * FROM my_table_20220318 WHERE a = b
    * }}}
    *
    *
    * @param template A template to replace variablesin.
    * @param expr An expression evaluator for date and other types of expressions.
    * @return The processed template.
    */
  def replaceFormattedDateExpression(template: String, expr: DateExprEvaluator): String = {
    val identifierChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_"
    val output = new StringBuilder()
    val outputPartial = new StringBuilder()
    val outputExpression = new StringBuilder()
    var variable = new StringBuilder()
    var state = 0
    var i = 0

    val COPY_FROM_TEMPLATE = 0
    val POSSIBLE_VARIABLE = 1
    val END_OF_VARIABLE = 2
    val FORMAT_EXPRESSION = 3
    val DATE_EXPRESSION = 4

    try {
      while (i < template.length) {
        val c = template(i)
        state match {
          case COPY_FROM_TEMPLATE =>
            if (c == '@') {
              outputExpression.clear()
              outputPartial.clear()
              if (i < template.length - 2 && template(i + 1) == '{') {
                i += 1
                state = DATE_EXPRESSION
              } else {
                state = POSSIBLE_VARIABLE
                outputPartial.append(s"$c")
              }
            } else {
              output.append(s"$c")
            }
          case POSSIBLE_VARIABLE =>
            val isIdChar = identifierChars.contains(c)
            if (isIdChar) {
              outputPartial.append(s"$c")
              variable.append(s"$c")
            } else {
              if (c == '%') {
                state = FORMAT_EXPRESSION
                outputPartial.clear()
              } else if (expr.contains(variable.toString())) {
                state = END_OF_VARIABLE
                i -= 1
              } else {
                output.append(s"${outputPartial.toString()}$c")
                outputPartial.clear()
                variable.clear()
                state = COPY_FROM_TEMPLATE
              }
            }
          case END_OF_VARIABLE =>
            if (c == '%') {
              state = FORMAT_EXPRESSION
              outputPartial.clear()
            } else {
              if (outputExpression.nonEmpty) {
                val value = expr.evalAny(outputExpression.toString())
                output.append(s"$value$c")
              } else {
                val value = expr.getAny(variable.toString())
                output.append(s"$value$c")
              }
              variable.clear()
              state = COPY_FROM_TEMPLATE
            }
          case FORMAT_EXPRESSION =>
            if (c == '%') {
              state = COPY_FROM_TEMPLATE
              val formatter = DateTimeFormatter.ofPattern(outputPartial.toString())
              if (outputExpression.nonEmpty) {
                val calculatedDate = expr.evalDate(outputExpression.toString())
                output.append(s"${formatter.format(calculatedDate)}")
                variable.clear()
              } else {
                val date = expr.getDate(variable.toString())
                output.append(s"${formatter.format(date)}")
                variable.clear()
              }
            } else {
              outputPartial.append(s"$c")
            }
          case DATE_EXPRESSION =>
            if (c == '}') {
              state = END_OF_VARIABLE
              if (i == template.length - 1) {
                val calculatedExpr = expr.evalAny(outputExpression.toString())
                output.append(s"$calculatedExpr")
              }
            } else {
              outputExpression.append(s"$c")
            }

        }
        i += 1
      }

      if (state == POSSIBLE_VARIABLE) {
        if (expr.contains(variable.toString())) {
          val anyVal = expr.getAny(variable.toString())
          output.append(s"$anyVal")
        } else {
          output.append(s"${outputPartial.toString()}")
        }
      }
    } catch {
      case ex: SyntaxErrorException => throw new IllegalArgumentException(s"Syntax error in SQL expression: $template", ex)
    }

    if (state == DATE_EXPRESSION) {
      throw new IllegalArgumentException(s"No matching '{' in the date expression: $template")
    }
    if (state == FORMAT_EXPRESSION) {
      throw new IllegalArgumentException(s"No matching '%' in the formatted date expression: $template")
    }
    output.toString()
  }

  /**
    * Escapes HTML tags and symbols from a string.
    * Based on https://stackoverflow.com/a/25228492/1038282
    *
    * @param s A string to escape HTML from.
    * @return An escaped string.
    */
  def escapeHTML(s: String): String = {
    val out = new StringBuilder(Math.max(64, s.length))
    var i = 0
    while (i < s.length) {
      val c = s.charAt(i)
      if (c == '<' || c == '>' || c == '&') {
        out.append("&#")
        out.append(c.toInt)
        out.append(';')
      }
      else out.append(c)
      i += 1
    }
    out.toString
  }

  /**
    * Renders a text-based progress bar with the completion percentage.
    *
    * The fraction is clamped to the range [0.0, 1.0]. The bar consists of `size` characters,
    * where completed segments are shown as '█' and remaining segments as '░'. The bar is
    * enclosed in square brackets and followed by the percentage formatted with two decimal places.
    *
    * @param fraction The completed fraction of the progress, expected to be between 0.0 and 1.0.
    *                 Values outside this range are clamped.
    * @param size     The total number of characters in the progress bar. Must be greater than 0.
    * @return A string containing the rendered progress bar followed by the completion percentage.
    */
  def renderProgressBar(fraction: Double, size: Int): String = {
    require(size > 0)

    val fixedFraction = if (fraction < 0.0) {
      0.0
    } else if (fraction > 1.0) {
      1.0
    } else {
      fraction
    }

    val numCompleted = Math.round(size*fixedFraction).toInt
    val numLeft = size - numCompleted

    val progress = "█" * numCompleted + "░" * numLeft
    val percentage = fixedFraction * 100.0

    f"[$progress] $percentage%3.2f %%"
  }
}
