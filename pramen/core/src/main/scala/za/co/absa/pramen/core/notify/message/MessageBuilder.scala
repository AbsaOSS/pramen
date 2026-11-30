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

package za.co.absa.pramen.core.notify.message

import za.co.absa.pramen.api.notification.NotificationEntry.Paragraph
import za.co.absa.pramen.api.notification.{TableHeader, TextElement}

trait MessageBuilder {
  def withParagraph(text: Seq[TextElement]): MessageBuilder
  def withParagraph(text: String): MessageBuilder
  def withParagraph(builder: ParagraphBuilder): MessageBuilder
  def withUnorderedList(items: Seq[Paragraph]): MessageBuilder
  def withOrderedList(items: Seq[Paragraph]): MessageBuilder
  def withTable(headers: Seq[TableHeader], cells: Seq[Seq[TextElement]]): MessageBuilderHtml
  def withTable(tableBuilder: TableBuilder): MessageBuilder
  def withException(description: String, ex: Throwable): MessageBuilder
  def withUnformattedText(text: String): MessageBuilder
  def withHtmlText(html: String): MessageBuilder
  def withRawParagraph(text: String): MessageBuilder
  def withCustomStyle(cssContents: String): MessageBuilder

  def renderBody: String
}
