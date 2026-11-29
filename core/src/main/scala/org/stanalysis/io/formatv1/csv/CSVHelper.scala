
package org.stanalysis.io.formatv1.csv

import org.stanalysis.io.formatv2.shapefilev2.DBFHelper

import java.text.SimpleDateFormat


/**
 * A helper for CSV features
 */
object CSVHelper {
  val dateFormatter = new SimpleDateFormat("yyyy-MM-dd")
  dateFormatter.setTimeZone(DBFHelper.UTC)
  val timestampFormatter = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm")
  timestampFormatter.setTimeZone(DBFHelper.UTC)

  def encodeValue(value: Any, str: java.lang.StringBuilder): java.lang.StringBuilder = value match {
    case null => str // Do nothing
    case date: java.sql.Date =>
      str.append(dateFormatter.format(date))
    case timestamp: java.sql.Timestamp =>
      str.append(timestampFormatter.format(timestamp))
    case other => str.append(other.toString.replaceAll("\n", "\\\\n"))
  }
}
