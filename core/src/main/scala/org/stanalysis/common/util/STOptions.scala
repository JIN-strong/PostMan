
package org.stanalysis.common.util

import com.fasterxml.jackson.core.JsonFactory
import org.stanalysis.common.util.STOptions.{defaultHadoopConf, defaultSparkConf}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.SparkConf
import org.apache.spark.network.util.JavaUtils

import java.io._
import java.lang.reflect.InvocationTargetException
import java.net.URL
import java.util.Properties
import scala.language.implicitConversions

/**
 * Configurable options for stAnalysis operations. A set of key-value pairs, both are Strings.
 * This is designed to include within in both Spark configuration and Hadoop configuration. Unlike Spark configuration,
 * which cannot be modified after the start of the SparkContext, stAnalysis options can be easily changed at runtime.
 * For example, if a specific operation requires additional configuration that was not set when the Spark context
 * was started, this gives the user the opportunity to modify them.
 * Additionally, by including [[org.apache.spark.SparkConf]] and Hadoop [[Configuration]] within it, it allows
 * classes and methods to rely only on this one.
 */
class STOptions(loadDefaults: Boolean = true)
  extends scala.collection.mutable.HashMap[String, String] with Serializable {

  if (loadDefaults)
    this.mergeWith(STOptions.defaultOptions)

  /**
   * Copy constructor
   *
   * @param bo the other STOptions to copy from
   */
  def this(bo: STOptions) {
    this(false)
    for (entry <- bo)
      this.put(entry._1, entry._2)
  }

  /**
   * Default constructor for Java
   */
  def this() {
    this(true)
  }

  /**
   * Initialize from Hadoop configuration
   *
   * @param conf
   */
  def this(conf: Configuration) {
    this(false)
    val confIter = conf.iterator()
    while (confIter.hasNext) {
      val entry = confIter.next()
      this.put(entry.getKey, entry.getValue)
    }
  }

  def toProperties: Properties = {
    val prop = new Properties
    this.foreach(kv => prop.put(kv._1, kv._2))
    prop
  }

  def getString(key: String): String = this.getString(key, null)

  def getString(key: String, defaultValue: String): String = super.getOrElse(key, defaultValue)

  /**
   * Get a value of a key as integer
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getInt(key: String, defaultValue: Int): Int = super.getOrElse(key, defaultValue.toString).toInt

  /**
   * Set a key to an integer value
   *
   * @param key
   * @param value
   * @return
   */
  def setInt(key: String, value: Int): STOptions = this.set(key, value.toString)

  /**
   * Get a key value as long
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getLong(key: String, defaultValue: Long): Long = super.getOrElse(key, defaultValue.toString).toLong

  /**
   * Set a key to a long value
   *
   * @param key
   * @param value
   * @return
   */
  def setLong(key: String, value: Long): STOptions = this.set(key, value.toString)

  def getDouble(key: String, defaultValue: Double): Double = super.getOrElse(key, defaultValue.toString).toDouble

  def getFloat(key: String, defaultValue: Float): Float = super.getOrElse(key, defaultValue.toString).toFloat

  /**
   * Get an array value for the given key, or the default array if the key is not present.
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getArray(key: String, defaultValue: Array[String]): Array[String] =
    super.getOrElse(key, defaultValue.mkString(",")).split(",")

  /**
   * Set key to an array value
   *
   * @param key
   * @param value
   * @return
   */
  def setArray(key: String, value: Array[Any]): STOptions = this.set(key, value.mkString(","))

  /**
   * Get value as boolean
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getBoolean(key: String, defaultValue: Boolean): Boolean = super.getOrElse(key, defaultValue.toString).toBoolean

  /**
   * Set key to a boolean value
   *
   * @param key
   * @param value
   * @return
   */
  def setBoolean(key: String, value: Boolean): STOptions = this.set(key, value.toString)

  /**
   * Get value of a key as a size, e.g., "1m" for 1 mega byte
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getSizeAsBytes(key: String, defaultValue: String): Long =
    JavaUtils.byteStringAsBytes(super.getOrElse(key, defaultValue))

  /**
   * Get value of a key as a size, e.g., "1m" for 1 mega byte
   *
   * @param key
   * @param defaultValue
   * @return
   */
  def getSizeAsBytes(key: String, defaultValue: Long): Long =
    if (contains(key)) JavaUtils.byteStringAsBytes(super.get(key).get) else defaultValue

  /**
   * Keep only the parameters that do not have an index or the ones with the given index. In other words, remove any
   * indexed parameter that have a different index than the one given. The index of the parameter is a suffix
   * between square brackets, e.g., param[1]
   *
   * @param index the index to retain
   * @return a new options with the given index retained
   */
  def retainIndex(index: Int): STOptions = {
    val suffix = s"[$index]"
    val newOpts = new STOptions(false)
    this.foreach(kv => {
      if (kv._1.indexOf('[') == -1)
        newOpts.put(kv._1, kv._2)
      else if (kv._1.endsWith(suffix))
        newOpts.put(kv._1.replace(suffix, ""), kv._2)
    })
    newOpts
  }

  /**
   * Stores the configuration as a .properties file; one entry per line.
   *
   * @param fs the file system to write to
   * @param p  the file path to write to.
   */
  def storeToTextFile(fs: FileSystem, p: Path): Unit = {
    val prop = new Properties
    this.foreach(kv => prop.put(kv._1, kv._2))
    val out = fs.create(p)
    val w = new OutputStreamWriter(out)
    try prop.store(w, "stAnalysis options")
    finally w.close()
  }

  /**
   * Loads configuration back from a text file that was written using [[storeToTextFile()]]
   *
   * @param fs   the file system to write in
   * @param path the path to write to
   * @return the UserOptions instance that was read from the file.
   */
  def loadFromTextFile(fs: FileSystem, path: Path): STOptions = {
    val in = fs.open(path)
    try {
      loadFromTextFile(in)
    } finally in.close()
  }

  /**
   * Load all the options from the given properties file and add it to this options
   *
   * @param in the input stream to read the STOptions from
   */
  def loadFromTextFile(in: InputStream): STOptions = {
    val r = new InputStreamReader(in)
    val p = new Properties
    p.load(r)
    val pi = p.entrySet().iterator()
    while (pi.hasNext) {
      val entry = pi.next()
      this.put(entry.getKey.asInstanceOf[String], entry.getValue.asInstanceOf[String])
    }
    this
  }

  /**
   * Get an enum value from the configuration. The enum value is case insensitive.
   *
   * @param name         the name of the configuration
   * @param defaultValue the default value to return if the configuration is not present
   * @tparam T the enum type
   * @return the enum value
   */
  def getEnumIgnoreCase[T <: Enum[T]](name: String, defaultValue: T): T = {
    val confValue: Option[String] = this.get(name)
    if (confValue.isEmpty) return defaultValue
    try {
      val valuesMethod = defaultValue.getDeclaringClass.getMethod("values")
      val values = valuesMethod.invoke(null).asInstanceOf[Array[T]]
      for (value <- values) {
        if (value.toString.equalsIgnoreCase(confValue.get)) return value
      }
    } catch {
      case e@(_: NoSuchMethodException | _: IllegalAccessException | _: InvocationTargetException) =>
        // Just ignore all errors and fall through to return the default value
        e.printStackTrace()
    }
    defaultValue
  }

  override def toString: String = {
    val str = new StringBuffer
    for (entry <- this) {
      if (entry._2 == "true") str.append("-" + entry._1)
      else if (entry._2 == "false") str.append("-no-" + entry._1)
      else {
        str.append(entry._1)
        str.append(":")
        str.append(entry._2)
      }
      str.append(" ")
    }
    str.toString
  }

  def toJson: String = {
    val jsonData = new ByteArrayOutputStream()
    val jsonGenerator = new JsonFactory().createGenerator(jsonData)
    jsonGenerator.writeStartObject()
    for (v <- this)
      jsonGenerator.writeStringField(v._1, v._2)
    jsonGenerator.writeEndObject()
    jsonGenerator.close()
    new String(jsonData.toByteArray)
  }

  /**
   * If multiple keys have the given name with different indexes, return all of them as an array
   *
   * @param key the key to retrieve its values
   * @return an array of String values for the given key
   */
  def getValues(key: String): Array[String] = {
    var values = Seq[String]()
    for (p <- this) {
      if (p._1 == key || (p._1.startsWith(key) && p._1.indexOf('[') == key.length))
        values = values :+ p._2
    }
    values.toArray
  }

  def loadIntoHadoopConf(conf: Configuration = null): Configuration = {
    val hadoopConf: Configuration = if (conf == null) {
      val newConf = new Configuration(false)
      val defaultIter = defaultHadoopConf.iterator()
      while (defaultIter.hasNext) {
        val entry = defaultIter.next()
        newConf.set(entry.getKey, entry.getValue)
      }
      newConf
    } else {
      conf
    }
    for (entry <- this)
      hadoopConf.set(entry._1, entry._2)
    hadoopConf
  }

  def loadIntoSparkConf(conf: SparkConf = null): SparkConf = {
    val sparkConf: SparkConf = if (conf == null) {
      val newConf = new SparkConf(false)
      for (entry <- defaultSparkConf.getAll)
        newConf.set(entry._1, entry._2)
      newConf
    } else conf
    for ((k, v) <- this)
      sparkConf.set(k, v)
    sparkConf
  }

  def mergeWith(opts: STOptions): STOptions = {
    for ((k, v) <- opts)
      this.set(k, v)
    this
  }

  /**
   * Set a key to any value by conerting it to string
   *
   * @param key   key name
   * @param value value
   * @return
   */
  def set(key: String, value: Any): STOptions = {
    this.put(key, value.toString)
    this
  }

  def getClass[U](name: String, defaultValue: Class[_ <: U], xface: Class[U]): Class[_ <: U] = try {
    val className = get(name)
    if (className.isEmpty)
      return defaultValue
    val theClass = Class.forName(className.get)
    if (theClass != null && !xface.isAssignableFrom(theClass)) throw new RuntimeException(theClass + " not " + xface.getName)
    else if (theClass != null) theClass.asSubclass(xface)
    else null
  } catch {
    case e: Exception =>
      throw new RuntimeException(e)
  }

  def setClass(name: String, theClass: Class[_], xface: Class[_]): Unit = {
    if (!xface.isAssignableFrom(theClass)) throw new RuntimeException(theClass + " not " + xface.getName)
    set(name, theClass.getName)
  }
}

object STOptions {
  implicit def fromPairs(map: Iterable[(String, Any)]): STOptions = {
    val bo = new STOptions()
    for (entry <- map)
      bo.put(entry._1, entry._2.toString)
    bo
  }

  implicit def fromPair(entry: (String, Any)): STOptions = new STOptions().set(entry._1, entry._2.toString)

  implicit def fromMap(map: java.util.Map[String, String]): STOptions = {
    val bo = new STOptions()
    val entries = map.entrySet().iterator()
    while (entries.hasNext) {
      val entry = entries.next()
      bo.put(entry.getKey, entry.getValue)
    }
    bo
  }

  lazy val defaultOptions: STOptions = {
    val opts = new STOptions(false)
    // Load defaults from stanalysis.properties files
    val configFiles: java.util.Enumeration[URL] = getClass.getClassLoader.getResources("stanalysis.properties")
    while (configFiles.hasMoreElements) {
      val configFile: URL = configFiles.nextElement
      val input: InputStream = configFile.openStream
      try opts.loadFromTextFile(input)
      finally {
        if (input != null) input.close()
      }
    }
    // Try to also load from the working directory
    val localfile: File = new File("stanalysis.properties")
    if (localfile.exists && localfile.isFile) {
      val input: FileInputStream = new FileInputStream(localfile)
      try opts.loadFromTextFile(input)
      finally {
        if (input != null) input.close()
      }
    }
    opts
  }
  lazy val defaultHadoopConf: Configuration = new Configuration()

  implicit def fromSparkConf(sparkConf: SparkConf): STOptions = fromPairs(sparkConf.getAll)

  lazy val defaultSparkConf: SparkConf = new SparkConf()
  lazy val defaultStorageLevel = "MEMORY_ONLY"

  /**
   * Similar to [[fromStrings()]] but takes an array of strings rather than an iterable.
   *
   * @param args the list of strings
   * @return
   */
  def fromStringArray(args: Array[String]): STOptions = fromStrings(args.toIterable)

  /**
   * Create from a list of strings similar to command-line arguments which can have one of the following formats:
   * - name:value which translates to a parameter with a name and value
   * - -name which translates to a true Boolean value
   * - -no-name which translates to a false Boolean value
   *
   * @param args
   * @return
   */
  def fromStrings(args: Iterable[String]): STOptions = {
    val options = new STOptions()
    val optionName = "((\\w+)(\\[\\d+\\])?)"
    val booleanTrueRegex = raw"-$optionName".r
    val booleanFalseRegex = raw"-no-$optionName".r
    val optionValue = raw"${optionName}:(.*)".r
    args.foreach {
      case booleanTrueRegex(nameNumber, name, number) => options.set(nameNumber, true)
      case booleanFalseRegex(nameNumber, name, number) => options.set(nameNumber, false)
      case optionValue(nameNumber, name, number, argvalue) => options.set(nameNumber, argvalue)
    }
    options
  }
}