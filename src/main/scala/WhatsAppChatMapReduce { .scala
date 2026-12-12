import org.apache.spark.{SparkConf, SparkContext}

object WhatsAppChatMapReduce {

  private val LineRegex =
  """^\[(\d{1,2}/\d{1,2}/\d{2,4}),\s*(\d{1,2}:\d{2}:\d{2}\s*[AP]M)\]\s+(?!-)([^:]+):\s*(.*)$""".r

  private def normalizeDate(rawDate: String): String = {
    val parts = rawDate.split("/")
    if (parts.length == 3) {
      val month = f"${parts(0).toInt}%02d"
      val day   = f"${parts(1).toInt}%02d"
      val year  = if (parts(2).length == 2) s"20${parts(2)}" else parts(2)
      s"$year-$month-$day"
    } else {
      rawDate
    }
  }

  def main(args: Array[String]): Unit = {

    val filePath = if (args.nonEmpty) args(0) else "src/main/resources/chat.txt"

    val conf = new SparkConf()
      .setAppName("WhatsAppChatTrendAndInteraction")
      .setMaster("local[*]")

    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")

    try {
      val rawLines = sc.textFile(filePath)

      val parsedMessages = rawLines.flatMap { line =>

        val cleanLine = line.replaceAll("[\\uFEFF\\u200E\\u200F]", "").trim
        cleanLine match {
          case LineRegex(date, time, sender, message) =>
            val cleanSender = sender.trim
            val cleanMsg = message.trim
            if (cleanSender.nonEmpty && cleanMsg.nonEmpty) {
              Some((normalizeDate(date.trim), time.trim, cleanSender, cleanMsg))
            } else {
              None
            }
          case _ => None
        }
      }.cache()

      val messagesPerDate = parsedMessages
        .map { case (date, _, _, _) => (date, 1) }
        .reduceByKey(_ + _)
        .sortByKey()

      val messagesPerUser = parsedMessages
        .map { case (_, _, sender, _) => (sender, 1) }
        .reduceByKey(_ + _)
        .sortBy { case (_, count) => -count }

      println("=== Tren Pesan per Tanggal ===")
      messagesPerDate.collect().foreach { case (d, c) => println(s"$d -> $c") }

      println("\n=== Jumlah Pesan per Pengguna ===")
      messagesPerUser.collect().foreach { case (u, c) => println(s"$u -> $c") }

    } finally {
      sc.stop()
    }
  }
}