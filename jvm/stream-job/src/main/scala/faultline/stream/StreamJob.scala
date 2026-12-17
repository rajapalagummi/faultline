package faultline.stream

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQueryListener, Trigger}
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardOpenOption}
import java.sql.{Connection, DriverManager, Timestamp}
import scala.jdk.CollectionConverters._

final case class Rule(
    name: String,
    kind: String,
    nullable: Boolean,
    allowed: Seq[String],
    min: Option[Double],
    max: Option[Double]
)

final case class Spec(
    name: String,
    key: String,
    eventTime: String,
    watermark: String,
    window: String,
    dimensions: Seq[String],
    measure: String,
    rules: Seq[Rule]
)

object Spec {
  def load(path: String): Spec = {
    val root = new ObjectMapper().readTree(Files.readString(Path.of(path)))
    def opt(n: JsonNode, f: String): Option[JsonNode] = Option(n.get(f)).filterNot(_.isNull)
    val rules = root.get("fields").elements.asScala.map { n =>
      Rule(
        n.get("name").asText,
        n.get("type").asText,
        n.get("nullable").asBoolean,
        opt(n, "allowed").map(_.elements.asScala.map(_.asText).toSeq).getOrElse(Seq.empty),
        opt(n, "min").map(_.asDouble),
        opt(n, "max").map(_.asDouble)
      )
    }.toSeq
    Spec(
      root.get("name").asText,
      root.get("key").asText,
      root.get("event_time").asText,
      root.get("watermark").asText,
      root.get("window").asText,
      root.get("dimensions").elements.asScala.map(_.asText).toSeq,
      root.get("measure").asText,
      rules
    )
  }
}

object Validation {
  val sqlType: Map[String, String] = Map(
    "int" -> "bigint",
    "float" -> "double",
    "str" -> "string",
    "bool" -> "boolean",
    "timestamp" -> "timestamp"
  )

  def rawSchema(spec: Spec): StructType = StructType(spec.rules.map(r => StructField(r.name, StringType)))

  def typed(r: Rule): Column = expr(s"try_cast(raw.${r.name} as ${sqlType(r.kind)})")

  def reason(r: Rule): Column = {
    val raw = col(s"raw.${r.name}")
    val wrongType =
      if (r.kind == "str") !col("value").rlike("\"" + r.name + "\"\\s*:\\s*\"") else typed(r).isNull
    val outOfRange = lit(s"out_of_range:${r.name}")
    val base = when(raw.isNull, if (r.nullable) lit(null).cast(StringType) else lit(s"null_required:${r.name}"))
      .when(wrongType, lit(s"bad_type:${r.name}"))
    val allowed =
      if (r.allowed.isEmpty) base else base.when(!typed(r).cast(StringType).isin(r.allowed: _*), outOfRange)
    val low = r.min.fold(allowed)(m => allowed.when(typed(r) < m, outOfRange))
    r.max.fold(low)(m => low.when(typed(r) > m, outOfRange))
  }

  def parse(spec: Spec, source: DataFrame): DataFrame = {
    val parseError = when(expr("json_object_keys(value) is null"), lit("parse_error"))
    source
      .select(
        col("key").cast(StringType).as("kafka_key"),
        col("value").cast(StringType).as("value"),
        col("partition").as("kafka_partition"),
        col("offset").as("kafka_offset"),
        col("timestamp").as("kafka_ts")
      )
      .withColumn("raw", from_json(col("value"), rawSchema(spec)))
      .select(
        spec.rules.map(r => typed(r).as(r.name)) ++ Seq(
          coalesce(parseError +: spec.rules.map(reason): _*).as("reason"),
          col(s"raw.${spec.key}").as("record_key"),
          col("kafka_key"),
          col("value"),
          col("kafka_partition"),
          col("kafka_offset"),
          col("kafka_ts")
        ): _*
      )
  }

  def windows(spec: Spec, parsed: DataFrame): DataFrame = {
    val dims = spec.dimensions.map(col)
    parsed
      .filter(col("reason").isNull)
      .withWatermark(spec.eventTime, spec.watermark)
      .dropDuplicatesWithinWatermark(Seq(spec.key))
      .groupBy(window(col(spec.eventTime), spec.window).as("w") +: dims: _*)
      .agg(count(lit(1)).as("events"), sum(col(spec.measure)).as("total"))
      .select(col("w.start").as("window_start") +: col("w.end").as("window_end") +: (dims ++ Seq(
        col("events"),
        col("total")
      )): _*)
  }
}

final class Sink(jdbc: String, spec: Spec) {
  private def marks(n: Int): String = Seq.fill(n)("?").mkString(", ")

  def exactlyOnce(query: String, batchId: Long)(write: Connection => Unit): Boolean = {
    val conn = DriverManager.getConnection(jdbc)
    try {
      conn.setAutoCommit(false)
      val claim = conn.prepareStatement(
        "insert into stream.batch_commits (query, batch_id) values (?, ?) on conflict do nothing"
      )
      claim.setString(1, query)
      claim.setLong(2, batchId)
      val fresh = claim.executeUpdate() == 1
      if (fresh) write(conn)
      conn.commit()
      fresh
    } catch {
      case e: Throwable =>
        conn.rollback()
        throw e
    } finally conn.close()
  }

  def events(df: DataFrame, batchId: Long): Boolean = {
    val rows = df.collect()
    val cols = spec.rules.map(_.name)
    exactlyOnce(s"${spec.name}_events", batchId) { conn =>
      val good = conn.prepareStatement(
        s"insert into stream.${spec.name} (${cols.mkString(", ")}, kafka_partition, kafka_offset, kafka_ts) " +
          s"values (${marks(cols.size + 3)}) on conflict (${spec.key}) do nothing"
      )
      val bad = conn.prepareStatement(
        s"insert into stream.${spec.name}_dead_letter " +
          "(record_key, reason, payload, kafka_partition, kafka_offset) values (?, ?, ?, ?, ?)"
      )
      rows.foreach { r =>
        if (r.isNullAt(r.fieldIndex("reason"))) {
          cols.zipWithIndex.foreach { case (c, i) => good.setObject(i + 1, r.getAs[AnyRef](c)) }
          good.setInt(cols.size + 1, r.getAs[Int]("kafka_partition"))
          good.setLong(cols.size + 2, r.getAs[Long]("kafka_offset"))
          good.setTimestamp(cols.size + 3, r.getAs[Timestamp]("kafka_ts"))
          good.addBatch()
        } else {
          bad.setString(1, r.getAs[String]("record_key"))
          bad.setString(2, r.getAs[String]("reason"))
          bad.setString(3, r.getAs[String]("value"))
          bad.setInt(4, r.getAs[Int]("kafka_partition"))
          bad.setLong(5, r.getAs[Long]("kafka_offset"))
          bad.addBatch()
        }
      }
      good.executeBatch()
      bad.executeBatch()
    }
  }

  def windows(df: DataFrame, batchId: Long): Boolean = {
    val rows = df.collect()
    val dims = spec.dimensions
    exactlyOnce(s"${spec.name}_windows", batchId) { conn =>
      val upsert = conn.prepareStatement(
        s"insert into stream.${spec.name}_windows " +
          s"(window_start, window_end, ${dims.mkString(", ")}, events, ${spec.measure}_total) " +
          s"values (${marks(dims.size + 4)}) on conflict (window_start, ${dims.mkString(", ")}) do update set " +
          s"events = excluded.events, ${spec.measure}_total = excluded.${spec.measure}_total, " +
          "updated_at = clock_timestamp()"
      )
      rows.foreach { r =>
        upsert.setTimestamp(1, r.getAs[Timestamp]("window_start"))
        upsert.setTimestamp(2, r.getAs[Timestamp]("window_end"))
        dims.zipWithIndex.foreach { case (d, i) => upsert.setObject(i + 3, r.getAs[AnyRef](d)) }
        upsert.setLong(dims.size + 3, r.getAs[Long]("events"))
        upsert.setDouble(dims.size + 4, r.getAs[Number]("total").doubleValue)
        upsert.addBatch()
      }
      upsert.executeBatch()
    }
  }
}

object StreamJob {
  def main(args: Array[String]): Unit = {
    val a = args.grouped(2).collect { case Array(k, v) => k.stripPrefix("--") -> v }.toMap
    val spec = Spec.load(a("rules"))
    val spark = SparkSession.builder().appName(s"fl-stream-${spec.name}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", a.getOrElse("shuffle-partitions", "4"))
    val progress = Path.of(a("progress"))
    spark.streams.addListener(new StreamingQueryListener {
      override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
      override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit =
        Files.writeString(
          progress,
          e.progress.json.replace("\n", " ") + "\n",
          UTF_8,
          StandardOpenOption.CREATE,
          StandardOpenOption.APPEND
        )
      override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
    })
    val source = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", a("bootstrap"))
      .option("subscribe", a("topic"))
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", a.getOrElse("max-offsets", "20000"))
      .load()
    val parsed = Validation.parse(spec, source)
    val sink = new Sink(a("jdbc"), spec)
    val trigger = Trigger.ProcessingTime(a.getOrElse("trigger", "2 seconds"))
    val checkpoint = a("checkpoint")
    parsed.writeStream
      .queryName(s"${spec.name}_events")
      .option("checkpointLocation", s"$checkpoint/events")
      .trigger(trigger)
      .foreachBatch { (df: DataFrame, batchId: Long) =>
        df.persist()
        sink.events(df, batchId)
        df.filter(col("reason").isNotNull)
          .select(col("kafka_key").as("key"), to_json(struct(col("reason"), col("value"))).as("value"))
          .write
          .format("kafka")
          .option("kafka.bootstrap.servers", a("bootstrap"))
          .option("topic", a("dlq-topic"))
          .save()
        df.unpersist()
        ()
      }
      .start()
    Validation
      .windows(spec, parsed)
      .writeStream
      .queryName(s"${spec.name}_windows")
      .outputMode("append")
      .option("checkpointLocation", s"$checkpoint/windows")
      .trigger(trigger)
      .foreachBatch((df: DataFrame, batchId: Long) => { sink.windows(df, batchId); () })
      .start()
    spark.streams.awaitAnyTermination()
  }
}
