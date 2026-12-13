package com.yowaqu.lineage

import com.yowaqu.lineage.conts.ColumnOperatorLineageParseConstant
import com.yowaqu.lineage.entity.stream.KafkaStreamingMonitor

import org.apache.spark.rdd.RDD
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.log4j.{Logger,Level}
import org.apache.spark.sql.SparkSession
import org.apache.spark.streaming.StreamingContext

object ConsumeHiveAuditLog {
  val logger:Logger = Logger.getLogger(this.getClass)

  val appName:String = "demoHiveAuditLogConsumer"
  val kafkaServers:String = "ods-audit-log-kafka-prd.app.demo.com:9090"
  val topic:String = "demoTopic"
  val streamBulkGapSecond:Int = 10
  val streamBulkMaxRatePerPartition :String = "1000"
  val maxNoOffsetCommitTimes:Int = 3
  val monitorCheckInterval:Long = 500L
  val targetHiveTableName:String = ColumnOperatorLineageParseConstant.demoTargetHiveTableName
  val sourceName:String = "topicName"
  val orcFilePath:String = ColumnOperatorLineageParseConstant.demoTargetHiveTableFilePath

  def main(args:Array[String]): Unit = {
    Logger.getLogger("org").setLevel(Level.ERROR)
  }
  def consume(spark:SparkSession,ssc:StreamingContext,topics:Array[String],
              kafkaParams:Map[String,Object], endTimestamp:Long,
              orcFilePath:String, monitor:KafkaStreamingMonitor):Unit={

  }
}
