"""
Real-Time Streaming Analytics with Kafka and Spark
Processes live events for alerts and analytics
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json

# Define schema for incoming events
event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("location", StringType(), True),
    StructField("device", StringType(), True)
])


class StreamingAnalytics:
    """Real-time streaming analytics processor"""
    
    def __init__(self):
        self.spark = self._create_spark_session()
        
    def _create_spark_session(self):
        """Create Spark session with streaming configs"""
        return SparkSession.builder \
            .appName("Real-Time Streaming Analytics") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.sql.shuffle.partitions", "10") \
            .getOrCreate()
    
    def read_from_kafka(self, kafka_servers, topic):
        """Read streaming data from Kafka"""
        return self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
    
    def parse_events(self, df):
        """Parse JSON events from Kafka"""
        return df.select(
            from_json(col("value").cast("string"), event_schema).alias("data")
        ).select("data.*")
    
    def detect_fraud(self, df):
        """Detect fraudulent transactions in real-time"""
        
        # Windowed aggregation - transactions per user in 5 min window
        fraud_detection = df \
            .withWatermark("timestamp", "10 minutes") \
            .groupBy(
                window("timestamp", "5 minutes", "1 minute"),
                "user_id"
            ) \
            .agg(
                count("*").alias("transaction_count"),
                sum("amount").alias("total_amount"),
                countDistinct("location").alias("distinct_locations")
            ) \
            .filter(
                (col("transaction_count") > 10) |
                (col("total_amount") > 10000) |
                (col("distinct_locations") > 3)
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                "user_id",
                "transaction_count",
                "total_amount",
                "distinct_locations",
                lit("FRAUD_ALERT").alias("alert_type")
            )
        
        return fraud_detection
    
    def calculate_metrics(self, df):
        """Calculate real-time business metrics"""
        
        metrics = df \
            .withWatermark("timestamp", "10 minutes") \
            .groupBy(
                window("timestamp", "1 minute"),
                "event_type"
            ) \
            .agg(
                count("*").alias("event_count"),
                sum("amount").alias("total_revenue"),
                avg("amount").alias("avg_transaction"),
                countDistinct("user_id").alias("unique_users")
            )
        
        return metrics
    
    def write_to_console(self, df, output_mode="append"):
        """Write stream to console for debugging"""
        return df \
            .writeStream \
            .outputMode(output_mode) \
            .format("console") \
            .option("truncate", "false") \
            .start()
    
    def write_to_kafka(self, df, kafka_servers, topic):
        """Write results back to Kafka"""
        
        kafka_df = df.select(
            to_json(struct("*")).alias("value")
        )
        
        return kafka_df \
            .writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("topic", topic) \
            .option("checkpointLocation", f"/tmp/checkpoint/{topic}") \
            .start()
    
    def write_to_parquet(self, df, path, partition_cols=None):
        """Write stream to Parquet files"""
        writer = df \
            .writeStream \
            .format("parquet") \
            .option("path", path) \
            .option("checkpointLocation", f"/tmp/checkpoint/parquet")
        
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        
        return writer.start()
    
    def run_pipeline(self, kafka_servers, input_topic, output_topic):
        """Run complete streaming pipeline"""
        
        # Read from Kafka
        raw_stream = self.read_from_kafka(kafka_servers, input_topic)
        
        # Parse events
        events = self.parse_events(raw_stream)
        
        # Fraud detection
        fraud_alerts = self.detect_fraud(events)
        fraud_query = self.write_to_kafka(fraud_alerts, kafka_servers, output_topic)
        
        # Real-time metrics
        metrics = self.calculate_metrics(events)
        metrics_query = self.write_to_console(metrics, output_mode="complete")
        
        # Wait for termination
        fraud_query.awaitTermination()


def main():
    """Main execution"""
    
    kafka_servers = "localhost:9092"
    input_topic = "transactions"
    output_topic = "fraud_alerts"
    
    analytics = StreamingAnalytics()
    analytics.run_pipeline(kafka_servers, input_topic, output_topic)


if __name__ == "__main__":
    main()
