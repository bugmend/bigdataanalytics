# consumer.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    FloatType,
)
import mysql.connector

spark = (
    SparkSession.builder.appName("FraudDetection")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.1,com.mysql:mysql-connector-j:8.4.0",
    )
    .getOrCreate()
)

schema = StructType(
    [
        StructField("transaction_id", IntegerType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("amount", FloatType(), True),
        StructField("timestamp", IntegerType(), True),
        StructField("location", StringType(), True),
    ]
)

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "transactions")
    .load()
)

transactions = (
    df.selectExpr("CAST(value AS STRING)")
    .withColumn("value", from_json(col("value"), schema))
    .select(col("value.*"))
    .na.drop(subset=["timestamp"])
)

fraudulent_transactions = transactions.filter(col("amount") > 900)


def process_batch(df, epoch_id):
    pdf = df.toPandas()

    if not pdf.empty:
        print(f"Processing batch {epoch_id} with {len(pdf)} fraudulent transactions.")
        conn = None  # Initialize conn to None
        try:
            conn = mysql.connector.connect(
                host="127.0.0.1",
                user="root",
                password="123456",
                database="fraud",
                port=3316,
            )
            cursor = conn.cursor()
            cursor.execute(
                "CREATE TABLE IF NOT EXISTS fraud_transactions ("
                "transaction_id INT PRIMARY KEY, "
                "user_id INT, "
                "amount FLOAT, "
                "timestamp INT, "
                "location VARCHAR(255))"
            )

            for index, row in pdf.iterrows():
                print(
                    f"Fraudulent transaction detected: {row['transaction_id']} for amount {row['amount']}. Inserting into database."
                )
                cursor.execute(
                    "INSERT INTO fraud_transactions (transaction_id, user_id, amount, timestamp, location) VALUES (%s, %s, %s, %s, %s)",
                    (
                        row["transaction_id"],
                        row["user_id"],
                        row["amount"],
                        row["timestamp"],
                        row["location"],
                    ),
                )

            conn.commit()
            print(
                f"Batch {epoch_id} with {len(pdf)} transactions successfully committed to MySQL."
            )
        except mysql.connector.Error as err:
            print(f"MySQL Error in process_batch: {err}")
        finally:
            if conn and conn.is_connected():
                conn.close()


query = (
    fraudulent_transactions.writeStream.outputMode("append")
    .foreachBatch(process_batch)
    .start()
)

_ = query.awaitTermination()
