from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json,struct,to_date,col,regexp_replace,try_to_date,coalesce
from pyspark.sql.types import StructField,StructType,StringType,FloatType,DoubleType,IntegerType,DateType
spark = SparkSession.builder \
    .appName("Streaming ETL") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2")\
    .getOrCreate()
data=(spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers","localhost:9092")\
      .option("subscribe","sale")\
      .option("startingOffsets","earliest")\
      .load()
         )
data=data.selectExpr("CAST(key AS STRING)AS key",
    "CAST(value AS STRING)AS value",
    "TOPIC",
    "PARTITION",
    "OFFSET",
    "TIMESTAMP"

)
schema=StructType([
    StructField("country",StringType(),True),
    StructField(" order_value_EUR ",StringType(),True),
    StructField(" cost ",FloatType(),True),
    StructField("date",StringType(),True),
    StructField("category",StringType(),True),
    StructField("customer_name",StringType(),True),
    StructField("sales_manager",StringType(),True),
     StructField("sales_rep",StringType(),True),
     StructField("device_type",StringType(),True) ,
     StructField("order_id",StringType(),True)
]
)
data=data.withColumn("box",from_json(col("value"),schema))
data=data.select("box.*")
data1=data.filter(data["country"].isNull()|
               (data[" order_value_EUR "].isNull())|
               (data[" cost "].isNull())|
               (data["date"].isNull())|
               (data["category"].isNull())|
               (data["customer_name"].isNull())|
               (data["sales_manager"].isNull())|
               (data["sales_rep"].isNull())|
               (data["device_type"].isNull())|
               (data["order_id"].isNull())
               )

null_data=data1.dropna()
data=data.filter(data["country"].isNotNull()|
               (data[" order_value_EUR "].isNotNull())|
               (data[" cost "].isNotNull())|
               (data["date"].isNotNull())|
               (data["category"].isNotNull())|
               (data["customer_name"].isNotNull())|
               (data["sales_manager"].isNotNull())|
               (data["sales_rep"].isNotNull())|
               (data["device_type"].isNotNull())|
               (data["order_id"].isNotNull())
               )
duplicates=data.groupby("order_id").count().filter("count>1")
data=data.drop_duplicates(["order_id"])
data=data.withColumn("date",
                     coalesce(try_to_date(col("date"),"MM/d/yyyy"),
                              try_to_date(col("date"),"M/dd/yyyy"),
                              try_to_date(col("date"),"d/MM/yyyy"),
                              try_to_date(col("date"),"dd/M/yyyy"),
                              try_to_date(col("date"),"d/M/yyyy"),
                              try_to_date(col("date"),"M/d/yyyy")
                              ))
data=data.withColumnRenamed(" order_value_EUR ","order_value")
data=data.withColumnRenamed(" cost ","cost")
data=data.withColumn("order_value",regexp_replace(col("order_value"),",",""))
data=data.withColumn("order_value",col("order_value").cast("float"))
data=data.withColumn("profit",col("order_value")- col("cost"))
#loss=data.filter(col("profit")< 0)
data.filter(col("profit")< 0).alias("loss")

query=(
data.writeStream
.format("console")\
.outputMode("append")\
.option("numRows",100)\
.start()
)
query.awaitTermination()

query=(
duplicates.writeStream
.format("console")\
.outputMode("append")\
.option("numRows",100)\
.start()
)
query.awaitTermination()

query=(
data1.writeStream
.format("console")\
.outputMode("append")\
.option("numRows",100)\
.start()
)
query.awaitTermination()