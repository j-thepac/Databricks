"""
This notebook is designed to be executed by the Spark Declarative Pipelines engine.
Jobs & Pipelines UI > ETL Pipeline > pointing at this notebook
Save and Run
"""


from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
# ---------------- Bronze  ----------------
@dp.table(name="salesdev.bronze.orders")
def bronze():
    df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.schemaLocation", "/Volumes/test/s/test_volume/chkpt")
    .load("/Volumes/test/s/test_volume")
    .withColumn("ts", F.current_timestamp()) )
    return  df.toDF(*[c.strip().replace(" ", "") for c in df.columns])
# ---------------- Silver ----------------
@dp.table(name="salesdev.silver.orders")    
def silver():
    df=spark.readStream.table("salesdev.bronze.orders")
    df=df.na.drop(subset=["OrderID","Country","Sales"])
    df=df.dropDuplicates()
    return df
# ----------------GOld ----------------
#dimcountry
@dp.temporary_view()
def country_view():
    df = spark.readStream.table("salesdev.silver.orders")
    df =df.select("Country", "ts").filter(F.col("Country").isNotNull()).dropDuplicates(["Country"])
    return df.withColumn( "skeycountry", F.abs(F.xxhash64(F.lower(F.col("Country")))) )
    
dp.create_streaming_table("salesdev.gold.dimcountry")
dp.create_auto_cdc_flow(target="salesdev.gold.dimcountry",source="country_view",keys=["Country"],sequence_by=F.col("ts"), except_column_list=["ts"], stored_as_scd_type=2)

#dimdate
@dp.materialized_view(name="salesdev.gold.dimdate")
def dimdate():
    df = spark.range(1, 2000)
    df = df.withColumn("dt", F.date_add(F.lit("2015-01-01").cast("date"), df.id.cast(IntegerType() )))\
        .withColumn("skeydate", F.date_format("dt", "yyyyMMdd").cast("int"))
    return df.select("skeydate","dt")


#Fact
@dp.table(name="salesdev.gold.factorders")
def orders_fact():
    orders = spark.readStream.table("salesdev.silver.orders").alias("o")
    country = spark.read.table("salesdev.gold.dimcountry").filter(F.col("__END_AT").isNull()).alias("c")
    dates = spark.read.table("salesdev.gold.dimdate").alias("d")
    return ( orders
        .join(country, F.col("o.Country") == F.col("c.Country"), "left")
        .join(dates, F.col("o.OrderDate") == F.col("d.dt"), "left")
        .select(
            F.col("o.OrderDate"),
            F.col("d.skeydate").alias("skeyOrderdate"),
            F.col("c.skeycountry"),
            F.col("o.Profit"),
            F.col("o.Sales"),
            F.col("o.Country"),
            F.col("o.ts").alias("ts_orders")
        )
    )

                         
