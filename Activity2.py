```
spark.sql("CREATE CATALOG C")
spark.sql("Use Catalog C")
spark.sql("create schema s")
spark.sql("use schema s")
spark.sql("CREATE VOLUME  c.s.v")
v="""id,name,dept,sal,dt
1,A,IT,900,2026-10-20 08:00:00
2,B,IT,700,2026-10-20 09:00:00
3,C,IT,700,2026-10-21 10:00:00
4,D,IT,400,2026-10-21 11:00:00
5,E,HR,800,2026-10-22 12:00:00
6,F,HR,600,2026-10-23 13:00:00
7,G,HR,500,2026-10-24 14:00:00
8,H,HR,300,2026-10-25 15:00:00
9,I,Sales,900,2026-10-26 16:00:00
10,J,Sales,800,2026-10-27 17:00:00
11,K,Sales,600,2026-10-28 18:00:00
12,L,Sales,400,2026-10-29 19:00:00
12,L,Sales,400,2026-10-29 20:00:00
13,l,Sales,NULL,2026-10-29 19:00:00
"""
dbutils.fs.put( f"dbfs:/Volumes/c/s/v/data.csv", v, True)


# Add new file 
v2="""id,name,dept,sal,dt
1,A,IT,1000,2026-10-29 08:00:00
14,Z,IT,700,2026-10-29 09:00:00
"""
dbutils.fs.put("/Volumes/c/s/v/data2.csv",v2,True)

# Test history 
drop catalog c cascade

```


#-----------------------------------logic.py----------------
from pyspark.sql import functions as F

def bronze_df(raw): return raw.withColumn("ingesttime", F.current_timestamp())

def silver_df(df):
    for c in df.columns:
        df = df.withColumnRenamed(c, c.replace(" ", "").strip())
    return df.fillna(0)

def dimdate_df(spark):
    df = spark.range(1, 2000)
    df = df.withColumn("date", F.date_add(F.lit("2026-01-01").cast("date"), df.id.cast("int")))
    return df.withColumn("skeydate", F.date_format("date", "yyyyMMdd").cast("int"))

def emp_df(df):
    df = df.select("id", "name", "dt").dropDuplicates(["id"])
    return df.withColumn("skeyemp", F.abs(F.hash("id").cast("int")))

def current_dimemp(spark):
    return spark.read.table("c.s.dimemp").filter(F.col("__END_AT").isNull())

def fact_df(s, e, d):
    df = s.alias("s") \
        .join(e.alias("e"), F.expr("s.id=e.id"), "left") \
        .join(d.alias("d"), F.expr("to_date(s.dt)=d.date"), "left")
    return df.select("s.*", "e.skeyemp", "d.skeydate")

#--------------------------------------ETL pipleine--------------------------------
from pyspark import pipelines as dp
import logic

@dp.table(name="c.s.b")
def bronze():
    raw = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv")\
        .option("cloudFiles.schemaLocation", "dbfs:/Volumes/c/s/v/chkpt")\
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
        .option("cloudFiles.maxFilesPerTrigger", 1)\
        .load("dbfs:/Volumes/c/s/v/")
    return logic.bronze_df(raw)

@dp.table(name="c.s.s")
def silver():
    return logic.silver_df(spark.readStream.table("c.s.b"))

@dp.materialized_view(name="c.s.dimdate")
def dimdate():
    return logic.dimdate_df(spark)

@dp.temporary_view()
def view_Emp():
    return logic.emp_df(spark.readStream.table("c.s.s"))

dp.create_streaming_table(name="c.s.dimemp")
dp.create_auto_cdc_flow(target="c.s.dimemp", source="view_Emp", keys=["id"], sequence_by="dt", except_column_list=["dt"], stored_as_scd_type=2)

@dp.table(name="c.s.fact")
def gold():
    s = spark.readStream.table("c.s.s")
    e = logic.current_dimemp(spark)
    d = spark.read.table("c.s.dimdate").select("date", "skeydate")
    return logic.fact_df(s, e, d)
