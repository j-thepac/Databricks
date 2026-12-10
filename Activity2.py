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




from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *
#------------------------------
@dp.table(name="c.s.b")
def bronze():
    df= spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv") \
        .option("cloudFiles.inferColumnTypes", "true")\
        .option("cloudFiles.schemaEvolutionMode", "rescue")\
        .option("cloudFiles.schemaLocation", "/Volumes/c/s/v/chkpt")\
        .option("path","/Volumes/c/s/v")\
        .load()\
        .withColumn("ingesttime", F.current_timestamp())
    return df

@dp.table(name="c.s.s")
def silver():
    df= spark.readStream.table("c.s.b")\
        .withColumn("dt" , F.date_format( F.col("dt"), "yyyy-MM-dd"))
    return df
#-------------------------
@dp.materialized_view(name="c.s.dimdate")
def dimdate():
    df= spark.range(1,2000)\
        .withColumn("date",F.date_add( F.lit('2026-01-01').cast(DateType()) , F.col("id").cast(IntegerType())) )
    df = df.withColumn("skeydate", F.date_format( F.col("date"), "yyyyMMdd" ).cast(IntegerType()))
    return df

@dp.temporary_view
def view_name():
    df= spark.readStream.table("c.s.s")\
        .select("name","sal","dt","ingesttime")\
        .distinct()\
        .withColumn("skeyname" , F.abs(F.hash(F.col("name"))).cast(IntegerType()))
    return df

dp.create_streaming_table(name="c.s.dimemp")
dp.create_auto_cdc_flow(target="c.s.dimemp", source="view_name" , keys=["name"],sequence_by="dt" , except_column_list=["ingesttime","dt"] , stored_as_scd_type=2)
#------------------------------
@dp.table(name= "c.s.fact")
def fact():
    df =spark.readStream.table("c.s.s")
    dimDate= spark.read.table("c.s.dimdate")
    dimemp = spark.read.table("c.s.dimemp").filter(F.col("__END_AT").isNull())

    df=df.join(dimDate,(F.date_format(df.dt.cast(DateType()) , 'yyyy-MM-dd')==dimDate.date),"left")\
        .join(dimemp, (df.name==dimemp.name),"left")\
        .select(df.sal,dimDate.skeydate.alias("skeydate"),dimemp.skeyname.alias("skeyname"))
    return df


