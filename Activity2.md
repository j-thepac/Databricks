# Activity 2 : ETL Pipeline (LDP / SDP )

- dev and prod
- branch: main and feat
- Create ETL Pipeline 
- Medallion
    - Catalog name picked at run time 
    - Bronze : 
        - Delta Format
        - stream and new files only
        - Clean Column
        - TS
    - Silver :
        - Delta Format
        - Validation
        - remove Null  , DeDuplication
    - Gold :
        - Star Schema by Normalizing Orders
            - dimcountry = type2 , streaming Table
            - dimdate = materialised view 
            - factorders = MV , join using spark.read
- Pipeline 
- Deployemnt : Make Changes to databricks.yml (prod) > deploy to prod > Run
```
      configuration:
        catalog: ${var.catalog}
        schema: ${var.schema}
```
- Prod : Metric view to Denormalise data
  - ```SELECT MEASURE(`count`), `name` FROM fact_metric_view GROUP BY ALL; ```
  - ```SELECT MEASURE(`count`), `dt` FROM fact_metric_view GROUP BY ALL;```
```metrice_view
version: 1.1
source: c_prod.s.fact
joins:
  - name: dimemp
    source: "SELECT id, name, dt, ingesttime, skeyemp FROM (SELECT *, ROW_NUMBER()\
      \ OVER (PARTITION BY skeyemp ORDER BY __START_AT DESC) AS rn FROM c_prod.s.dimemp)\
      \ WHERE rn = 1"
    "on": source.skeyemp = dimemp.skeyemp
  - name: dimdate
    source: c_prod.s.dimdate
    "on": source.skeydate = dimdate.skeydate
dimensions:
  - expr: source.*
  - name: name
    expr: dimemp.name
  - name: dt
    expr: dimdate.dt
measures:
  - name: count
    expr: COUNT(*)
    comment: Represents the total number of rows in the dataset. Use this measure
      to count all
    display_name: Count
```
- Databricks Agents and Genie one to query data



```
spark.sql("CREATE CATALOG C")
spark.sql("Use Catalog C")
spark.sql("create schema s")
spark.sql("use schema s")
spark.sql("CREATE VOLUME  v")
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
dbutils.fs.put("dbfs:/Volumes/c/s/v/data/1.csv", v , True )


# Add new file 
v2="""id,name,dept,sal,dt
1,A_new,IT,1000,2026-10-29 08:00:00
14,Z,IT,700,2026-10-29 09:00:00
"""
dbutils.fs.put("/Volumes/c/s/v/data/2.csv",v2,True)

# Test history 
drop catalog c cascade

```
```
#ETL PIPELINE
#-----------------------------------logic.py----------------
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *

c = spark.conf.get("catalog","c")

@dp.table(name='c.s.b')
def bronze():
    df= spark.readStream.format("cloudFiles").option("cloudFiles.format","csv")\
        .option("cloudFiles.schemaLocation","dbfs:/Volumes/c/s/v/schema")\
        .option("cloudFiles.schemaEvolutionMode","addNewColumns")\
        .load("dbfs:/Volumes/c/s/v/data")\
        .withColumn("ingestTime",F.current_timestamp())
    return df

@dp.table(name="c.s.s")
@dp.expect_or_drop("valid_id", "id IS NOT NULL")
def silver():
    df=spark.readStream.table("c.s.b")
    for c in df.columns:  df=df.withColumnRenamed(c,c.replace(" ","_").strip())
    return df
#------------\
@dp.materialized_view(name="c.s.dimdate") # Recompute entire table on refresh / Logic chnage 
def dimdate():
    df= spark.range(0,2000,1)
    df=df.withColumn("date" , F.date_add(F.lit('2026-01-01').cast("date") , F.col("id").cast("int")))
    df=df.withColumn("skeydate" , F.date_format( F.col("date") , 'yyyyMMdd'))
    return df

@dp.temporary_view()
@dp.expect_or_drop("valid_id", "id IS NOT NULL")
def viewemp():
    df = spark.readStream.table("c.s.s").select("id", "name", "dt")
    return df.withColumn("skeyemp", F.abs(F.xxhash64("id")) )

dp.create_streaming_table(name="c.s.dimemp")
dp.create_auto_cdc_flow(source="viewemp", target="c.s.dimemp",keys=["id"],sequence_by="dt",stored_as_scd_type=2, track_history_except_column_list=["dt", "skeyemp" ,"id"])  # except_column_list=["remove_cols"],

@dp.table(name="c.s.factOrder") #stream-static joins 
def factOrder():
    df=spark.readStream.table("c.s.s")
    dfDate=spark.read.table("c.s.dimdate")
    dfEmp=spark.read.table("c.s.dimemp").filter("__END_AT IS NULL")
    resdf=df.join(dfDate, df.dt.cast("date") == dfDate.date, "left")\
            .join(dfEmp, df.id == dfEmp.id, "left")\
            .select(df.id, df.name, dfDate.skeydate, dfEmp.skeyemp, df.sal.cast("double").alias("sal"))
    return resdf
```
