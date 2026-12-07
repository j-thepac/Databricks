# Databricks
- Databricks is Managed spark Platform 
- clean Room : Shared spaced for external vendors 
- Data can reside in any Cloud Vendor
- .dbc file to import template Eg: Folder Structure , Schema etc., 
- Genie to Create Dashboard , Schedule 
- Lakebase 
- Pipeline in a normal folder and later moved to Git Folder using "Configure new root folder"
- Files : pipeline.yml, databricks.yml and srccode.py
- Job : Orchesrrate Pipeline
- Pipeline created from Pipelines will auto appear in pipelines
```
spark.range(1,5).write.format("delta").mode("overwrite").saveAsTable("test.s.testm2")
spark.read.table("test.s.testm2")
#-----------------
source = "s3://your-bucket/bronze/orders/"
target = "/Volumes/workspace/default/bronze_raw/orders/"
dbutils.fs.cp(source, target, recurse=True)
#-----------------
DROP CATALOG sales_dev CASCADE
spark.sql("DROP TABLE IF EXISTS c.s.t")
#-----------------
dbutile.fs.ls("s3://bucketname/src") -- test
dbutils.widgets.text("v","a")
dbutils.widgets.get("v")
```
7. AutoLoader
```
df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "rescue") #failOnNewColumns,addNewColumns
    .option("cloudFiles.schemaLocation", "s3://bucket/chkpt/schema")
    .load("s3://bucket/src"))

( df.writeStream.format("delta").option("checkpointLocation","s3://bucket/chkpt").trigger(once=True)
    .start("s3://bucket/target"))
```

8. @dp.table vs @dp.materialized_view
    - @dp.table :
        - spark.readStream.table (Fact)
        - spark.read.table (Dim)
        - Initial load is Full and subsequent runs=  newly arriving records.
    - @dp.materialized_view :
        - spark.read.table
        - aggregations, joins, and business metrics.
```
@dp.table(name="salesdev.silver.orders")
def silver(): return spark.readStream.table("salesdev.bronze.orders") # increamental Load

@dp.materialized_view(name="salesdev.gold.dimcountry")
def dimcountry(): return spark.read.table("salesdev.silver.orders")  #Full load
    
```
## Contents 
- Workspace : Code / Project
- Catalog : Store Data
- Data Ingestion : Connect External Data 
- Auto Loader : Managed Streaming Solution for File Drops
- Data Governance
- Jobs and Pipelines
- SDP / LDP : LakeFlow Declarative Pipelines / Spark Declarative Pipelines 
- DAB : Declarative Bundles (Deployment)
- Databricks SQL (Query )
- Genie (AI)
- LakeFlow Designer /  Visual Prep (ADF)
- Datbricks LakeBase
- Databricks CLI for Calude Code Integration
- Clean Room 

## Spark Declarative Pipelines : 
```
from pyspark import pipelines as dp

# kafka , s3 filedump, streamtable ,  AutoLoader (cloudFiles)
@dp.table(name="target" ,partion_col, cluster_by ,schema ,filter)
def trips_stream():
    #df = spark.readStream.format("kafka").options(kbs="host","subscribe", "s").load()
    #df= spark.readStream.format("cloudFiles")
    df= spark.readStream.table("samples.nyctaxi.trips")
    return df

# Batch ,Sql ,cst ,
@dp.materialized_view(name="target",partioncol,cluster_by,schema,refresh,filter)
def trips_batch():
    # df=spark.read.format("json").load("path") 
    # df=spark.sql("SELECT * FROM c.s.t")   # create 
    df= spark.read.table("c.s.st") # "samples.nyctaxi.trips"
    return df

#--------------VIEW  --------------
@dp.temporary_view()
def view(): return spark.table("c.s.t")

#-------------- SCD --------------
dp.create_streaming_table("c.s.t")
dp.create_auto_cdc_flow(
    target="c.s.t",source="c.s.emp",keys=["Country"],sequence_by=F.col("ts"),except_column_list=["ts"], stored_as_scd_type=2) #1

# except_column_list (Change consider all columns except) , sequence_by (ts =latest record tracked )

# DATABASE 
dp.create_auto_cdc_from_snapshot_flow("c.s.t",src,keys,scd_type,history_cols,history_except_cols,once,name)
#---------------------Validation
    @dp.table(name="target")
    @dp.expect(description, constraint)
    @dp.expect_or_drop(description, constraint)
    @dp.expect_or_fail(description, constraint)
    @dp.expect_all({description: constraint, ...})
    @dp.expect_all_or_drop({description: constraint, ...})
    @dp.expect_all_or_fail({description: constraint, ...})
    def fn():
        return df 
#---------------------Sink ( Custom Target) = Delta , Kafka
@dp.table(name="target")
def f():return spark.range(5)

#dp.create_sink("dest", format="kafka",options={"kafka.bs":"host","topic": "t"})
dp.create_sink( "dest",format = "delta", options = { "tableName": "cst" })
@dp.append_flow("dest")
def sensordata_to_eventhub():return spark.readStream.table("c.s.t")

#--------------------Sink2 for each (streaming)
@dp.table(name="target")
def f():return spark.range(5)

@dp.foreach_batch_sink(name="target") #target is not path
def feb_sink(df, batch_id):
    df.write.format("delta").mode("append").saveAsTable("c.s.t") # <--- path here

@dp.append_flow(target="target")
def batch_flow():
    return spark.readStream.format("delta").table("target")
#--------------------Sink3
@dp.foreach_sink(name="my_foreach_sink")
def handle_row(row):
    import requests
    response = requests.post(url,json={"id": row.id})

@dp.append_flow(target="my_foreach_sink")
def my_flow(): return spark.readStream.table("f")

```
## Activity 
- env: sales_dev and sales_prod 
- branch: main and feat
- Read streaming Files S3 
- LDP 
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
            - dimcountry = type2 
            - dimdate = materialised view 
            - factorders = foreach_batch_sink (inc delta) ,dim join using spark.read

- Pipeline 
- Deploy to Prod

### Pre - Req  :
1. S3 : Create Bucket (allow public access)  > src > Upload csv
2. Git :  Create Git Repo with Readme.md
3. Databricks Catalog 
    - Create External Location to s3 "s3"
    - Create Catalogs - sales_dev , sales_prod
4. Databricks Project :
    - Workspace > Create Git Folder (point to above location)
    - Home > Git Folder > Pull changes
    - Create branch 'feat' (on error : ck install)  and switch to 'feat'
    - Home > Git Folder > Create Bundle > LakeFlow > Name=gbss, catalog=sales_dev ,no
5. databricks.yml : change dev.catalog=sales_dev , prod.catalog=sales_prod
6. Exploration
    ```
    # spark.sql("SELECT * FROM read_files('s3://bucket/src', format => 'csv', header => true)").display()
    # spark.read.format("csv").options(path="bucket/src",header=True,inferSchema=True).load().display()
    ```
6. src/..transformations/create etl.py
7. enable serveless Cluster
8. etl.py : bronze()
9. Using UI Workspace > Bundel Editor > Deployment tab
    ``` alternate 
    databricks bundle -h
    databricks bundle validate -t dev
    databricks bundle deploy -t dev
    databricks bundle deploy -t dev --var="catalog=sales_dev"
    ```
10. Run Pipeline > Run full refresh
11. Clean : 
    - Databricks: Project , Catalog , Pipelines . Ext location 
    - Git Repo
    - Aws 

## Workspace : 
- Base Location : Workspace > Workspace > Users > user email 
- Imp Components : Folder ,GitFolder ,Bundle ,NB ,ETL Pipeline,Job , Alert 
  
## Catalog 
- Used to Store Data
- Catalogs created on AWS eg: Catalog > Settings  > Metastore
- Unity Catalog :centralized data governance and management layer.
    - Catalogs, schemas, Tables(Delta) , views 
    - External Location : S3
    - Location : Gdrive ,OneDrive ,Git ,API ,HTTP ,DB ,SNOW etc., 
    - Volume: 
        - Upload Files (similar Blob /S3) 
        - Types: Managed (Managed by Databricks) and External (Managed by External Location)
        - Inside Catalog.Schema
        - spark.read.format("csv").options(path="/Volumes/c/s/volume_name/").load()
    - Model 
    - Secret 
    - Credential
    - Connection 
    - Others : Service ,Skill ,Metric View

- Unit Metastore : Select Catalog > Settings > Metastore
  
## Data Governance :
1. RBAC
2. User --> Group <---- Access
3. Settings > Identity and Access > Add Users , groups 

