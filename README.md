# Databricks
- Databricks is Managed spark Platform
- Everything Stored as Delta Lake
- ML
  - Mosaic AI
  - Model Serving using API using ML flow
  - Model Evaluation , Model TUne , Model Comparison
  - Govern , Monitor and Cost Analysis
- 2 parts : 1.Connection ,SDP ,Job   2.Catalog ,Deployment ,Governane ,others 
    - Unit Catalog :
    - Connection
        - Data can reside in any Cloud Vendor
        - Provides NO code Connectors
    - SDP (Spark Declarative pipleine / LDP (lakehouse)
        - Declarative Framework using Decorator Patterns
        - Pipeline in a normal folder and later moved to Git Folder using "Configure new root folder"
        - Pipeline created from Pipelines will auto appear in pipelines
        - Notebook > Settings:
          - open Notebook > Settings  
          - Meta Data , Compute , env , pip , Config , Parameters , Tags
          - Parameters Access ":name"
    - Jobs (Orchestrate Pipeline)
        - TYpes : JOb , ETL pipeline
        - Scheduled and Trigger
          - Option in job
          - Types : Scheduled ,File arrival ,Table Update ,Continuous ,Model update ,Job Complete
        - Activity :
          - go to Jobs and Pipeline > Create Job> Task > New task >Select notebook > Create
          - Add more notebooks in task
          - Add Trigger or run manually
          - Runs Tab to monitor run
    - Deployment
      - Files : pipeline.yml, databricks.yml and srccode.py
      - Git Repo > pull > New Branch > Create Bundle ( 1 time operation) > push
    - Governance :
        - clean Room : Shared spaced for collaboration with external vendors 
        - Data Sharing /Delta Sharing
    - others
        - .dbc file to import template Eg: Folder Structure , Schema etc., 
        - Genie to Create Dashboard , Schedule 
        - Lakebase
## Basic Code 
```
spark.sql("""create catalog c""")
spark.sql("""create schema s""")
spark.range(1,5).write.format("delta").mode("overwrite").saveAsTable("c.s.t")
spark.read.table("c.s.t")
spark.sql("DROP TABLE IF EXISTS c.s.t")
%sql
DROP CATALOG c CASCADE
#--------- Volumes --------
source = "s3://your-bucket/bronze/orders/"
target = "/Volumes/workspace/default/bronze_raw/orders/"
dbutils.fs.cp(source, target, recurse=True)
dbutile.fs.ls("s3://bucketname/src") -- test
dbutils.widgets.text("v","a")
dbutils.widgets.get("v")
#----------Auto Loaders ------------
df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "rescue") #failOnNewColumns,addNewColumns
    .option("cloudFiles.schemaLocation", "s3://bucket/chkpt/schema")
    .load("s3://bucket/src"))

( df.writeStream.format("delta").option("checkpointLocation","s3://bucket/chkpt").trigger(once=True)
    .start("s3://bucket/target"))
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
@dp.table vs @dp.materialized_view
  - @dp.table :
      - spark.readStream.table (Fact)
      - spark.read.table (Dim)
      - Initial load is Full and subsequent runs=  newly arriving records.
  - @dp.materialized_view :
      - spark.read.table
      - aggregations, statictables , joins, and business metrics.
```
@dp.table(name="salesdev.silver.orders")
def silver(): return spark.readStream.table("salesdev.bronze.orders") # increamental Load

@dp.materialized_view(name="salesdev.gold.dimdate")
def dimcountry(): return spark.range(1,100)
    
```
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
```

## Activity 1 
Activity :
1. Create a catalog , schema  , Files in Volumes 
2. Create csv file in Volume 
3. Create Medallion  
4. See Result 
5. See History
6. Run / Create Trigger  
7. Add one more file and re run the process

```
  spark.sql("""
    create catalog if not exists c;
    use catalog c;
    create schema if not exists s;
    use schema s;
    SELECT current_catalog(), current_schema();
    SHOW SCHEMAS;
    SHOW CATALOGS
    LIST '/Volumes/s/c/myfiles/'
  """)
  
  csv_data = """id,name
  1,Kristi
  2,Sophia"""
  
  #Medallion 
  volume_path = f"/Volumes/{my_catalog}/{my_schema}/myfiles"
  dbutils.fs.put(f"{volume_path}/employees.csv", csv_data, overwrite=True)
  
  #-------Bronze Layer
  spark.sql(""" CREATE TABLE IF NOT EXISTS bronze_e ( ID INT,name STRING,)""")
  result = spark.sql(f"""COPY INTO bronze_e FROM '/Volumes/{my_catalog}/{my_schema}/myfiles/'  
                          FILEFORMAT = CSV  FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')""")
  # Silver Layer
  spark.sql("""   CREATE OR REPLACE TABLE silver_e AS
                  SELECT id,UPPER(name) AS name,current_timestamp() AS ts  FROM bronze_e """)
  
  # Gold Layer
  spark.sql(""" CREATE TABLE IF NOT EXISTS gold_e (TotalEmployees INT)""")
  spark.sql("""   INSERT OVERWRITE gold_e
                  SELECT COUNT(*) AS TotalEmployees
                  FROM silver_e """)
  display(spark.sql("SELECT *,current_timestamp() AS ts FROM bronze_e"))
  
  # History
  spark.sql("DESCRIBE HISTORY bronze_e;"); 
  spark.sql("SELECT * FROM employees VERSION AS OF 0;");
  
  #Run Manually using a Job /  Trigger 
  # Add one more file 
  csv_data2 = """id,name
  3,Maria,Brazil"""
  dbutils.fs.put(f"{volume_path}/employees2.csv", csv_data2, overwrite=True)
  # Re Run
```

## Activity 2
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
            - factorders = streamingtable , join using spark.read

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

