# Databricks
- Managed spark Platform 
- clean Room : Shared spaced for external vendors 
- All catalogs are auto created on AWS eg: Catalog > Settings  > Metastore
- Data can reside in any Cloud Vendor
- .dbc file to import template Eg: Folder Structure , Schema etc.,
- Fivetran connector used to connect to external vendors 
- dbutils.fs.ls(path)
- spark.read.table('catalog.schema.table')
- Project Structure
  - Workspace and Catalog should follow same Folders structure
  - Eg: Sales > ProjectA > (bronze , silver , gold )

1. Pipeline in a normal folder and later moved to Git Folder using "Configure new root folder"
2. Files : pipeline.yml, databricks.yml and srccode.py
3. Job : Orchesrrate Pipeline
4. volume stores files, not Delta tables
5. fact = streaming table  , dim  = materialised view 
6. Pipeline created from Pipelines will auto appear in pipelines
```
        #-----------------
        source = "s3://your-bucket/bronze/orders/"
        target = "/Volumes/workspace/default/bronze_raw/orders/"
        dbutils.fs.cp(source, target, recurse=True)
        #-----------------
        DROP CATALOG sales_dev CASCADE
        #-----------------
        dbutile.fs.ls("s3://bucketname/src") -- test
        dbutils.widgets.text("v","a")
        dbutils.widgets.get("v")
        #-----------------

        df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "targetcue")
            .option("cloudFiles.schemaLocation", "s3://bucket/chkpt/schema")
            .load("s3://bucket/src"))

        ( df.writeStream.format("delta".option("checkpointLocation","s3://bucket/chkpt").trigger(once=True)
            .start("s3://bucket/target"))
        #-----------------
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
# Used : kafka , s3 filedump, streamtable , 
@dp.table(path ,partion_col, cluster_by ,schema ,filter)
def trips_stream():
    #df = spark.readStream.format("kafka").options(kbs="host","subscribe", "s").load()
    #df= spark.readStream.format("cloudFiles")
    df= spark.readStream.table("samples.nyctaxi.trips")
    return df

#Used : Batch ,Sql ,cst ,
@dp.materialized_view(path,partioncol,cluster_by,schema,refresh,filter)
def trips_batch():
    # df=spark.read.format("json").load("path") 
    # df=spark.read.table("samples.nyctaxi.trips")
    # df=spark.sql("SELECT * FROM c.s.t")   # create 
    df= spark.read.table("c.s.st")
    return df

#--------------VIEW  --------------
@dp.temporary_view
def view(): return spark.table("c.s.t")

#-------------- SCD --------------
# DELTA LOAD
dp.create_streaming_table("c.s.t")
dp.create_auto_cdc_flow("c.s.t",src, keys,order_by,del_query,keep_col,drop_cols,scd_type=1)

# DATABASE CDC
dp.create_auto_cdc_from_snapshot_flow("c.s.t",src,keys,scd_type,history_cols,history_except_cols,once,name)

#---------------------Validation
    @dp.table()
    @dp.expect(description, constraint)
    @dp.expect_or_drop(description, constraint)
    @dp.expect_or_fail(description, constraint)
    @dp.expect_all({description: constraint, ...})
    @dp.expect_all_or_drop({description: constraint, ...})
    @dp.expect_all_or_fail({description: constraint, ...})
    def fn():
        return df 
#---------------------Sink ( Custom Target) = Delta , Kafka
#dp.create_sink("dest", format="kafka",options={"kafka.bs":"host","topic": "t"})
dp.create_sink( "dest",format = "delta", options = { "tableName": "cst" })
@dp.append_flow("dest")
def sensordata_to_eventhub():
    return spark.readStream.table("c.s.t")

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
    - Silver :
        - Delta Format
        - Validation
        - Type 1 
        - Clean Column 
    - Gold :
        - Star Schema by Normalizing Orders
            - dimcountry = type2 and materialised view 
            - dimdate = type 1
            - factorders = Streaming Table ( Inc Delta Load )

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
10. Run Pipeline 
11. Clean : 
- Databricks: Project , Catalog , Pipelines . Ext location 
- Git Repo
- Aws 

## Workspace : 
- Default :             Workspace → Workspace → email 
- quick development :   Workspace → Notebook 
- Deployment:           Workspace → Git Folder → Bundle → Notebook 
- Personal Space :      Workspace → Home 
- Shared Area :         Workspace → Workspace 

1. Complete Workspace
2. Create : 
    - Folder
    - Git
    - Files
    - Notebook
    - Query
    - Alert
    - Pipeline
    - Dashboard
    - Genie,ML
  
## Catalog 
- Unity Catalog = Everything under Catalog Explorer Eg: Catalogs, schemas, tables, views
- UNit Metastore : Select Catalog > Seetings > Metastore
- Used to Store Data 
- Contains:
    - Catalog :
       - ```Create Catalog C;
            Use Catalog C;
            create schema C.bronze;
            SELECT * FROM C.schema.T ```
        - Catalog  : Volume , Table (Delta) , Model , Secret , Connection , Service , Skill , Metric View
        - Upload files directly as Delta table
    - External Location : S3 
    - Volume: Similar to Blob Storage
        - Managed : Managed by Databricks
        - External : Managed by External Location
    - Secret : 
    - Credential :
    - Connection : connect to Gdrive ,OneDrive ,Git ,API ,HTTP ,DB ,SNOW etc., 
    - Service 
    - Skill
```
    Drop table C.S.T ;
    drop schema C.S ; 
    DROP CATALOG catalog_name CASCADE;
```      
## Data Ingestion
1. Provide CDC
2. Query Based Capture

## AutoLoader 
1. Spark Structured Stream
2. Used for File drop
3. Needs Checkpoint location (created next to drop location)
4. Create External Location for s3
```
df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", checkpointPath)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .load("s3://src")
)

df.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpointPath) \
    .trigger(processingTime="30 seconds") \
    .start("s3://destination")
```

## Data Governance :
1. RBAC
2. User --> Group <---- Access
3. Settings > Identity and Access > Add Users , groups 

## Jobs and Pipelines 
- Jobs : Uses Pipelines internally . Can be schdeuled 
- ETL pipleine : LDP 
- Ingestion Pipeline

## Spark Declarative Pipeline (SDP) / LakeFlow Declarative Pipeline (LDP) :
1. Build Pipelines using Decorators
2. Pipeline > ETL pipeline > Python
3. Builtin SCD Types
4. parameters : spark.conf.get("key") # settings > config>key, value
5. Types: 
    - **@pipelines.table** :
      - Increamental batch  / Streaming / File Drop 
      - spark.readStream.format("t").load(path)
      - spark.readStream.table(path)
      - spark.readStream.format("kafka")
      - Tracks changes at source
      - Append Only
   - **@pipelines.materialized_view**
      - Full Load
      - spark.readformat("t").load(path)
      - spark.read.table(path)
    - **@pipelines.temporary_view** : Only view 
    - **Auto CDC ( SCD 1 and 2)**
      - SCD2 adds columns start , end , ts columns
```python 
@pipelines.view
def fn(): return spark.readStream.table("catalog.schema.myTable")
pipelines.create_streaming_table("fn2")
pipelines.create_auto_cdc_flow( target = "fn2",source = "fn",keys = ["id"], sequence_by = col("ts"), except_column_list = ["ts"],stored_as_scd_type = 2)
#except_column_list = internal CDC processing
```
  - **auto_cdc_from_snapshot_flow**
    - For Snap shot tables
    - dp.create_auto_cdc_from_snapshot_flow(target="fn2",source="fn",keys=["userId"],stored_as_scd_type=2)
  - **pipelines.create_sink**
    - dp.create_sink(name="nm",format="delta",options={"tableName": "catalog.schema.target"} )
  - **Expectations (Validations)**
    - @dp.expect_all({"v1":"c>0" ,"v2":"i==3"})
    - @dp.expect_all_or_drop({"v1":"c>0" ,"v2":"i==3"})
    - @dp.expect_all_or_fail({"v1":"c>0" ,"v2":"i==3"})
    - pipelines.create_streaming_table("fn2",expect_all_or_fail=d )
    
5. SQL and Pyspark (declarative Syntx)
      ``` SQL
      create or alter materialized View V as
      select * from T
      ```
      
      ```Pyspark
      from pyspark import pipelines
      @pipelines.materialized_view 
      def fn():return spark.read.format("csv")

      #spark.read.table("fn")
      ```
##  Databrick Asset Bundles / Declarative Automation Bundels ( DAB )  - Deployment
- Databricks has 2 homes :
  - Landing Page > Home
  - Landing Page > Workspace > home (Deployments done here)
- Two Parts : Git Folder > Bundle
- Git folder = Commit , Bundle = Deploy
- DAB UI
  - resources : pipeline.yml ,catalog.yml (create catalog and schemas) , job.yml 
  - src: lakeflow.py
  - databricks.yml
    - variables
    - dev config
    - prod config  
 
  
- Steps:
  - Create Git Repo with default README.md
  - Open Data Bricks > Landing Page> Profile > Settings > Linked Accounts  > Git Integration > Finish Setup
  - Workspace > Create > Git Folder > Paste Git Repo Link
  - Click on "main" button > Create new branch "feature"
  - Click on "main" button > Pull
  - Worspace > Create "Dev_catalog" and "Prod_catalog"
  - Create > Bundle > Default Python > next > Uncheck "Include ETL pipeline" "Include sample.." ,  default "dev" , select personal schema"no" > create only
      - Once created > resource > open "sample_job.yml" > modify as required : name , params  , notebook etc., 
      - Modify ipynb  using Genie Eg: CREATE SCHEMA IF NOT EXISTS and Catalog . 
      - ipynb geneie : Use paramterise catalog and schema to create tables
      - databricks.yml : Notice all lines 1) parameters decalred are used in below env 2)Under Workspaces hard code schema and Catalog for different env
    - COmmit and push
    - Once merge to main . In Databricks sync with main
    - Databricks > BUndle Editor> Deploument> Deploy
      - Goto Pipeline and Jobs > Run the job
      - Once job is run > Catalog > Schema > Table > History and check logs (select compute)  
     - Goto Workspace > Home > Git Rep> Bundle > Deploy to Prod
       - Goto Pipeline and Jobs > Run the job
    
## Databricks SQL
- Run Queries quickly
  - Parameterize the Queries
- Contains : Queries , Dashboards

## Genie
1. Types : Inline Code Help and Interactive Agentic AI
2. Add Schdules in Genie
3. Genie can be integrated to Dashboards

## LakeFlow Designer /  Visual Prep  
1. Similar to ADF
2. Data Engineering  >  Visual Prep

##  LakeBase 
- Home > Compute > Lakebase

## Clean room 
