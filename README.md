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

## Activity: Build Medallion Architecture ingesting Data from S3 for project Myproject
### Pre- Req
1. Terraform : Blob 
2. Create Databricks account
3. Create External Location in Databricks and connect to Blob
4. Drop files to Blob loaction for ingestion
5. Connect to Git

### Steps : Use Genie for creation 
1. Create Git Folder > Bundle : Sales_dev and Sales_Prod
2. Create AutoLoader to Blob
3. Medallion Architecture : LDP 
  a. Bronze : Streming files 
  b. Silver : Type 1 ( AUto CDC)
  c. Gold : Type 2 (Auto CDC)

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
