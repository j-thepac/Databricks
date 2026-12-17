# Databricks
- Databricks is Managed spark Platform
- Everything Stored as Delta Tables
- Unity Catalog
  - centralized data governance and management layer.
  - Delta Tables stored in 3 level : Catalog.Schema.Table
  - Hosted on AWS eg: Catalog > Settings  > Metastore
  - Important : Catalog , Schema , Table , Volume (Blob) , Connection , Secret
  - spark.read.format("csv").options(path="/Volumes/c/s/volume_name/").load()
  - Unit Metastore : Select Catalog > Settings > Metastore
```
		Create catalog if not exists c; -- spark.sql("create catalog c")
		use catalog c ;
		Create schema if not exists s ; --spark.sql("create schema s")
		use schema s ;
		create volume if not exists v; --spark.sql("create volume v ")
		SHOW CATALOGS
		DROP CATALOG c CASCADE
```
- Databricks Coding : Connection , SDP/LDP , Jobs , Deployment , Governance
    - Connection (other tools ) and External Connection (S3)
    - SDP (Spark Declarative pipleine / LDP (lakehouse)
        - Declarative Framework using Decorator Patterns
        - Pipeline created from Pipelines will auto appear in pipelines
        - Notebook > Settings > Meta Data , Compute , env , pip , Config , Parameters , Tags
          - Parameters Access ":name"
        - Read/Write Operations
```
      #Catalog Table
      df=spark.read.table("c.s.t")
      df=spark.range(1,5).write.format("delta").mode("overwrite").saveAsTable("c.s.t")
      df=spark.sql("DROP TABLE IF EXISTS c.s.t")
      df_AUTOLOADER = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaEvolutionMode", "rescue") #failOnNewColumns,addNewColumns
          .option("cloudFiles.schemaLocation", "Volumes/c/s/v")
          .load(path))
      
      ( df_AUTOLOADER.writeStream.format("delta").option("checkpointLocation","s3://bucket/chkpt").trigger(once=True)
          .start("s3://bucket/target"))
```           
```
      #Volume
      vol = "/Volumes/c/s/v/data/"
      dbutile.fs.ls(vol) -- ls ,copy , create , 
      df_vol=spark.read.format("csv").options(path=vol).load().display()
```
```
      #External Location
      s3 = "s3://bucket/src/" # Set External Location
      df_s3= spark.read.format("csv").options(path=s3).load().display() 
      dbutils.fs.cp(s3, vol, recurse=True)
      dbutile.fs.ls("s3://bucketname/src") -- test
```
  - Jobs (Orchestrate Pipeline)
      - Types x2 :
        - Lakeflow Connect  : Pipeline > Ingestion Pipeline (Fabric Copy Data)
        - ETL Pipeline
        - Job
          - normal python script , ipynb , SQL
          - go to Jobs and Pipeline > Create Job> Task > New task >Select notebook > Create
          - Add Trigger or run manually
          - Runs Tab to monitor run
          - Schedule Types: Scheduled ,File arrival,Table Update,Continuous (run again after complete),Job Complete Upstream
          - Pipeline > edit yaml> path :  ../src/sample/sample1 (relative to databricks,yml in project)
          - Pipeline > Add parameters > range : 10
        
```
#notebook
dbutils.widgets.text("range","5")
r = int(dbutils.widgets.get("range"))
```
        - ETL pipeline = SDP/LDP
- Other Activities
  - Deployment
    - Files : pipeline.yml, databricks.yml and srccode.py
    - Git Repo > pull > Create and Checkout Feat Branch > Create Bundle (1 time operation) > push
  - Governance :
      - c ,s ,t : Permission > Grant
      - clean Room : Shared spaced for collaboration with external vendors 
      - Data Sharing /Delta Sharing
  - Schema Evolution
    - option("cloudFiles.schemaEvolutionMode", "addNewColumns") # "rescue"
    - spark.read.format("csv").option("inferSchema", True).load(path)
  - Performance : 
    - OPTIMIZE c.s.t ZORDER BY (c1, c2); --Combines small files into larger files and Improves data locality
    - VACUUM catalog.schema.orders; -- Deletes obsolete data files
    - Liquid Clustering : Alternative to Partitioning and Z-Ordering)
    - spark.write.paritionBy("country").save(path)
```
CREATE TABLE T ( id BIGINT,nm STRING) USING DELTA CLUSTER BY (id);
COPY INTO T FROM '/Volumes/c/s/v/emp/' FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true');
OPTIMIZE T;
```
  - Monitoring
    - AutoScaling Job Cluster for Workload changes
    - High Concurrecny Clusters + Auto Termination for Optimize resources
    - Databricsk SQL Dashboard pipeline performance 

- AI:
	- Genie : Genie Code ,Genie Agent (Domain Specific ), Genie One (Over all)
	- metric Views (Semantic Model) :
		- After Gold 
		- Standardised Formula ie., Revenue=SUM(SalesAmount) ,Profit=Revenue - Total Cost
		- Catalog > Create > MetricView > Measure and Dim 
		- Semantic Layer
		- Atomic and Composed 
		- Star and Snow Flake 
		- Materialised View
		- Activity: Use sample tpch 
	- Genie Ontology :
	  	- Data Context for model
	  	- Need : Metric Views
	  	- Home > Discover :Domains (Tags) , Pages Eg: Geniew_Agent, Certifications
	  	- Ask Question to Genie One
- ML
  - Model Serving using API using ML flow
  - Model Evaluation , Model TUne , Model Comparison
  - Govern , Monitor and Cost Analysis
  - Use Managed Postgres DB to Store inferences 

## Contents 
- Workspace : Code / Project
- Catalog : Store Data
- Auto Loader : Managed Streaming Solution for File Drops
- Data Governance
- Jobs and Pipelines
- SDP / LDP : LakeFlow Declarative Pipelines / Spark Declarative Pipelines 
- DAB : Declarative Bundles (Deployment)
- Genie (AI)
- LakeFlow Designer /  Visual Prep (ADF)
- Datbricks LakeBase : Managed PostgreSQL into the Databricks platform.
- Databricks CLI 
- Clean Room 

## Spark Declarative Pipelines : 
- Settings > Pipline > Triggered and Continous (Kafka)
- @dp.table :
  - spark.readStream.table (Fact)  # only new rows since last update (checkpoint)
  - spark.read.table (Dim)         # Read whole table every updatw
  - Fact 
  - Append incoming records; it won't automatically reprocess all old orders.
- @dp.materialized_view :          
  - Recompute entire table when source data changes
  - spark.read.table
  - aggregations, statictables , joins, and business metrics.
  - DateDIm , Business logic     
- dp.create_auto_cdc_from_snapshot_flow : df=spark.read.table #source
- dp.create_auto_cdc_flow:  df=spark.readstream.table #source

```
from pyspark import pipelines as dp

#Streaming (kafka , s3 filedump, streamtable ,  AutoLoader (cloudFiles) )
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
    # return spark.range(1,100)
    df= spark.read.table("c.s.st") # "samples.nyctaxi.trips"
    return df
#--------------SCD  --------------
@dp.temporary_view()
def tmp_view(): return spark.table("c.s.t")

dp.create_streaming_table("c.s.t")
dp.create_auto_cdc_flow(
    target="c.s.t",source="tmp_view"
    ,keys=["Country"],sequence_by=F.col("ts")
    ,except_column_list=["remove_cols"], track_history_except_column_list=["track_change"]
    ,stored_as_scd_type=2)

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
## Data Governance :
1. RBAC
2. User --> Group <---- Access
3. Settings > Identity and Access > Add Users , groups 
-------------

- Lakebase (OLTP)
	- Fully Managed Postgres
   	- Native integration with Unity Catalog
   	- Eg: Backend DB , Used by AI agents to store inferences etc.,
   	- Home > Top Apps > Create LakeBase and New Catalog > Type Lakebase
   	- operations : Lakebase -> Catalog  and Lakebase <- Catalog 
- Credential /Secrets
	- Use Azure key Vault
- Cluster :
   	- Serverless : Default
  	- Classic (runs in Cloud VM ) :
		- All Purpose : Coding (Configurable and Multi user access) 
	   	- JOb : Used in Jobs 
	   	- Sql Warehouse : SQL (Multi user access)
- shallow vs Deep Clone
	- shallow ( Only Metadata) : create table T shallow clone S; 
	- Deep (Metadata +Data)  : create table T Deep clone S;
   	- used in Migrations 
- cost Calculation : join tables system.billing.usage and system.billing.list_prices by date and sku_name
- Skills 
