# Databricks
- Databricks is a Managed Apache Spark Platform.
- Delta Lake is the default table format .
- 1 Catalog  , 1 Workspace and 1 MetaStore
## Parts:
1. Workspace
2. Unity Catalog
3. Jobs and Pipelines
4. AI

### Workspace
1. Coding: Notebook, Query, Python File, etc.
2. Create Notebooks:
   - Notebook > Settings > Metadata, Compute, Environment, pip, Config, Parameters, Tags.
3. Create Git Folder > Connect Git Repo > Bundle (Deployment).
   
   ```python
	p = "/Volumes/c/s/v/data/"
	p = "s3://bucket/src/"  # Configure External Location
	dbutils.fs.ls(p)  # ls, cp, mkdirs, rm
	dbutils.fs.cp(p1, p2, recurse=True)
	df = spark.read.format("csv").options(path=p).load()
   ```

   ```python
	dbutils.widgets.text("range", "5")
	r=int(dbutils.widgets.get("range"))
	spark.range(1,r).write.format("delta").mode("overwrite").saveAsTable("c.s.t")
	df = spark.read.format("delta").option("versionAsOf", 1).table("c.s.t")
	
	from delta.tables import DeltaTable
	ddf=DeltaTable.forName(spark, "c.s.t")
	ddf.history()
	
	spark.sql("DESCRIBE c.s.t").show()
	spark.sql("DROP TABLE IF EXISTS c.s.t")
	
   # Auto Loader
   df_AUTOLOADER = (
       spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "csv")
       .option("cloudFiles.inferColumnTypes", "true")
       .option("cloudFiles.schemaEvolutionMode", "rescue")
       .option("cloudFiles.schemaLocation", "/Volumes/c/s/v/schema")
       .load(path)
   )

   (df_AUTOLOADER.writeStream
       .format("delta")
       .option("checkpointLocation", "s3://bucket/chkpt")
       .trigger(availableNow=True)
       .toTable("c.s.target"))
   ```

5. Schema Evolution
   - `.option("cloudFiles.schemaEvolutionMode", "addNewColumns")`
   - `rescue` : Stores new columns in the rescued data column.
   - `addNewColumns` : Adds new columns to schema; stream restarts after schema update.
   - `failOnNewColumns` : Fails when new columns are detected.
   - `none` : Ignores new columns.
   - `spark.read.format("csv").option("inferSchema", True).load(path)` : Batch schema inference.

6. Performance:
   - `OPTIMIZE c.s.t ZORDER BY (c1, c2);` -- Combines small files into larger files and improves data locality.
   - `VACUUM catalog.schema.orders;` -- Deletes obsolete data files based on retention period.
   - Liquid Clustering : Alternative to traditional Partitioning and Z-Ordering.
   ```sql
	   CREATE TABLE T (id BIGINT, nm STRING) USING DELTA CLUSTER BY (id);
	   COPY INTO T FROM '/Volumes/c/s/v/emp/' FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true');
	   OPTIMIZE T;
   ```
   - `df.write.partitionBy("country").save(path)` -- Partition data while writing.
   - Compute > SQL Warehouse > Monitoring : Monitor SQL
7. Deployment
   - Important Files : `databricks.yml`, pipeline resource YAML and `src/*.py`.
   - Git Repo > Pull > Create and Checkout Feature Branch > Create Bundle (1 time operation) > Validate > Deploy > Run > Push.
8. Cost Calculation:
   - Join tables `system.billing.usage` and `system.billing.list_prices` using `sku_name` and usage timestamp between `price_start_time` and `price_end_time`.
9. Shallow vs Deep Clone Table:
   - Shallow (Metadata + References to source data files):
     `CREATE TABLE T SHALLOW CLONE T2;`
   - Deep (Metadata + Independent Data Files):
     `CREATE TABLE T DEEP CLONE T2;`
   - Used in Migrations, Testing and Development.

### Unity Catalog
1. Centralized data governance and management layer.
2. Tables stored in 3-level namespace: Catalog.Schema.Table.
3. **Metastore**:
	- Central governance layer that manages catalogs and is attached to workspaces.
	- Catalog > Settings > Metastore.
- Hosted on AWS, Azure or GCP depending on Databricks environment.
- Important : Catalog, Schema, Table, Volume (File Storage), External Location, Storage Credential, Connection, Secret.
- `spark.read.format("csv").load("/Volumes/c/s/volume_name/")`
   ```sql
   CREATE CATALOG IF NOT EXISTS c;
   USE CATALOG c;

   CREATE SCHEMA IF NOT EXISTS s;
   USE SCHEMA s;

   CREATE VOLUME IF NOT EXISTS v;

   SHOW CATALOGS;
   DROP CATALOG c CASCADE;
   ```
4. Connection (Lakehouse Federation) :
   - Connection : Connect to external applications using Connectors.
   - External Location : Governed access to cloud storage like S3.
5. Governance:
	1. DO not bring PII Data Columns
	2. TAG Tables / Columns  :
		- Table > Overview > Add Tag
		- Column Level:  ```ALTER TABLE T ALTER COLUMN c SET TAG( 'pii'=true)```
		- **Auto** : Table > Details > Advanced > Data Classification
	3. Pseudonymization:
		- Hashing  : ```df= df.withColumn ("c", F.hash('name')).drop("name") # Ref Integrity```
		- Tokensization : ``` newDf = df.withColumn( "email" , F.uuid('c'))  # New Access Controlled Lookup table  ```
	4. Anonyymization :
		- Create Views without PII
		- Replace PII with generic Data
	5. Encryption (keys to encrypt and decrypt eg: rsa )
		```
		CREATE FUNCTION f(encryp STRING) RETURNS STRING
		RETURN CAST(aes_decrypt(unbase64(encrypted_value), 'key') AS STRING);
		SELECT  c.s.f(full_name) AS full_name FROM c.s.t
		```
	6. User Control:  Goto Catalog > Schema > Table
		- Overview
		- sample
		- **Permissions** : Select , Alter , All , Manage
		- **Policies** : Row Level Access , Column Level to User or Group  and also set Guard Rail(AI) 
		- **Lineage** :  source visual rep
		- **Quality**

6. Clean Room : Shared environment for collaboration with external vendors without exposing underlying data.
7. Open in Dashboards /  Sharing:
	- C.S.T > Share , Open In Dashboard
  	- Can be shared outside of Databricks
	- Power BI report
9. RBAC(Role based access) : User --> Group <---- Access.
10. Settings > Identity and Access > Add Users, Groups.
11. system.access.audit , systme.billing , system.compute , system.query , 
```
   GRANT USE CATALOG ON CATALOG company TO analysts;
   GRANT USE SCHEMA ON SCHEMA company.sales TO analysts;
   GRANT SELECT ON TABLE company.sales.customers TO analysts;
```
12. Secret
   - 2 Types: Workspace secret scope and Secrets in Unity Catalog: 
```
#Method 1:UI > Catalog > New Secret > Catalog, Schema , Key , Value 
dbutils.help()
dbutils.secrets.help()
dbutils.secrets.list("workspace","default")
dbutils.secrets.get("workspace","default","groq_api_key")
```
```
# Method 2 
$databricks secrets create-scope prod-sales
$databricks secrets put-secret prod-sales groq_api_key --string-value "KEY"
$atabricks secrets get-secret ai groq_api_key
```
### Jobs and Pipelines
1. Ingestion Pieline (Lakeflow Connect):
   - Pipeline > Ingestion Pipeline (Similar to Fabric Copy Data).
   - Used for managed data ingestion from external sources.

2. Job:
   - Add files created in Workspaces 
   - Go to Jobs and Pipelines > Create Job > Task > New Task > Select Notebook > Create.
   - Add Trigger or Run Manually.
   - Runs Tab to monitor execution.
   - Schedule Types:
		- Scheduled
		- File Arrival,
		- Table Update
		- Continuous : Starts another run after the previous run completes.
		- Job Completion : Triggered by upstream job completion.
   - Pipeline > Edit YAML > Path : `../src/sample/sample1` (relative to databricks.yml in project).
   - Pipeline > Add Parameters > `range: 10`.

3. ETL Pipeline / SDP  (Spark Declarative Pipelines) / LDP (Lakeflow Declarative Pipelines)
   - Declarative Framework using Decorator Patterns.
   - Pipeline created from Pipelines will appear in Jobs and Pipelines.
   - `@dp.table`:
     - Creates a Streaming Table.
     - `spark.readStream.table("Fact")` # Incremental streaming read using checkpoint.
     - `spark.read.table("Dim")` # Batch read of dimension table.
     - Fact : Append incoming records; it won't automatically reprocess all old orders during normal incremental updates.
     - Full Refresh can reprocess historical data.

   - `@dp.materialized_view`:
     - Creates a Materialized View.
     - Uses `spark.read.table`.
     - Supports aggregations, static tables, joins and business metrics.
     - Databricks manages refresh and can use incremental refresh where supported.
     - DateDim, Business Logic.

   - `dp.create_auto_cdc_from_snapshot_flow` : Processes source snapshots to identify inserts, updates and deletes.
   - `dp.create_auto_cdc_flow` : Processes CDC records from a streaming source.

   ```python
   from pyspark import pipelines as dp
   from pyspark.sql import functions as F

   # Streaming (Kafka, S3 file dump, Streaming Table, Auto Loader)
   @dp.table(name="target")
   def trips_stream():
       # df = spark.readStream.format("kafka").options(...).load()
       # df = spark.readStream.format("cloudFiles").options(...).load(path)
       df = spark.readStream.table("samples.nyctaxi.trips")
       return df

   # Batch, SQL, Static Tables
   @dp.materialized_view(name="target")
   def trips_batch():
       # df = spark.read.format("json").load("path")
       # df = spark.sql("SELECT * FROM c.s.t")
       df = spark.read.table("c.s.st")
       return df

   #-------------- SCD --------------

   @dp.temporary_view()
   def tmp_view():
       return spark.readStream.table("c.s.source")

   dp.create_streaming_table("c.s.target")

   dp.create_auto_cdc_flow(
       target="c.s.target",
       source="tmp_view",
       keys=["Country"],
       sequence_by=F.col("ts"),
       except_column_list=["remove_cols"],
       track_history_except_column_list=["track_change"],
       stored_as_scd_type=2
   )

   # Snapshot-based CDC
   dp.create_auto_cdc_from_snapshot_flow(
       target="c.s.target",
       source="snapshot_source",
       keys=["Country"],
       stored_as_scd_type=2
   )

   #--------------------- Validation

   @dp.table(name="validated")
   @dp.expect("valid_id", "id IS NOT NULL")
   @dp.expect_or_drop("valid_amount", "amount > 0")
   @dp.expect_or_fail("valid_country", "country IS NOT NULL")
   def validate_data():
       return spark.readStream.table("c.s.source")

   # Multiple Expectations
   @dp.table(name="validated_all")
   @dp.expect_all({"valid_id": "id IS NOT NULL"})
   @dp.expect_all_or_drop({"valid_amount": "amount > 0"})
   @dp.expect_all_or_fail({"valid_country": "country IS NOT NULL"})
   def validate_all():
       return spark.readStream.table("c.s.source")

   #--------------------- Sink (Custom Target) = Delta, Kafka

   dp.create_sink(
       "dest",
       format="delta",
       options={"tableName": "c.s.target"}
   )

   @dp.append_flow(target="dest")
   def sensordata_to_eventhub():
       return spark.readStream.table("c.s.source")
   ```

   - `@dp.table` : Streaming Table.
   - `@dp.materialized_view` : Materialized View.
   - `@dp.temporary_view` : Temporary Pipeline View.
   - `create_auto_cdc_flow` : CDC with SCD Type 1 or Type 2.
   - `expect` : Invalid records are retained.
   - `expect_or_drop` : Invalid records are dropped.
   - `expect_or_fail` : Pipeline update fails if records violate the rule.

---

## Other Activities

1. Metric Views (Semantic Model):
	- Fact Table > Create > Metric View > new> Select Ui to yml
		- YML : source (fact)  , dim , measure
		- operation: Denormalise using join 
	- Create Measures (similar to PBI) : Measures Can have formatting, constant , Case  
	- Metric View Directly shared to PBI without exposing underlying tables 
	- select * no supported

2. AI:
   - Genie:
     - Genie Code : AI-assisted coding and development.
     - Genie Agent : Domain-specific conversational analytics.
     - Genie : Ask questions using natural language and get answers from business data.
   - Genie Ontology:
     - Business Context for AI models.
     - Need : Metric Views and Business Definitions.
     - Home > Discover : Domains, Tags, Pages.
     - Ask Questions to Genie.

3. Lakebase (PostgreSQL):
   - OLTP.
   - Fully Managed PostgreSQL.
   - Native integration with Unity Catalog.
   - Eg: Backend DB, used by AI Agents to store application data, session data and inferences.
   - Home > Top Apps > Create Lakebase.
   - New Catalog > Type Lakebase.
   - Operations : Lakebase → Catalog and Catalog → Lakebase through supported integration and synchronization features.

4. Credentials / Secrets:Use Azure Key Vault-backed Secret Scope.

5. Compute / Clusters:
   - High Concurrency : Supports multiple users and concurrent workloads.
   - Auto Termination : Optimizes resources.
   - Databricks SQL Dashboard : Monitor query and dashboard performance.
   - Serverless : Fully managed compute with automatic scaling for supported workloads.
   - Classic (runs on Cloud VM):
     - All Purpose : Coding (Configurable and Multi-user access).
     - Job Compute : Used in Jobs.
     - SQL Warehouse : SQL Queries, Dashboards and Multi-user access.

## AI (LangChain)
1. Use External LLM using langchain
```
%pip install langchain-groq
 %restart_python

from langchain_groq import ChatGroq
import os
os.environ["GROQ_API_KEY"] = dbutils.secrets.get("ai", "groq_api_key")
llm = ChatGroq(model="openai/gpt-oss-120b", timeout=30, max_retries=1)
print(llm.invoke("Capital of USA?").content)
```
2. Use Internal Models
- Select any model in AI Playground replace "system.ai." to "databricks-"
- Or AI gateway > Select any model > replace "system.ai." with "databricks-"
```
%pip install -U databricks-langchain
from databricks_langchain import ChatDatabricks
llm = ChatDatabricks(model="databricks-qwen3-next-80b-a3b-instruct",temperature=0,max_tokens=500,timeout=5,max_retries=3)
llm.invoke("what is catalog in 5 words").content

```
```
%sql SELECT ai_query("databricks-gpt-oss-20b", "What is Unity Catalog? Reply in  ...
```
3. Serve Databricks Model as Endpoint to External users
   - Click on Databricks> Serving> Create Serving Endpoint
      - Custom Endpoint
      - Add / replace Model
      - Set Throughput (1000 tokens/sec)
      - Usage Tracking
      - Log Request and Responses to Delta Lake 
      - GuardRails 
      - Rate limit traffic
      - User can also add multiple models and divide traffic 
      - Click on Create
   - Once Created this should appear in API Gateway
   - User can also add permissions to this model
   - User can also download custom models from market place to Catalogs : Databricks > Marketplace > Filter "Model: > select Model >Get Instat Access
   - Provide feature : Usage Metrics , Req-Resp logging , usage policy, rate limits, AI guardrails, and fallbacks.

4. Prompt Template 
```
from databricks_langchain import ChatDatabricks
from langchain_core.prompts import PromptTemplate
prompt = PromptTemplate(
    input_variables=["topic"],
    template="You are an expert in {topic}.Write a {nos} word description for {topic}.",
)
llm = ChatDatabricks(model="databricks-qwen3-next-80b-a3b-instruct",temperature=0,max_tokens=500,timeout=5,max_retries=3)
llm.invoke(prompt.format(topic="AI" , nos=10) ).content
```
5.  Tools  
 - Hands to LLM to perform tasks
 - Tools : COmmunity and User Defined 
 - Used for Human In loop and FIne Grain Control
 - Only Once 
 - User manually needs Orchestrate 
```
%pip install -U databricks-langchain langchain_community langchain wikipedia
%restart_python

#1 : Test External Lib
from langchain_community.tools import WikipediaQueryRun
from langchain_community.utilities import WikipediaAPIWrapper
wiki = WikipediaQueryRun(api_wrapper=WikipediaAPIWrapper(top_k_results=2))
wiki.run("Nehru") # Test

#2: Create Tools
from langchain_core.tools import Tool
tool = Tool(name="wiki", description="Searches Wikipedia", 
            func=wiki).run)

#3. Use Tool
from databricks_langchain import ChatDatabricks
llm= ChatDatabricks(model="databricks-qwen3-next-80b-a3b-instruct"
                     ,temperature=0,max_tokens=500,timeout=5,max_retries=3).bind_tools([tool])
response = llm.invoke("Search for today's weather in Bengaluru")
print(response , response.tool_calls)
```
```
# User Defined 
from langchain_core.tools import tool
from langchain_core.messages import HumanMessage, ToolMessage
from langchain.agents import create_agent
llm = ChatDatabricks(model="databricks-qwen3-next-80b-a3b-instruct") #lm.invoke

@tool
def dda(a: int, b: int) -> int:
    """dda operation on 2 numbers """
    return a + b

@tool
def bus(a: int, b: int) -> int:
    """bus operation on 2 numbers"""
    return a - b

tools = [dda, bus]
question = "10 dda 20 bus 5"
```
```
llm_tools = llm.bind_tools(tools)
tool_map = {t.name: t for t in tools}
messages = [{"role": "user", "content": question}]
while True:
    response = llm_tools.invoke(messages)
    messages.append(response)
    if not response.tool_calls: break
    for call in response.tool_calls:
        result = tool_map[call["name"]].invoke(call["args"])
        messages.append(ToolMessage(content=str(result),tool_call_id=call["id"]))
print(response.content)
```
6. Agents
- Provides Agentic loop 
```
agent = create_agent(model=llm, tools=tools)
response = agent.invoke({ "messages": [  {"role": "user", "content": question}]})
print(response["messages"][-1].content)
```

7. Databricks AI functions
```
%sql
select ai_analyze_sentiment("Im happy ")
select * , ai_analyze_sentiment(review) from samples.bakehouse.media_customer_reviews
select ai_classify("passord leak", array("urgent" ,"general"))
select ai_extract("you can reach me at 9999999990 after 7", array("mobile","time"))
select ai_fix_grammar("how r u ")
select ai_gen("make this polite-'share details'")
```