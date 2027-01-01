```
%pip install -U pypdf
%pip install -U databricks-langchain
%pip install -U databricks-ai-search
%pip install -U langchain-text-splitters
%pip install -U langgraph

dbutils.library.restartPython()
```

```
from pypdf import PdfReader
from langchain_text_splitters import RecursiveCharacterTextSplitter

pdf = "/Volumes/test/s/test_volume/pdf/monkey_and_crocodile.pdf"
text = "".join(p.extract_text() or "" for p in PdfReader(pdf).pages)
chunks = RecursiveCharacterTextSplitter(chunk_size=500, chunk_overlap=50).split_text(text)
df = spark.createDataFrame([(str(i), t) for i, t in enumerate(chunks)], ["id", "text"])
spark.sql("""
            CREATE OR REPLACE TABLE test.s.monkey_chunks (id STRING NOT NULL, text STRING)
            TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

df.write.mode("overwrite").saveAsTable("test.s.monkey_chunks")

```

```
import time
from databricks.ai_search.client import AISearchClient
client = AISearchClient()
try:
    client.create_endpoint(name="monkey_vs", endpoint_type="STANDARD")
except Exception:  pass
time.sleep(30)
try:
    index = client.create_delta_sync_index(
        endpoint_name="monkey_vs",
        source_table_name="test.s.monkey_chunks",
        index_name="test.s.monkey_vs_index",
        pipeline_type="TRIGGERED",
        primary_key="id",
        embedding_source_column="text",
        embedding_model_endpoint_name="databricks-gte-large-en"
    )
except Exception:
    index = client.get_index(index_name="test.s.monkey_vs_index")
```

```
from databricks.ai_search.client import AISearchClient
from databricks_langchain import ChatDatabricks
from langchain.agents import create_agent
from langchain_core.tools import tool

@tool
def story_retriever(query: str) -> str:
    "Search the monkey and crocodile story."
    r = AISearchClient(disable_notice=True).get_index(index_name="test.s.monkey_vs_index").similarity_search(query_text=query, columns=["text"], num_results=3)
    return "\n".join(row[0] for row in r["result"]["data_array"])

agent = create_agent(ChatDatabricks(endpoint="databricks-qwen3-next-80b-a3b-instruct"), tools=[story_retriever])
template = "Answer from the story: {question}".format(question="How many animals")
result = agent.invoke({"messages": [{"role": "user", "content": template.}]})
print(result["messages"][-1].content)
```