# Activity 1 

1. Create a catalog , schema  , Files in Volumes 
2. Create csv file in Volume 
3. Create Medallion  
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
  

  volume_path = f"/Volumes/{my_catalog}/{my_schema}/myfiles"
  dbutils.fs.put(f"{volume_path}/employees.csv", csv_data, overwrite=True)
  #------------------MEDALLION------------------------------

  #------------------Bronze Layer
  spark.sql(""" CREATE TABLE IF NOT EXISTS bronze_e ( ID INT,name STRING,)""")
  result = spark.sql(f"""COPY INTO bronze_e FROM '/Volumes/{my_catalog}/{my_schema}/myfiles/'  
                          FILEFORMAT = CSV  FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')""")
  #------------------Silver Layer
  spark.sql("""   CREATE OR REPLACE TABLE silver_e AS
                  SELECT id,UPPER(name) AS name,current_timestamp() AS ts  FROM bronze_e """)
  
  #------------------Gold Layer
  spark.sql(""" CREATE TABLE IF NOT EXISTS gold_e (TotalEmployees INT)""")
  spark.sql("""   INSERT OVERWRITE gold_e
                  SELECT COUNT(*) AS TotalEmployees
                  FROM silver_e """)
  display(spark.sql("SELECT *,current_timestamp() AS ts FROM bronze_e"))
  
  #------------------History
  spark.sql("DESCRIBE HISTORY bronze_e;"); 
  spark.sql("SELECT * FROM employees VERSION AS OF 0;");
  
  #------------------Run Manually using a Job /  Trigger 

  #------------------Add one more file 
  csv_data2 = """id,name
  3,Maria,Brazil"""
  dbutils.fs.put(f"{volume_path}/employees2.csv", csv_data2, overwrite=True)
```
