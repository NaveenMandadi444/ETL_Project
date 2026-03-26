# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### DimUser

# COMMAND ----------

df=spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimUser/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode","rescue")\
    .load("abfss://bronze@sanaveen.dfs.core.windows.net/DimUser/")
    


# COMMAND ----------

display(df,checkpointLocation="abfss://silver@sanaveen.dfs.core.windows.net/DimArtist/checkpoint")

# COMMAND ----------

df_new=df.withColumn("user_name",upper(col("user_name")))

# COMMAND ----------

#/Workspace/Users/23pa1a0449@vishnu.edu.in/spotify_dab/utils/transformations.py
from spotify_dab.utils.transformations import *

# COMMAND ----------



# COMMAND ----------

import os
import sys

project_path=os.path.join(os.getcwd(),'..','..')
sys.path.append(project_path)
from utils.transformations import Reusable

 


# COMMAND ----------

df_obj=Reusable()

# COMMAND ----------

df_new=df_obj.dropColumns(df_new,["_rescued_data"])

# COMMAND ----------

df_new=df_new.dropDuplicates(["user_id"])

# COMMAND ----------

df_new.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimUser/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@sanaveen.dfs.core.windows.net/DimUser/data")\
    .toTable("spotify_cata.silver.DimUser")


# COMMAND ----------

# MAGIC %md
# MAGIC ### DimArtist

# COMMAND ----------

 df_art=spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimArtist/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode","rescue")\
    .load("abfss://bronze@sanaveen.dfs.core.windows.net/DimArtist/")

# COMMAND ----------

df_art_obj=Reusable()

# COMMAND ----------

df_art=df_art_obj.dropColumns(df_art,["_rescued_data"])


# COMMAND ----------

df_art=df_art.dropDuplicates(["artist_id"])

# COMMAND ----------

df_art.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimArtist/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@sanaveen.dfs.core.windows.net/DimArtist/data")\
    .toTable("spotify_cata.silver.DimArtist")

# COMMAND ----------

# MAGIC %md
# MAGIC ### DimTrack

# COMMAND ----------

df_track=spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimTrack/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode","rescue")\
    .load("abfss://bronze@sanaveen.dfs.core.windows.net/DimTrack/")

# COMMAND ----------

df_track=df_track.withColumn("duration_flag",when(col("duration_sec")<150,"Low")\
    .when((col("duration_sec")>150) & (col("duration_sec")<300),"Medium")\
     .otherwise("High"))
df_track=Reusable().dropColumns(df_track,["_rescued_data"])
df_track=df_track.dropDuplicates(["track_id"])




# COMMAND ----------

df_track.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimTrack/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@sanaveen.dfs.core.windows.net/DimTrack/data")\
    .toTable("spotify_cata.silver.DimTrack")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dimdate

# COMMAND ----------

df_date=spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimDate/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode","rescue")\
    .load("abfss://bronze@sanaveen.dfs.core.windows.net/DimDate/")

# COMMAND ----------

df_date=Reusable().dropColumns(df_date,["_rescued_data"])
df_date=df_date.dropDuplicates(["date_key"])


# COMMAND ----------

df_date.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation","abfss://silver@sanaveen.dfs.core.windows.net/DimDate/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@sanaveen.dfs.core.windows.net/DimDate/data")\
    .toTable("spotify_cata.silver.DimDate")

# COMMAND ----------

# MAGIC %md
# MAGIC ### FactStream

# COMMAND ----------

df_fact=spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation","abfss://silver@sanaveen.dfs.core.windows.net/FactStream/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode","rescue")\
    .load("abfss://bronze@sanaveen.dfs.core.windows.net/FactStream/")

# COMMAND ----------

df_fact=Reusable().dropColumns(df_fact,["_rescued_data"])
df_fact=df_fact.dropDuplicates(["stream_id"])



# COMMAND ----------

df_fact.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation","abfss://silver@sanaveen.dfs.core.windows.net/FactStream/checkpoint")\
    .trigger(once=True)\
    .option("path","abfss://silver@sanaveen.dfs.core.windows.net/FactStream/data")\
    .toTable("spotify_cata.silver.FactStream")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from spotify_cata.silver.dimuser

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into spotify_cata.silver.dimuser values(501,"NAVEEN","india",'Premium',current_date(),NULL,current_timestamp()),(502,"RAVI","india",'Premium',current_date(),NULL,current_timestamp())
# MAGIC     
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC update spotify_cata.silver.dimuser set subscription_type='Free' where user_id=501

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists spotify_cata.gold.dimuser_stg

# COMMAND ----------

