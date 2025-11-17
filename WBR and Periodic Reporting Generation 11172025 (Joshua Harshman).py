# Databricks notebook source
# MAGIC %md
# MAGIC # Translate definitions into calculated daily metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pull definitions from the database

# COMMAND ----------

pulltvzdailymetrics = spark.sql("""
WITH pulldaily AS (
SELECT Academy_Metric_ID
, WGU_Metric_ID
, Metric_Name
, Metric_Definition
, Effective_Start
, DATE(CASE WHEN Lookback_Frequency = 'Day' THEN DATE_ADD(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Week' THEN DATE_ADD(CURRENT_DATE, 7 * INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Month' THEN ADD_MONTHS(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Year' THEN ADD_MONTHS(CURRENT_DATE, 12 * INT(Lookback_Window) * -1) END) AS Lookback_Date
, DATE(CASE WHEN Effective_Stop IS NULL THEN ADD_MONTHS(CURRENT_DATE, 3) ELSE Effective_Stop END) AS Effective_Stop
, SQL
FROM wgu_analytics.wguacademy2.academy_metric_definitions
WHERE tvz_academy_daily_reporting = TRUE
)

SELECT * FROM pulldaily WHERE Effective_Start <= CURRENT_DATE AND Effective_Stop >= CURRENT_DATE
""")
pulltvzdailymetrics.createOrReplaceTempView("pulltvzdailymetrics")

# COMMAND ----------

pulltvzaggmetrics = spark.sql("""
WITH pulldaily AS (
SELECT Academy_Metric_ID
, WGU_Metric_ID
, Metric_Name
, Metric_Definition
, Effective_Start
, DATE(CASE WHEN Lookback_Frequency = 'Day' THEN DATE_ADD(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Week' THEN DATE_ADD(CURRENT_DATE, 7 * INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Month' THEN ADD_MONTHS(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Year' THEN ADD_MONTHS(CURRENT_DATE, 12 * INT(Lookback_Window) * -1) END) AS Lookback_Date
, DATE(CASE WHEN Effective_Stop IS NULL THEN ADD_MONTHS(CURRENT_DATE, 3) ELSE Effective_Stop END) AS Effective_Stop
, SQL
FROM wgu_analytics.wguacademy2.academy_metric_definitions
WHERE wbr = TRUE OR mbr = TRUE OR qbr = TRUE
)

SELECT a.*
, b.Week_End
, b.Month_End
, b.Quarter_End 
FROM pulldaily a
LEFT JOIN wgu_analytics.wguacademy2.vw_dim_calendar_table b ON a.Lookback_Date = b.Date_Daily
WHERE Effective_Start <= CURRENT_DATE AND Effective_Stop >= CURRENT_DATE
""")
pulltvzaggmetrics.createOrReplaceTempView("pulltvzaggmetrics")

# COMMAND ----------

pulltvzwbrmetrics = spark.sql("""
WITH pulldaily AS (
SELECT Academy_Metric_ID
, WGU_Metric_ID
, Metric_Name
, Metric_Definition
, Effective_Start
, DATE(CASE WHEN Lookback_Frequency = 'Day' THEN DATE_ADD(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Week' THEN DATE_ADD(CURRENT_DATE, 7 * INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Month' THEN ADD_MONTHS(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Year' THEN ADD_MONTHS(CURRENT_DATE, 12 * INT(Lookback_Window) * -1) END) AS Lookback_Date
, CASE WHEN Effective_Stop IS NULL THEN ADD_MONTHS(CURRENT_DATE, 3) ELSE Effective_Stop END AS Effective_Stop
, SQL
FROM wgu_analytics.wguacademy2.academy_metric_definitions
WHERE WBR = TRUE
)

SELECT a.*
, b.Week_End
, b.Month_End
, b.Quarter_End 
FROM pulldaily a
LEFT JOIN wgu_analytics.wguacademy2.vw_dim_calendar_table b ON a.Lookback_Date = b.Date_Daily
WHERE Effective_Start <= CURRENT_DATE AND Effective_Stop >= CURRENT_DATE
""")
pulltvzwbrmetrics.createOrReplaceTempView("pulltvzwbrmetrics")

# COMMAND ----------

pulltvzmbrmetrics = spark.sql("""
WITH pulldaily AS (
SELECT Academy_Metric_ID
, WGU_Metric_ID
, Metric_Name
, Metric_Definition
, Effective_Start
, DATE(CASE WHEN Lookback_Frequency = 'Day' THEN DATE_ADD(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Week' THEN DATE_ADD(CURRENT_DATE, 7 * INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Month' THEN ADD_MONTHS(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Year' THEN ADD_MONTHS(CURRENT_DATE, 12 * INT(Lookback_Window) * -1) END) AS Lookback_Date
, CASE WHEN Effective_Stop IS NULL THEN ADD_MONTHS(CURRENT_DATE, 3) ELSE Effective_Stop END AS Effective_Stop
, SQL
FROM wgu_analytics.wguacademy2.academy_metric_definitions
WHERE MBR = TRUE
)

SELECT * FROM pulldaily WHERE Effective_Start <= CURRENT_DATE AND Effective_Stop >= CURRENT_DATE
""")
pulltvzmbrmetrics.createOrReplaceTempView("pulltvzmbrmetrics")

# COMMAND ----------

pulltvzqbrmetrics = spark.sql("""
WITH pulldaily AS (
SELECT Academy_Metric_ID
, WGU_Metric_ID
, Metric_Name
, Metric_Definition
, Effective_Start
, DATE(CASE WHEN Lookback_Frequency = 'Day' THEN DATE_ADD(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Week' THEN DATE_ADD(CURRENT_DATE, 7 * INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Month' THEN ADD_MONTHS(CURRENT_DATE, INT(Lookback_Window) * -1)
       WHEN Lookback_Frequency = 'Year' THEN ADD_MONTHS(CURRENT_DATE, 12 * INT(Lookback_Window) * -1) END) AS Lookback_Date
, CASE WHEN Effective_Stop IS NULL THEN ADD_MONTHS(CURRENT_DATE, 3) ELSE Effective_Stop END AS Effective_Stop
, SQL
FROM wgu_analytics.wguacademy2.academy_metric_definitions
WHERE QBR = TRUE
)

SELECT * FROM pulldaily WHERE DATE(Effective_Start) <= CURRENT_DATE AND DATE(Effective_Stop) >= CURRENT_DATE
""")
pulltvzqbrmetrics.createOrReplaceTempView("pulltvzqbrmetrics")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delete calculated daily metrics during the lookback window

# COMMAND ----------


df_tvz_academy_daily_reporting_2 = spark.sql("""
SELECT a.*
FROM wgu_analytics.wguacademy2.tvz_academy_daily_reporting a
LEFT JOIN pulltvzdailymetrics b
ON a.Metric_ID = b.Academy_Metric_ID
WHERE a.Date_Daily < b.Lookback_Date
""")
df_tvz_academy_daily_reporting_2.createOrReplaceTempView("df_tvz_academy_daily_reporting_2")

# COMMAND ----------

import pandas as pd
from pyspark.sql.types import LongType
from pyspark.sql.functions import lit
from datetime import date
df_daily_metrics_calculations = pulltvzdailymetrics.toPandas()
df_wbr_calculations = pulltvzwbrmetrics.toPandas()
df_mbr_calculations = pulltvzmbrmetrics.toPandas()
df_qbr_calculations = pulltvzqbrmetrics.toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recalculate daily metrics during the lookback window and store in daily metrics

# COMMAND ----------

df_tvz_academy_daily_reporting = pd.DataFrame(columns=['Date_Daily', 'Metric_ID', 'Identifier', 'Value'])

for m in range(0, df_daily_metrics_calculations.shape[0]):
  metric_id = df_daily_metrics_calculations['Academy_Metric_ID'].iloc[m]
  keep_after = df_daily_metrics_calculations['Lookback_Date'].iloc[m]
  metric_sql = df_daily_metrics_calculations['SQL'].iloc[m]
  calculate_results = spark.sql(metric_sql)
  calculate_results = calculate_results.withColumn("Value", calculate_results["Value"].cast("double"))

  calculate_results = calculate_results[calculate_results['Date_Daily'] >= keep_after] #comment out this row if there is a need to rerun the table for all time

  df_tvz_academy_daily_reporting = pd.concat([df_tvz_academy_daily_reporting, calculate_results.toPandas()], ignore_index=True)

df_tvz_academy_daily_reporting = spark.createDataFrame(df_tvz_academy_daily_reporting)

# COMMAND ----------

df_tvz_academy_daily_reporting.createOrReplaceTempView("df_tvz_academy_daily_reporting")

# COMMAND ----------

# DBTITLE 1,Remove records where there is no identifier
df_tvz_academy_daily_reporting_3 = spark.sql("""
SELECT *
FROM df_tvz_academy_daily_reporting
WHERE Identifier IS NOT NULL OR LEN(Identifier) > 0

UNION ALL

SELECT * 
FROM df_tvz_academy_daily_reporting_2
""")

df_tvz_academy_daily_reporting_3.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("wgu_analytics.wguacademy2.tvz_academy_daily_reporting")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clear academy business review in preparation for calculations

# COMMAND ----------

# DBTITLE 1,Pull existing dataset minus those to be removed
today = date.today()
day_of_week = today.weekday()
day = today.day
month = today.month


if (day == 10 and month in [1, 4, 7, 10] and day_of_week != 0) or (day == 9 and month in [1, 4, 7, 10] and day_of_week == 6) or (day == 7 and day_of_week != 0) or (day == 8 and day_of_week == 1) or (day_of_week == 0):
  df_tvz_academy_business_review_2 = spark.sql("""
  SELECT a.* 
  FROM wgu_analytics.wguacademy2.tvz_academy_business_review a 
  LEFT JOIN pulltvzaggmetrics b ON a.Metric_ID = b.Academy_Metric_ID
  WHERE IF(a.frequency = 'weekly', b.Week_End, IF(a.frequency = 'monthly', b.Month_End, b.Quarter_End)) > a.ReportDate
  """)
  df_tvz_academy_business_review_2.createOrReplaceTempView("df_tvz_academy_business_review_2")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recalculate wbr metrics and overwrite all

# COMMAND ----------

# DBTITLE 1,Create empty dataframe to hold calculated values
df_tvz_academy_business_review = pd.DataFrame(columns=['ReportDate', 'Metric_ID', 'Numerator', 'Denominator', 'Offering_Type', 'College_of_Interest', 'Enrolled_Product', 'Partnership', 'frequency'])

# COMMAND ----------

if day_of_week == 0:
  for m in range(0, df_wbr_calculations.shape[0]):
    w_metric_sql = df_wbr_calculations['SQL'].iloc[m]
    w_freq = 'weekly'
    w_lookback = df_wbr_calculations['Week_End'].iloc[m]
    w_metric_sql = w_metric_sql.replace('[]', 'Week_End') if '[]' in w_metric_sql else w_metric_sql
    w_calculate_results = spark.sql(w_metric_sql)
    w_calculate_results = w_calculate_results.withColumn("frequency", lit(w_freq))
    w_calculate_results = w_calculate_results.withColumn("Numerator", w_calculate_results["Numerator"].cast("double"))
    w_calculate_results = w_calculate_results.withColumn("Denominator", w_calculate_results["Denominator"].cast("double"))
    w_calculate_results = w_calculate_results[w_calculate_results['ReportDate'] >= w_lookback]
    
    df_tvz_academy_business_review = pd.concat([df_tvz_academy_business_review, w_calculate_results.toPandas()], ignore_index=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recalculate mbr metrics and overwrite all

# COMMAND ----------

if day == 7 and day_of_week != 0:
  for m in range(0, df_mbr_calculations.shape[0]):
    m_metric_sql = df_mbr_calculations['SQL'].iloc[m]
    m_freq = 'monthly'
    m_lookback = df_wbr_calculations['Month_End'].iloc[m]
    m_metric_sql = m_metric_sql.replace('[]', 'Month_End')
    m_calculate_results = spark.sql(m_metric_sql)
    m_calculate_results = m_calculate_results.withColumn("frequency", lit(m_freq))
    m_calculate_results = m_calculate_results.withColumn("Numerator", m_calculate_results["Numerator"].cast("double"))
    m_calculate_results = m_calculate_results.withColumn("Denominator", m_calculate_results["Denominator"].cast("double"))
    m_calculate_results = m_calculate_results[m_calculate_results['ReportDate'] >= m_lookback]
      

    df_tvz_academy_business_review = pd.concat([df_tvz_academy_business_review, m_calculate_results.toPandas()], ignore_index=True)

elif day == 8 and day_of_week == 1:
  for m in range(0, df_mbr_calculations.shape[0]):
    m_metric_sql = df_mbr_calculations['SQL'].iloc[m]
    m_freq = 'monthly'
    m_lookback = df_wbr_calculations['Month_End'].iloc[m]
    m_metric_sql = m_metric_sql.replace('[]', 'Month_End')
    m_calculate_results = spark.sql(m_metric_sql)
    m_calculate_results = m_calculate_results.withColumn("frequency", lit(m_freq))
    m_calculate_results = m_calculate_results.withColumn("Numerator", m_calculate_results["Numerator"].cast("double"))
    m_calculate_results = m_calculate_results.withColumn("Denominator", m_calculate_results["Denominator"].cast("double"))
    m_calculate_results = m_calculate_results[m_calculate_results['ReportDate'] >= m_lookback]
      

    df_tvz_academy_business_review = pd.concat([df_tvz_academy_business_review, m_calculate_results.toPandas()], ignore_index=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recalculate qbr metrics and overwrite all

# COMMAND ----------

month = today.month

if day == 10 and month in [1, 4, 7, 10] and day_of_week != 0: 
  for m in range(0, df_qbr_calculations.shape[0]):
    q_metric_sql = df_qbr_calculations['SQL'].iloc[m]
    q_freq = 'quarterly'
    q_lookback = df_wbr_calculations['Quarter_End'].iloc[m]
    q_metric_sql = q_metric_sql.replace('[]', 'Quarter_End')
    q_calculate_results = spark.sql(q_metric_sql)
    q_calculate_results = q_calculate_results.withColumn("frequency", lit(q_freq))
    q_calculate_results = q_calculate_results.withColumn("Numerator", q_calculate_results["Numerator"].cast("double"))
    q_calculate_results = q_calculate_results.withColumn("Denominator", q_calculate_results["Denominator"].cast("double"))
    q_calculate_results = q_calculate_results[q_calculate_results['ReportDate'] >= q_lookback]
  
  
    df_tvz_academy_business_review = pd.concat([df_tvz_academy_business_review, q_calculate_results.toPandas()], ignore_index=True)

elif day == 9 and month in [1, 4, 7, 10] and day_of_week == 6:
  for m in range(0, df_qbr_calculations.shape[0]):
    q_metric_sql = df_qbr_calculations['SQL'].iloc[m]
    q_freq = 'quarterly'
    q_lookback = df_wbr_calculations['Quarter_End'].iloc[m]
    q_metric_sql = q_metric_sql.replace('[]', 'Quarter_End')
    q_calculate_results = spark.sql(q_metric_sql)
    q_calculate_results = q_calculate_results.withColumn("frequency", lit(q_freq))
    q_calculate_results = q_calculate_results.withColumn("Numerator", q_calculate_results["Numerator"].cast("double"))
    q_calculate_results = q_calculate_results.withColumn("Denominator", q_calculate_results["Denominator"].cast("double"))
    q_calculate_results = q_calculate_results[q_calculate_results['ReportDate'] >= q_lookback]
  
  
    df_tvz_academy_business_review = pd.concat([df_tvz_academy_business_review, q_calculate_results.toPandas()], ignore_index=True)

# COMMAND ----------


if (day == 10 and month in [1, 4, 7, 10] and day_of_week != 0) or (day == 9 and month in [1, 4, 7, 10] and day_of_week == 6) or (day == 7 and day_of_week != 0) or (day == 8 and day_of_week == 1) or (day_of_week == 0):
  df_tvz_academy_business_review = spark.createDataFrame(df_tvz_academy_business_review)
  
  df_tvz_academy_business_review_3 = spark.sql("""
  SELECT *
  FROM df_tvz_academy_business_review
  WHERE ReportDate IS NOT NULL
    AND ReportDate <= CURRENT_DATE

  UNION ALL

  SELECT * 
  FROM df_tvz_academy_business_review_2
  """)
  
  df_tvz_academy_business_review_3 = spark.createDataFrame(df_tvz_academy_business_review_3)
  df_tvz_academy_business_review_3.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("wgu_analytics.wguacademy2.tvz_academy_business_review")