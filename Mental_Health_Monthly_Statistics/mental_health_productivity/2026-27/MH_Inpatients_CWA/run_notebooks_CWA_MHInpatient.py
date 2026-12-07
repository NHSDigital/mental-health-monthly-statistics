# Databricks notebook source
#dbutils.widgets.removeAll()

# COMMAND ----------

import pandas as pd
import numpy as np
from datetime import datetime

# COMMAND ----------

#initialise widgets
dbutils.widgets.text("db_output", "$personal_db") #output database
dbutils.widgets.text("db_source", "$mhsds_data") #mhsds database
dbutils.widgets.text("latestmonth_startdate", "2026-03-01") #start date of the latest month


#get widgets as python variables
db_output  = dbutils.widgets.get("db_output")
db_source = dbutils.widgets.get("db_source")
rp_startdate = dbutils.widgets.get("latestmonth_startdate")

# COMMAND ----------

# DBTITLE 1,Import MHSDS Functions
 %run ./mhsds_functions

# COMMAND ----------

# DBTITLE 1,Set up parameters for YTD run
mh_run_params = MHRunParameters(db_output, db_source, rp_startdate)
params = mh_run_params.as_dict()
params

# COMMAND ----------

Return_Value = dbutils.notebook.run("./AllOutputsV6_CWA", 0, params)
print(Return_Value)

# COMMAND ----------

# DBTITLE 1,CWA YTD output1
 %sql
 CREATE OR REPLACE TABLE $db_output.CWA_YTD_Output USING DELTA AS

 select * from $db_output.cwa_output;

 select * from $db_output.CWA_YTD_Output

# COMMAND ----------

# DBTITLE 1,CWA Final Formatted output for YTD
 %sql

 CREATE OR REPLACE TABLE $db_output.MH_Inpatient_CWA_YTD USING DELTA AS

 select 'YTD' as Output_Type, a.* from $db_output.MH_Inpatient_CWA a;

 select * from $db_output.MH_Inpatient_CWA_YTD
 order by ProviderType, ProviderCode

# COMMAND ----------

 %md
 ## Rolling Quarterly data 

# COMMAND ----------

# DBTITLE 1,Set up parameters for rolling quarter data run
mh_run_params = MHRunParameters2(db_output, db_source, rp_startdate)
params2 = mh_run_params.as_dict()
params2

# COMMAND ----------

rp_date = datetime.strptime(rp_startdate, "%Y-%m-%d")
if rp_date.month >= 6 or rp_date.month <= 3:
  dbutils.notebook.run("./AllOutputsV6_CWA", 0, params2)
  


# COMMAND ----------

# DBTITLE 1,CWA rolling quarterly output1
 %sql
 CREATE OR REPLACE TABLE $db_output.CWA_Quarter_Output USING DELTA AS

 select * from $db_output.cwa_output;

 select * from $db_output.CWA_Quarter_Output

# COMMAND ----------

# DBTITLE 1,CWA Final Formatted output for rolling quarter
 %sql

 CREATE OR REPLACE TABLE $db_output.MH_Inpatient_CWA_Quarter USING DELTA AS

 select 'Rolling_qtr' as Output_Type, a.* from $db_output.MH_Inpatient_CWA a;

 select * from $db_output.MH_Inpatient_CWA_Quarter
 order by ProviderType, ProviderCode

# COMMAND ----------

# DBTITLE 1,Provider Name Lookup
 %sql

 CREATE OR REPLACE TEMP VIEW ORG_DAILY AS

 SELECT 
 ORG_CODE,
 NAME
 from
 (
 select distinct ORG_CODE,  NAME,
 row_number() over(partition by org_code order by case when org_is_current = 1 then 0 else 1 end asc, case when business_end_date is null then 0 else 1 end asc
                                                   ,business_end_date desc, business_start_date desc) as rank
 from $reference_data.org_daily 
 )
 where rank = 1

# COMMAND ----------

# DBTITLE 1,Year to Date and Previous Year to Date Output
 %sql

 CREATE OR REPLACE TEMP VIEW CWA_MHINpatient AS 

 select EndDate AS YTD_end,
 ProviderType,
 ProviderCode,
 Name AS ProviderName,
 ParentTrust,
 Hospital_BedType_Cat AS POD,
 WardStays,
 ZeroLoSs,
 BeddaysInYear,
 ExcessBedDays,
 CostExcessBedDays,
 CWA75thpcttile,
 FullrecognitionCWA
 FROM $db_output.CWA_YTD_Output 
 ORDER BY 1

# COMMAND ----------

 %sql
 INSERT INTO $db_output.MH_Inpatients_Productivity_Output
 SELECT a.*,b.FullrecognitionCWA_PY, a.FullrecognitionCWA - b.FullrecognitionCWA_PY AS Chg, round((a.FullrecognitionCWA - b.FullrecognitionCWA_PY)/b.FullrecognitionCWA_PY,2) AS Perc_Chg
 FROM CWA_MHINpatient a
 LEFT OUTER JOIN (SELECT ProviderCode AS ProviderCode_PY,POD AS POD_PY, YTD_end AS YTD_End_PY,FullrecognitionCWA  AS FullrecognitionCWA_PY
                  FROM CWA_MHINpatient
                   WHERE YTD_end = (SELECT MIN(YTD_end) FROM CWA_MHINpatient)
                 ) b ON a.ProviderCode = ProviderCode_PY AND a.POD = b.POD_PY AND last_day(ADD_MONTHS(YTD_End,-12)) = b.YTD_end_PY

# COMMAND ----------

 %sql
 INSERT INTO $db_output.MH_Inpatients_Output_By_BedType
 SELECT *
 FROM $db_output.cwa_output_bedtype 