# Databricks notebook source
from datetime import datetime, date
from dateutil.relativedelta import relativedelta

# COMMAND ----------

dbutils.widgets.text("latestmonth_startdate", "2026-10-01") #start date of the latest month
dbutils.widgets.text("db_output", "$personal_db") #output database
dbutils.widgets.text("db_source", "$mhsds_data") #source database

latestmonth_startdate  = dbutils.widgets.get("latestmonth_startdate")
db_output  = dbutils.widgets.get("db_output")
db_source  = dbutils.widgets.get("db_source")

# COMMAND ----------

#get list of months between April 2025 and latestmonth_startdate parameter
#start = datetime.strptime("2026-04-01", "%Y-%m-%d").date()
start = datetime.strptime("2026-04-01", "%Y-%m-%d").date()
end = datetime.strptime(latestmonth_startdate, "%Y-%m-%d").date()

months = []
current = start
while current <= end:    
  months.append(current.strftime("%Y-%m-%d"))
  months.append((current - relativedelta(years=1)).strftime("%Y-%m-%d"))
  year, month = current.year, current.month
  current = date(year + (month == 12), (month % 12) + 1, 1)
  
print(months)

# COMMAND ----------

 %sql
 CREATE OR REPLACE TABLE $db_output.MH_Inpatients_Productivity_Output
 (
 YTD_end string,
 ProviderType string,
 ProviderCode string,
 ProviderName string,
 ParentTrust string,
 POD string,
 WardStays string,
 ZeroLoSs string,
 BeddaysInYear string,
 ExcessBedDays string,
 CostExcessBedDays string,
 CWA75thpcttile string,
 FullrecognitionCWA string,
 FullrecognitionCWA_PY string,
 Chg string,
 Perc_Chg string
 )

# COMMAND ----------

 %sql 
 TRUNCATE TABLE $db_output.MH_Inpatients_Productivity_Output

# COMMAND ----------

 %sql
 CREATE OR REPLACE TABLE $db_output.MH_Inpatients_Output_By_BedType
 (
 StartDate	string, 
 EndDate	string,
 ProviderCode string,
 ProviderType string,
 MHAdmittedPatientClass string,
 HOSPITAL_BEDTYPE_CAT string,
 WardStays string,
 ZeroLoSs string,
 BeddaysInYear string,
 ExcessBedDays string,
 CostExcessBedDays string,
 CWA75thpcttile string,
 FullrecognitionCWA string
 )

# COMMAND ----------

 %sql
 TRUNCATE TABLE $db_output.MH_Inpatients_Output_By_BedType

# COMMAND ----------

for month in months:
  params = {"db_output": db_output, "db_source": db_source, "latestmonth_startdate": month}
  dbutils.notebook.run("./run_notebooks_CWA_MHInpatient", 0, params)

# COMMAND ----------

 %sql
 SELECT DISTINCT a.YTD_end, a.ProviderType, a.ProviderCode, a.ProviderName, a.ParentTrust, a.POD, a.WardStays, a.ZeroLoSs, a.BeddaysInYear, a.ExcessBedDays, a.CostExcessBedDays, a.CWA75thpcttile, a.FullrecognitionCWA, b.FullrecognitionCWA_PY, a.FullrecognitionCWA - b.FullrecognitionCWA_PY AS Chg, round(((a.FullrecognitionCWA - b.FullrecognitionCWA_PY)/b.FullrecognitionCWA_PY)*100,2) AS Perc_Chg
 FROM $db_output.MH_Inpatients_Productivity_Output a
 LEFT OUTER JOIN (SELECT ProviderCode AS ProviderCode_PY,POD AS POD_PY, YTD_end AS YTD_End_PY,FullrecognitionCWA  AS FullrecognitionCWA_PY
                  FROM $db_output.MH_Inpatients_Productivity_Output
                 ) b ON a.ProviderCode = ProviderCode_PY AND a.POD = b.POD_PY AND ADD_MONTHS(YTD_End,-12) = b.YTD_end_PY
 order by YTD_end, ProviderType, ProviderCode

# COMMAND ----------

 %sql
 SELECT a.YTD_end, a.ProviderType, a.ProviderCode, a.ProviderName, a.ParentTrust, a.POD, a.WardStays, a.ZeroLoSs, a.BeddaysInYear, a.ExcessBedDays, a.CostExcessBedDays, a.CWA75thpcttile, a.FullrecognitionCWA, b.FullrecognitionCWA_PY, a.FullrecognitionCWA - b.FullrecognitionCWA_PY AS Chg, round(((a.FullrecognitionCWA - b.FullrecognitionCWA_PY)/b.FullrecognitionCWA_PY)*100,2) AS Perc_Chg
 FROM $db_output.MH_Inpatients_Productivity_Output a
 LEFT OUTER JOIN (SELECT ProviderCode AS ProviderCode_PY,POD AS POD_PY, YTD_end AS YTD_End_PY,FullrecognitionCWA  AS FullrecognitionCWA_PY
                  FROM $db_output.MH_Inpatients_Productivity_Output
                 ) b ON a.ProviderCode = ProviderCode_PY AND a.POD = b.POD_PY AND ADD_MONTHS(YTD_End,-12) = b.YTD_end_PY
 order by YTD_end, ProviderType, ProviderCode

# COMMAND ----------

# DBTITLE 1,Additional Output broken by BedType submitted
 %sql
 select * from $db_output.MH_Inpatients_Output_By_BedType