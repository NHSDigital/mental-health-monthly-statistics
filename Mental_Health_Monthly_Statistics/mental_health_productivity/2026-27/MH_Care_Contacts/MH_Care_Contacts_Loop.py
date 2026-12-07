# Databricks notebook source
from datetime import datetime, date

# COMMAND ----------

dbutils.widgets.text("latestmonth_startdate", "2026-10-01") #start date of the latest month
dbutils.widgets.text("db_output", "$personal_db") #output database

latestmonth_startdate  = dbutils.widgets.get("latestmonth_startdate")
db_output  = dbutils.widgets.get("db_output")

# COMMAND ----------

#get list of months between April 2025 and latestmonth_startdate parameter
start = datetime.strptime("2026-04-01", "%Y-%m-%d").date()
end = datetime.strptime(latestmonth_startdate, "%Y-%m-%d").date()

months = []
current = start
while current <= end:    
  months.append(current.strftime("%Y-%m-%d"))
  year, month = current.year, current.month
  current = date(year + (month == 12), (month % 12) + 1, 1)
  
print(months)

# COMMAND ----------

 %sql
 CREATE OR REPLACE TABLE $db_output.MH_Care_Contacts_Productivity_Output
 (
 YTD_end string,
 Provider_Type string,
 Provider_Code string,
 Provider_Name string,
 Parent_Trust string,
 ServTeamTypeRefToMH string,
 Care_Contacts int,
 Unit_Cost float,
 CWA float,
 CWA_PY float,
 CWA_Change float,
 Perc_CWA_Change float
 )

# COMMAND ----------

 %sql
 TRUNCATE TABLE $db_output.MH_Care_Contacts_Productivity_Output

# COMMAND ----------

for month in months:
  params = {"db_output": db_output, "latestmonth_startdate": month}
  dbutils.notebook.run("./Productivity Care Contacts_CWA", 0, params)

# COMMAND ----------

 %sql
 select distinct * from $db_output.MH_Care_Contacts_Productivity_Output
 order by YTD_end, Provider_Type, Provider_Code

# COMMAND ----------

 %sql
 select distinct YTD_end from $db_output.MH_Care_Contacts_Productivity_Output
 order by YTD_end