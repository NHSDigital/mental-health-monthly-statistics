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
month_id = 1513
end = datetime.strptime(latestmonth_startdate, "%Y-%m-%d").date()
 
months = []
month_ids = []
current = start
while current <= end:    
  months.append(current.strftime("%Y-%m-%d"))
  month_ids.append(month_id)
  month_id += 1
  year, month = current.year, current.month
  current = date(year + (month == 12), (month % 12) + 1, 1)
  
print(months)
print(month_ids)

# COMMAND ----------

 %sql
 DROP TABLE IF EXISTS $db_output.NHS_TT_Care_Contacts_Productivity_Output;
 CREATE TABLE $db_output.NHS_TT_Care_Contacts_Productivity_Output
 (
 YTD_end string,
 Prov_Type string,
 ProviderCode string,
 ProviderName string,
 Parent_Trust string,
 AppType string,
 AttendedCC int,
 AttTreatmentHiOnly int,
 AttTreatmentLiOnly int,
 AttTreatmentMixed int,
 AttTreatOtherTTtpe int,
 UnitCost float,
 UnitCost_LI float,
 UnitCost_HI float,
 CWA float,
 CWA_PY float,
 CWA_Change float,
 Perc_CWA_Change float
 )

# COMMAND ----------

for month, month_id in zip(months, month_ids):
  params = {"db_output": db_output, "latestmonth_startdate": month, "monthid": month_id}
  dbutils.notebook.run("./TTproductivity_CWA", 0, params)

# COMMAND ----------

 %sql
 select distinct * from $db_output.NHS_TT_Care_Contacts_Productivity_Output
 order by YTD_end, Prov_Type, ProviderCode

# COMMAND ----------

 %sql
 select distinct YTD_end  from $db_output.NHS_TT_Care_Contacts_Productivity_Output
