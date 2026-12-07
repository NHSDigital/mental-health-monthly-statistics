-- Databricks notebook source
 %py
 import pandas as pd
 import numpy as np
 from datetime import datetime
 import calendar
 from dateutil.relativedelta import relativedelta

-- COMMAND ----------

 %py
 #initialise widgets
 #dbutils.widgets.text("latestmonth_startdate", "2025-05-01") #start date of the latest month
 #dbutils.widgets.text("db_output", "$personal_db") #output database


 #get widgets as python variables
 rp_startdate = dbutils.widgets.get("latestmonth_startdate")
 db_output  = dbutils.widgets.get("db_output")

-- COMMAND ----------

 %py
 date_format = '%Y-%m-%d'
 rp_currentyear = datetime.strptime(rp_startdate, date_format)
 rp_lastyear = rp_currentyear - relativedelta(years=1)

 lastyear_rp = rp_lastyear.strftime(date_format)
 currentyear_rp = rp_currentyear.strftime(date_format)

 print (currentyear_rp, lastyear_rp) 
 rp_year = rp_currentyear.year
 rp_month = rp_currentyear.month
 print(rp_year, rp_month)


-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW ServiceTeamType AS
----MHS102 All
SELECT
s.UniqMonthID,
s.OrgIDProv,
s.Person_ID,
s.UniqServReqID,
COALESCE(s.UniqCareProfTeamID, s.UniqOtherCareProfTeamLocalID) as UniqCareProfTeamID,
s.ServTeamTypeRefToMH,
s.ServTeamIntAgeGroup,
s.ReferClosureDate,
s.ReferClosureTime,
s.ReferClosReason,
s.ReferRejectionDate,
s.ReferRejectionTime,
s.ReferRejectReason,
s.RecordNumber,
s.RecordStartDate,
s.RecordEndDate
from $mhsds_data.mhs102otherservicetype s
UNION ALL
----MHS101 v6
SELECT
r.UniqMonthID,
r.OrgIDProv,
r.Person_ID,
r.UniqServReqID,
r.UniqCareProfTeamLocalID as UniqCareProfTeamID, 
 r.ServTeamType as ServTeamTypeRefToMH,
r.ServTeamIntAgeGroup,
r.ServDischDate as ReferClosureDate,
r.ServDischTime as ReferClosureTime,
r.ReferClosReason,
r.ReferRejectionDate,
r.ReferRejectionTime,
r.ReferRejectReason,
r.RecordNumber,
r.RecordStartDate,
r.RecordEndDate
from $mhsds_data.mhs101referral r
where UniqMonthID > 1488


-- COMMAND ----------

 %py

 columns = ['TeamType', 'Cost']
 data = [
 ('A01'  ,289.118462368182),
 ('A02'  ,356.832461410829),
 ('A05'  ,254.258437347864),
 ('A06'  ,278.907047170721),
 ('A07'  ,258.362993922038),
 ('A08'  ,337.50795343941),
 ('A09'  ,324.40650993818),
 ('A10'  ,317.016039305259),
 ('A11'  ,346.012571928187),
 ('A12'  ,370.585172044995),
 ('A13'  ,317.530801423952),
 ('A14'  ,314.437653402332),
 ('A15'  ,239.01893383014),
 ('A16'  ,310.841315532522),
 ('A17'  ,252.503996720636),
 ('A18'  ,223.17049975677),
 ('A19'  ,184.548644462887),
 ('A20'  ,1518.46217648121),
 ('A21'  ,290.839418692439),
 ('A22'  ,597.929151458997),
 ('A23'  ,612.114091343501),
 ('A24'  ,194.020014296789),
 ('A25'  ,367.238277199971),
 ('B01'  ,496.081044684686),
 ('B02'  ,500.353569614835),
 ('C01'  ,481.444107642594),
 ('C02'  ,329.295521194341),
 ('C04'  ,355.252771480163),
 ('C05'  ,436.096866814767),
 ('C06'  ,401.121338429439),
 ('C07'  ,682.196074816605),
 ('C08'  ,381.080204956715),
 ('C10'  ,331.298263957325),
 ('D01'  ,157.009883823806),
 ('D02'  ,349.610853337159),
 ('D04'  ,1736.08101900036),
 ('D05'  ,243.808449770187),
 ('D06'  ,341.616942911704),
 ('D07'  ,467.20746865034),
 ('D08'  ,326.960642366871),
 ('E01'  ,409.601428875209),
 ('E02'  ,437.372012264761),
 ('E03'  ,421.563758310297),
 ('E04'  ,326.036547224434),
 ('F01'  ,315.982093603353),
 ('F02'  ,329.995110274813),
 ('F03'  ,816.63596221972),
 ('F04'  ,458.043880995676),
 ('F05'  ,237.60487408798),
 ('F06'  ,276.032104133782),
 ('F07'  ,310.236981200201),
 ('Z01'  ,278.783702462507),
 ('Z02'  ,328.165918954135),
 ]

 df = spark.createDataFrame(data).toDF(*columns)

 df.createOrReplaceTempView("TeamType_Cost")

-- COMMAND ----------

 %py

 columns = ['OrgCode', 'Prov_Type']
 prov = [
 ('R1L','Core Trust'),
 ('RAT','Core Trust'),
 ('RDY','Core Trust'),
 ('RGD','Core Trust'),
 ('RHA','Core Trust'),
 ('RJ8','Core Trust'),
 ('RKL','Core Trust'),
 ('RLY','Core Trust'),
 ('RMY','Core Trust'),
 ('RNU','Core Trust'),
 ('RP7','Core Trust'),
 ('RPG','Core Trust'),
 ('RQY','Core Trust'),
 ('RRE','Core Trust'),
 ('RRP','Core Trust'),
 ('RT1','Core Trust'),
 ('RT2','Core Trust'),
 ('RT5','Core Trust'),
 ('RV3','Core Trust'),
 ('RV5','Core Trust'),
 ('RV9','Core Trust'),
 ('RVN','Core Trust'),
 ('RW1','Core Trust'),
 ('RW4','Core Trust'),
 ('RW5','Core Trust'),
 ('RWK','Core Trust'),
 ('RWR','Core Trust'),
 ('RWV','Core Trust'),
 ('RWX','Core Trust'),
 ('RX2','Core Trust'),
 ('RX3','Core Trust'),
 ('RX4','Core Trust'),
 ('RXA','Core Trust'),
 ('RXE','Core Trust'),
 ('RXG','Core Trust'),
 ('RXM','Core Trust'),
 ('RXT','Core Trust'),
 ('RXV','Core Trust'),
 ('RXX','Core Trust'),
 ('RXY','Core Trust'),
 ('RYG','Core Trust'),
 ('TAD','Core Trust'),
 ('TAF','Core Trust'),
 ('TAH','Core Trust'),
 ('TAJ','Core Trust'),
 ('G6V2S','Core Trust')
 ]

 prov_df = spark.createDataFrame(prov).toDF(*columns)

 prov_df.createOrReplaceTempView("prov_type")

-- COMMAND ----------

-- DBTITLE 1,Merged dataset with unit cost
CREATE OR REPLACE TEMP VIEW MHCARECONTACTS AS

SELECT 
c.ORGIDPROV, 
ServTeamTypeRefToMH,
case when CARECONTDATE is null then null
else month(CARECONTDATE) end as Month_id,
case 
when month(CARECONTDATE) = 1 then 'Jan'
when month(CARECONTDATE) = 2 then 'Feb'
when month(CARECONTDATE) = 3 then 'Mar'
when month(CARECONTDATE) = 4 then 'Apr'
when month(CARECONTDATE) = 5 then 'May'
when month(CARECONTDATE) = 6 then 'Jun'
when month(CARECONTDATE) = 7 then 'Jul'
when month(CARECONTDATE) = 8 then 'Aug'
when month(CARECONTDATE) = 9 then 'Sep'
when month(CARECONTDATE) = 10 then 'Oct'
when month(CARECONTDATE) = 11 then 'Nov'
when month(CARECONTDATE) = 12 then 'Dec'
else null
end as Month,
f.label as year,  
case when CARECONTDATE is null then null
else TRUNC(CARECONTDATE, 'MM') end as CC_Month,
--f.start_date,
--f.end_date,
tc.Cost,
COUNT(DISTINCT UNIQCARECONTID) as Care_contacts
FROM 
$mhsds_data.mhs201carecontact c 
left join ServiceTeamType s on c.uniqservreqid = s.uniqservreqid and c.recordnumber = s.recordnumber
left join $mhsds_data.mhs501hospprovspell h on c.uniqservreqid = h.uniqservreqid and c.recordnumber = h.recordnumber
left join $reference_data.calendar_financial_year f on c.carecontdate between f.start_date and f.end_date
left join TeamType_Cost tc on s.ServTeamTypeRefToMH = tc.TeamType
where
attendstatus in ('5','6')
and c.carecontdate >= '2019-04-01'
and h.uniqservreqid is null
group by 
c.ORGIDPROV, 
ServTeamTypeRefToMH,
case when CARECONTDATE is null then null
else month(CARECONTDATE) end,
case 
when month(CARECONTDATE) = 1 then 'Jan'
when month(CARECONTDATE) = 2 then 'Feb'
when month(CARECONTDATE) = 3 then 'Mar'
when month(CARECONTDATE) = 4 then 'Apr'
when month(CARECONTDATE) = 5 then 'May'
when month(CARECONTDATE) = 6 then 'Jun'
when month(CARECONTDATE) = 7 then 'Jul'
when month(CARECONTDATE) = 8 then 'Aug'
when month(CARECONTDATE) = 9 then 'Sep'
when month(CARECONTDATE) = 10 then 'Oct'
when month(CARECONTDATE) = 11 then 'Nov'
when month(CARECONTDATE) = 12 then 'Dec'
else null
end,
f.label,
case when CARECONTDATE is null then null
else TRUNC(CARECONTDATE, 'MM') end,
--f.start_date,
--f.end_date,
tc.Cost

-- COMMAND ----------


CREATE OR REPLACE TEMP VIEW ORG_DAILY AS

SELECT 
ORG_CODE,
NAME,
or.REL_TO_ORG_CODE as Parent_Trust
from
(
select distinct ORG_CODE,  NAME, org_type_code,
row_number() over(partition by org_code order by case when org_is_current = 1 then 0 else 1 end asc, case when business_end_date is null then 0 else 1 end asc,business_end_date desc, business_start_date desc) as rank
from $reference_data.org_daily 
)od 
left join $reference_data.org_type_daily ot on ot.org_type_code = od.org_type_code
left join $reference_data.org_relationship_daily or on od.ORG_CODE = or.REL_FROM_ORG_CODE and REL_FROM_ORG_TYPE_CODE in ('TS', 'PP', 'CU') and REL_TO_ORG_TYPE_CODE in ('TR', 'PH', 'CT')
where rank = 1

-- COMMAND ----------

DROP TABLE IF EXISTS $db_output.MHCARECONTACTS_costs_YTD_cur;

-- COMMAND ----------

-- DBTITLE 1,Extract Current YTD data with TeamType breakdown
CREATE TABLE $db_output.MHCARECONTACTS_costs_YTD_cur as
Select b.*, (Care_contacts * Unit_Cost_updated) as Total_Cost
from
(select a.*,
Case when a.Cost is null then 305.937356071783
    else a.Cost end as Unit_Cost_updated

from MHCARECONTACTS a
left join $reference_data.calendar_financial_year f on f.start_date <= '$latestmonth_startdate' and f.end_date >= '$latestmonth_startdate'
where CC_Month >= f.start_date
and CC_Month <= '$latestmonth_startdate') b;

Select 
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     a.ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     a.ServTeamTypeRefToMH,
     a.Month,
     a.year,
     a.Care_contacts,
     a.Unit_Cost_updated as Unit_Cost,
     a.Total_Cost
     
from $db_output.MHCARECONTACTS_costs_YTD_cur a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

-- COMMAND ----------

-- DBTITLE 1,Extract previous years YTD data with TeamType breakdown
DROP TABLE IF EXISTS $db_output.MHCARECONTACTS_costs_YTD_prev;

CREATE TABLE $db_output.MHCARECONTACTS_costs_YTD_prev as

Select b.*, (Care_contacts * Unit_Cost_updated) as Total_Cost
from
(select a.*,
Case when a.Cost is null then 305.937356071783
    else a.Cost end as Unit_Cost_updated
from MHCARECONTACTS a
left join $reference_data.calendar_financial_year f on f.start_date <= DATEADD(MONTH, -12, '$latestmonth_startdate') and f.end_date >= DATEADD(MONTH, -12, '$latestmonth_startdate')
where CC_Month >= f.start_date
and CC_Month <= DATEADD(MONTH, -12, '$latestmonth_startdate')) b;

Select 
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     a.ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     a.ServTeamTypeRefToMH,
     a.Month,
     a.year,
     a.Care_contacts,
     a.Unit_Cost_updated as Unit_Cost,
     a.Total_Cost

from $db_output.MHCARECONTACTS_costs_YTD_prev a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

-- COMMAND ----------

 %md
 ## CWA Output files

-- COMMAND ----------

-- DBTITLE 1,YTD Current year CWA output

Select year,  
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     sum(Total_Cost)

from $db_output.MHCARECONTACTS_costs_YTD_cur a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

group by  year,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust

-- COMMAND ----------

-- DBTITLE 1,YTD Previous year CWA output

Select year,  
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     sum(Total_Cost)

from $db_output.MHCARECONTACTS_costs_YTD_prev a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

group by  year,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust

-- COMMAND ----------

-- DBTITLE 1,Rolling Quarter - Current Year

Select 'Rolling_qtr_current_year',year,  
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     sum(Total_Cost)

from $db_output.MHCARECONTACTS_costs_YTD_cur a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

where CC_Month  >= DATEADD(MONTH, -2, '$latestmonth_startdate')
and CC_Month <= '$latestmonth_startdate'


group by  year,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust

-- COMMAND ----------

-- DBTITLE 1,Rolling Quarter - Previous Year

Select 'Rolling_qtr_prev_year',year,  
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end as Prov_Type,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust,
     sum(Total_Cost)

from $db_output.MHCARECONTACTS_costs_YTD_prev a
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE

where CC_Month  >= DATEADD(MONTH, -14, '$latestmonth_startdate')
and CC_Month <= DATEADD(MONTH, -12, '$latestmonth_startdate')


group by  year,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end,
     ORGIDPROV,
     c.NAME,
     c.Parent_Trust

-- COMMAND ----------

-- DBTITLE 1,Year to Date and Previous Year to Date Output

CREATE OR REPLACE TEMP VIEW MH_CareContacts AS 

Select Last_Day('$latestmonth_startdate') AS YTD_end,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end AS Provider_Type,
ORGIDPROV AS Provider_Code,
Name AS Provider_NAme,
Parent_Trust,
ServTeamTypeRefToMH,
sum(Care_Contacts) AS Care_Contacts,
Unit_Cost_Updated  AS Unit_Cost,
sum(Care_contacts) * Unit_Cost_updated AS CWA
from
(
select a.*,b.OrgCode,b.Prov_Type,c.Name, c.Parent_Trust,
Case when a.Cost is null then 305.937356071783
    else a.Cost end as Unit_Cost_updated
from MHCARECONTACTS a
--left join $reference_data.calendar_financial_year f on f.start_date <= '$latestmonth_startdate' and f.end_date >= '$latestmonth_startdate'
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE
where 
CC_Month >= add_months(trunc(add_months('$latestmonth_startdate',-3),'year'),3)
and CC_Month <= '$latestmonth_startdate'
) b 

GROUP BY 

Last_Day('$latestmonth_startdate') ,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end ,
ORGIDPROV ,
Name ,
Parent_Trust,
ServTeamTypeRefToMH,
Unit_Cost_Updated  


UNION ALL

SELECT
Last_Day(add_months('$latestmonth_startdate',-12)) AS YTD_end,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end AS Provider_Type,
ORGIDPROV ,
Name ,
Parent_Trust,
ServTeamTypeRefToMH,
sum(Care_Contacts) ,
Unit_Cost_Updated  ,
(sum(Care_contacts) * Unit_Cost_updated) 
from
(

select a.*,b.OrgCode,b.Prov_Type,c.Name,c.Parent_Trust,
Case when a.Cost is null then 305.937356071783
    else a.Cost end as Unit_Cost_updated

from MHCARECONTACTS a
--left join $reference_data.calendar_financial_year f on f.start_date <= '$latestmonth_startdate' and f.end_date >= '$latestmonth_startdate'
left join prov_type b on a.ORGIDPROV = b.OrgCode
left join ORG_DAILY c on a.ORGIDPROV = c.ORG_CODE
where 
CC_Month >= add_months(add_months(trunc(add_months('$latestmonth_startdate',-3),'year'),3),-12)
and CC_Month <= add_months('$latestmonth_startdate',-12)


) b 

GROUP BY 
Last_Day(add_months('$latestmonth_startdate',-12)) ,
CASE WHEN b.OrgCode is null and NAME like '%TRUST' then 'Other Trusts'
     WHEN b.OrgCode is null and NAME not like '%TRUST' then 'Non-NHS providers'
     else b.Prov_Type end ,
ORGIDPROV ,
Name ,
Parent_Trust,
ServTeamTypeRefToMH,
Unit_Cost_Updated

-- COMMAND ----------

INSERT INTO $db_output.MH_Care_Contacts_Productivity_Output
SELECT a.*,b.CWA_PY,a.CWA - b.CWA_PY AS CWA_Change, ROUND(((a.CWA - b.CWA_PY)/b.CWA_PY)*100,2) AS Perc_CWA_Change
FROM MH_CareContacts a
LEFT OUTER JOIN (
                  SELECT Provider_Code AS Provider_Code_PY,ServTeamTypeRefToMH AS ServTeamTypeRefToMH_PY,YTD_End AS YTD_end_PY,CWA AS CWA_PY 
                  FROM MH_CareContacts 
                  WHERE YTD_END = (SELECT MIN(YTD_END) FROM MH_CareContacts)
                  ) b ON a.Provider_Code = b.Provider_Code_PY AND a.ServTeamTypeRefToMH = b.ServTeamTypeRefToMH_PY AND last_day(ADD_MONTHS(a.YTD_End,-12))= b.YTD_END_PY

-- COMMAND ----------

 %md
 /** TEST FOR DATES TO BE DELETED **/
 SELECT '$latestmonth_startdate',add_months(trunc(add_months('$latestmonth_startdate',-3),'year'),3),add_months(add_months(trunc(add_months('$latestmonth_startdate',-3),'year'),3),-12),add_months('$latestmonth_startdate',-12)