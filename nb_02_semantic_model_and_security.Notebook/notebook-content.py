# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b8ebf6b9-34e3-4a65-a783-cde498d0ec78",
# META       "default_lakehouse_name": "lh_financials",
# META       "default_lakehouse_workspace_id": "8d424610-5107-4e44-a5d4-3ff56b08dd7b",
# META       "known_lakehouses": [
# META         {
# META           "id": "b8ebf6b9-34e3-4a65-a783-cde498d0ec78"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import base64
import json
import time
import sempy.fabric as fabric

# ==============================================================================
# 1. KONFIGURACJA
# ==============================================================================
LAKEHOUSE_NAME = "lh_financials"
SEMANTIC_MODEL_NAME = "19_sm_financials_governance"
SEMANTIC_MODEL_DESC = "Direct Lake on OneLake Executive Financial Model with OneLake Security, TMDL RLS & IBCS SVG."

client = fabric.FabricRestClient()
ws_id = fabric.get_workspace_id()
lh_id = fabric.resolve_item_id(LAKEHOUSE_NAME, type="Lakehouse", workspace=ws_id)

print(f"Workspace ID: {ws_id}")
print(f"Lakehouse ID: {lh_id}")


def b64_text(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("utf-8")


def b64_json(obj: dict) -> str:
    return b64_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))


def wait_for_lro(resp):
    if resp.status_code in (200, 201):
        return resp
    if resp.status_code == 202:
        loc = resp.headers.get("Location")
        retry_after = int(resp.headers.get("Retry-After", "3"))
        rel_loc = loc.replace("https://api.fabric.microsoft.com/", "")
        while True:
            time.sleep(max(retry_after, 2))
            status_resp = client.get(rel_loc)
            data = status_resp.json()
            state = data.get("status")
            print(f"LRO status: {state}")
            if state == "Succeeded":
                return status_resp
            if state in ("Failed", "Cancelled"):
                print("FAILURE DETAILS:", json.dumps(data, ensure_ascii=False))
                raise RuntimeError(f"Operation failed: {data.get('error')}")
    raise RuntimeError(f"HTTP {resp.status_code}: {resp.text}")


# ==============================================================================
# 2. DEFINICJA TMDL (DIRECT LAKE ON ONELAKE + schemaName: gold)
# ==============================================================================
database_tmdl = """database
\tcompatibilityLevel: 1604
"""

model_tmdl = """model Model
\tculture: en-US
\tdefaultPowerBIDataSourceVersion: powerBI_V3
\tdiscourageImplicitMeasures
\tsourceQueryCulture: en-US
\tdataAccessOptions
\t\tlegacyRedirects
\t\treturnErrorValuesAsNull

annotation __PBI_TimeIntelligenceEnabled = 0

ref table dim_date
ref table dim_segment
ref table dim_geography
ref table dim_product
ref table dim_discount
ref table fact_financials
ref table gold_measures
ref role RLS_EMEA
ref role RLS_NorthAmerica
ref role RLS_Government_Only
"""

expressions_tmdl = f"""expression 'DirectLake - {LAKEHOUSE_NAME}' =
\t\tlet
\t\t    Source = AzureStorage.DataLake("https://onelake.dfs.fabric.microsoft.com/{ws_id}/{lh_id}", [HierarchicalNavigation = true])
\t\tin
\t\t    Source
\tannotation PBI_IncludeFutureArtifacts = False
"""

relationships_tmdl = """relationship rel_fact_date
\tfromColumn: fact_financials.date_key
\ttoColumn: dim_date.date_key

relationship rel_fact_segment
\tfromColumn: fact_financials.segment_key
\ttoColumn: dim_segment.segment_key

relationship rel_fact_geography
\tfromColumn: fact_financials.geography_key
\ttoColumn: dim_geography.geography_key

relationship rel_fact_product
\tfromColumn: fact_financials.product_key
\ttoColumn: dim_product.product_key

relationship rel_fact_discount
\tfromColumn: fact_financials.discount_key
\ttoColumn: dim_discount.discount_key
"""

dim_date_tmdl = f"""/// Continuous corporate calendar (2013-09-01 to 2014-12-31). Note: 2013 covers Sep-Dec only.
table dim_date
\tdataCategory: Time

\tcolumn date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: date_key

\tcolumn date
\t\tdataType: dateTime
\t\tisKey
\t\tformatString: yyyy-mm-dd
\t\tsummarizeBy: none
\t\tsourceColumn: date

\tcolumn year
\t\tdataType: int64
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: year

\tcolumn quarter
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: quarter
\t\tsortByColumn: quarter_number

\tcolumn quarter_number
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: quarter_number

\tcolumn month_number
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: month_number

\tcolumn month_name
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: month_name
\t\tsortByColumn: month_number

\tcolumn month_short
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: month_short
\t\tsortByColumn: month_number

\tcolumn year_month
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: year_month

\tcolumn is_complete_year
\t\tdataType: boolean
\t\tsummarizeBy: none
\t\tsourceColumn: is_complete_year

\tpartition dim_date = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_date
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

dim_segment_tmdl = f"""/// Customer market segments (Government, Midmarket, Channel Partners, Enterprise, Small Business).
table dim_segment

\tcolumn segment_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: segment_key

\tcolumn segment_name
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: segment_name

\tpartition dim_segment = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_segment
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

dim_geography_tmdl = f"""/// Operating markets grouped into EMEA and North America regions.
table dim_geography

\tcolumn geography_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: geography_key

\tcolumn country_name
\t\tdataType: string
\t\tdataCategory: Country
\t\tsummarizeBy: none
\t\tsourceColumn: country_name

\tcolumn region
\t\tdataType: string
\t\tdataCategory: Continent
\t\tsummarizeBy: none
\t\tsourceColumn: region

\tpartition dim_geography = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_geography
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

dim_product_tmdl = f"""/// Product catalog with unit manufacturing cost.
table dim_product

\tcolumn product_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: product_key

\tcolumn product_name
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: product_name

\tcolumn manufacturing_price
\t\tdataType: decimal
\t\tformatString: $#,##0.00
\t\tsummarizeBy: none
\t\tsourceColumn: manufacturing_price

\tpartition dim_product = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_product
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

dim_discount_tmdl = f"""/// Discount tier dimension ordered from None to High.
table dim_discount

\tcolumn discount_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: discount_key

\tcolumn discount_band
\t\tdataType: string
\t\tsummarizeBy: none
\t\tsourceColumn: discount_band
\t\tsortByColumn: discount_tier_order

\tcolumn discount_tier_order
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: discount_tier_order

\tpartition dim_discount = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_discount
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

fact_financials_tmdl = f"""/// Monthly sales & P&L fact table (700 governed deal-month rows). Raw columns hidden to enforce DAX measures.
table fact_financials

\tcolumn date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: date_key

\tcolumn segment_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: segment_key

\tcolumn geography_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: geography_key

\tcolumn product_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: product_key

\tcolumn discount_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: discount_key

\tcolumn units_sold
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: units_sold

\tcolumn sale_price
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: sale_price

\tcolumn gross_sales
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: gross_sales

\tcolumn discounts
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: discounts

\tcolumn net_sales
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: net_sales

\tcolumn cogs
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: cogs

\tcolumn profit
\t\tdataType: decimal
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: profit

\tcolumn is_loss_making
\t\tdataType: int64
\t\tisHidden
\t\tsummarizeBy: none
\t\tsourceColumn: is_loss_making

\tpartition fact_financials = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: fact_financials
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

gold_measures_tmdl = f"""/// Centralized KPI repository (28 governed DAX measures across 5 folders, including IBCS SVG).
table gold_measures

\t/// Total net revenue after discounts (Gross Sales - Discounts).
\tmeasure 'Net Sales' = SUM(fact_financials[net_sales])
\t\tformatString: $#,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Total revenue before applying customer discounts.
\tmeasure 'Gross Sales' = SUM(fact_financials[gross_sales])
\t\tformatString: $#,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Total discount value granted to customers.
\tmeasure Discounts = SUM(fact_financials[discounts])
\t\tformatString: $#,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Effective discount rate (Discounts / Gross Sales).
\tmeasure 'Discount %' = DIVIDE([Discounts], [Gross Sales])
\t\tformatString: 0.00%
\t\tdisplayFolder: 01_Core_Financials

\t/// Total Cost of Goods Sold.
\tmeasure COGS = SUM(fact_financials[cogs])
\t\tformatString: $#,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Operating profit (Net Sales - COGS).
\tmeasure Profit = SUM(fact_financials[profit])
\t\tformatString: $#,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Operating profit margin percentage (Profit / Net Sales).
\tmeasure 'Profit Margin %' = DIVIDE([Profit], [Net Sales])
\t\tformatString: 0.00%
\t\tdisplayFolder: 01_Core_Financials

\t/// Total units sold across transactions.
\tmeasure 'Units Sold' = SUM(fact_financials[units_sold])
\t\tformatString: #,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Number of deal-month records.
\tmeasure Deals = COUNTROWS(fact_financials)
\t\tformatString: #,##0
\t\tdisplayFolder: 01_Core_Financials

\t/// Realized Average Selling Price per unit (Net Sales / Units Sold).
\tmeasure 'Avg Selling Price' = DIVIDE([Net Sales], [Units Sold])
\t\tformatString: $#,##0.00
\t\tdisplayFolder: 02_Unit_Economics

\t/// Average Cost of Goods Sold per unit.
\tmeasure 'COGS per Unit' = DIVIDE([COGS], [Units Sold])
\t\tformatString: $#,##0.00
\t\tdisplayFolder: 02_Unit_Economics

\t/// Average operating profit generated per unit sold.
\tmeasure 'Profit per Unit' = DIVIDE([Profit], [Units Sold])
\t\tformatString: $#,##0.00
\t\tdisplayFolder: 02_Unit_Economics

\t/// Average Net Sales per deal record.
\tmeasure 'Avg Deal Size' = DIVIDE([Net Sales], [Deals])
\t\tformatString: $#,##0
\t\tdisplayFolder: 02_Unit_Economics

\t/// Count of deal records generating negative profit.
\tmeasure 'Loss-Making Deals' = CALCULATE(COUNTROWS(fact_financials), fact_financials[is_loss_making] = 1)
\t\tformatString: #,##0
\t\tdisplayFolder: 03_Discount_&_Loss_Risk

\t/// Total negative profit sum from loss-making deals.
\tmeasure 'Loss Exposure' = CALCULATE([Profit], fact_financials[is_loss_making] = 1)
\t\tformatString: $#,##0
\t\tdisplayFolder: 03_Discount_&_Loss_Risk

\t/// Net Sales in the same period of the prior year.
\tmeasure 'Net Sales PY' = CALCULATE([Net Sales], SAMEPERIODLASTYEAR(dim_date[date]))
\t\tformatString: $#,##0
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Year-over-Year Net Sales growth rate. Note: 2013 data starts in September.
\tmeasure 'Net Sales YoY %' = DIVIDE([Net Sales] - [Net Sales PY], [Net Sales PY])
\t\tformatString: +0.0%;-0.0%;0.0%
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Net Sales in the previous month.
\tmeasure 'Net Sales PM' = CALCULATE([Net Sales], DATEADD(dim_date[date], -1, MONTH))
\t\tformatString: $#,##0
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Month-over-Month Net Sales growth rate.
\tmeasure 'Net Sales MoM %' = DIVIDE([Net Sales] - [Net Sales PM], [Net Sales PM])
\t\tformatString: +0.0%;-0.0%;0.0%
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Month-over-Month Net Sales absolute variance (Net Sales - Net Sales PM).
\tmeasure 'Net Sales MoM Delta' = ```
\t\t\tVAR _ac = [Net Sales]
\t\t\tVAR _pm = [Net Sales PM]
\t\t\tRETURN
\t\t\t\tIF(NOT ISBLANK(_ac) && NOT ISBLANK(_pm), _ac - _pm)
\t\t```
\t\tformatString: +$#,##0;-$#,##0;$0
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Net Sales restricted to months that also have Prior Year data (apples-to-apples YoY).
\tmeasure 'Net Sales AC Comparable' = ```
\t\t\tSUMX(
\t\t\t\tVALUES(dim_date[year_month]),
\t\t\t\tVAR _py = [Net Sales PY]
\t\t\t\tRETURN IF(NOT ISBLANK(_py) && _py <> 0, [Net Sales], BLANK())
\t\t\t)
\t\t```
\t\tformatString: $#,##0
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Comparable Year-over-Year Net Sales absolute variance.
\tmeasure 'Net Sales Delta PY' = ```
\t\t\tVAR _ac = [Net Sales AC Comparable]
\t\t\tVAR _py = [Net Sales PY]
\t\t\tRETURN
\t\t\t\tIF(NOT ISBLANK(_ac) && NOT ISBLANK(_py), _ac - _py)
\t\t```
\t\tformatString: +$#,##0;-$#,##0;$0
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Comparable Year-over-Year Net Sales relative variance %.
\tmeasure 'Net Sales Delta PY %' = DIVIDE([Net Sales Delta PY], [Net Sales PY])
\t\tformatString: +0.0%;-0.0%;0.0%
\t\tdisplayFolder: 04_Time_Intelligence

\t/// Shared CSS style block for IBCS SVG measures.
\tmeasure 'IBCS SVG Style' = ```
\t\t\t"<style><![CDATA[text{{font-family:'Segoe UI',sans-serif;font-size:10.5px;alignment-baseline:middle;}}]]></style>"
\t\t```
\t\tisHidden
\t\tdisplayFolder: 05_IBCS_Visuals

\t/// IBCS Matrix SVG column: overlaid AC (black) and PY (grey) bars with average line and rank sort key.
\tmeasure 'IBCS AC vs PY SVG' = ```
\t\t\tVAR _IsProd = ISINSCOPE(dim_product[product_name])
\t\t\tVAR _IsSeg = ISINSCOPE(dim_segment[segment_name])
\t\t\tVAR _AvgSeg = AVERAGEX(ALLSELECTED(dim_segment[segment_name]), [Net Sales AC Comparable])
\t\t\tVAR _AvgProd = AVERAGEX(SUMMARIZE(ALLSELECTED(fact_financials), dim_segment[segment_name], dim_product[product_name]), [Net Sales AC Comparable])
\t\t\tVAR _AvgRef = IF(_IsProd, _AvgProd, _AvgSeg)
\t\t\tVAR _ValueAC = IF(_IsProd || _IsSeg, [Net Sales AC Comparable], _AvgSeg)
\t\t\tVAR _ValuePY = IF(_IsProd || _IsSeg, [Net Sales PY], AVERAGEX(ALLSELECTED(dim_segment[segment_name]), [Net Sales PY]))
\t\t\tVAR _FontWeight = IF(_IsProd || _IsSeg, "normal", "bold")
\t\t\tVAR _MaxProd = MAXX(SUMMARIZE(ALLSELECTED(fact_financials), dim_segment[segment_name], dim_product[product_name]), MAX([Net Sales AC Comparable], [Net Sales PY]))
\t\t\tVAR _MaxSeg = MAXX(ALLSELECTED(dim_segment[segment_name]), MAX([Net Sales AC Comparable], [Net Sales PY]))
\t\t\tVAR _MaxVal = DIVIDE(IF(_IsProd, _MaxProd, _MaxSeg), 0.72)
\t\t\tVAR _WAvg = FORMAT(DIVIDE(_AvgRef, _MaxVal), "0.0%", "en-US")
\t\t\tVAR _WAC = FORMAT(DIVIDE(_ValueAC, _MaxVal), "0.0%", "en-US")
\t\t\tVAR _WPY = FORMAT(DIVIDE(_ValuePY, _MaxVal), "0.0%", "en-US")
\t\t\tVAR _LabelAC = FORMAT(DIVIDE(_ValueAC, 1000000), "#,0.0", "en-US") & "M"
\t\t\tVAR _Rank = 100000 + IF(_IsProd, RANKX(ALLSELECTED(dim_product[product_name]), [Net Sales AC Comparable], , ASC), RANKX(ALLSELECTED(dim_segment[segment_name]), [Net Sales AC Comparable], , ASC))
\t\t\tVAR _Svg = "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 165 30' width='165' height='30'>"
\t\t\t\t& "<!-- " & _Rank & " -->"
\t\t\t\t& "<line x1='" & _WAvg & "' x2='" & _WAvg & "' y1='0%' y2='100%' stroke='#0F172A' stroke-width='1'/>"
\t\t\t\t& "<rect y='4%' x='0%' width='" & _WPY & "' height='62%' fill='#CBD5E1'/>"
\t\t\t\t& "<rect y='20%' x='0%' width='" & _WAC & "' height='62%' fill='#1E293B'/>"
\t\t\t\t& "<text x='" & _WAC & "' dx='4' y='54%' font-weight='" & _FontWeight & "' fill='#0F172A'>" & _LabelAC & "</text>"
\t\t\t\t& [IBCS SVG Style]
\t\t\t\t& "</svg>"
\t\t\tRETURN
\t\t\t\tIF(ISBLANK(_ValueAC), BLANK(), "data:image/svg+xml;utf8," & SUBSTITUTE(SUBSTITUTE(_Svg, "%", "%25"), "#", "%23"))
\t\t```
\t\tdataCategory: ImageUrl
\t\tdisplayFolder: 05_IBCS_Visuals

\t/// IBCS Matrix SVG column: diverging absolute YoY variance bars (green positive, red negative).
\tmeasure 'IBCS Delta PY SVG' = ```
\t\t\tVAR _IsProd = ISINSCOPE(dim_product[product_name])
\t\t\tVAR _IsSeg = ISINSCOPE(dim_segment[segment_name])
\t\t\tVAR _AvgSeg = AVERAGEX(ALLSELECTED(dim_segment[segment_name]), [Net Sales Delta PY])
\t\t\tVAR _Value = IF(_IsProd || _IsSeg, [Net Sales Delta PY], _AvgSeg)
\t\t\tVAR _FontWeight = IF(_IsProd || _IsSeg, "normal", "bold")
\t\t\tVAR _MaxProd = MAXX(SUMMARIZE(ALLSELECTED(fact_financials), dim_segment[segment_name], dim_product[product_name]), ABS([Net Sales Delta PY]))
\t\t\tVAR _MaxSeg = MAXX(ALLSELECTED(dim_segment[segment_name]), ABS([Net Sales Delta PY]))
\t\t\tVAR _MaxVal = IF(_IsProd, _MaxProd, _MaxSeg)
\t\t\tVAR _WNum = MIN(DIVIDE(ABS(_Value), _MaxVal) * 0.34, 0.34)
\t\t\tVAR _Width = FORMAT(_WNum, "0.0%", "en-US")
\t\t\tVAR _BarColor = IF(_Value >= 0, "#008E96", "#EF4444")
\t\t\tVAR _X = IF(_Value >= 0, "50%", FORMAT(0.5 - _WNum, "0.0%", "en-US"))
\t\t\tVAR _XText = IF(_Value >= 0, FORMAT(0.5 + _WNum, "0.0%", "en-US"), _X)
\t\t\tVAR _Anchor = IF(_Value >= 0, "start", "end")
\t\t\tVAR _DX = IF(_Value >= 0, "4", "-4")
\t\t\tVAR _Label = IF(_Value >= 0, "+", "") & FORMAT(DIVIDE(_Value, 1000000), "#,0.0", "en-US") & "M"
\t\t\tVAR _Rank = 100000 + IF(_IsProd, RANKX(ALLSELECTED(dim_product[product_name]), [Net Sales Delta PY], , ASC), RANKX(ALLSELECTED(dim_segment[segment_name]), [Net Sales Delta PY], , ASC))
\t\t\tVAR _Svg = "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 165 30' width='165' height='30'>"
\t\t\t\t& "<!-- " & _Rank & " -->"
\t\t\t\t& "<line x1='50%' x2='50%' y1='0%' y2='100%' stroke='#94A3B8' stroke-width='1'/>"
\t\t\t\t& "<rect y='24%' x='" & _X & "' width='" & _Width & "' height='52%' fill='" & _BarColor & "'/>"
\t\t\t\t& "<text text-anchor='" & _Anchor & "' x='" & _XText & "' dx='" & _DX & "' y='54%' font-weight='" & _FontWeight & "' fill='#0F172A'>" & _Label & "</text>"
\t\t\t\t& [IBCS SVG Style]
\t\t\t\t& "</svg>"
\t\t\tRETURN
\t\t\t\tIF(ISBLANK(_Value), BLANK(), "data:image/svg+xml;utf8," & SUBSTITUTE(SUBSTITUTE(_Svg, "%", "%25"), "#", "%23"))
\t\t```
\t\tdataCategory: ImageUrl
\t\tdisplayFolder: 05_IBCS_Visuals

\t/// IBCS Matrix SVG column: diverging relative YoY % pinhead / lollipop chart.
\tmeasure 'IBCS Delta PY Pct SVG' = ```
\t\t\tVAR _IsProd = ISINSCOPE(dim_product[product_name])
\t\t\tVAR _IsSeg = ISINSCOPE(dim_segment[segment_name])
\t\t\tVAR _AvgSeg = AVERAGEX(ALLSELECTED(dim_segment[segment_name]), [Net Sales Delta PY %])
\t\t\tVAR _Value = IF(_IsProd || _IsSeg, [Net Sales Delta PY %], _AvgSeg)
\t\t\tVAR _FontWeight = IF(_IsProd || _IsSeg, "normal", "bold")
\t\t\tVAR _MaxProd = MAXX(SUMMARIZE(ALLSELECTED(fact_financials), dim_segment[segment_name], dim_product[product_name]), ABS([Net Sales Delta PY %]))
\t\t\tVAR _MaxSeg = MAXX(ALLSELECTED(dim_segment[segment_name]), ABS([Net Sales Delta PY %]))
\t\t\tVAR _MaxVal = IF(_IsProd, _MaxProd, _MaxSeg)
\t\t\tVAR _WNum = MIN(DIVIDE(ABS(_Value), _MaxVal) * 0.31, 0.31)
\t\t\tVAR _Width = FORMAT(_WNum, "0.0%", "en-US")
\t\t\tVAR _BarColor = IF(_Value >= 0, "#008E96", "#EF4444")
\t\t\tVAR _X = IF(_Value >= 0, "50%", FORMAT(0.5 - _WNum, "0.0%", "en-US"))
\t\t\tVAR _XPin = IF(_Value >= 0, FORMAT(0.5 + _WNum - 3 / 165, "0.0%", "en-US"), FORMAT(0.5 - _WNum - 3 / 165, "0.0%", "en-US"))
\t\t\tVAR _XText = IF(_Value >= 0, FORMAT(0.5 + _WNum, "0.0%", "en-US"), _X)
\t\t\tVAR _Anchor = IF(_Value >= 0, "start", "end")
\t\t\tVAR _DX = IF(_Value >= 0, "6", "-6")
\t\t\tVAR _Label = IF(_Value >= 0, "+", "") & FORMAT(_Value * 100, "0", "en-US") & "%"
\t\t\tVAR _Rank = 100000 + IF(_IsProd, RANKX(ALLSELECTED(dim_product[product_name]), [Net Sales Delta PY %], , ASC), RANKX(ALLSELECTED(dim_segment[segment_name]), [Net Sales Delta PY %], , ASC))
\t\t\tVAR _Svg = "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 165 30' width='165' height='30'>"
\t\t\t\t& "<!-- " & _Rank & " -->"
\t\t\t\t& "<line x1='50%' x2='50%' y1='0%' y2='100%' stroke='#94A3B8' stroke-width='1'/>"
\t\t\t\t& "<rect y='45%' x='" & _X & "' width='" & _Width & "' height='10%' fill='" & _BarColor & "'/>"
\t\t\t\t& "<rect y='38%' x='" & _XPin & "' width='6' height='24%' fill='#0F172A'/>"
\t\t\t\t& "<text text-anchor='" & _Anchor & "' x='" & _XText & "' dx='" & _DX & "' y='54%' font-weight='" & _FontWeight & "' fill='#0F172A'>" & _Label & "</text>"
\t\t\t\t& [IBCS SVG Style]
\t\t\t\t& "</svg>"
\t\t\tRETURN
\t\t\t\tIF(ISBLANK(_Value), BLANK(), "data:image/svg+xml;utf8," & SUBSTITUTE(SUBSTITUTE(_Svg, "%", "%25"), "#", "%23"))
\t\t```
\t\tdataCategory: ImageUrl
\t\tdisplayFolder: 05_IBCS_Visuals

\t/// IBCS Monthly Column Chart SVG: outlined Prior Month (PM) vs solid Actual (AC) with green/red delta overlay & %.
\tmeasure 'IBCS Monthly Column SVG' = ```
\t\t\tVAR _Months = SUMMARIZE(ALLSELECTED(dim_date[year_month]), dim_date[year_month])
\t\t\tVAR _Count = COUNTROWS(_Months)
\t\t\tVAR _PlotW = 500
\t\t\tVAR _PlotH = 140
\t\t\tVAR _BaseY = 152
\t\t\tVAR _MaxVal = MAXX(_Months, MAX([Net Sales], [Net Sales PM])) * 1.18
\t\t\tVAR _SlotW = DIVIDE(_PlotW - 20, MAX(_Count, 1))
\t\t\tVAR _BarW = MIN(13, _SlotW * 0.35)
\t\t\tVAR _Bars =
\t\t\t\tCONCATENATEX(
\t\t\t\t\t_Months,
\t\t\t\t\tVAR _ym = dim_date[year_month]
\t\t\t\t\tVAR _idx = COUNTROWS(FILTER(_Months, dim_date[year_month] < _ym))
\t\t\t\t\tVAR _ac = [Net Sales]
\t\t\t\t\tVAR _pm = [Net Sales PM]
\t\t\t\t\tVAR _pct = [Net Sales MoM %]
\t\t\t\t\tVAR _x0 = 12 + _idx * _SlotW
\t\t\t\t\tVAR _hAC = INT(DIVIDE(_ac, _MaxVal) * _PlotH)
\t\t\t\t\tVAR _hPM = INT(DIVIDE(_pm, _MaxVal) * _PlotH)
\t\t\t\t\tVAR _yAC = _BaseY - _hAC
\t\t\t\t\tVAR _yPM = _BaseY - _hPM
\t\t\t\t\tVAR _yTop = MIN(_yAC, _yPM)
\t\t\t\t\tVAR _hDiff = MAX(ABS(_yAC - _yPM), 1)
\t\t\t\t\tVAR _diffColor = IF(_ac >= _pm, "#008E96", "#EF4444")
\t\t\t\t\tVAR _pctText = IF(ISBLANK(_pct), "", IF(_pct >= 0, "+", "") & FORMAT(_pct * 100, "0", "en-US") & "%")
\t\t\t\t\tVAR _mLabel = RIGHT(_ym, 5)
\t\t\t\t\tRETURN
\t\t\t\t\t\t"<rect x='" & FORMAT(_x0, "0.0", "en-US") & "' y='" & _yPM & "' width='" & FORMAT(_BarW, "0.0", "en-US") & "' height='" & MAX(_hPM, 1) & "' fill='#FFFFFF' stroke='#475569' stroke-width='1'/>"
\t\t\t\t\t\t& "<rect x='" & FORMAT(_x0 + _BarW + 1.5, "0.0", "en-US") & "' y='" & _yAC & "' width='" & FORMAT(_BarW, "0.0", "en-US") & "' height='" & MAX(_hAC, 1) & "' fill='#1E293B'/>"
\t\t\t\t\t\t& IF(
\t\t\t\t\t\t\tNOT ISBLANK(_pm),
\t\t\t\t\t\t\t"<rect x='" & FORMAT(_x0 + _BarW - 1, "0.0", "en-US") & "' y='" & _yTop & "' width='4' height='" & _hDiff & "' fill='" & _diffColor & "'/>"
\t\t\t\t\t\t\t& "<text x='" & FORMAT(_x0 + _BarW + 1, "0.0", "en-US") & "' y='" & MAX(_yTop - 5, 10) & "' text-anchor='middle' font-family='Segoe UI' font-size='7.5px' font-weight='bold' fill='" & _diffColor & "'>" & _pctText & "</text>",
\t\t\t\t\t\t\t""
\t\t\t\t\t\t)
\t\t\t\t\t\t& "<text x='" & FORMAT(_x0 + _BarW, "0.0", "en-US") & "' y='165' text-anchor='middle' font-family='Segoe UI' font-size='7.5px' fill='#475569'>" & _mLabel & "</text>",
\t\t\t\t\t"",
\t\t\t\t\tdim_date[year_month],
\t\t\t\t\tASC
\t\t\t\t)
\t\t\tVAR _Svg = "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 510 175' width='510' height='175'>"
\t\t\t\t& "<line x1='8' x2='502' y1='152' y2='152' stroke='#334155' stroke-width='1.2'/>"
\t\t\t\t& _Bars
\t\t\t\t& "<rect x='12' y='4' width='8' height='8' fill='#FFFFFF' stroke='#475569' stroke-width='1'/>"
\t\t\t\t& "<text x='24' y='11' font-family='Segoe UI' font-size='8.5px' font-weight='bold' fill='#475569'>PM</text>"
\t\t\t\t& "<rect x='46' y='4' width='8' height='8' fill='#1E293B'/>"
\t\t\t\t& "<text x='58' y='11' font-family='Segoe UI' font-size='8.5px' font-weight='bold' fill='#1E293B'>AC</text>"
\t\t\t\t& "</svg>"
\t\t\tRETURN
\t\t\t\tIF(_Count = 0 || ISBLANK(_MaxVal) || _MaxVal = 0, BLANK(), "data:image/svg+xml;utf8," & SUBSTITUTE(SUBSTITUTE(_Svg, "%", "%25"), "#", "%23"))
\t\t```
\t\tdataCategory: ImageUrl
\t\tdisplayFolder: 05_IBCS_Visuals

\tcolumn _measure_anchor
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tsummarizeBy: none
\t\tsourceColumn: _measure_anchor

\tpartition gold_measures = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: measures_anchor
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - {LAKEHOUSE_NAME}'
"""

role_emea_tmdl = """role RLS_EMEA
\tmodelPermission: read

\ttablePermission dim_geography = 'dim_geography'[region] = "EMEA"
"""

role_na_tmdl = """role RLS_NorthAmerica
\tmodelPermission: read

\ttablePermission dim_geography = 'dim_geography'[region] = "North America"
"""

role_gov_tmdl = """role RLS_Government_Only
\tmodelPermission: read

\ttablePermission dim_segment = 'dim_segment'[segment_name] = "Government"
"""

pbism_json = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
    "version": "5.0",
    "settings": {"qnaEnabled": False},
}

platform_json = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
    "metadata": {
        "type": "SemanticModel",
        "displayName": SEMANTIC_MODEL_NAME,
        "description": SEMANTIC_MODEL_DESC,
    },
    "config": {
        "version": "2.0",
        "logicalId": "00000000-0000-0000-0000-000000000000",
    },
}

tmdl_parts = [
    {"path": ".platform", "payload": b64_json(platform_json), "payloadType": "InlineBase64"},
    {"path": "definition.pbism", "payload": b64_json(pbism_json), "payloadType": "InlineBase64"},
    {"path": "definition/database.tmdl", "payload": b64_text(database_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/model.tmdl", "payload": b64_text(model_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/expressions.tmdl", "payload": b64_text(expressions_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/relationships.tmdl", "payload": b64_text(relationships_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/dim_date.tmdl", "payload": b64_text(dim_date_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/dim_segment.tmdl", "payload": b64_text(dim_segment_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/dim_geography.tmdl", "payload": b64_text(dim_geography_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/dim_product.tmdl", "payload": b64_text(dim_product_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/dim_discount.tmdl", "payload": b64_text(dim_discount_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/fact_financials.tmdl", "payload": b64_text(fact_financials_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/tables/gold_measures.tmdl", "payload": b64_text(gold_measures_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/roles/RLS_EMEA.tmdl", "payload": b64_text(role_emea_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/roles/RLS_NorthAmerica.tmdl", "payload": b64_text(role_na_tmdl), "payloadType": "InlineBase64"},
    {"path": "definition/roles/RLS_Government_Only.tmdl", "payload": b64_text(role_gov_tmdl), "payloadType": "InlineBase64"},
]

existing_models = client.get(f"v1/workspaces/{ws_id}/semanticModels").json().get("value", [])
existing_sm = next((m for m in existing_models if m["displayName"] == SEMANTIC_MODEL_NAME), None)

if existing_sm is None:
    print(f"Creating Direct Lake Semantic Model '{SEMANTIC_MODEL_NAME}'...")
    resp = client.post(
        f"v1/workspaces/{ws_id}/semanticModels",
        json={"displayName": SEMANTIC_MODEL_NAME, "description": SEMANTIC_MODEL_DESC, "definition": {"parts": tmdl_parts}},
    )
    wait_for_lro(resp)
    models_after = client.get(f"v1/workspaces/{ws_id}/semanticModels").json().get("value", [])
    model_id = next(m["id"] for m in models_after if m["displayName"] == SEMANTIC_MODEL_NAME)
else:
    model_id = existing_sm["id"]
    print(f"Updating Direct Lake Semantic Model '{SEMANTIC_MODEL_NAME}' ({model_id})...")
    resp = client.post(
        f"v1/workspaces/{ws_id}/semanticModels/{model_id}/updateDefinition",
        json={"definition": {"parts": [p for p in tmdl_parts if p["path"] != ".platform"]}},
    )
    wait_for_lro(resp)

print(f"Framing Direct Lake model '{SEMANTIC_MODEL_NAME}'...")
fabric.refresh_dataset(dataset=SEMANTIC_MODEL_NAME, workspace=ws_id)
print("Semantic Model ready!")

# ==============================================================================
# 3. ONELAKE SECURITY REST API (RLS + CLS DLA SCHEMATU gold)
# ==============================================================================
gold_tables = [
    "/Tables/gold/dim_date",
    "/Tables/gold/dim_segment",
    "/Tables/gold/dim_geography",
    "/Tables/gold/dim_product",
    "/Tables/gold/dim_discount",
    "/Tables/gold/fact_financials",
    "/Tables/gold/measures_anchor",
]

onelake_roles = [
    {
        "name": "EMEA_Regional_Reader",
        "kind": "Policy",
        "decisionRules": [
            {
                "effect": "Permit",
                "permission": [
                    {"attributeName": "Path", "attributeValueIncludedIn": gold_tables},
                    {"attributeName": "Action", "attributeValueIncludedIn": ["Read"]},
                ],
                "constraints": {
                    "rows": [
                        {
                            "tablePath": "/Tables/gold/dim_geography",
                            "value": "SELECT * FROM gold.dim_geography WHERE region = 'EMEA'",
                        }
                    ]
                },
            }
        ],
    },
    {
        "name": "Commercial_NoCost_Reader",
        "kind": "Policy",
        "decisionRules": [
            {
                "effect": "Permit",
                "permission": [
                    {"attributeName": "Path", "attributeValueIncludedIn": gold_tables},
                    {"attributeName": "Action", "attributeValueIncludedIn": ["Read"]},
                ],
                "constraints": {
                    "columns": [
                        {
                            "tablePath": "/Tables/gold/fact_financials",
                            "columnNames": [
                                "date_key",
                                "segment_key",
                                "geography_key",
                                "product_key",
                                "discount_key",
                                "units_sold",
                                "sale_price",
                                "gross_sales",
                                "discounts",
                                "net_sales",
                            ],
                            "columnEffect": "Permit",
                            "columnAction": ["Read"],
                        },
                        {
                            "tablePath": "/Tables/gold/dim_product",
                            "columnNames": ["product_key", "product_name"],
                            "columnEffect": "Permit",
                            "columnAction": ["Read"],
                        },
                    ]
                },
            }
        ],
    },
]

print("\nApplying OneLake Security roles (RLS + CLS) via Fabric Core REST API...")
for role_payload in onelake_roles:
    try:
        r = client.post(
            f"v1/workspaces/{ws_id}/items/{lh_id}/dataAccessRoles?dataAccessRoleConflictPolicy=Overwrite&preview=true",
            json=role_payload,
        )
        print(f"Role '{role_payload['name']}' -> HTTP {r.status_code}")
        if r.status_code not in (200, 201):
            print("Response:", r.text)
    except Exception as ex:
        print(f"OneLake Security API note for '{role_payload['name']}': {ex}")

try:
    roles_check = client.get(f"v1/workspaces/{ws_id}/items/{lh_id}/dataAccessRoles?preview=true").json()
    print("\nCurrent OneLake Data Access Roles:")
    print(json.dumps(roles_check, indent=2))
except Exception as ex:
    print("Could not list OneLake roles:", ex)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
