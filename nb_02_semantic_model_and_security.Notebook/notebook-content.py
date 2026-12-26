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
SEMANTIC_MODEL_DESC = "Direct Lake on OneLake Executive Financial Model with OneLake Security & TMDL RLS."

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

gold_measures_tmdl = f"""/// Centralized KPI repository (19 governed DAX measures across 4 folders).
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

# CELL ********************

import sempy.fabric as fabric

ds = "19_sm_financials_governance"
print("=== ROLES ===")
display(fabric.get_roles(ds))
print("=== TABLES ===")
display(fabric.list_tables(ds))
print("=== MEASURES ===")
display(fabric.list_measures(ds))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd
import sempy.fabric as fabric

ds = "19_sm_financials_governance"
dax = """
EVALUATE
ROW(
    "Deals", [Deals],
    "NetSales", [Net Sales],
    "Profit", [Profit],
    "GeoRows", COUNTROWS(dim_geography),
    "SegmentRows", COUNTROWS(dim_segment)
)
"""

rows = []
for role_name in [None, "RLS_EMEA", "RLS_NorthAmerica", "RLS_Government_Only"]:
    try:
        df = fabric.evaluate_dax(ds, dax, role=role_name)
        df.insert(0, "Role", role_name or "NO_RLS (Admin)")
        rows.append(df)
    except Exception as e:
        rows.append(pd.DataFrame([{"Role": role_name or "NO_RLS", "Error": str(e)}]))

result_df = pd.concat(rows, ignore_index=True)
display(result_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
