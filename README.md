# 19_fabric-financials-onelake-governance

[![CI](https://github.com/kamilsoszka/19_fabric-financials-onelake-governance/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/19_fabric-financials-onelake-governance/actions/workflows/ci.yml)

End-to-end **Microsoft Fabric** financial analytics & data governance solution featuring a schema-enabled Medallion Lakehouse, automated Data Quality assertions, **defense-in-depth security** (**OneLake Security RLS/CLS** + **SQL Analytics Endpoint User's Identity** + **Direct Lake Semantic Model RLS**), a **PBIR v2** executive report with **native IBCS SVG visuals**, and **GitHub Actions CI (`Ruff` + `Pytest`)**.

---

## Architecture & Workspace Governance

```mermaid
flowchart LR
    SRC[Financial_Sample.xlsx] --> NB1[nb_01_lakehouse_medallion_dq]
    NB1 --> BRZ[(bronze.financials_raw<br/>700 rows)]
    BRZ --> SLV[(silver.financials<br/>700 rows, Decimal)]
    SLV --> GLD[(gold Star Schema<br/>fact + 5 dims + dq_run_log)]
    GLD --> OLS[OneLake Security<br/>EMEARegionalReader RLS<br/>CommercialNoCostReader CLS]
    OLS --> SQL[SQL Analytics Endpoint<br/>User's Identity Mode<br/>ols_* synced roles]
    OLS --> SM[19_sm_financials_governance<br/>Direct Lake on OneLake<br/>28 DAX Measures + 3 RLS Roles]
    SM --> RPT[19_rp_financials_executive<br/>PBIR v2 - 4 Pages + IBCS SVG]
```

### Task Flow & Promoted Artifacts
![Workspace Task Flow & Promoted Artifacts](docs/images/01_task_flow_workspace.png)

### End-to-End Lineage
![Fabric Workspace Lineage](docs/images/02_lineage_view.png)

---

## Lakehouse Medallion & Data Quality (`lh_financials`)

Built in `nb_01_lakehouse_medallion_dq` with **Lakehouse Schemas** enabled and **`Promoted`** endorsement:

| Layer | Tables | Key Transformations & Scope |
| --- | --- | --- |
| **Bronze** | `bronze.financials_raw` | Raw ingestion of 700 deal-month records from `Financial_Sample.xlsx`. |
| **Silver** | `silver.financials` | Strict `Decimal` monetary typing, trimmed `Sales` header whitespace, preserved `"None"` in `Discount Band` (700 rows). |
| **Gold** | `gold.fact_financials` (700), `gold.dim_date` (487), `gold.dim_segment` (5), `gold.dim_geography` (5, `EMEA`/`North America`), `gold.dim_product` (6), `gold.dim_discount` (4), `gold.measures_anchor` (1), `gold.dq_run_log` (12) | Kimball Star Schema + 12 automated Data Quality checks (`12/12 PASSED`). |

---

## Defense-in-Depth Security & Verification

### 1. OneLake Security (`lh_financials`) & SQL Analytics Endpoint
- **`DefaultReader` removed** to enforce least-privilege access for Viewer principals.
- **SQL Analytics Endpoint** configured in **`User's identity access mode`** with synced database roles (`ols_emearegionalreader`, `ols_commercialnocostreader`).
- Declarative policy tracked as code in [`governance/onelake_security_roles.json`](governance/onelake_security_roles.json).

| Role | Scope | Enforcement | Synced SQL Role |
| --- | --- | --- | --- |
| `EMEARegionalReader` | Row-Level Security (RLS) | `SELECT * FROM gold.dim_geography WHERE region = 'EMEA'` | `ols_emearegionalreader` |
| `CommercialNoCostReader` | Column-Level Security (CLS) | Hides `cogs`, `profit`, `is_loss_making` (`gold.fact_financials`) & `manufacturing_price` (`gold.dim_product`) | `ols_commercialnocostreader` |

![OneLake Security Roles](docs/images/03_onelake_security_roles.png)

![SQL Analytics Endpoint Synced OLS Roles](docs/images/04_sql_endpoint_ols_roles.png)

### 2. Semantic Model Governance (`19_sm_financials_governance`)
- Mode: **Direct Lake on OneLake** (`Promoted`).
- Governance flags: `discourageImplicitMeasures` enabled, surrogate keys and base fact columns hidden, **28 DAX measures** centralized in `gold_measures` across 5 display folders (`01_Core_Financials`, `02_Unit_Economics`, `03_Discount_&_Loss_Risk`, `04_Time_Intelligence`, and `05_IBCS_Visuals` featuring native **IBCS SVG** `ImageUrl` measures).
- Programmatic RLS verification via `sempy.fabric.evaluate_dax(..., role=...)`:

| Role | Deals | Net Sales | Profit | Visible Geographies | Visible Segments |
| --- | ---: | ---: | ---: | ---: | ---: |
| `NO_RLS (Admin)` | 700 | 118,726,350.26 | 16,893,702.16 | 5 | 5 |
| `RLS_EMEA` | 280 | 47,859,513.10 | 7,461,409.60 | 2 | 5 |
| `RLS_NorthAmerica` | 420 | 70,866,837.16 | 9,432,292.66 | 3 | 5 |
| `RLS_Government_Only` | 300 | 52,504,260.67 | 11,388,173.17 | 5 | 1 |

![Semantic Model DAX RLS Verification](docs/images/05_dax_rls_verification.png)

- T-SQL sanity check in `User's identity` mode (`SQL analytics endpoint`): `fact_rows = 700`, `geo_rows = 5`, `dq_passed_tests = 12`.

---

## Executive PBIR v2 Report (`19_rp_financials_executive`)

Built programmatically via `nb_03_report_builder` using **PBIR v2** (`Promoted`):

### Page 1 — Executive Overview
![Executive Overview](docs/images/06_report_executive_overview.png)

### Page 2 — Profitability & Risk
![Profitability & Risk](docs/images/07_report_profitability_risk.png)

### Page 3 — Markets & Unit Economics
![Markets & Unit Economics](docs/images/08_report_markets_unit_economics.png)

### Page 4 — IBCS Performance
Built with **100% native Power BI visuals + DAX SVG (`ImageUrl`)** (no AppSource custom visuals):
- **IBCS Monthly Column Variance (`AC vs PM`)**: custom SVG column chart comparing Actuals against Prior Month with green/red variance overlays.
- **Monthly Net Sales MoM Variance Bridge**: native `waterfallChart` tracking sequential month-over-month gains and contractions.
- **Segment & Product IBCS Matrix (`AC vs PY Comparable`)**: native `pivotTable` rendering overlaid `AC`/`PY` bars with average benchmark line, diverging `ΔPY` bars, and pinhead `ΔPY%` lollipops (with rank-comment sorting).

![IBCS Performance](docs/images/09_report_ibcs_performance.png)

---

## Repository Structure & CI

```text
.
├── .github/workflows/ci.yml                   # Ruff + Pytest CI pipeline
├── docs/images/                               # Verified architecture, security & PBIR evidence
├── governance/onelake_security_roles.json     # Declarative OneLake RLS/CLS & Semantic Model policy
├── tests/test_governance_and_artifacts.py     # Automated structure, TMDL, PBIR & policy tests
├── lh_financials.Lakehouse/                   # Fabric Lakehouse definition
├── 19_sm_financials_governance.SemanticModel/ # Direct Lake TMDL model & RLS roles
├── 19_rp_financials_executive.Report/         # PBIR v2 4-page report definition (incl. IBCS SVG)
├── nb_01_lakehouse_medallion_dq.Notebook/     # Bronze -> Silver -> Gold + 12 DQ checks
├── nb_02_semantic_model_and_security.Notebook/ # Model provisioning & RLS DAX verification
└── nb_03_report_builder.Notebook/             # Automated PBIR v2 report builder
```

Every push to `main` triggers **GitHub Actions CI**:
- `ruff check tests` & `ruff format --check tests`
- `pytest -v` (validating Fabric items, OneLake security JSON policy, TMDL `discourageImplicitMeasures` + 3 RLS roles + IBCS SVG measures, PBIR 4-page structure, and notebook sources).

---

## License

This project is licensed under the [MIT License](LICENSE).
