import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

EXPECTED_FABRIC_ITEMS = [
    "19_rp_financials_executive.Report",
    "19_sm_financials_governance.SemanticModel",
    "lh_financials.Lakehouse",
    "nb_01_lakehouse_medallion_dq.Notebook",
    "nb_02_semantic_model_and_security.Notebook",
    "nb_03_report_builder.Notebook",
]


def test_fabric_workspace_items_exist() -> None:
    for item in EXPECTED_FABRIC_ITEMS:
        assert (ROOT / item).is_dir(), f"Missing Fabric item: {item}"


def test_onelake_security_policy_file() -> None:
    policy_path = ROOT / "governance" / "onelake_security_roles.json"
    assert policy_path.is_file(), "Missing governance/onelake_security_roles.json"

    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    assert policy["lakehouse"] == "lh_financials"
    assert policy["sql_analytics_endpoint_access_mode"] == "UsersIdentity"
    assert policy["default_reader_removed"] is True

    roles = {r["name"]: r for r in policy["onelake_security_roles"]}
    assert {"EMEARegionalReader", "CommercialNoCostReader"} <= roles.keys()

    emea_rls = roles["EMEARegionalReader"]["rls_rules"]
    assert any(
        rule["table"] == "gold.dim_geography" and "EMEA" in rule["predicate"]
        for rule in emea_rls
    )

    cls_by_table = {
        rule["table"]: set(rule["hidden_columns"])
        for rule in roles["CommercialNoCostReader"]["cls_rules"]
    }
    assert cls_by_table["gold.fact_financials"] == {"cogs", "profit", "is_loss_making"}
    assert cls_by_table["gold.dim_product"] == {"manufacturing_price"}


def test_semantic_model_tmdl_governance() -> None:
    sm_def = ROOT / "19_sm_financials_governance.SemanticModel" / "definition"
    assert sm_def.is_dir(), "Missing SemanticModel definition folder"

    model_tmdl = (sm_def / "model.tmdl").read_text(encoding="utf-8")
    assert "discourageImplicitMeasures" in model_tmdl

    tmdl_text = "\n".join(p.read_text(encoding="utf-8") for p in sm_def.rglob("*.tmdl"))
    for role_name in ("RLS_EMEA", "RLS_NorthAmerica", "RLS_Government_Only"):
        assert role_name in tmdl_text, f"Missing RLS role in TMDL: {role_name}"

    for measure_name in (
        "IBCS AC vs PY SVG",
        "IBCS Delta PY SVG",
        "IBCS Delta PY Pct SVG",
        "IBCS Monthly Column SVG",
    ):
        assert measure_name in tmdl_text, f"Missing IBCS measure: {measure_name}"


def test_pbir_report_structure() -> None:
    report_def = ROOT / "19_rp_financials_executive.Report" / "definition"
    assert report_def.is_dir(), "Missing Report definition folder"

    report_json = json.loads((report_def / "report.json").read_text(encoding="utf-8"))
    assert isinstance(report_json, dict)

    pages = list((report_def / "pages").rglob("page.json"))
    assert len(pages) == 4, f"Expected 4 PBIR pages, found {len(pages)}"

    ibcs_page = report_def / "pages" / "pg_ibcs_performance" / "page.json"
    assert ibcs_page.is_file(), "Missing IBCS Performance PBIR page"


def test_notebooks_have_source_content() -> None:
    notebooks = [item for item in EXPECTED_FABRIC_ITEMS if item.endswith(".Notebook")]
    for nb in notebooks:
        nb_dir = ROOT / nb
        has_source = any(
            (nb_dir / fname).is_file()
            for fname in ("notebook-content.py", "notebook-content.ipynb")
        )
        assert has_source, f"Missing notebook content in {nb}"
