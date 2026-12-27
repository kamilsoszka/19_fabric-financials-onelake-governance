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
import hashlib
import json
import time
import sempy.fabric as fabric

# ==============================================================================
# 1. CONFIGURATION
# ==============================================================================
SEMANTIC_MODEL_NAME = "19_sm_financials_governance"
REPORT_NAME = "19_rp_financials_executive"
REPORT_DESCRIPTION = (
    "4-page Executive Financial Analytics Report (PBIR v2) with IBCS Variance & SVG Matrix over Direct Lake on OneLake."
)


# ==============================================================================
# 2. DETERMINISTIC PBIR HELPERS
# ==============================================================================
def uid(prefix: str, key: str) -> str:
    digest = hashlib.md5(key.encode("utf-8")).hexdigest()[:12]
    return f"{prefix}_{digest}"


def b64_json(obj: dict) -> str:
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return base64.b64encode(raw).decode("utf-8")


def col_ref(entity: str, prop: str, display_name: str | None = None) -> dict:
    proj = {
        "field": {
            "Column": {
                "Expression": {"SourceRef": {"Entity": entity}},
                "Property": prop,
            }
        },
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if display_name:
        proj["displayName"] = display_name
    return proj


def meas_ref(entity: str, prop: str, display_name: str | None = None) -> dict:
    proj = {
        "field": {
            "Measure": {
                "Expression": {"SourceRef": {"Entity": entity}},
                "Property": prop,
            }
        },
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if display_name:
        proj["displayName"] = display_name
    return proj


def lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}


def solid_color(hex_code: str) -> dict:
    return {"solid": {"color": lit(f"'{hex_code}'")}}


def make_topn_filter(
    filter_key: str,
    entity: str,
    col: str,
    measure_entity: str,
    measure_prop: str,
    top_n: int = 5,
) -> dict:
    return {
        "filters": [
            {
                "name": uid("flt", filter_key),
                "ordinal": 0,
                "field": {
                    "Column": {
                        "Expression": {"SourceRef": {"Entity": entity}},
                        "Property": col,
                    }
                },
                "type": "TopN",
                "filter": {
                    "Version": 2,
                    "From": [
                        {
                            "Name": "subquery",
                            "Expression": {
                                "Subquery": {
                                    "Query": {
                                        "Version": 2,
                                        "From": [
                                            {"Name": "c", "Entity": entity, "Type": 0},
                                            {"Name": "m", "Entity": measure_entity, "Type": 0},
                                        ],
                                        "Select": [
                                            {
                                                "Column": {
                                                    "Expression": {"SourceRef": {"Source": "c"}},
                                                    "Property": col,
                                                },
                                                "Name": "field",
                                            }
                                        ],
                                        "OrderBy": [
                                            {
                                                "Direction": 2,
                                                "Expression": {
                                                    "Measure": {
                                                        "Expression": {
                                                            "SourceRef": {"Source": "m"}
                                                        },
                                                        "Property": measure_prop,
                                                    }
                                                },
                                            }
                                        ],
                                        "Top": top_n,
                                    }
                                }
                            },
                            "Type": 2,
                        },
                        {"Name": "c", "Entity": entity, "Type": 0},
                    ],
                    "Where": [
                        {
                            "Condition": {
                                "In": {
                                    "Expressions": [
                                        {
                                            "Column": {
                                                "Expression": {"SourceRef": {"Source": "c"}},
                                                "Property": col,
                                            }
                                        }
                                    ],
                                    "Table": {"SourceRef": {"Source": "subquery"}},
                                }
                            }
                        }
                    ],
                },
                "isHiddenInViewMode": True,
                "isLockedInViewMode": True,
            }
        ]
    }


def make_visual_shell(
    name: str,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    tab_order: int,
    visual_type: str,
    query_state: dict | None = None,
    sort_def: dict | None = None,
    objects: dict | None = None,
    vc_objects: dict | None = None,
    extra_visual: dict | None = None,
    filter_config: dict | None = None,
) -> dict:
    visual_body: dict = {
        "visualType": visual_type,
        "drillFilterOtherVisuals": True,
    }
    if query_state is not None:
        query_obj: dict = {"queryState": query_state}
        if sort_def is not None:
            query_obj["sortDefinition"] = sort_def
        visual_body["query"] = query_obj
    if objects:
        visual_body["objects"] = objects
    if vc_objects:
        visual_body["visualContainerObjects"] = vc_objects
    if extra_visual:
        visual_body.update(extra_visual)

    container: dict = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": name,
        "position": {
            "x": x,
            "y": y,
            "z": z,
            "width": w,
            "height": h,
            "tabOrder": tab_order,
        },
        "visual": visual_body,
    }
    if filter_config is not None:
        container["filterConfig"] = filter_config
    return container


def title_vc(text: str, subtitle: str | None = None) -> dict:
    vc = {
        "title": [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{text}'"),
                }
            }
        ]
    }
    if subtitle:
        vc["subTitle"] = [
            {
                "properties": {
                    "show": lit("true"),
                    "text": lit(f"'{subtitle}'"),
                    "fontSize": lit("8.5D"),
                    "fontColor": solid_color("#64748B"),
                }
            }
        ]
    return vc


def make_header_banner(page_id: str, title: str, subtitle: str) -> dict:
    return make_visual_shell(
        name=uid("hdr", f"{page_id}_hdr"),
        x=0,
        y=0,
        w=1280,
        h=52,
        z=0,
        tab_order=0,
        visual_type="textbox",
        objects={
            "general": [
                {
                    "properties": {
                        "paragraphs": [
                            {
                                "textRuns": [
                                    {
                                        "value": f"FINANCIALS GOVERNANCE   |   {title}",
                                        "textStyle": {
                                            "fontFamily": "Segoe UI Semibold",
                                            "fontSize": "14pt",
                                            "color": "#FFFFFF",
                                        },
                                    }
                                ]
                            },
                            {
                                "textRuns": [
                                    {
                                        "value": subtitle,
                                        "textStyle": {
                                            "fontFamily": "Segoe UI",
                                            "fontSize": "8.5pt",
                                            "color": "#94A3B8",
                                        },
                                    }
                                ]
                            },
                        ]
                    }
                }
            ]
        },
        vc_objects={
            "background": [
                {
                    "properties": {
                        "show": lit("true"),
                        "color": solid_color("#0F172A"),
                        "transparency": lit("0D"),
                    }
                }
            ],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
    )


def make_page_navigator(page_id: str) -> dict:
    return make_visual_shell(
        name=uid("nav", f"{page_id}_nav"),
        x=560,
        y=8,
        w=556,
        h=36,
        z=100,
        tab_order=10,
        visual_type="pageNavigator",
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
    )


def make_reset_button(page_id: str) -> dict:
    return make_visual_shell(
        name=uid("rst", f"{page_id}_rst"),
        x=1128,
        y=9,
        w=136,
        h=34,
        z=100,
        tab_order=20,
        visual_type="actionButton",
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
            "visualLink": [
                {
                    "properties": {
                        "show": lit("true"),
                        "type": lit("'ClearAllSlicers'"),
                    }
                }
            ],
        },
    )


def make_dropdown_slicer(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    entity: str,
    prop: str,
    label: str,
    sync_group: str | None = None,
) -> dict:
    proj = col_ref(entity, prop, display_name=label)
    proj["active"] = True
    extra = {}
    if sync_group:
        extra["syncGroup"] = {
            "groupName": sync_group,
            "fieldChanges": True,
            "filterChanges": True,
        }
    return make_visual_shell(
        name=uid("slc", f"{page_id}_{entity}_{prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=50,
        tab_order=tab_order,
        visual_type="slicer",
        query_state={"Values": {"projections": [proj]}},
        objects={
            "data": [{"properties": {"mode": lit("'Dropdown'")}}],
            "header": [
                {
                    "properties": {
                        "show": lit("true"),
                        "text": lit(f"'{label}'"),
                        "fontColor": solid_color("#475569"),
                        "fontSize": lit("8.5D"),
                        "fontFamily": lit("'Segoe UI Semibold'"),
                    }
                }
            ],
            "selection": [
                {
                    "properties": {
                        "selectAllCheckboxEnabled": lit("true"),
                    }
                }
            ],
        },
        vc_objects={
            "title": [{"properties": {"show": lit("false")}}],
            "visualHeader": [{"properties": {"show": lit("false")}}],
        },
        extra_visual=extra if extra else None,
    )


def make_kpi_strip(
    page_id: str, measures: list[str], y: int = 122, h: int = 84, tab_order: int = 100
) -> dict:
    assert len(measures) <= 5, "Maximum 5 KPI cards fit cleanly in a single row."
    projections = [meas_ref("gold_measures", m) for m in measures]
    objects: dict = {
        "layout": [
            {
                "properties": {
                    "orientation": lit("0L"),
                    "maxTiles": lit(f"{len(measures)}L"),
                    "cellPadding": lit("8L"),
                }
            }
        ]
    }
    if "Loss-Making Deals" in measures:
        objects["value"] = [
            {
                "selector": {"metadata": "gold_measures.Loss-Making Deals"},
                "properties": {
                    "labelPrecision": lit("0L"),
                },
            }
        ]
    return make_visual_shell(
        name=uid("kpi", f"{page_id}_kpi"),
        x=16,
        y=y,
        w=1248,
        h=h,
        z=20,
        tab_order=tab_order,
        visual_type="cardVisual",
        query_state={"Data": {"projections": projections}},
        objects=objects,
        vc_objects={
            "background": [{"properties": {"show": lit("false")}}],
            "border": [{"properties": {"show": lit("false")}}],
            "dropShadow": [{"properties": {"show": lit("false")}}],
            "title": [{"properties": {"show": lit("false")}}],
        },
    )


def make_combo_chart(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    cat_label: str,
    y_measures: list[str],
    y2_measures: list[str],
    sort_by_entity: str,
    sort_by_prop: str,
    sort_is_measure: bool = True,
    sort_dir: str = "Descending",
    top_n: int | None = None,
    top_n_measure: str | None = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop, display_name=cat_label)
    cat["active"] = True
    sort_field = (
        {
            "Measure": {
                "Expression": {"SourceRef": {"Entity": sort_by_entity}},
                "Property": sort_by_prop,
            }
        }
        if sort_is_measure
        else {
            "Column": {
                "Expression": {"SourceRef": {"Entity": sort_by_entity}},
                "Property": sort_by_prop,
            }
        }
    )
    fc = (
        make_topn_filter(
            f"{page_id}_cmb_{cat_prop}",
            cat_entity,
            cat_prop,
            "gold_measures",
            top_n_measure or y_measures[0],
            top_n,
        )
        if top_n
        else None
    )
    label_entries = [
        {"properties": {"show": lit("true"), "fontSize": lit("8D")}},
        *[
            {
                "selector": {"metadata": f"gold_measures.{m}"},
                "properties": {"show": lit("false")},
            }
            for m in y2_measures
        ],
    ]
    return make_visual_shell(
        name=uid("cmb", f"{page_id}_{cat_prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="lineClusteredColumnComboChart",
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", m) for m in y_measures]},
            "Y2": {"projections": [meas_ref("gold_measures", m) for m in y2_measures]},
        },
        sort_def={"sort": [{"field": sort_field, "direction": sort_dir}]},
        objects={
            "legend": [{"properties": {"show": lit("true"), "position": lit("'Top'")}}],
            "categoryAxis": [
                {"properties": {"showAxisTitle": lit("false"), "fontSize": lit("8D")}}
            ],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "y2Axis": [{"properties": {"show": lit("true"), "showAxisTitle": lit("false")}}],
            "lineStyles": [{"properties": {"strokeWidth": lit("3D"), "showMarker": lit("true")}}],
            "labels": label_entries,
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_bar_or_col_chart(
    page_id: str,
    visual_type: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    cat_label: str,
    y_measures: list[str],
    sort_by_entity: str | None = None,
    sort_by_prop: str | None = None,
    sort_is_measure: bool = True,
    sort_dir: str = "Descending",
    top_n: int | None = None,
    top_n_measure: str | None = None,
) -> dict:
    cat = col_ref(cat_entity, cat_prop, display_name=cat_label)
    cat["active"] = True
    sort_def = None
    if sort_by_entity and sort_by_prop:
        sort_field = (
            {
                "Measure": {
                    "Expression": {"SourceRef": {"Entity": sort_by_entity}},
                    "Property": sort_by_prop,
                }
            }
            if sort_is_measure
            else {
                "Column": {
                    "Expression": {"SourceRef": {"Entity": sort_by_entity}},
                    "Property": sort_by_prop,
                }
            }
        )
        sort_def = {"sort": [{"field": sort_field, "direction": sort_dir}]}
    fc = (
        make_topn_filter(
            f"{page_id}_crt_{cat_prop}",
            cat_entity,
            cat_prop,
            "gold_measures",
            top_n_measure or y_measures[0],
            top_n,
        )
        if top_n
        else None
    )
    cat_axis_props = {"showAxisTitle": lit("false"), "fontSize": lit("8D")}
    if visual_type == "clusteredBarChart":
        cat_axis_props["maxMarginFactor"] = lit("42L")
        if len(y_measures) > 1:
            cat_axis_props["preferredCategoryWidth"] = lit("12D")
            cat_axis_props["innerPadding"] = lit("2L")
        else:
            cat_axis_props["preferredCategoryWidth"] = lit("20D")
            cat_axis_props["innerPadding"] = lit("12L")
    return make_visual_shell(
        name=uid("crt", f"{page_id}_{cat_prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type=visual_type,
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", m) for m in y_measures]},
        },
        sort_def=sort_def,
        objects={
            "legend": [
                {
                    "properties": {
                        "show": lit("true" if len(y_measures) > 1 else "false"),
                        "position": lit("'Top'"),
                    }
                }
            ],
            "categoryAxis": [{"properties": cat_axis_props}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "labels": [{"properties": {"show": lit("true"), "fontSize": lit("8D")}}],
        },
        vc_objects=title_vc(title, subtitle),
        filter_config=fc,
    )


def make_line_chart(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    cat_label: str,
    series_entity: str,
    series_prop: str,
    series_label: str,
    y_measure: str,
) -> dict:
    cat = col_ref(cat_entity, cat_prop, display_name=cat_label)
    cat["active"] = True
    ser = col_ref(series_entity, series_prop, display_name=series_label)
    return make_visual_shell(
        name=uid("lin", f"{page_id}_{cat_prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="lineChart",
        query_state={
            "Category": {"projections": [cat]},
            "Series": {"projections": [ser]},
            "Y": {"projections": [meas_ref("gold_measures", y_measure)]},
        },
        sort_def={
            "sort": [
                {
                    "field": {
                        "Column": {
                            "Expression": {"SourceRef": {"Entity": cat_entity}},
                            "Property": cat_prop,
                        }
                    },
                    "direction": "Ascending",
                }
            ]
        },
        objects={
            "legend": [{"properties": {"show": lit("true"), "position": lit("'Top'")}}],
            "categoryAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false")}}],
            "lineStyles": [
                {"properties": {"strokeWidth": lit("2.5D"), "showMarker": lit("true")}}
            ],
        },
        vc_objects=title_vc(title, subtitle),
    )


def make_donut_chart(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    cat_label: str,
    y_measure: str,
) -> dict:
    cat = col_ref(cat_entity, cat_prop, display_name=cat_label)
    cat["active"] = True
    return make_visual_shell(
        name=uid("dnt", f"{page_id}_{cat_prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="donutChart",
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", y_measure)]},
        },
        sort_def={
            "sort": [
                {
                    "field": {
                        "Measure": {
                            "Expression": {"SourceRef": {"Entity": "gold_measures"}},
                            "Property": y_measure,
                        }
                    },
                    "direction": "Descending",
                }
            ]
        },
        objects={
            "legend": [
                {
                    "properties": {
                        "show": lit("true"),
                        "position": lit("'Right'"),
                        "fontSize": lit("8D"),
                    }
                }
            ],
            "labels": [
                {
                    "properties": {
                        "show": lit("true"),
                        "labelStyle": lit("'Percent of total'"),
                        "fontSize": lit("8D"),
                    }
                }
            ],
        },
        vc_objects=title_vc(title, subtitle),
    )


def make_table(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    columns: list[tuple[str, str, str]],
    measures: list[str],
    sort_measure: str,
    sort_dir: str = "Descending",
) -> dict:
    projections = [col_ref(ent, prop, display_name=label) for ent, prop, label in columns] + [
        meas_ref("gold_measures", m) for m in measures
    ]
    _, top_col, _ = columns[0]
    return make_visual_shell(
        name=uid("tbl", f"{page_id}_{top_col}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="tableEx",
        query_state={"Values": {"projections": projections}},
        sort_def={
            "sort": [
                {
                    "field": {
                        "Measure": {
                            "Expression": {"SourceRef": {"Entity": "gold_measures"}},
                            "Property": sort_measure,
                        }
                    },
                    "direction": sort_dir,
                }
            ]
        },
        vc_objects=title_vc(title, subtitle),
    )


def make_ibcs_matrix(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    row_fields: list[tuple[str, str, str]],
    svg_measures: list[tuple[str, str]],
    sort_measure: str,
) -> dict:
    rows_proj = [col_ref(ent, prop, display_name=label) for ent, prop, label in row_fields]
    vals_proj = [meas_ref("gold_measures", m, display_name=lbl) for m, lbl in svg_measures]
    return make_visual_shell(
        name=uid("mtx", f"{page_id}_ibcs_matrix_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="pivotTable",
        query_state={
            "Rows": {"projections": rows_proj},
            "Values": {"projections": vals_proj},
        },
        sort_def={
            "sort": [
                {
                    "field": {
                        "Measure": {
                            "Expression": {"SourceRef": {"Entity": "gold_measures"}},
                            "Property": sort_measure,
                        }
                    },
                    "direction": "Descending",
                }
            ]
        },
        objects={
            "grid": [
                {
                    "properties": {
                        "gridHorizontal": lit("false"),
                        "gridVertical": lit("false"),
                        "rowPadding": lit("2L"),
                        "imageHeight": lit("30L"),
                        "imageWidth": lit("165L"),
                    }
                }
            ],
            "columnHeaders": [
                {
                    "properties": {
                        "fontColor": solid_color("#0F172A"),
                        "backColor": solid_color("#F8FAFC"),
                        "fontFamily": lit("'Segoe UI Semibold'"),
                        "fontSize": lit("8.5D"),
                    }
                }
            ],
            "values": [
                {
                    "properties": {
                        "backColorPrimary": solid_color("#FFFFFF"),
                        "backColorSecondary": solid_color("#F8FAFC"),
                    }
                }
            ],
            "subTotals": [{"properties": {"rowSubtotals": lit("true")}}],
            "total": [{"properties": {"rowGrandTotal": lit("true")}}],
        },
        vc_objects=title_vc(title, subtitle),
    )


def make_ibcs_svg_panel(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    svg_measure: str,
    img_w: int = 510,
    img_h: int = 175,
) -> dict:
    return make_visual_shell(
        name=uid("svg", f"{page_id}_{svg_measure}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="tableEx",
        query_state={
            "Values": {"projections": [meas_ref("gold_measures", svg_measure, display_name=" ")]}
        },
        objects={
            "grid": [
                {
                    "properties": {
                        "gridHorizontal": lit("false"),
                        "gridVertical": lit("false"),
                        "rowPadding": lit("0L"),
                        "imageHeight": lit(f"{img_h}L"),
                        "imageWidth": lit(f"{img_w}L"),
                    }
                }
            ],
            "columnHeaders": [
                {
                    "properties": {
                        "fontColor": solid_color("#FFFFFF"),
                        "backColor": solid_color("#FFFFFF"),
                        "fontSize": lit("8D"),
                    }
                }
            ],
            "values": [
                {
                    "properties": {
                        "backColorPrimary": solid_color("#FFFFFF"),
                        "backColorSecondary": solid_color("#FFFFFF"),
                    }
                }
            ],
            "total": [{"properties": {"totals": lit("false")}}],
        },
        vc_objects=title_vc(title, subtitle),
    )


def make_waterfall_chart(
    page_id: str,
    x: int,
    y: int,
    w: int,
    h: int,
    tab_order: int,
    title: str,
    subtitle: str,
    cat_entity: str,
    cat_prop: str,
    cat_label: str,
    y_measure: str,
) -> dict:
    cat = col_ref(cat_entity, cat_prop, display_name=cat_label)
    cat["active"] = True
    return make_visual_shell(
        name=uid("wtr", f"{page_id}_{cat_prop}_{tab_order}"),
        x=x,
        y=y,
        w=w,
        h=h,
        z=10,
        tab_order=tab_order,
        visual_type="waterfallChart",
        query_state={
            "Category": {"projections": [cat]},
            "Y": {"projections": [meas_ref("gold_measures", y_measure)]},
        },
        sort_def={
            "sort": [
                {
                    "field": {
                        "Column": {
                            "Expression": {"SourceRef": {"Entity": cat_entity}},
                            "Property": cat_prop,
                        }
                    },
                    "direction": "Ascending",
                }
            ]
        },
        objects={
            "categoryAxis": [{"properties": {"showAxisTitle": lit("false"), "fontSize": lit("7.5D")}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit("false"), "fontSize": lit("8D")}}],
            "labels": [{"properties": {"show": lit("true"), "fontSize": lit("7.5D")}}],
            "sentimentColors": [
                {
                    "properties": {
                        "increaseFill": solid_color("#008E96"),
                        "decreaseFill": solid_color("#EF4444"),
                        "totalFill": solid_color("#1E293B"),
                    }
                }
            ],
        },
        vc_objects=title_vc(title, subtitle),
    )


# ==============================================================================
# 3. EXECUTIVE THEME DEFINITION
# ==============================================================================
theme_json = {
    "name": "FinancialsExecutiveTheme",
    "dataColors": [
        "#2563EB",
        "#10B981",
        "#0EA5E9",
        "#F59E0B",
        "#6366F1",
        "#EC4899",
        "#14B8A6",
        "#64748B",
    ],
    "background": "#FFFFFF",
    "foreground": "#0F172A",
    "tableAccent": "#2563EB",
    "good": "#10B981",
    "neutral": "#F59E0B",
    "bad": "#EF4444",
    "textClasses": {
        "callout": {"fontSize": 17, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "title": {"fontSize": 10.5, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "header": {"fontSize": 9, "fontFace": "Segoe UI Semibold", "color": "#334155"},
        "label": {"fontSize": 8.5, "fontFace": "Segoe UI", "color": "#475569"},
    },
    "visualStyles": {
        "*": {
            "*": {
                "background": [
                    {"show": True, "color": {"solid": {"color": "#FFFFFF"}}, "transparency": 0}
                ],
                "border": [{"show": True, "color": {"solid": {"color": "#E2E8F0"}}, "radius": 10}],
                "dropShadow": [
                    {
                        "show": True,
                        "color": {"solid": {"color": "#0F172A"}},
                        "transparency": 94,
                        "position": "Outer",
                        "preset": "BottomRight",
                    }
                ],
                "title": [
                    {
                        "show": True,
                        "fontColor": {"solid": {"color": "#0F172A"}},
                        "fontSize": 10.5,
                        "fontFamily": "Segoe UI Semibold",
                        "alignment": "left",
                    }
                ],
                "visualHeader": [
                    {
                        "show": True,
                        "background": {"solid": {"color": "#F8FAFC"}},
                        "border": {"solid": {"color": "#E2E8F0"}},
                        "foreground": {"solid": {"color": "#475569"}},
                    }
                ],
                "categoryAxis": [
                    {
                        "labelColor": {"solid": {"color": "#475569"}},
                        "fontSize": 8,
                        "gridlineShow": False,
                    }
                ],
                "valueAxis": [
                    {
                        "labelColor": {"solid": {"color": "#64748B"}},
                        "fontSize": 8,
                        "gridlineShow": True,
                        "gridlineColor": {"solid": {"color": "#E2E8F0"}},
                        "gridlineStyle": "dotted",
                    }
                ],
                "legend": [{"labelColor": {"solid": {"color": "#475569"}}, "fontSize": 8}],
                "labels": [{"color": {"solid": {"color": "#334155"}}, "fontSize": 8}],
            }
        },
        "cardVisual": {
            "*": {
                "fillCustom": [
                    {
                        "$id": "default",
                        "show": True,
                        "fillColor": {"solid": {"color": "#FFFFFF"}},
                        "transparency": 0,
                    }
                ],
                "outline": [
                    {
                        "$id": "default",
                        "show": True,
                        "lineColor": {"solid": {"color": "#E2E8F0"}},
                        "weight": 1,
                    }
                ],
                "accentBar": [
                    {
                        "$id": "default",
                        "show": True,
                        "color": {"solid": {"color": "#2563EB"}},
                        "width": 4,
                        "position": "Left",
                    }
                ],
                "value": [
                    {
                        "$id": "default",
                        "fontColor": {"solid": {"color": "#0F172A"}},
                        "fontSize": 17,
                        "fontFamily": "Segoe UI Semibold",
                        "labelDisplayUnits": 0,
                        "labelPrecision": 2,
                    }
                ],
                "label": [
                    {
                        "$id": "default",
                        "fontColor": {"solid": {"color": "#64748B"}},
                        "fontSize": 9,
                        "fontFamily": "Segoe UI Semibold",
                        "position": "aboveValue",
                    }
                ],
                "padding": [{"$id": "default", "paddingSelection": "Narrow"}],
                "shapeCustomRectangle": [
                    {"$id": "default", "tileShape": "rectangleRounded", "rectangleRoundedCurve": 8}
                ],
                "dropShadow": [
                    {
                        "$id": "default",
                        "show": True,
                        "color": {"solid": {"color": "#0F172A"}},
                        "transparency": 94,
                        "position": "Outer",
                        "preset": "BottomRight",
                    }
                ],
            }
        },
        "tableEx": {
            "*": {
                "grid": [
                    {
                        "gridVertical": False,
                        "gridHorizontal": True,
                        "gridHorizontalColor": {"solid": {"color": "#F1F5F9"}},
                        "rowPadding": 2,
                        "outlineColor": {"solid": {"color": "#E2E8F0"}},
                    }
                ],
                "columnHeaders": [
                    {
                        "fontColor": {"solid": {"color": "#FFFFFF"}},
                        "backColor": {"solid": {"color": "#1E293B"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 8,
                    }
                ],
                "values": [
                    {
                        "fontColorPrimary": {"solid": {"color": "#0F172A"}},
                        "backColorPrimary": {"solid": {"color": "#FFFFFF"}},
                        "fontColorSecondary": {"solid": {"color": "#0F172A"}},
                        "backColorSecondary": {"solid": {"color": "#F8FAFC"}},
                        "fontSize": 8,
                    }
                ],
                "total": [
                    {
                        "fontColor": {"solid": {"color": "#0F172A"}},
                        "backColor": {"solid": {"color": "#EFF6FF"}},
                        "fontFamily": "Segoe UI Semibold",
                        "fontSize": 8,
                    }
                ],
            }
        },
        "pageNavigator": {
            "*": {
                "background": [{"show": False}],
                "visualHeader": [{"show": False}],
                "fill": [
                    {"$id": "default", "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                    {"$id": "hover", "fillColor": {"solid": {"color": "#334155"}}, "transparency": 0},
                    {"$id": "selected", "fillColor": {"solid": {"color": "#2563EB"}}, "transparency": 0},
                ],
                "text": [
                    {
                        "$id": "default",
                        "fontColor": {"solid": {"color": "#CBD5E1"}},
                        "fontSize": 9,
                        "fontFamily": "Segoe UI Semibold",
                    },
                    {
                        "$id": "selected",
                        "fontColor": {"solid": {"color": "#FFFFFF"}},
                        "fontSize": 9,
                        "fontFamily": "Segoe UI Semibold",
                    },
                ],
                "outline": [
                    {"$id": "default", "show": True, "lineColor": {"solid": {"color": "#334155"}}, "weight": 1},
                    {"$id": "selected", "show": True, "lineColor": {"solid": {"color": "#3B82F6"}}, "weight": 1},
                ],
                "shape": [{"tileShape": "roundedRectangle", "roundEdge": 6}],
            }
        },
        "actionButton": {
            "*": {
                "icon": [{"$id": "default", "show": False}, {"$id": "disabled", "show": False}],
                "fill": [
                    {"$id": "default", "show": True, "fillColor": {"solid": {"color": "#2563EB"}}, "transparency": 0},
                    {"$id": "hover", "show": True, "fillColor": {"solid": {"color": "#1D4ED8"}}, "transparency": 0},
                    {"$id": "disabled", "show": True, "fillColor": {"solid": {"color": "#1E293B"}}, "transparency": 0},
                ],
                "text": [
                    {
                        "$id": "default",
                        "show": True,
                        "text": "Reset Filters",
                        "fontColor": {"solid": {"color": "#FFFFFF"}},
                        "fontSize": 9.5,
                        "fontFamily": "Segoe UI Semibold",
                    },
                    {
                        "$id": "hover",
                        "show": True,
                        "text": "Reset Filters",
                        "fontColor": {"solid": {"color": "#FFFFFF"}},
                        "fontSize": 9.5,
                        "fontFamily": "Segoe UI Semibold",
                    },
                    {
                        "$id": "disabled",
                        "show": True,
                        "text": "Reset Filters",
                        "fontColor": {"solid": {"color": "#94A3B8"}},
                        "fontSize": 9.5,
                        "fontFamily": "Segoe UI Semibold",
                    },
                ],
                "outline": [
                    {"$id": "default", "show": True, "lineColor": {"solid": {"color": "#3B82F6"}}, "weight": 1},
                    {"$id": "disabled", "show": True, "lineColor": {"solid": {"color": "#334155"}}, "weight": 1},
                ],
                "shape": [{"tileShape": "roundedRectangle", "roundEdge": 6}],
            }
        },
    },
}


# ==============================================================================
# 4. 4-PAGE EXECUTIVE REPORT SPECIFICATION
# ==============================================================================
p1_id = "pg_exec_overview"
p2_id = "pg_profit_pricing"
p3_id = "pg_markets_mix"
p4_id = "pg_ibcs_performance"

pages_spec = [
    {
        "id": p1_id,
        "displayName": "Executive Overview",
        "visuals": [
            make_header_banner(
                p1_id,
                "Executive Overview",
                "Revenue scale, operating profit, segment performance & 2013–2014 trajectory",
            ),
            make_page_navigator(p1_id),
            make_reset_button(p1_id),
            make_dropdown_slicer(p1_id, 16, 58, 240, 58, 30, "dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(p1_id, 268, 58, 240, 58, 31, "dim_date", "month_short", "Month", None),
            make_dropdown_slicer(p1_id, 520, 58, 240, 58, 32, "dim_geography", "region", "Region", "sync_region"),
            make_dropdown_slicer(p1_id, 772, 58, 240, 58, 33, "dim_geography", "country_name", "Country", "sync_country"),
            make_dropdown_slicer(p1_id, 1024, 58, 240, 58, 34, "dim_segment", "segment_name", "Segment", "sync_segment"),
            make_kpi_strip(p1_id, ["Net Sales", "Gross Sales", "Profit", "Profit Margin %", "Units Sold"]),
            make_combo_chart(
                p1_id, 16, 212, 696, 242, 200,
                "Monthly Net Sales & Profit Margin % Trend",
                "Monthly revenue trajectory vs margin rate (Sep 2013 – Dec 2014)",
                "dim_date", "year_month", "Month",
                ["Net Sales"], ["Profit Margin %"],
                "dim_date", "year_month",
                sort_is_measure=False, sort_dir="Ascending",
            ),
            make_bar_or_col_chart(
                p1_id, "clusteredBarChart", 724, 212, 540, 242, 201,
                "Segment Performance: Net Sales & Profit",
                "Government drives volume while Enterprise faces margin pressure",
                "dim_segment", "segment_name", "Segment",
                ["Net Sales", "Profit"],
                "gold_measures", "Net Sales",
                sort_is_measure=True, sort_dir="Descending",
            ),
            make_bar_or_col_chart(
                p1_id, "clusteredBarChart", 16, 460, 410, 252, 300,
                "Markets by Net Sales",
                "Revenue distribution across 5 operating countries",
                "dim_geography", "country_name", "Country",
                ["Net Sales"],
                "gold_measures", "Net Sales",
                sort_is_measure=True, sort_dir="Descending",
            ),
            make_donut_chart(
                p1_id, 438, 460, 340, 252, 301,
                "Net Sales Share by Product",
                "Portfolio mix across 6 product lines",
                "dim_product", "product_name", "Product",
                "Net Sales",
            ),
            make_line_chart(
                p1_id, 790, 460, 474, 252, 302,
                "Monthly Seasonality (2013 vs 2014)",
                "Note: 2013 dataset covers Sep–Dec only",
                "dim_date", "month_short", "Month",
                "dim_date", "year", "Year",
                "Net Sales",
            ),
        ],
    },
    {
        "id": p2_id,
        "displayName": "Profitability & Risk",
        "visuals": [
            make_header_banner(
                p2_id,
                "Profitability & Discount Risk",
                "Discount erosion, COGS pressure & loss-making deal diagnostics",
            ),
            make_page_navigator(p2_id),
            make_reset_button(p2_id),
            make_dropdown_slicer(p2_id, 16, 58, 240, 58, 30, "dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(p2_id, 268, 58, 240, 58, 31, "dim_segment", "segment_name", "Segment", "sync_segment"),
            make_dropdown_slicer(p2_id, 520, 58, 240, 58, 32, "dim_product", "product_name", "Product", "sync_product"),
            make_dropdown_slicer(p2_id, 772, 58, 240, 58, 33, "dim_discount", "discount_band", "Discount Band", None),
            make_dropdown_slicer(p2_id, 1024, 58, 240, 58, 34, "dim_geography", "country_name", "Country", "sync_country"),
            make_kpi_strip(p2_id, ["Gross Sales", "Discounts", "Discount %", "COGS", "Loss-Making Deals"]),
            make_combo_chart(
                p2_id, 16, 212, 618, 242, 200,
                "Discount Band Impact: Net Sales vs Profit Margin %",
                "Higher discount tiers compress operating margin",
                "dim_discount", "discount_band", "Discount Band",
                ["Net Sales"], ["Profit Margin %"],
                "dim_discount", "discount_band",
                sort_is_measure=False, sort_dir="Ascending",
            ),
            make_bar_or_col_chart(
                p2_id, "clusteredBarChart", 646, 212, 618, 242, 201,
                "Product Economics: Net Sales & Profit",
                "Gross scale vs bottom-line profit contribution",
                "dim_product", "product_name", "Product",
                ["Net Sales", "Profit"],
                "gold_measures", "Net Sales",
                sort_is_measure=True, sort_dir="Descending",
            ),
            make_donut_chart(
                p2_id, 16, 460, 456, 252, 300,
                "Net Sales Share by Discount Band",
                "Revenue concentration across discount tiers",
                "dim_discount", "discount_band", "Discount Band",
                "Net Sales",
            ),
            make_table(
                p2_id, 484, 460, 780, 252, 301,
                "Segment & Product Loss-Making Diagnostics",
                "Combinations ranked by Loss-Making Deals & Margin %",
                [
                    ("dim_segment", "segment_name", "Segment"),
                    ("dim_product", "product_name", "Product"),
                    ("dim_discount", "discount_band", "Discount Band"),
                ],
                ["Deals", "Net Sales", "Profit", "Profit Margin %", "Loss-Making Deals"],
                "Loss-Making Deals",
                sort_dir="Descending",
            ),
        ],
    },
    {
        "id": p3_id,
        "displayName": "Markets & Unit Economics",
        "visuals": [
            make_header_banner(
                p3_id,
                "Markets & Unit Economics",
                "Regional pricing power, unit cost structure & country-product leaderboard",
            ),
            make_page_navigator(p3_id),
            make_reset_button(p3_id),
            make_dropdown_slicer(p3_id, 16, 58, 240, 58, 30, "dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(p3_id, 268, 58, 240, 58, 31, "dim_date", "quarter", "Quarter", None),
            make_dropdown_slicer(p3_id, 520, 58, 240, 58, 32, "dim_geography", "country_name", "Country", "sync_country"),
            make_dropdown_slicer(p3_id, 772, 58, 240, 58, 33, "dim_product", "product_name", "Product", "sync_product"),
            make_dropdown_slicer(p3_id, 1024, 58, 240, 58, 34, "dim_segment", "segment_name", "Segment", "sync_segment"),
            make_kpi_strip(p3_id, ["Net Sales", "Units Sold", "Avg Selling Price", "COGS per Unit", "Profit per Unit"]),
            make_combo_chart(
                p3_id, 16, 212, 618, 242, 200,
                "Country Performance: Net Sales vs Profit Margin %",
                "Revenue volume and margin efficiency across markets",
                "dim_geography", "country_name", "Country",
                ["Net Sales"], ["Profit Margin %"],
                "gold_measures", "Net Sales",
                sort_is_measure=True, sort_dir="Descending",
            ),
            make_bar_or_col_chart(
                p3_id, "clusteredBarChart", 646, 212, 618, 242, 201,
                "Units Sold by Product",
                "Volume leadership across the 6-SKU catalog",
                "dim_product", "product_name", "Product",
                ["Units Sold"],
                "gold_measures", "Units Sold",
                sort_is_measure=True, sort_dir="Descending",
            ),
            make_donut_chart(
                p3_id, 16, 460, 380, 252, 300,
                "Net Sales Share by Segment",
                "Segment contribution to total Net Sales",
                "dim_segment", "segment_name", "Segment",
                "Net Sales",
            ),
            make_bar_or_col_chart(
                p3_id, "clusteredColumnChart", 408, 460, 336, 252, 301,
                "Deals by Discount Band",
                "Deal count distribution across tiers",
                "dim_discount", "discount_band", "Discount Band",
                ["Deals"],
                "dim_discount", "discount_band",
                sort_is_measure=False, sort_dir="Ascending",
            ),
            make_table(
                p3_id, 756, 460, 508, 252, 302,
                "Country & Product Leaderboard",
                "Top market-SKU combinations by Net Sales",
                [
                    ("dim_geography", "country_name", "Country"),
                    ("dim_product", "product_name", "Product"),
                ],
                ["Units Sold", "Net Sales", "Profit", "Profit Margin %"],
                "Net Sales",
                sort_dir="Descending",
            ),
        ],
    },
    {
        "id": p4_id,
        "displayName": "IBCS Performance",
        "visuals": [
            make_header_banner(
                p4_id,
                "IBCS Variance & Performance",
                "Native SVG IBCS column variance, MoM bridge & Segment/Product YoY matrix",
            ),
            make_page_navigator(p4_id),
            make_reset_button(p4_id),
            make_dropdown_slicer(p4_id, 16, 58, 240, 58, 30, "dim_date", "year", "Year", "sync_year"),
            make_dropdown_slicer(p4_id, 268, 58, 240, 58, 31, "dim_date", "month_short", "Month", None),
            make_dropdown_slicer(p4_id, 520, 58, 240, 58, 32, "dim_geography", "region", "Region", "sync_region"),
            make_dropdown_slicer(p4_id, 772, 58, 240, 58, 33, "dim_geography", "country_name", "Country", "sync_country"),
            make_dropdown_slicer(p4_id, 1024, 58, 240, 58, 34, "dim_segment", "segment_name", "Segment", "sync_segment"),
            make_kpi_strip(
                p4_id,
                ["Net Sales", "Net Sales PM", "Net Sales MoM Delta", "Net Sales MoM %", "Profit Margin %"],
            ),
            make_ibcs_svg_panel(
                p4_id,
                16, 212, 536, 242, 200,
                "IBCS Monthly Column Variance (AC vs PM)",
                "Outlined bar = Prior Month (PM) | Dark bar = Actual (AC) | Delta %",
                "IBCS Monthly Column SVG",
                img_w=510,
                img_h=175,
            ),
            make_waterfall_chart(
                p4_id,
                16, 460, 536, 252, 201,
                "Monthly Net Sales MoM Variance Bridge",
                "Sequential month-over-month gains and contractions",
                "dim_date", "year_month", "Month",
                "Net Sales MoM Delta",
            ),
            make_ibcs_matrix(
                p4_id,
                564, 212, 700, 500, 300,
                "Segment & Product IBCS Matrix (AC vs PY Comparable)",
                "Native Matrix + DAX SVG: AC vs PY (Sep–Dec YoY), Delta & Pinhead Delta %",
                [
                    ("dim_segment", "segment_name", "Segment / Product"),
                    ("dim_product", "product_name", "Product"),
                ],
                [
                    ("IBCS AC vs PY SVG", "AC, PY"),
                    ("IBCS Delta PY SVG", "ΔPY"),
                    ("IBCS Delta PY Pct SVG", "ΔPY%"),
                ],
                sort_measure="Net Sales AC Comparable",
            ),
        ],
    },
]


def build_pbir_files(model_id: str) -> dict[str, dict]:
    files: dict[str, dict] = {
        ".platform": {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
            "metadata": {
                "type": "Report",
                "displayName": REPORT_NAME,
                "description": REPORT_DESCRIPTION,
            },
            "config": {
                "version": "2.0",
                "logicalId": "00000000-0000-0000-0000-000000000000",
            },
        },
        "definition.pbir": {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
            "version": "4.0",
            "datasetReference": {
                "byConnection": {"connectionString": f"semanticmodelid={model_id}"}
            },
        },
        "definition/version.json": {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
            "version": "2.0.0",
        },
        "StaticResources/RegisteredResources/FinancialsExecutiveTheme.json": theme_json,
        "definition/report.json": {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.1.0/schema.json",
            "themeCollection": {
                "baseTheme": {
                    "name": "CY25SU12",
                    "reportVersionAtImport": {
                        "visual": "2.5.0",
                        "report": "3.1.0",
                        "page": "2.3.0",
                    },
                    "type": "SharedResources",
                },
                "customTheme": {
                    "name": "FinancialsExecutiveTheme.json",
                    "reportVersionAtImport": {
                        "visual": "2.5.0",
                        "report": "3.1.0",
                        "page": "2.3.0",
                    },
                    "type": "RegisteredResources",
                },
            },
            "objects": {
                "outspacePane": [
                    {
                        "properties": {
                            "expanded": lit("false"),
                            "visible": lit("true"),
                        }
                    }
                ]
            },
            "settings": {
                "useStylableVisualContainerHeader": True,
                "defaultFilterActionIsDataFilter": True,
                "defaultDrillFilterOtherVisuals": True,
                "allowChangeFilterTypes": True,
                "allowInlineExploration": True,
                "useEnhancedTooltips": True,
            },
            "resourcePackages": [
                {
                    "name": "SharedResources",
                    "type": "SharedResources",
                    "items": [
                        {
                            "name": "CY25SU12",
                            "path": "BaseThemes/CY25SU12.json",
                            "type": "BaseTheme",
                        }
                    ],
                },
                {
                    "name": "RegisteredResources",
                    "type": "RegisteredResources",
                    "items": [
                        {
                            "name": "FinancialsExecutiveTheme.json",
                            "path": "FinancialsExecutiveTheme.json",
                            "type": "CustomTheme",
                        }
                    ],
                },
            ],
        },
        "definition/pages/pages.json": {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
            "pageOrder": [p["id"] for p in pages_spec],
            "activePageName": p1_id,
        },
    }
    for page in pages_spec:
        pid = page["id"]
        files[f"definition/pages/{pid}/page.json"] = {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json",
            "name": pid,
            "displayName": page["displayName"],
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
            "objects": {
                "background": [
                    {
                        "properties": {
                            "color": solid_color("#F1F5F9"),
                            "transparency": lit("0D"),
                        }
                    }
                ]
            },
        }
        for vis in page["visuals"]:
            vid = vis["name"]
            files[f"definition/pages/{pid}/visuals/{vid}/visual.json"] = vis
    return files


# ==============================================================================
# 5. DEPLOY TO FABRIC
# ==============================================================================
def wait_for_lro(client: fabric.FabricRestClient, resp):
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


client = fabric.FabricRestClient()
ws_id = fabric.get_workspace_id()
model_id = fabric.resolve_item_id(SEMANTIC_MODEL_NAME, type="SemanticModel", workspace=ws_id)

pbir_files = build_pbir_files(model_id)
parts = [
    {"path": path, "payload": b64_json(obj), "payloadType": "InlineBase64"}
    for path, obj in pbir_files.items()
]

existing_reports = client.get(f"v1/workspaces/{ws_id}/reports").json().get("value", [])
existing = next((r for r in existing_reports if r["displayName"] == REPORT_NAME), None)

if existing is None:
    print(f"Creating report '{REPORT_NAME}' ({len(parts)} PBIR parts)...")
    payload = {
        "displayName": REPORT_NAME,
        "description": REPORT_DESCRIPTION,
        "definition": {"parts": parts},
    }
    resp = client.post(f"v1/workspaces/{ws_id}/reports", json=payload)
    wait_for_lro(client, resp)
    reports_after = client.get(f"v1/workspaces/{ws_id}/reports").json().get("value", [])
    report_id = next(r["id"] for r in reports_after if r["displayName"] == REPORT_NAME)
else:
    report_id = existing["id"]
    print(f"Updating report '{REPORT_NAME}' (ID: {report_id}, {len(parts)} parts)...")
    payload = {"definition": {"parts": [p for p in parts if p["path"] != ".platform"]}}
    resp = client.post(f"v1/workspaces/{ws_id}/reports/{report_id}/updateDefinition", json=payload)
    wait_for_lro(client, resp)

print(f"\nDONE! Report '{REPORT_NAME}' ready:\nhttps://app.powerbi.com/groups/{ws_id}/reports/{report_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
