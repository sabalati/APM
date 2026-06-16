import os
import uuid
import json
import traceback
from typing import Any, Dict, List

from flask import Flask, render_template, request, redirect, url_for, flash, send_from_directory
from rdflib import Graph, Namespace, Literal
from rdflib.namespace import RDF, RDFS, XSD

from FOCED import (
    FOCED,
    load_input,
    enforce_alloy_logic,
    backup_model,
    EXAMPLE_QUERIES,
    MAX_OBSERVES_PER_EVENT,
    BACKUP_DIR,
)

APP_DIR = os.path.dirname(os.path.abspath(__file__))
UPLOAD_DIR = os.path.join(APP_DIR, "uploads")
GENERATED_DIR = os.path.join(APP_DIR, "generated")
BACKUP_ABS_DIR = os.path.join(APP_DIR, BACKUP_DIR)

os.makedirs(UPLOAD_DIR, exist_ok=True)
os.makedirs(GENERATED_DIR, exist_ok=True)
os.makedirs(BACKUP_ABS_DIR, exist_ok=True)

app = Flask(__name__)
app.secret_key = os.getenv("APM_FOCED_SECRET_KEY", "change-me-in-production")
app.config["MAX_CONTENT_LENGTH"] = 100 * 1024 * 1024

DIAGRAM_URL = "https://user-gen-media-assets.s3.amazonaws.com/gpt4o_images/d80064da-887e-4ed8-8434-334dfd465c58.png"
DEFAULT_SPARQL_QUERY = """
PREFIX ex: <http://example.org/apm-foced#>
SELECT ?event ?activity ?agent ?goal ?frame ?tool
WHERE {
  ?event a ex:Event ;
         ex:activity ?activity ;
         ex:performedBy ?agent ;
         ex:hasGoal ?goal ;
         ex:underFrame ?frame ;
         ex:usedTool ?tool .
}
LIMIT 25
""".strip()


def log_step(message: str) -> None:
    print(f"[APM-FOCED] {message}", flush=True)


def _sanitize(text: str) -> str:
    if text is None:
        return "unknown"
    return "".join(c if c.isalnum() else "_" for c in str(text))


def _read_text_preview(path: str, limit: int = 5000) -> str:
    try:
        with open(path, "rb") as f:
            b = f.read(limit)
        return b.decode("utf-8", errors="replace")
    except Exception as e:
        return f"[Could not preview file: {e}]"


def foced_to_export_dict(model: FOCED) -> Dict[str, Any]:
    return {
        "events": model.events,
        "objects": list(model.objects.values()),
        "event_object": model.event_object,
    }


def enrich_with_apm(
    foced_dict: Dict[str, Any],
    default_agent: str,
    default_role: str,
    default_goal: str,
    default_frame: str,
    default_tool: str,
    default_explanation: str,
) -> Dict[str, Any]:
    enriched = json.loads(json.dumps(foced_dict))
    for ev in enriched.get("events", []):
        ev.setdefault("agent_id", default_agent)
        ev.setdefault("role", default_role)
        ev.setdefault("goal", default_goal)
        ev.setdefault("frame", default_frame)
        ev.setdefault("tool", default_tool)
        ev.setdefault("explanation", default_explanation)
        ev["process_awareness"] = True
        ev["framed_action"] = True
        ev["explainable_action"] = True
    enriched["apm_metadata"] = {
        "concept": "APM-aware FOCED",
        "macro_framing": True,
        "micro_agent_loop": "Perceive-Reason-Act",
        "process_awareness": True,
        "framed_autonomy": True,
        "explainability": True,
        "self_modification": False,
        "frame_checked": True,
    }
    return enriched


def build_ttl_from_apm(model_dict: Dict[str, Any]) -> Graph:
    g = Graph()
    EX = Namespace("http://example.org/apm-foced#")
    g.bind("ex", EX)
    g.bind("xsd", XSD)

    for cls in ["Event", "Object", "Attr", "Observe", "Agent", "Goal", "Frame", "Tool", "Explanation", "Violation"]:
        g.add((EX[cls], RDF.type, RDFS.Class))

    for prop in [
        "activity", "timestamp", "otype", "hasAttr", "name", "value",
        "obsEvent", "obsObject", "role", "performedBy", "hasGoal",
        "underFrame", "usedTool", "hasExplanation", "violationType",
        "actualValue", "allowedValue", "hasViolation",
    ]:
        g.add((EX[prop], RDF.type, RDF.Property))

    event_nodes = {}
    object_nodes = {}

    for obj in model_dict.get("objects", []):
        obj_id = obj["id"]
        on = EX["object-" + _sanitize(obj_id)]
        object_nodes[obj_id] = on
        g.add((on, RDF.type, EX.Object))
        g.add((on, EX.otype, Literal(str(obj.get("type", "UnknownType")))))
        for k, v in (obj.get("attrs") or {}).items():
            an = EX[f"attr-o-{_sanitize(obj_id)}-{_sanitize(k)}"]
            g.add((an, RDF.type, EX.Attr))
            g.add((an, EX.name, Literal(str(k))))
            g.add((an, EX.value, Literal(str(v))))
            g.add((on, EX.hasAttr, an))

    for ev in model_dict.get("events", []):
        ev_id = ev["id"]
        en = EX["event-" + _sanitize(ev_id)]
        event_nodes[ev_id] = en
        g.add((en, RDF.type, EX.Event))
        g.add((en, EX.activity, Literal(str(ev.get("activity", "UNNAMED")))))
        if ev.get("timestamp"):
            g.add((en, EX.timestamp, Literal(ev["timestamp"], datatype=XSD.dateTime)))
        for k, v in (ev.get("attrs") or {}).items():
            an = EX[f"attr-e-{_sanitize(ev_id)}-{_sanitize(k)}"]
            g.add((an, RDF.type, EX.Attr))
            g.add((an, EX.name, Literal(str(k))))
            g.add((an, EX.value, Literal(str(v))))
            g.add((en, EX.hasAttr, an))

        agent = EX["agent-" + _sanitize(ev.get("agent_id", "unknown"))]
        goal = EX["goal-" + _sanitize(ev.get("goal", "unknown"))]
        frame = EX["frame-" + _sanitize(ev.get("frame", "unknown"))]
        tool = EX["tool-" + _sanitize(ev.get("tool", "unknown"))]
        explanation = EX["explanation-" + _sanitize(ev_id)]

        g.add((agent, RDF.type, EX.Agent))
        g.add((goal, RDF.type, EX.Goal))
        g.add((frame, RDF.type, EX.Frame))
        g.add((tool, RDF.type, EX.Tool))
        g.add((explanation, RDF.type, EX.Explanation))
        g.add((en, EX.performedBy, agent))
        g.add((en, EX.hasGoal, goal))
        g.add((en, EX.underFrame, frame))
        g.add((en, EX.usedTool, tool))
        g.add((en, EX.hasExplanation, explanation))
        g.add((explanation, RDFS.label, Literal(ev.get("explanation", ""))))

    for i, link in enumerate(model_dict.get("event_object", [])):
        ev_id = link.get("event_id")
        obj_id = link.get("object_id")
        if ev_id not in event_nodes or obj_id not in object_nodes:
            continue
        obs = EX[f"observe-{i}"]
        g.add((obs, RDF.type, EX.Observe))
        g.add((obs, EX.obsEvent, event_nodes[ev_id]))
        g.add((obs, EX.obsObject, object_nodes[obj_id]))
        if link.get("role") is not None:
            g.add((obs, EX.role, Literal(str(link["role"]))))

    for i, v in enumerate(model_dict.get("governance_violations", [])):
        vn = EX[f"violation-{i}"]
        g.add((vn, RDF.type, EX.Violation))
        g.add((vn, EX.violationType, Literal(str(v.get("violation_type", "unknown")))))
        g.add((vn, EX.actualValue, Literal(str(v.get("actual", "")))))
        for allowed in v.get("allowed", []):
            g.add((vn, EX.allowedValue, Literal(str(allowed))))
        ev_id = v.get("event_id")
        if ev_id in event_nodes:
            g.add((event_nodes[ev_id], EX.hasViolation, vn))
    return g


def parse_sparql_rows(result) -> List[Dict[str, Any]]:
    rows = []
    for row in result:
        rows.append({str(var): (str(row[var]) if row[var] is not None else None) for var in result.vars})
    return rows


@app.route("/", methods=["GET", "POST"])
def index():
    if request.method == "POST":
        try:
            f = request.files.get("datafile")
            if not f or f.filename == "":
                flash("Please upload a .xes, .jsonocel, or .ocel.json file.", "error")
                return redirect(url_for("index"))

            filename = f.filename
            ext = os.path.splitext(filename)[1].lower()
            if ext not in {".xes", ".jsonocel", ".ocel.json"}:
                flash(f"Unsupported extension: {ext}. Use .xes, .jsonocel, or .ocel.json", "error")
                return redirect(url_for("index"))

            run_id = uuid.uuid4().hex
            upload_name = f"input_{run_id}{ext}"
            upload_path = os.path.join(UPLOAD_DIR, upload_name)
            f.save(upload_path)

            do_ttl = request.form.get("do_ttl") == "1"
            do_sparql = request.form.get("do_sparql") == "1"
            max_obs_raw = request.form.get("max_obs") or str(MAX_OBSERVES_PER_EVENT)
            try:
                max_obs = int(max_obs_raw)
                if max_obs <= 0:
                    raise ValueError
            except Exception:
                max_obs = MAX_OBSERVES_PER_EVENT

            default_agent = request.form.get("default_agent") or "agent_1"
            default_role = request.form.get("default_role") or "process_worker"
            default_goal = request.form.get("default_goal") or "process_completion"
            default_frame = request.form.get("default_frame") or "organizational_policy"
            default_tool = request.form.get("default_tool") or "foced_pipeline"
            default_explanation = request.form.get("default_explanation") or "Validated under APM-aware FOCED constraints"

            model = load_input(upload_path)
            normalized_dict = foced_to_export_dict(model)
            normalized_json = json.dumps(normalized_dict, indent=2)

            model_repaired = model
            enforce_alloy_logic(model_repaired, max_observes=max_obs)
            repaired_dict = foced_to_export_dict(model_repaired)
            repaired_foced_json = json.dumps(repaired_dict, indent=2)

            apm_enriched_dict = enrich_with_apm(
                repaired_dict,
                default_agent,
                default_role,
                default_goal,
                default_frame,
                default_tool,
                default_explanation,
            )
            apm_json = json.dumps(apm_enriched_dict, indent=2)

            backup_path = backup_model(model_repaired, base_dir=BACKUP_ABS_DIR)
            backup_filename = os.path.basename(backup_path)

            ttl_filename = None
            ttl_preview = None
            query_results = []
            if do_ttl or do_sparql:
                graph = build_ttl_from_apm(apm_enriched_dict)
                if do_ttl:
                    ttl_str = graph.serialize(format="turtle")
                    ttl_filename = f"apm_foced_{run_id}.ttl"
                    ttl_path = os.path.join(GENERATED_DIR, ttl_filename)
                    with open(ttl_path, "w", encoding="utf-8") as out:
                        out.write(ttl_str)
                    ttl_preview = ttl_str[:6000]
                if do_sparql:
                    q = request.form.get("sparql_query") or DEFAULT_SPARQL_QUERY
                    try:
                        result = graph.query(q)
                        rows = parse_sparql_rows(result)
                        query_results = [{"title": "Custom SPARQL", "query": q, "rows": rows[:10], "total_rows": len(rows), "max_rows": 10, "status": "ok"}]
                    except Exception as e:
                        query_results = [{"title": "Custom SPARQL", "query": q, "rows": [], "total_rows": 0, "max_rows": 10, "status": f"error: {e}"}]

            input_preview = _read_text_preview(upload_path, limit=6000)
            stats = {
                "events": len(model_repaired.events),
                "objects": len(model_repaired.objects),
                "links": len(model_repaired.event_object),
                "max_obs": max_obs,
                "apm_agent": default_agent,
                "apm_role": default_role,
                "apm_goal": default_goal,
                "apm_frame": default_frame,
                "apm_tool": default_tool,
                "frame_checked": True,
            }

            return render_template(
                "result.html",
                run_id=run_id,
                filename=filename,
                upload_name=upload_name,
                input_preview=input_preview,
                normalized_json=normalized_json,
                repaired_foced_json=repaired_foced_json,
                apm_json=apm_json,
                backup_filename=backup_filename,
                ttl_filename=ttl_filename,
                ttl_preview=ttl_preview,
                stats=stats,
                query_results=query_results,
                diagram_url=DIAGRAM_URL,
                governance_violations=apm_enriched_dict.get("governance_violations", []),
                report_filename=None,
                frame_checked=True,
                sparql_query=request.form.get("sparql_query") or DEFAULT_SPARQL_QUERY,
            )
        except Exception as e:
            traceback.print_exc()
            flash(f"Unhandled error: {e}", "error")
            return redirect(url_for("index"))

    return render_template(
        "index.html",
        default_max_obs=MAX_OBSERVES_PER_EVENT,
        diagram_url=DIAGRAM_URL,
        sparql_query=DEFAULT_SPARQL_QUERY,
        frame_checked=True,
    )


@app.route("/query", methods=["GET", "POST"])
def query():
    graph = Graph()
    sample_path = os.path.join(GENERATED_DIR, "sample_apm_foced.ttl")
    if os.path.exists(sample_path):
        graph.parse(sample_path, format="turtle")

    query_text = request.form.get("query", DEFAULT_SPARQL_QUERY)
    rows = []
    error = None

    if request.method == "POST":
        try:
            result = graph.query(query_text)
            rows = parse_sparql_rows(result)
        except Exception as e:
            error = str(e)

    return render_template("query.html", query=query_text, rows=rows, error=error)


@app.route("/download/upload/<path:filename>")
def download_upload(filename):
    return send_from_directory(UPLOAD_DIR, filename, as_attachment=True)


@app.route("/download/backup/<path:filename>")
def download_backup(filename):
    return send_from_directory(BACKUP_ABS_DIR, filename, as_attachment=True)


@app.route("/download/ttl/<path:filename>")
def download_ttl(filename):
    return send_from_directory(GENERATED_DIR, filename, as_attachment=True)


@app.route("/download/sample")
def download_sample():
    sample_path = os.path.join(GENERATED_DIR, "sample_apm_foced.ttl")
    if not os.path.exists(sample_path):
        sample_graph = Graph()
        EX = Namespace("http://example.org/apm-foced#")
        sample_graph.bind("ex", EX)
        sample_graph.add((EX.e1, RDF.type, EX.Event))
        sample_graph.add((EX.e1, EX.activity, Literal("SubmitRequest")))
        sample_graph.add((EX.e1, EX.performedBy, EX.agent1))
        sample_graph.add((EX.e1, EX.hasGoal, EX.goal1))
        sample_graph.add((EX.e1, EX.underFrame, EX.organizational_policy))
        sample_graph.add((EX.e1, EX.usedTool, EX.foced_pipeline))
        sample_graph.add((EX.agent1, RDF.type, EX.Agent))
        sample_graph.add((EX.goal1, RDF.type, EX.Goal))
        sample_graph.add((EX.organizational_policy, RDF.type, EX.Frame))
        sample_graph.add((EX.foced_pipeline, RDF.type, EX.Tool))
        with open(sample_path, "w", encoding="utf-8") as f:
            f.write(sample_graph.serialize(format="turtle"))
    return send_from_directory(GENERATED_DIR, os.path.basename(sample_path), as_attachment=True)


if __name__ == "__main__":
    log_step("Starting APM-aware FOCED Flask app on http://127.0.0.1:5050")
    app.run(debug=True, host="127.0.0.1", port=5050)