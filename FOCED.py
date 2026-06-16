#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import os
import json
import time
import uuid
import logging
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple, Callable

from neo4j import GraphDatabase
from rdflib import Graph, Namespace, Literal
from rdflib.namespace import RDF, RDFS, XSD

try:
    from pm4py.objects.log.importer.xes import importer as xes_importer
    PM4PY_XES = True
except Exception:
    PM4PY_XES = False

try:
    from pm4py.objects.ocel.importer.jsonocel import importer as ocel_json_importer
    PM4PY_OCEL = True
except Exception:
    PM4PY_OCEL = False

try:
    from pm4py.util.xes_constants import (
        DEFAULT_NAME_KEY,
        DEFAULT_TIMESTAMP_KEY,
        DEFAULT_TRACEID_KEY,
    )
except Exception:
    DEFAULT_NAME_KEY = "concept:name"
    DEFAULT_TIMESTAMP_KEY = "time:timestamp"
    DEFAULT_TRACEID_KEY = "concept:name"


# -------------------
# Configuration
# -------------------
NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASS = os.getenv("NEO4J_PASS", "Password")

INPUT_FILE = "2013_full.xes"
BACKUP_DIR = "backups"
AUDIT_LOG_FILE = "audit.log"
TTL_FILE = "apm_foced_output.ttl"

MAX_OBSERVES_PER_EVENT = 3
DROP_UNPARSEABLE_TIMESTAMPS = True
BATCH_SIZE = 1000


def _id_direct(v: str) -> str:
    return str(v)


def _id_prefixed(prefix: str) -> Callable[[str], str]:
    return lambda v: f"{prefix}:{str(v)}"


XES_OBJECT_ATTR_KEYS: Dict[str, Tuple[str, Callable[[str], str]]] = {
    "order": ("Order", _id_prefixed("order")),
    "order:id": ("Order", _id_prefixed("order")),
    "order_id": ("Order", _id_prefixed("order")),
    "case:order_id": ("Order", _id_prefixed("order")),
    "item": ("Item", _id_prefixed("item")),
    "item_id": ("Item", _id_prefixed("item")),
    "lineitem": ("Item", _id_prefixed("item")),
    "customer": ("Customer", _id_prefixed("customer")),
    "customer_id": ("Customer", _id_prefixed("customer")),
    "product": ("Product", _id_prefixed("product")),
    "product_id": ("Product", _id_prefixed("product")),
    "org:resource": ("Resource", _id_prefixed("res")),
    "org:group": ("OrgGroup", _id_prefixed("grp")),
    "invoice_id": ("Invoice", _id_prefixed("inv")),
    "document_id": ("Document", _id_prefixed("doc")),
}


def normalize_key(k: str) -> str:
    return k.strip().lower()


XES_OBJECT_NORMALIZERS: Dict[str, str] = {
    "order id": "order_id",
    "item id": "item_id",
    "product id": "product_id",
    "customer id": "customer_id",
}


os.makedirs(BACKUP_DIR, exist_ok=True)
logging.basicConfig(
    filename=AUDIT_LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger("FOCED")


# -------------------
# FOCED Model
# -------------------
class FOCED:
    def __init__(self):
        self.events: List[Dict[str, Any]] = []
        self.objects: Dict[str, Dict[str, Any]] = {}
        self.event_object: List[Dict[str, Any]] = []

    def add_object(self, object_id: str, obj_type: str, attrs: Optional[Dict[str, Any]] = None):
        if object_id not in self.objects:
            self.objects[object_id] = {"id": object_id, "type": obj_type, "attrs": dict(attrs or {})}
        else:
            self.objects[object_id]["attrs"].update(attrs or {})

    def add_event(self, activity: str, timestamp: Optional[str], attrs: Optional[Dict[str, Any]] = None) -> str:
        e_id = str(uuid.uuid4())
        self.events.append({
            "id": e_id,
            "activity": activity,
            "timestamp": timestamp,
            "attrs": dict(attrs or {})
        })
        return e_id

    def link_event_object(self, event_id: str, object_id: str, role: Optional[str] = None):
        self.event_object.append({"event_id": event_id, "object_id": object_id, "role": role})


# -------------------
# Validation / repair
# -------------------
def _is_nonempty_str(x) -> bool:
    return isinstance(x, str) and x.strip() != ""


def normalize_timestamp(ts: Optional[str]) -> Optional[str]:
    if ts is None:
        return None
    s = str(ts).strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        return dt.isoformat()
    except Exception:
        log.warning("Unparseable timestamp dropped (ordering enforcement): %s", ts)
        return None if DROP_UNPARSEABLE_TIMESTAMPS else ts


def enforce_alloy_logic(model: FOCED, max_observes: int = MAX_OBSERVES_PER_EVENT) -> None:
    for obj in model.objects.values():
        clean = {}
        for k, v in (obj.get("attrs") or {}).items():
            if _is_nonempty_str(k) and _is_nonempty_str(v):
                clean[k] = v
            else:
                log.info("Dropping invalid object attr (id=%s): %r=%r", obj["id"], k, v)
        obj["attrs"] = clean
        if not _is_nonempty_str(obj.get("type", "")):
            log.info("Object missing/invalid type; setting to 'UnknownType' (id=%s)", obj["id"])
            obj["type"] = "UnknownType"

    for ev in model.events:
        clean = {}
        for k, v in (ev.get("attrs") or {}).items():
            if _is_nonempty_str(k) and _is_nonempty_str(v):
                clean[k] = v
            else:
                log.info("Dropping invalid event attr (id=%s): %r=%r", ev["id"], k, v)
        ev["attrs"] = clean
        ev["timestamp"] = normalize_timestamp(ev.get("timestamp"))
        if not _is_nonempty_str(ev.get("activity", "")):
            log.info("Event missing/invalid activity; setting to 'UNNAMED' (id=%s)", ev["id"])
            ev["activity"] = "UNNAMED"

    from collections import defaultdict
    links_by_event: Dict[str, List[int]] = defaultdict(list)
    for idx, l in enumerate(model.event_object):
        links_by_event[l["event_id"]].append(idx)

    trimmed = 0
    keep_mask = [True] * len(model.event_object)
    for ev_id, idxs in links_by_event.items():
        if len(idxs) > max_observes:
            for j in idxs[max_observes:]:
                keep_mask[j] = False
                trimmed += 1
            log.info("Event %s had %d objects; trimmed to %d", ev_id, len(idxs), max_observes)
    if trimmed:
        model.event_object = [l for i, l in enumerate(model.event_object) if keep_mask[i]]
        log.info("Total trimmed Observe links: %d", trimmed)


# -------------------
# Parsing: XES + OCEL
# -------------------
def _derive_xes_extra_objects(model: FOCED, e_id: str, event_attrs: Dict[str, str]) -> None:
    for raw_k, v in event_attrs.items():
        if not _is_nonempty_str(v):
            continue
        k_norm = normalize_key(raw_k)
        k_norm = XES_OBJECT_NORMALIZERS.get(k_norm, k_norm)
        if k_norm in XES_OBJECT_ATTR_KEYS:
            otype, id_builder = XES_OBJECT_ATTR_KEYS[k_norm]
            oid = id_builder(str(v))
            model.add_object(oid, otype, attrs={raw_k: str(v)})
            model.link_event_object(e_id, oid, role=k_norm)


def parse_xes_pm4py(path: str) -> FOCED:
    log.info("Parsing XES via pm4py: %s", path)
    xlog = xes_importer.apply(path)
    m = FOCED()
    for trace in xlog:
        case_id = str(trace.attributes.get(DEFAULT_TRACEID_KEY, str(uuid.uuid4())))
        m.add_object(case_id, "Case", attrs={"concept:name": case_id})

        for ev in trace:
            ts = ev.get(DEFAULT_TIMESTAMP_KEY)
            ts_iso = ts.isoformat() if ts else None
            act = str(ev.get(DEFAULT_NAME_KEY, "UNNAMED"))
            attrs = {str(k): str(v) for k, v in ev.items() if k not in {DEFAULT_TIMESTAMP_KEY, DEFAULT_NAME_KEY}}
            e_id = m.add_event(activity=act, timestamp=ts_iso, attrs=attrs)
            m.link_event_object(e_id, case_id, role="case")
            _derive_xes_extra_objects(m, e_id, attrs)
    return m


def parse_xes_fallback(path: str) -> FOCED:
    log.info("Parsing XES via XML fallback: %s", path)
    ns = {'xes': 'http://www.xes-standard.org/'}
    tree = ET.parse(path)
    root = tree.getroot()
    m = FOCED()
    trace_i = 0
    for trace in root.findall('xes:trace', ns):
        trace_i += 1
        case_id = None
        for s in trace.findall('xes:string', ns):
            if s.attrib.get('key') == 'concept:name':
                case_id = s.attrib.get('value')
                break
        if not case_id:
            case_id = f"Trace_{uuid.uuid4()}"
            log.warning("Trace #%d missing concept:name; generated %s", trace_i, case_id)
        m.add_object(case_id, "Case", attrs={"concept:name": case_id})

        for event in trace.findall('xes:event', ns):
            activity, timestamp, attrs = None, None, {}
            for child in event:
                key = child.attrib.get('key')
                value = child.attrib.get('value')
                if key == 'concept:name':
                    activity = str(value)
                elif key == 'time:timestamp':
                    timestamp = str(value)
                else:
                    attrs[str(key)] = str(value)

            e_id = m.add_event(activity or "UNNAMED", timestamp, attrs)
            m.link_event_object(e_id, case_id, role="case")
            _derive_xes_extra_objects(m, e_id, attrs)
    return m


def parse_ocel_json_pm4py(path: str) -> FOCED:
    log.info("Parsing OCEL via pm4py: %s", path)
    ocel = ocel_json_importer.apply(path)
    m = FOCED()

    for row in ocel.objects.itertuples(index=False):
        props = dict(row.properties) if hasattr(row, "properties") and isinstance(row.properties, dict) else {}
        props = {str(k): str(v) for k, v in props.items()}
        m.add_object(str(row.object_id), str(row.type), attrs=props)

    ev_id_map: Dict[str, str] = {}
    for row in ocel.events.itertuples(index=False):
        props = dict(row.properties) if hasattr(row, "properties") and isinstance(row.properties, dict) else {}
        props = {str(k): str(v) for k, v in props.items()}
        ts = row.timestamp.isoformat() if getattr(row, "timestamp", None) else None
        e_id = m.add_event(activity=str(row.activity), timestamp=ts, attrs=props)
        ev_id_map[str(row.event_id)] = e_id

    for row in ocel.relations.itertuples(index=False):
        role = getattr(row, "qualifier", None) or getattr(row, "role", None)
        ev = ev_id_map.get(str(row.event_id))
        obj_id = str(row.object_id)
        if ev and obj_id in m.objects:
            m.link_event_object(ev, obj_id, role=str(role) if role else None)

    return m


def load_input(path: str) -> FOCED:
    ext = os.path.splitext(path)[1].lower()
    if ext == ".xes":
        return parse_xes_pm4py(path) if PM4PY_XES else parse_xes_fallback(path)
    elif ext in {".jsonocel", ".ocel.json"}:
        if not PM4PY_OCEL:
            raise RuntimeError("pm4py OCEL importer not available. Install pm4py >= 2.7+.")
        return parse_ocel_json_pm4py(path)
    else:
        raise ValueError(f"Unsupported input type: {ext}")


# -------------------
# Backup
# -------------------
def backup_model(model: FOCED, base_dir: str = BACKUP_DIR) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = os.path.join(base_dir, f"foced_backup_{ts}.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump({
            "events": model.events,
            "objects": list(model.objects.values()),
            "event_object": model.event_object
        }, f, ensure_ascii=False, indent=2)
    log.info("Backup written: %s", out)
    return out


# -------------------
# Turtle / RDF export
# -------------------
def _sanitize(text: str) -> str:
    if text is None:
        return "unknown"
    return "".join(c if c.isalnum() else "_" for c in str(text))


def foced_to_export_dict(model: FOCED) -> Dict[str, Any]:
    return {
        "events": model.events,
        "objects": list(model.objects.values()),
        "event_object": model.event_object,
    }


def enrich_with_apm(
    foced_dict: Dict[str, Any],
    default_agent: str = "agent_1",
    default_role: str = "process_worker",
    default_goal: str = "process_completion",
    default_frame: str = "organizational_policy",
    default_tool: str = "foced_pipeline",
    default_explanation: str = "Validated under APM-aware FOCED constraints.",
) -> Dict[str, Any]:
    enriched = json.loads(json.dumps(foced_dict))

    for ev in enriched.get("events", []):
        ev["agent_id"] = ev.get("agent_id", default_agent)
        ev["role"] = ev.get("role", default_role)
        ev["goal"] = ev.get("goal", default_goal)
        ev["frame"] = ev.get("frame", default_frame)
        ev["tool"] = ev.get("tool", default_tool)
        ev["explanation"] = ev.get("explanation", default_explanation)

    return enriched


def build_ttl_from_apm(model_dict: Dict[str, Any]) -> Graph:
    g = Graph()
    EX = Namespace("http://example.org/apm-foced#")

    g.bind("ex", EX)
    g.bind("rdf", RDF)
    g.bind("rdfs", RDFS)
    g.bind("xsd", XSD)

    for cls in ["Event", "Object", "Attr", "Observe", "Agent", "Goal", "Frame", "Tool", "Explanation"]:
        g.add((EX[cls], RDF.type, RDFS.Class))

    for prop in [
        "activity", "timestamp", "otype", "hasAttr", "name", "value",
        "obsEvent", "obsObject", "role", "performedBy", "hasGoal",
        "underFrame", "usedTool", "hasExplanation"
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

    return g


def export_ttl(model: FOCED, ttl_path: str = TTL_FILE) -> str:
    foced_dict = foced_to_export_dict(model)
    apm_dict = enrich_with_apm(foced_dict)
    g = build_ttl_from_apm(apm_dict)
    ttl_str = g.serialize(format="turtle")

    with open(ttl_path, "w", encoding="utf-8") as f:
        f.write(ttl_str)

    log.info("TTL written: %s", ttl_path)
    return ttl_path


# -------------------
# Neo4j writer (object-centric)
# -------------------
def setup_database(driver):
    with driver.session() as s:
        s.run("CREATE CONSTRAINT IF NOT EXISTS FOR (o:Object) REQUIRE o.id IS UNIQUE")
        s.run("CREATE INDEX IF NOT EXISTS FOR (o:Object) ON (o.type)")
        s.run("CREATE CONSTRAINT IF NOT EXISTS FOR (e:Event) REQUIRE e.id IS UNIQUE")
        s.run("CREATE INDEX IF NOT EXISTS FOR (e:Event) ON (e.activity)")
        s.run("CREATE INDEX IF NOT EXISTS FOR (e:Event) ON (e.timestamp)")


def write_object_batches(tx, objects: List[Dict[str, Any]]):
    tx.run("""
        UNWIND $batch AS row
        MERGE (o:Object {id: row.id})
        SET o.type = row.type,
            o += row.attrs
    """, batch=objects)


def write_event_batches(tx, events: List[Dict[str, Any]]):
    tx.run("""
        UNWIND $batch AS row
        MERGE (e:Event {id: row.id})
        SET e.activity = row.activity,
            e.timestamp = row.timestamp,
            e += row.attrs
    """, batch=events)


def write_links_batches(tx, links: List[Dict[str, Any]]):
    tx.run("""
        UNWIND $batch AS row
        MATCH (e:Event {id: row.event_id})
        MATCH (o:Object {id: row.object_id})
        MERGE (e)-[r:INVOLVES]->(o)
        SET r.role = coalesce(row.role, r.role)
    """, batch=links)


def load_to_neo4j(driver, model: FOCED):
    setup_database(driver)
    with driver.session() as s:
        objs = list(model.objects.values())
        for i in range(0, len(objs), BATCH_SIZE):
            s.execute_write(write_object_batches, objs[i:i + BATCH_SIZE])

        evs = model.events
        for i in range(0, len(evs), BATCH_SIZE):
            s.execute_write(write_event_batches, evs[i:i + BATCH_SIZE])

        lnks = model.event_object
        for i in range(0, len(lnks), BATCH_SIZE):
            s.execute_write(write_links_batches, lnks[i:i + BATCH_SIZE])


# -------------------
# Example Cypher queries
# -------------------
EXAMPLE_QUERIES = [
    (
        "Events per object",
        """
        MATCH (o:Object)<-[:INVOLVES]-(e:Event)
        RETURN o.id AS object_id, o.type AS object_type, count(e) AS events
        ORDER BY events DESC
        LIMIT 10
        """
    ),
    (
        "Objects co-involved in same event",
        """
        MATCH (e:Event)-[:INVOLVES]->(o1:Object),
              (e)-[:INVOLVES]->(o2:Object)
        WHERE o1.id < o2.id
        RETURN e.id AS event_id, o1.id AS objA, o2.id AS objB
        LIMIT 20
        """
    ),
    (
        "Temporal activity sequence per object",
        """
        MATCH (o:Object)<-[:INVOLVES]-(e:Event)
        WHERE e.timestamp IS NOT NULL
        WITH o, e ORDER BY o.id, e.timestamp
        RETURN o.id AS object_id, collect(e.activity) AS activities
        LIMIT 10
        """
    ),
]


def run_example_queries(driver):
    with driver.session() as s:
        for title, q in EXAMPLE_QUERIES:
            res = s.run(q).data()
            print(f"\n-- {title} --")
            for row in res[:5]:
                print(row)


# -------------------
# Main
# -------------------
def main():
    print("Starting object-centric pipeline (no Alloy runtime)...")
    log.info("=== START ===")

    print(f"Loading input: {INPUT_FILE}")
    t0 = time.time()
    model = load_input(INPUT_FILE)
    print(f"Loaded: {len(model.events)} events, {len(model.objects)} objects, {len(model.event_object)} links in {time.time() - t0:.2f}s")

    print("Enforcing attribute validity, time ordering, and max observes per event...")
    enforce_alloy_logic(model, max_observes=MAX_OBSERVES_PER_EVENT)

    backup_path = backup_model(model)
    print(f"Backup saved: {backup_path}")

    ttl_path = export_ttl(model, TTL_FILE)
    print(f"TTL saved: {ttl_path}")

    print("Connecting to Neo4j...")
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))
    try:
        start = time.time()
        print("Writing object-centric graph...")
        load_to_neo4j(driver, model)
        print(f"Graph load completed in {time.time() - start:.2f}s")

        print("Running example Cypher queries (top rows)...")
        run_example_queries(driver)
    finally:
        driver.close()
        print("Neo4j connection closed.")
        log.info("=== END ===")


if __name__ == "__main__":
    main()