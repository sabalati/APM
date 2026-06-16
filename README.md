# APM-aware FOCED Flask Interface

## Overview
This Flask interface implements the full APM-aware FOCED workflow:
1. Upload XES/OCEL logs
2. Parse into FOCED
3. Apply Alloy-style repair/constraints
4. Enrich with APM concepts (agent, role, goal, frame, tool, explanation)
5. Export Turtle
6. Load to Neo4j
7. Show Cypher query results in the interface

## Expected dependency
Place `FOCED.py` in the same project root or ensure it is available on the Python path.

## Run
```bash
pip install -r requirements.txt
python app.py
```

## Interface features
- Workflow-based landing page
- Embedded architecture diagram
- Raw trace preview
- Normalized FOCED JSON
- Repaired FOCED JSON
- APM-enriched JSON
- Turtle preview and download
- Neo4j query results