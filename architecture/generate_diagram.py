import graphviz

g = graphviz.Digraph("architecture", format="png")
g.attr(rankdir="LR", bgcolor="white", fontname="Helvetica", splines="ortho")
g.attr("node", shape="box", style="rounded,filled", fontname="Helvetica", fontsize="11", margin="0.2,0.12")

# Sources
with g.subgraph(name="cluster_source") as c:
    c.attr(label="Source", style="dashed", color="#888888", fontname="Helvetica", fontsize="12")
    c.node("pjm", "PJM Interconnection\nhourly load extracts\n(PJME, AEP regions)", fillcolor="#E8EAF6", color="#3F51B5")

# Bronze
with g.subgraph(name="cluster_bronze") as c:
    c.attr(label="Bronze (raw, partitioned)", style="dashed", color="#888888", fontname="Helvetica", fontsize="12")
    c.node("ingest", "Ingestion\nschema check +\nSHA-256 idempotency", fillcolor="#FFF3E0", color="#EF6C00")
    c.node("bronze", "Bronze Parquet\nregion= / year=", shape="cylinder", fillcolor="#FFE0B2", color="#EF6C00")

# Silver
with g.subgraph(name="cluster_silver") as c:
    c.attr(label="Silver (validated, clean)", style="dashed", color="#888888", fontname="Helvetica", fontsize="12")
    c.node("quality", "Data Quality Gate\ncompleteness / uniqueness /\nvalidity / continuity", fillcolor="#FCE4EC", color="#C2185B")
    c.node("transform", "Transform\ndedup, reindex,\ngap interpolation", fillcolor="#E1F5FE", color="#0277BD")
    c.node("silver", "Silver Parquet\nregion=", shape="cylinder", fillcolor="#B3E5FC", color="#0277BD")

# Analytics
g.node("anomaly", "Anomaly Detection\nseasonal MAD robust z-score", fillcolor="#EDE7F6", color="#5E35B1")

# Gold / warehouse
with g.subgraph(name="cluster_gold") as c:
    c.attr(label="Gold (star schema)", style="dashed", color="#888888", fontname="Helvetica", fontsize="12")
    c.node("warehouse", "DuckDB / PostgreSQL\ndim_date, dim_region,\nfact_hourly_load", shape="cylinder", fillcolor="#E8F5E9", color="#2E7D32")
    c.node("marts", "SQL Marts\nstg_hourly_load,\nmart_daily_region_load,\nmart_anomaly_report", fillcolor="#E8F5E9", color="#2E7D32")

# Consumers
with g.subgraph(name="cluster_consumers") as c:
    c.attr(label="Consumers", style="dashed", color="#888888", fontname="Helvetica", fontsize="12")
    c.node("api", "FastAPI\n/regions /daily-load /anomalies", fillcolor="#FFFDE7", color="#F9A825")
    c.node("bi", "BI / notebooks /\nforecasting features", fillcolor="#FFFDE7", color="#F9A825")

# Orchestration + monitoring (side annotations)
g.node("orch", "Orchestrator\n(Airflow DAG in prod,\nlightweight runner in CI)\nretries + backoff", shape="note", fillcolor="#F5F5F5", color="#616161")
g.node("monitor", "Structured JSON logs\n+ data-quality reports", shape="note", fillcolor="#F5F5F5", color="#616161")

g.edge("pjm", "ingest")
g.edge("ingest", "bronze")
g.edge("bronze", "quality")
g.edge("quality", "transform")
g.edge("transform", "silver")
g.edge("silver", "anomaly")
g.edge("anomaly", "warehouse")
g.edge("warehouse", "marts")
g.edge("marts", "api")
g.edge("marts", "bi")

g.edge("orch", "ingest", style="dashed", color="#616161", constraint="false")
g.edge("orch", "quality", style="dashed", color="#616161", constraint="false")
g.edge("orch", "transform", style="dashed", color="#616161", constraint="false")
g.edge("orch", "anomaly", style="dashed", color="#616161", constraint="false")
g.edge("orch", "warehouse", style="dashed", color="#616161", constraint="false")
g.edge("quality", "monitor", style="dotted", color="#616161", constraint="false")
g.edge("anomaly", "monitor", style="dotted", color="#616161", constraint="false")

g.render("architecture", cleanup=True)
print("rendered")
