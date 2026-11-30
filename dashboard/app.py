from __future__ import annotations
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import requests
import streamlit as st

from config import settings
from reverse_etl.sync import load_syncs, read_crm, run_sync, sync_history
from storage import store

st.set_page_config(page_title="Acme Media · Local CDP", page_icon="📊", layout="wide")


def wh(sql: str, limit: int = 5000) -> pd.DataFrame:
    r = requests.post(f"{settings.warehouse_url}/query", json={"sql": sql, "limit": limit}, timeout=120)
    r.raise_for_status()
    d = r.json()
    return pd.DataFrame(d["rows"], columns=d["columns"])


def get(url: str):
    r = requests.get(url, timeout=15)
    r.raise_for_status()
    return r.json()


def guard():
    try:
        get(f"{settings.warehouse_url}/healthz")
        get(f"{settings.collector_url}/healthz")
        return True
    except Exception as exc:  # noqa: BLE001
        st.error(f"Services not reachable: {exc}. Start them with `python run.py`.")
        return False


# ---------------------------------------------------------------- Live events
@st.fragment(run_every=4)
def live_fragment():
    stats = get(f"{settings.collector_url}/stats")
    c = stats["counters"]
    cols = st.columns(6)
    for col, (label, key) in zip(cols, [("Received", "received"), ("Accepted", "accepted"),
                                        ("Rejected", "rejected"), ("Filtered", "filtered"),
                                        ("Duplicates", "duplicates_dropped"),
                                        ("Written to RustFS", "flushed_lake")]):
        col.metric(label, c.get(key, 0))
    left, right = st.columns([2, 1])
    with left:
        st.subheader("Live Events")
        ev = pd.DataFrame(get(f"{settings.collector_url}/v1/events/live?limit=60"))
        if not ev.empty:
            st.dataframe(ev[["received_at", "status", "event", "userId", "category"]]
                         if "category" in ev else ev, width=True, height=340)
    with right:
        st.subheader("Event mix")
        if stats["event_counts"]:
            st.bar_chart(pd.Series(stats["event_counts"]))
        st.caption("Destinations")
        st.json(stats["destinations"], expanded=False)


def page_live():
    st.title("Event Stream · live")
    n = st.number_input("Events per invocation", 1, 100, 20)
    if st.button("▶ Invoke mobile_events (local FaaS)"):
        res = requests.post(f"{settings.faas_url}/invoke/mobile_events", json={"count": int(n)}, timeout=60).json()
        st.success(f"{res['status']} in {res['duration_ms']} ms")
        st.code(res["logs"][-1500:] or "(no logs)")
    live_fragment()


# --------------------------------------------------------------- Customer 360
def page_profiles():
    st.title("Customer 360")
    profiles = wh("SELECT * FROM customer_profiles ORDER BY engagement_score DESC")
    if profiles.empty:
        st.info("No profiles yet — generate events and run the pipeline.")
        return
    cid = st.selectbox("Customer", profiles["customer_id"].tolist())
    p = profiles[profiles.customer_id == cid].iloc[0]

    m = st.columns(6)
    m[0].metric("Engagement", p.engagement_score)
    m[1].metric("Articles read", int(p.articles_viewed))
    m[2].metric("AI articles", int(p.ai_article_views))
    m[3].metric("Bookmarks", int(p.articles_bookmarked))
    m[4].metric("Active days", int(p.active_days))
    m[5].metric("Read time", f"{int(p.total_read_seconds)//60} min")

    a, b = st.columns([1, 1])
    with a:
        st.subheader("Identity graph")
        st.dataframe(wh(f"SELECT alias_type, alias_id, identity_cluster_size FROM identity_map WHERE customer_id = '{cid}'"),
                     width=True)
        st.subheader("Relationship")
        st.json({"emails": p.emails, "subscription": p.subscription_tier, "mrr": p.mrr,
                 "conferences": p.conferences, "tickets": p.ticket_types,
                 "favorite_category": p.favorite_category,
                 "first_seen": p.first_seen, "last_seen": p.last_seen})
    with b:
        st.subheader("Category interest")
        cat = wh(f"""SELECT category, COUNT(*) AS views FROM mobile_events e
                     LEFT JOIN identity_map m ON m.alias_id = COALESCE(e.user_id, e.anonymous_id)
                     WHERE COALESCE(m.customer_id, e.user_id, e.anonymous_id) = '{cid}'
                       AND category IS NOT NULL GROUP BY category ORDER BY views DESC""")
        if not cat.empty:
            st.bar_chart(cat.set_index("category"))
        st.subheader("Recent activity")
        st.dataframe(wh(f"""SELECT event_ts, event_name, article_title, category, platform, duration_seconds
                            FROM mobile_events e
                            LEFT JOIN identity_map m ON m.alias_id = COALESCE(e.user_id, e.anonymous_id)
                            WHERE COALESCE(m.customer_id, e.user_id, e.anonymous_id) = '{cid}'
                            ORDER BY event_ts DESC LIMIT 40"""), width=True, height=320)


# ----------------------------------------------------------------- Activation
def page_audiences():
    st.title("SQL Models & Reverse ETL")
    syncs = load_syncs()
    cfg = st.selectbox("Model / sync", syncs, format_func=lambda c: f"{c['name']}  ({c['model']})")
    try:
        df = wh(f"SELECT * FROM {cfg['model']}")
    except Exception as exc:  # noqa: BLE001
        st.warning(f"Model not built yet: {exc}")
        return
    st.dataframe(df, width=True, height=320)
    st.caption(f"{len(df)} rows · destination: {cfg['destination']}")
    if st.button("🚀 Activate (run Reverse ETL sync)"):
        st.json(run_sync(cfg))
    st.subheader("Downstream marketing system (SQLite CRM)")
    crm = pd.DataFrame(read_crm())
    if not crm.empty:
        st.dataframe(crm, width=True, height=260)
    st.subheader("Sync history")
    st.dataframe(pd.DataFrame(sync_history()), width=True)


# ----------------------------------------------------------------- Governance
def page_governance():
    st.title("Pipeline & Governance")
    if st.button("⚙ Run warehouse pipeline now"):
        st.json(requests.post(f"{settings.warehouse_url}/jobs/run", timeout=300).json())
    st.subheader("Layer row counts")
    st.dataframe(pd.DataFrame(get(f"{settings.warehouse_url}/tables")), width=True)
    a, b = st.columns(2)
    with a:
        st.subheader("Validation violations")
        st.json(get(f"{settings.collector_url}/stats")["violations"], expanded=True)
        st.subheader("Dead-letter sample (RustFS)")
        keys = store.list_keys(settings.bucket_raw, "rejected/")
        if keys:
            recs = store.read_ndjson(settings.bucket_raw, keys[-1])[:10]
            st.code("\n".join(json.dumps(r) for r in recs)[:4000])
        else:
            st.caption("Nothing rejected yet.")
    with b:
        st.subheader("Recent warehouse runs")
        st.json(get(f"{settings.warehouse_url}/jobs/status?limit=5"), expanded=False)
        st.subheader("FaaS invocations")
        st.dataframe(pd.DataFrame(get(f"{settings.faas_url}/invocations?limit=10"))
                     .drop(columns=["logs"], errors="ignore"), width=True)
    st.subheader("Data quality checks")
    st.dataframe(wh("""
        SELECT 'duplicate message_ids' AS check, COUNT(*) AS issues FROM (
            SELECT message_id FROM mobile_events GROUP BY 1 HAVING COUNT(*) > 1)
        UNION ALL SELECT 'events without category', COUNT(*) FROM mobile_events WHERE category IS NULL
        UNION ALL SELECT 'unresolved anonymous-only events', COUNT(*) FROM mobile_events
                  WHERE user_id IS NULL AND anonymous_id NOT IN (SELECT alias_id FROM identity_map WHERE alias_type='user_id')
    """), width=True)


# ---------------------------------------------------------------- SQL console
def page_sql():
    st.title("SQL Console (DuckDB)")
    default = """SELECT customer_id, ai_article_views, conferences, subscription_tier, engagement_score
FROM customer_profiles ORDER BY ai_article_views DESC"""
    sql = st.text_area("SQL", default, height=180)
    if st.button("Run"):
        st.dataframe(wh(sql), width=True)


if guard():
    page = st.sidebar.radio("Navigate", ["Live Events", "Customer 360", "Audiences & Activation",
                                         "Pipeline & Governance", "SQL Console"])
    st.sidebar.caption(f"Storage: **{settings.storage_backend}** · {settings.rustfs_endpoint}")
    {"Live Events": page_live, "Customer 360": page_profiles, "Audiences & Activation": page_audiences,
     "Pipeline & Governance": page_governance, "SQL Console": page_sql}[page]()
