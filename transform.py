import os
import json
import duckdb
from dotenv import load_dotenv

load_dotenv()

CONFIG = {
    "lake_db":   os.getenv("LAKE_DB", r"data/lake/catalog.db"),
    "output_db": os.getenv("OUTPUT_DB", r"data/transform/transform.db"),
}

def log(msg): print(f"[TRANSFORM] {msg}")

# ─────────────────────────────────────────────────────
# NORMALIZATION
# ─────────────────────────────────────────────────────
STATUS_MAP = {
    "backlog": "backlog",
    "todo": "todo",
    "in progress": "in_progress",
    "inprogress": "in_progress",
    "in_review": "in_review",
    "done": "done",
    "cancelled": "cancelled",
    "canceled": "cancelled",
}

PRIORITY_MAP = {
    "urgent": "urgent",
    "high": "high",
    "medium": "medium",
    "low": "low",
    "no-priority": "none",
    "none": "none",
}

def normalize_status(raw):
    if not raw: return "backlog"
    return STATUS_MAP.get(raw.lower().strip(), raw.lower().strip())

def normalize_priority(raw):
    if not raw: return "none"
    return PRIORITY_MAP.get(raw.lower().strip(), "none")

# ─────────────────────────────────────────────────────
# CONNECTIONS
# ─────────────────────────────────────────────────────
def get_lake_conn():
    return duckdb.connect(CONFIG["lake_db"], read_only=True)

def get_output_conn():
    os.makedirs(os.path.dirname(CONFIG["output_db"]), exist_ok=True)
    return duckdb.connect(CONFIG["output_db"])

# ─────────────────────────────────────────────────────
# TABLE SETUP
# ─────────────────────────────────────────────────────
def setup_tables(conn):
    conn.execute("DROP TABLE IF EXISTS issues_clean")
    conn.execute("""
        CREATE TABLE issues_clean (
            id VARCHAR,
            project_id VARCHAR,
            project_name VARCHAR,
            title_clean VARCHAR,
            status_normalized VARCHAR,
            priority_normalized VARCHAR,
            assignee VARCHAR,
            estimation BIGINT,
            spent_time BIGINT,
            created_on BIGINT
        )
    """)

    conn.execute("DROP TABLE IF EXISTS users_clean")
    conn.execute("""
        CREATE TABLE users_clean (
            id VARCHAR,
            name VARCHAR,
            display_name VARCHAR,
            email VARCHAR
        )
    """)

# ─────────────────────────────────────────────────────
# FETCH DATA
# ─────────────────────────────────────────────────────
def fetch_all(lake):
    issues   = lake.execute("SELECT * FROM issues").fetchdf().to_dict("records")
    projects = lake.execute("SELECT * FROM projects").fetchdf().to_dict("records")
    comments = lake.execute("SELECT * FROM comments").fetchdf().to_dict("records")

    project_map = {p["id"]: p for p in projects}

    comments_map = {}
    for c in comments:
        comments_map.setdefault(c["issue_id"], []).append(c)

    return issues, project_map, comments_map

# ─────────────────────────────────────────────────────
# USERS COLLECTOR (KEY FIX)
# ─────────────────────────────────────────────────────
def collect_users(issues, comments_map):
    users = {}

    def add_user(u):
        if not u:
            return
        uid = str(u)
        if uid not in users:
            users[uid] = {
                "id": uid,
                "name": uid,
                "display_name": uid,
                "email": None,
            }

    for issue in issues:
        add_user(issue.get("created_by"))
        add_user(issue.get("assignee"))

    for cmts in comments_map.values():
        for c in cmts:
            add_user(c.get("author"))

    return list(users.values())

# ─────────────────────────────────────────────────────
# TRANSFORM
# ─────────────────────────────────────────────────────
def process_issues(issues, project_map):
    rows = []

    for issue in issues:
        project = project_map.get(issue.get("project_id"), {})

        rows.append({
            "id": issue.get("id"),
            "project_id": issue.get("project_id"),
            "project_name": project.get("name", ""),
            "title_clean": (issue.get("title") or "").strip(),
            "status_normalized": normalize_status(issue.get("status")),
            "priority_normalized": normalize_priority(issue.get("priority")),
            "assignee": issue.get("assignee"),
            "estimation": issue.get("estimation"),
            "spent_time": issue.get("spent_time"),
            "created_on": issue.get("created_on"),
        })

    return rows

# ─────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────
def main():
    log("Connecting to lake...")
    lake = get_lake_conn()
    log("Lake connected ✓")

    log("Connecting to local DuckDB...")
    out = get_output_conn()
    log("Local DB ready ✓")

    setup_tables(out)

    log("Fetching data...")
    issues, project_map, comments_map = fetch_all(lake)
    lake.close()

    log(f"Loaded {len(issues)} issues")

    # ── Transform issues
    log("Transforming issues...")
    clean_rows = process_issues(issues, project_map)

    if clean_rows:
        cols = list(clean_rows[0].keys())
        out.executemany(
            f"INSERT INTO issues_clean VALUES ({','.join(['?']*len(cols))})",
            [[r[c] for c in cols] for r in clean_rows]
        )
        log(f"Inserted {len(clean_rows)} rows -> issues_clean")

    # ── Collect users
    log("Collecting users...")
    user_rows = collect_users(issues, comments_map)

    if user_rows:
        cols = list(user_rows[0].keys())
        out.executemany(
            f"INSERT INTO users_clean VALUES ({','.join(['?']*len(cols))})",
            [[r[c] for c in cols] for r in user_rows]
        )
        log(f"Inserted {len(user_rows)} rows -> users_clean")

    log("────────────────────────────")
    log(f"issues_clean : {out.execute('SELECT COUNT(*) FROM issues_clean').fetchone()[0]}")
    log(f"users_clean  : {out.execute('SELECT COUNT(*) FROM users_clean').fetchone()[0]}")
    log("Transform finished ✓")

    out.close()

if __name__ == "__main__":
    main()