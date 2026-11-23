"""
Ek ID do -> uske saare direct children (Level 1) aur un children ke children (Level 2)
Excel me export. Level 2 > 1M rows ho to multiple sheets me split + CSV backup.

Source:
    links     (parentid, childid)
    companies (id, name)

Requires: pip install pyodbc pandas xlsxwriter
"""

import time
import warnings

import pandas as pd
import pyodbc

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")

# ---------------- CONFIG ----------------
SERVER = "YOUR_SERVER_NAME"
DATABASE = "YOUR_DATABASE_NAME"
CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    f"SERVER={SERVER};DATABASE={DATABASE};Trusted_Connection=yes;"
)
MAX_ROWS = 1_000_000     # Excel limit 1,048,576 -> safe margin
CHUNK = 100_000          # Level 2 fetch chunk size (progress ke liye)
USE_NOLOCK = True        # read-only report: locks pe wait nahi karega
# ----------------------------------------

NL = "WITH (NOLOCK)" if USE_NOLOCK else ""

# pyodbc Python str ko NVARCHAR bhejta hai; column VARCHAR ho to index use nahi hota
# (full scan -> bahut slow). Isliye param ko VARCHAR me cast kar rahe hain.
P = "CAST(? AS VARCHAR(100))"

SQL_ROOT = f"SELECT name FROM companies {NL} WHERE id = {P}"

# Temp table: CREATE bina params ke (warna sp_executesql scope ke saath drop ho jata hai),
# phir INSERT params ke saath.
SQL_TEMP_STEPS = [
    ("IF OBJECT_ID('tempdb..#l1') IS NOT NULL DROP TABLE #l1;", False),
    ("SELECT TOP 0 childid INTO #l1 FROM links;", False),
    (f"INSERT INTO #l1 (childid) SELECT DISTINCT childid FROM links {NL} WHERE parentid = {P};", True),
    ("CREATE CLUSTERED INDEX ix_l1 ON #l1(childid);", False),
]

SQL_LEVEL1 = f"""
SELECT
    {P}        AS parent_id,
    p.name     AS parent_name,
    t.childid  AS child_id,
    c.name     AS child_name
FROM #l1 t
LEFT JOIN companies c {NL} ON c.id = t.childid
LEFT JOIN companies p {NL} ON p.id = {P}
"""

SQL_LEVEL2 = f"""
SELECT
    l2.parentid AS parent_id,
    p.name      AS parent_name,
    l2.childid  AS child_id,
    c.name      AS child_name
FROM #l1 t
JOIN links l2 {NL}          ON l2.parentid = t.childid
LEFT JOIN companies p {NL}  ON p.id = l2.parentid
LEFT JOIN companies c {NL}  ON c.id = l2.childid
"""


def log(msg, t0=None):
    extra = f"  ({time.time() - t0:.1f}s)" if t0 else ""
    print(f"[{time.strftime('%H:%M:%S')}] {msg}{extra}", flush=True)


def write_split(writer, df, base_name):
    """MAX_ROWS se zyada ho to df ko multiple sheets me likho."""
    if len(df) <= MAX_ROWS:
        df.to_excel(writer, sheet_name=base_name, index=False)
        return
    for i, start in enumerate(range(0, len(df), MAX_ROWS), 1):
        df.iloc[start:start + MAX_ROWS].to_excel(
            writer, sheet_name=f"{base_name}_{i}", index=False
        )


def main():
    root_id = input("Enter ID: ").strip()
    if not root_id:
        print("ID khaali hai.")
        return

    t_all = time.time()
    log("Connecting...")
    with pyodbc.connect(CONN_STR, autocommit=True) as conn:
        log("Connected")

        t0 = time.time()
        root = pd.read_sql(SQL_ROOT, conn, params=[root_id])
        name = root["name"].iloc[0] if not root.empty else "N/A"
        log(f"Root: {root_id} | {name}", t0)

        t0 = time.time()
        cur = conn.cursor()
        for sql, needs_param in SQL_TEMP_STEPS:
            if needs_param:
                cur.execute(sql, root_id)
            else:
                cur.execute(sql)
        cur.close()
        log("Level 1 ids -> temp table", t0)

        t0 = time.time()
        lvl1 = pd.read_sql(SQL_LEVEL1, conn, params=[root_id, root_id])
        log(f"Level 1 children : {len(lvl1):,}", t0)

        t0 = time.time()
        parts, n = [], 0
        for chunk in pd.read_sql(SQL_LEVEL2, conn, chunksize=CHUNK):
            parts.append(chunk)
            n += len(chunk)
            log(f"  Level 2 fetched {n:,} rows", t0)
        lvl2 = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(
            columns=["parent_id", "parent_name", "child_id", "child_name"]
        )
        lvl2 = lvl2.drop_duplicates()
        log(f"Level 2 children : {len(lvl2):,}", t0)

    lvl1 = lvl1.sort_values(["child_name"], na_position="last")
    lvl2 = lvl2.sort_values(["parent_name", "child_name"], na_position="last")

    t0 = time.time()
    out_file = f"children_{root_id}.xlsx"
    log("Writing Excel...")
    with pd.ExcelWriter(out_file, engine="xlsxwriter") as writer:
        write_split(writer, lvl1, "Level1_Children")
        write_split(writer, lvl2, "Level2_Children")
        for ws in writer.sheets.values():
            ws.set_column(0, 3, 30)
    log(f"Saved -> {out_file}", t0)

    if len(lvl2) > MAX_ROWS:
        t0 = time.time()
        csv_file = f"children_{root_id}_level2.csv"
        lvl2.to_csv(csv_file, index=False, encoding="utf-8-sig")
        log(f"Saved -> {csv_file}", t0)

    log("Done", t_all)


if __name__ == "__main__":
    main()
    
