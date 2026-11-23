"""
Ek ID do -> uske saare direct children (Level 1) aur un children ke children (Level 2)
Excel me export. Level 2 > 1M rows ho to multiple sheets me split + CSV backup.

Source:
    links     (parentid, childid)
    companies (id, name)

Requires: pip install pyodbc pandas xlsxwriter
"""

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
MAX_ROWS = 1_000_000  # Excel limit 1,048,576 -> safe margin
# ----------------------------------------

# Level 1: given id ke direct children
SQL_LEVEL1 = """
SELECT DISTINCT
    l.parentid  AS parent_id,
    p.name      AS parent_name,
    l.childid   AS child_id,
    c.name      AS child_name
FROM links l
LEFT JOIN companies p ON p.id = l.parentid
LEFT JOIN companies c ON c.id = l.childid
WHERE l.parentid = ?
"""

# Level 2: level-1 children ke children
SQL_LEVEL2 = """
SELECT DISTINCT
    l2.parentid AS parent_id,
    p.name      AS parent_name,
    l2.childid  AS child_id,
    c.name      AS child_name
FROM links l1
JOIN links l2         ON l2.parentid = l1.childid
LEFT JOIN companies p ON p.id = l2.parentid
LEFT JOIN companies c ON c.id = l2.childid
WHERE l1.parentid = ?
"""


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

    with pyodbc.connect(CONN_STR) as conn:
        root_name = pd.read_sql(
            "SELECT name FROM companies WHERE id = ?", conn, params=[root_id]
        )
        lvl1 = pd.read_sql(SQL_LEVEL1, conn, params=[root_id])
        lvl2 = pd.read_sql(SQL_LEVEL2, conn, params=[root_id])

    name = root_name["name"].iloc[0] if not root_name.empty else "N/A"
    print(f"Root: {root_id} | {name}")
    print(f"Level 1 children : {len(lvl1)}")
    print(f"Level 2 children : {len(lvl2)}")

    lvl1 = lvl1.sort_values(["child_name"], na_position="last")
    lvl2 = lvl2.sort_values(["parent_name", "child_name"], na_position="last")

    out_file = f"children_{root_id}.xlsx"
    print("Writing Excel...")
    with pd.ExcelWriter(out_file, engine="xlsxwriter") as writer:
        write_split(writer, lvl1, "Level1_Children")
        write_split(writer, lvl2, "Level2_Children")
        for ws in writer.sheets.values():
            ws.set_column(0, 3, 30)
    print(f"Saved -> {out_file}")

    if len(lvl2) > MAX_ROWS:
        csv_file = f"children_{root_id}_level2.csv"
        lvl2.to_csv(csv_file, index=False, encoding="utf-8-sig")
        print(f"Saved -> {csv_file}")


if __name__ == "__main__":
    main()
    
