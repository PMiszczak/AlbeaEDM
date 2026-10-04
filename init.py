import sqlite3
import pandas as pd

DB_FILE = "data.db"
CSV_FILE = "EDE_631150_inputs.csv"
MAP_FILE = "map.txt"
MAP_CSV  = "map.csv"

INSTALLED_POWER_DEFAULT = 173.0
ALARM_MIN_DEFAULT = 0.5
ALARM_MAX_DEFAULT = 5.0
BUFFER_SIZE = 24
BASE_ADDR_START = 0
REG_BLOCK_SIZE = 10


# ─────────────────────────────────────────────
# SANITIZE
# ─────────────────────────────────────────────
def sanitize_name(name: str) -> str:
    name = str(name).strip()
    for ch in (" ", "/", "-", "."):
        name = name.replace(ch, "_")
    return name.lower()


# ─────────────────────────────────────────────
# CSV
# ─────────────────────────────────────────────
def get_locations_from_csv():
    df = pd.read_csv(CSV_FILE, sep=";")
    locations = []

    for _, row in df.iterrows():
        name = sanitize_name(row["Name"])

        if "energia_czynna" not in name:
            continue

        group = name.replace("_energia_czynna", "")
        locations.append(group)

    return locations


# ─────────────────────────────────────────────
# CONFIG TABLE
# ─────────────────────────────────────────────
def create_config_table(conn, locations):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS config (
            location        TEXT PRIMARY KEY,
            installed_power REAL NOT NULL DEFAULT 173.0,
            alarm_min       REAL NOT NULL DEFAULT 0.5,
            alarm_max       REAL NOT NULL DEFAULT 5.0
        )
    """)
    conn.commit()
    print("Tabela config gotowa.")

    # Usuń lokalizacje, których nie ma już w aktualnym CSV
    existing = [row[0] for row in conn.execute("SELECT location FROM config").fetchall()]
    stale = [loc for loc in existing if loc not in locations]
    for loc in stale:
        conn.execute("DELETE FROM config WHERE location = ?", (loc,))
        print(f"  [DEL]  {loc} usunięto (nie istnieje już w CSV)")
    conn.commit()

    inserted = 0
    skipped = 0

    for loc in locations:
        existing_row = conn.execute(
            "SELECT 1 FROM config WHERE location = ?", (loc,)
        ).fetchone()

        if existing_row:
            print(f"  [SKIP] {loc} już istnieje")
            skipped += 1
            continue

        conn.execute("""
            INSERT INTO config (location, installed_power, alarm_min, alarm_max)
            VALUES (?, ?, ?, ?)
        """, (loc, INSTALLED_POWER_DEFAULT, ALARM_MIN_DEFAULT, ALARM_MAX_DEFAULT))

        print(f"  [OK]   {loc} → installed_power={INSTALLED_POWER_DEFAULT}, alarm_min={ALARM_MIN_DEFAULT}, alarm_max={ALARM_MAX_DEFAULT}")
        inserted += 1

    conn.commit()
    print(f"\nDodano: {inserted}, pominięto: {skipped}, usunięto: {len(stale)}")

    print("\n--- Zawartość tabeli config ---")
    rows = conn.execute("SELECT * FROM config ORDER BY location").fetchall()
    for row in rows:
        print(f"  {row[0]:<20} installed_power={row[1]:>8.1f}  alarm_min={row[2]:>5.2f}  alarm_max={row[3]:>5.2f}")


# ─────────────────────────────────────────────
# ARCHIVE TABLE
# ─────────────────────────────────────────────
def create_archive_table(conn, locations):
    conn.execute("DROP TABLE IF EXISTS measurements_archive")

    columns = ["location TEXT PRIMARY KEY"]
    for i in range(1, BUFFER_SIZE + 1):
        columns.append(f"v{i} REAL")

    conn.execute(f"""
        CREATE TABLE measurements_archive (
            {",".join(columns)}
        )
    """)

    for loc in locations:
        key = f"{loc}_energia_czynna"
        conn.execute(
            "INSERT INTO measurements_archive (location) VALUES (?)",
            (key,)
        )

    conn.commit()
    print(f"\nTabela measurements_archive utworzona ({len(locations)} lokalizacji).")


# ─────────────────────────────────────────────
# MAP FILE
# ─────────────────────────────────────────────
def export_map(locations):
    lines = []
    addr = BASE_ADDR_START

    for loc in locations:
        lines.append(f"=== {loc} ===")
        lines.append(f"  pct_max  -> {addr + 0}")
        lines.append(f"  avg_hour -> {addr + 2}")
        lines.append(f"  avg_day  -> {addr + 4}")
        lines.append(f"  pct_hour -> {addr + 6}")
        lines.append(f"  alarm    -> {addr + 8}")
        lines.append("")
        addr += REG_BLOCK_SIZE

    with open(MAP_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    print(f"\nPlik {MAP_FILE} wygenerowany.")


# ─────────────────────────────────────────────
# MAP CSV
# ─────────────────────────────────────────────
SIGNALS_META = [
    ("pct_max",  "%"),
    ("avg_hour", "kW"),
    ("avg_day",  "kW"),
    ("pct_hour", "%"),
    ("alarm",    ""),
]

def export_map_csv(locations):
    rows = []
    addr = BASE_ADDR_START

    for loc in sorted(locations):
        for signal_name, unit in SIGNALS_META:
            rows.append({
                "UnitID":      1,
                "Address":     addr,
                "FC":          3,
                "Datatype":    "REAL",
                "Interval":    1000,
                "Name":        f"{loc}_{signal_name}",
                "Description": "",
                "Unit":        unit,
            })
            addr += 2

    df = pd.DataFrame(rows, columns=[
        "UnitID", "Address", "FC", "Datatype", "Interval", "Name", "Description", "Unit"
    ])
    df.to_csv(MAP_CSV, sep=";", index=False)
    print(f"Plik {MAP_CSV} wygenerowany ({len(rows)} wierszy).")


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
print(f"Łączę z bazą: {DB_FILE}")
conn = sqlite3.connect(DB_FILE)

locations = get_locations_from_csv()
print(f"Znalezione lokalizacje w CSV: {locations}\n")

create_config_table(conn, locations)
create_archive_table(conn, locations)
export_map(locations)
export_map_csv(locations)

conn.close()
print("\nGotowe. Możesz uruchomić main.py")