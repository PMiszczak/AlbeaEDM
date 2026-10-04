import time
import struct
import sqlite3
import threading
import pandas as pd

from apscheduler.schedulers.background import BackgroundScheduler
from pymodbus.client.sync import ModbusTcpClient
from pymodbus.server.sync import StartTcpServer
from pymodbus.datastore import ModbusSlaveContext, ModbusServerContext, ModbusSequentialDataBlock


# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
DB_FILE = "data.db"
CSV_FILE = "EDE_631150_inputs.csv"

GATEWAY_IP = "10.161.140.100"
GATEWAY_PORT = 502

CLIENT_UNIT = 1
CLIENT_POLL_INTERVAL = 1        # sekundy
ARCHIVE_INTERVAL_MINUTES = 60   # debug; docelowo 60

BASE_ADDR_START = 0
REG_BLOCK_SIZE = 10
BUFFER_SIZE = 24
MAX_REGISTERS_PER_REQUEST = 64

# ─────────────────────────────────────────────
# SHARED STATE
# live_values: sanitized_name → float (zastępuje tabelę measurements)
# max_values:  sanitized_name → float (max od startu procesu)
# ─────────────────────────────────────────────
live_values: dict = {}
max_values:  dict = {}
live_lock = threading.Lock()

archive_initialized = False
first_live_ready = threading.Event()   # sygnał: mamy pierwszy odczyt z Modbusa

# 202 = 202; 201 = 201 - 202
# 219 = 219; 220 = 220 - 219
COMPOSITE = {
    "id201": ["id202"],
    "id220": ["id219"],
}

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
def load_signals():
    df = pd.read_csv(CSV_FILE, sep=";")
    signals = []

    for _, row in df.iterrows():
        signals.append({
            "name":    sanitize_name(row["Name"]),
            "address": int(row["Value Adr"])
        })

    signals.sort(key=lambda x: x["address"])
    return signals


def load_locations(signals):
    locations = []
    for s in signals:
        if "energia_czynna" in s["name"]:
            locations.append(s["name"].replace("_energia_czynna", ""))
    return sorted(locations)  # ← dodane


# ─────────────────────────────────────────────
# DB — ARCHIVE
# ─────────────────────────────────────────────
def db_fetch_archive(key: str):
    conn = sqlite3.connect(DB_FILE)
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT v1, v23, v24 FROM measurements_archive WHERE location = ?",
            (key,)
        )
        row = cur.fetchone()
        if not row:
            return 0.0, 0.0, 0.0
        # None w kolumnach → 0.0
        return (
            float(row[0]) if row[0] is not None else 0.0,
            float(row[1]) if row[1] is not None else 0.0,
            float(row[2]) if row[2] is not None else 0.0,
        )
    finally:
        conn.close()


def db_seed_location(key: str, value: float):
    conn = sqlite3.connect(DB_FILE)
    cur = conn.cursor()
    try:
        placeholders = ", ".join([f"v{i} = ?" for i in range(1, BUFFER_SIZE + 1)])
        cur.execute(
            f"UPDATE measurements_archive SET {placeholders} WHERE location = ?",
            [value] * BUFFER_SIZE + [key]
        )
        conn.commit()
    finally:
        conn.close()


def db_shift_and_insert(key: str, new_value: float):
    conn = sqlite3.connect(DB_FILE)
    cur = conn.cursor()
    try:
        for i in range(1, BUFFER_SIZE):
            cur.execute(
                f"UPDATE measurements_archive SET v{i} = v{i+1} WHERE location = ?",
                (key,)
            )
        cur.execute(
            f"UPDATE measurements_archive SET v{BUFFER_SIZE} = ? WHERE location = ?",
            (new_value, key)
        )
        conn.commit()
    finally:
        conn.close()


# ─────────────────────────────────────────────
# DB — CONFIG
# ─────────────────────────────────────────────
def db_fetch_location_config(location: str):
    conn = sqlite3.connect(DB_FILE)
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT installed_power, alarm_min, alarm_max FROM config WHERE location = ?",
            (location,)
        )
        row = cur.fetchone()
        if not row:
            print(f"[WARN] Brak konfiguracji dla: {location}, używam domyślnych")
            return 173.0, 0.5, 5.0
        return (
            float(row[0]) if row[0] else 173.0,
            float(row[1]) if row[1] else 0.5,
            float(row[2]) if row[2] else 5.0,
        )
    except Exception as e:
        print(f"[ERROR] db_fetch_location_config({location}): {e}")
        return 173.0, 0.5, 5.0
    finally:
        conn.close()


# ─────────────────────────────────────────────
# MODBUS CLIENT
# ─────────────────────────────────────────────
def build_read_blocks(signals):
    addresses = sorted(set(s["address"] for s in signals))
    blocks = []
    start = addresses[0]
    end = start + 1

    for addr in addresses[1:]:
        if (addr + 1) - start <= MAX_REGISTERS_PER_REQUEST:
            end = addr + 1
        else:
            blocks.append((start, end - start + 1))
            start = addr
            end = addr + 1

    blocks.append((start, end - start + 1))
    return blocks


def decode_float(register_map: dict, address: int):
    try:
        r1 = register_map[address]
        r2 = register_map[address + 1]
        raw = struct.pack(">HH", r2, r1)
        return round(struct.unpack(">f", raw)[0], 4)
    except Exception:
        return None


def modbus_client_loop(signals, blocks):
    global archive_initialized

    print(f"[CLIENT] Start, gateway={GATEWAY_IP}:{GATEWAY_PORT}")

    while True:
        try:
            client = ModbusTcpClient(GATEWAY_IP, port=GATEWAY_PORT)

            if not client.connect():
                print("[CLIENT] Brak połączenia, retry za 5s")
                time.sleep(5)
                continue

            all_regs = {}

            for start, count in blocks:
                result = client.read_input_registers(
                    address=start, count=count, unit=CLIENT_UNIT
                )
                if result.isError():
                    print(f"[CLIENT] Błąd bloku start={start}")
                    continue
                for offset, val in enumerate(result.registers):
                    all_regs[start + offset] = val

            client.close()

            with live_lock:
                for s in signals:
                    val = decode_float(all_regs, s["address"])
                    if val is not None:
                        live_values[s["name"]] = val
                        # aktualizuj max
                        prev_max = max_values.get(s["name"])
                        if prev_max is None or val > prev_max:
                            max_values[s["name"]] = val

            # sygnał: pierwszy odczyt gotowy
            if not first_live_ready.is_set():
                first_live_ready.set()
                print("[CLIENT] Pierwszy odczyt gotowy")

        except Exception as e:
            print(f"[CLIENT] Wyjątek: {e}")

        time.sleep(CLIENT_POLL_INTERVAL)


# ─────────────────────────────────────────────
# SCHEDULER — archiwizacja
# ─────────────────────────────────────────────
def archive_job(locations):
    global archive_initialized

    print(f"[ARCHIVE] Job start {time.strftime('%H:%M:%S')}")

    for loc in locations:
        key = f"{loc}_energia_czynna"

        with live_lock:
            val = live_values.get(key)

        if val is None:
            print(f"[ARCHIVE] Brak wartości live dla {key}, pomijam")
            continue

        if not archive_initialized:
            db_seed_location(key, val)
            print(f"[ARCHIVE] SEED {key} => {val}")
        else:
            db_shift_and_insert(key, val)
            print(f"[ARCHIVE] UPDATE {key} => {val}")

    archive_initialized = True

'''
# ─────────────────────────────────────────────
# CALCULATION
# ─────────────────────────────────────────────
def calculate(location: str) -> dict:
    v1, v23, v24 = db_fetch_archive(f"{location}_energia_czynna")

    avg_hour = round(v24 - v23, 4)
    avg_day  = round((v24 - v1) / 24.0, 4)

    with live_lock:
        max_power     = max_values.get(f"{location}_moc_czynna", 0.0)
        current_power = live_values.get(f"{location}_moc_czynna", 0.0)

    installed_power, alarm_min, alarm_max = db_fetch_location_config(location)

    if installed_power == 0:
        installed_power = 1.0

    pct_max  = round((max_power / installed_power) * 100.0, 4)
    pct_hour = round((avg_hour  / installed_power) * 100.0, 4)

    alarm = 9999 if alarm_min < current_power < alarm_max else 0

    return {
        "pct_max":  pct_max,
        "avg_hour": avg_hour,
        "avg_day":  avg_day,
        "pct_hour": pct_hour,
        "alarm":    alarm,
    }
'''
# ─────────────────────────────────────────────
# CALCULATION
# ─────────────────────────────────────────────
def fetch_archive_corrected(location: str):
    """Archiwum energii z odjęciem liczników podrzędnych."""
    v1, v23, v24 = db_fetch_archive(f"{location}_energia_czynna")

    for sub in COMPOSITE.get(location, []):
        s1, s23, s24 = db_fetch_archive(f"{sub}_energia_czynna")
        v1  -= s1
        v23 -= s23
        v24 -= s24

    return v1, v23, v24


def calculate(location: str) -> dict:
    v1, v23, v24 = fetch_archive_corrected(location)

    avg_hour = round(v24 - v23, 4)
    avg_day  = round((v24 - v1) / 24.0, 4)

    with live_lock:
        max_power     = max_values.get(f"{location}_moc_czynna", 0.0)
        current_power = live_values.get(f"{location}_moc_czynna", 0.0)

        # odejmij moc liczników podrzędnych
        for sub in COMPOSITE.get(location, []):
            max_power     -= max_values.get(f"{sub}_moc_czynna", 0.0)
            current_power -= live_values.get(f"{sub}_moc_czynna", 0.0)

    # zabezpieczenie przed ujemnymi (desynchronizacja odczytów)
    max_power     = max(max_power, 0.0)
    current_power = max(current_power, 0.0)
    avg_hour      = max(avg_hour, 0.0)
    avg_day       = max(avg_day, 0.0)

    installed_power, alarm_min, alarm_max = db_fetch_location_config(location)

    if installed_power == 0:
        installed_power = 1.0

    pct_max  = round((max_power / installed_power) * 100.0, 4)
    pct_hour = round((avg_hour  / installed_power) * 100.0, 4)

    alarm = 9999 if alarm_min < current_power < alarm_max else 0

    return {
        "pct_max":  pct_max,
        "avg_hour": avg_hour,
        "avg_day":  avg_day,
        "pct_hour": pct_hour,
        "alarm":    alarm,
    }

# ─────────────────────────────────────────────
# MODBUS SERVER
# ─────────────────────────────────────────────
def write_float(context, addr: int, value):
    try:
        value = float(value)
    except Exception:
        value = 0.0

    raw = struct.pack(">f", value)
    hi, lo = struct.unpack(">HH", raw)
    context[0x00].setValues(3, addr, [hi, lo])


def server_worker(context, locations):
    addr_map = {}
    addr = BASE_ADDR_START
    for loc in locations:
        addr_map[loc] = addr
        addr += REG_BLOCK_SIZE

    print("[SERVER] Worker czeka na pierwszy odczyt z Modbusa...")
    first_live_ready.wait()   # poczekaj aż klient cokolwiek odczyta
    print("[SERVER] Worker start")

    while True:
        for loc in locations:
            result = calculate(loc)
            print(f"  {loc}: {result}")

            base = addr_map[loc]
            write_float(context, base + 0, result["pct_max"])
            write_float(context, base + 2, result["avg_hour"])
            write_float(context, base + 4, result["avg_day"])
            write_float(context, base + 6, result["pct_hour"])
            write_float(context, base + 8, result["alarm"])

        time.sleep(1)


def build_server_context():
    store = ModbusSlaveContext(
        hr=ModbusSequentialDataBlock(0, [0] * 5000)
    )
    return ModbusServerContext(slaves=store, single=True)


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
def main():
    print("=" * 50)
    print("START SYSTEMU")
    print("=" * 50)

    signals   = load_signals()
    locations = load_locations(signals)
    blocks    = build_read_blocks(signals)

    print(f"[INIT] Sygnały: {len(signals)}, lokalizacje: {len(locations)}")

    # klient Modbus (odczyt z gateway)
    t_client = threading.Thread(
        target=modbus_client_loop,
        args=(signals, blocks),
        daemon=True
    )
    t_client.start()

    # scheduler archiwizacji — odpala się dopiero po pierwszym odczycie
    def start_scheduler():
        first_live_ready.wait()
        print("[ARCHIVE] Pierwszy odczyt gotowy, uruchamiam scheduler")

        scheduler = BackgroundScheduler(timezone="Europe/Warsaw")
        scheduler.add_job(
            archive_job,
            trigger="interval",
            minutes=ARCHIVE_INTERVAL_MINUTES,
            args=[locations],
            id="archive",
            replace_existing=True,
        )
        archive_job(locations)  # pierwsze wypełnienie od razu
        scheduler.start()

        try:
            while True:
                time.sleep(1)
        except Exception:
            scheduler.shutdown(wait=False)

    t_scheduler = threading.Thread(target=start_scheduler, daemon=True)
    t_scheduler.start()

    # worker serwera (czeka na first_live_ready wewnętrznie)
    context = build_server_context()

    t_server_worker = threading.Thread(
        target=server_worker,
        args=(context, locations),
        daemon=True
    )
    t_server_worker.start()

    '''
    print("[SERVER] Start TCP 0.0.0.0:1502")
    StartTcpServer(context=context, address=("0.0.0.0", 1502))
    print("[SERVER] Start TCP 0.0.0.0:1503")
    StartTcpServer(context=context, address=("0.0.0.0", 1503))
    '''
    
    print("[SERVER] Start TCP 0.0.0.0:1502")
    t_server_1502 = threading.Thread(
        target=StartTcpServer,
        kwargs={"context": context, "address": ("0.0.0.0", 1502)},
        daemon=True
    )
    t_server_1502.start()

    print("[SERVER] Start TCP 0.0.0.0:1503")
    StartTcpServer(context=context, address=("0.0.0.0", 1503))


if __name__ == "__main__":
    main()
