import struct
from pymodbus.client.sync import ModbusTcpClient
from pymodbus.server.sync import StartTcpServer
from pymodbus.datastore import ModbusSlaveContext, ModbusServerContext
from pymodbus.datastore import ModbusSequentialDataBlock
import threading
import time
import sys
import os
import signal
import socketserver

GATEWAY_IP = "10.161.140.100"
GATEWAY_PORT = 502

def read_value():
    client = ModbusTcpClient(GATEWAY_IP, port=GATEWAY_PORT)
    if client.connect():
        result = client.read_input_registers(address=0, count=2, unit=1)
        client.close()
        if not result.isError():
            reg1 = result.registers[0]
            reg2 = result.registers[1]
            raw = struct.pack(">HH", reg2, reg1)
            return struct.unpack(">f", raw)[0]
    return 0.0

def build_context(value):
    raw = struct.pack(">f", value)
    hi, lo = struct.unpack(">HH", raw)
    values = [0] * 20500
    values[20498] = hi
    values[20499] = lo
    store = ModbusSlaveContext(hr=ModbusSequentialDataBlock(0, values))
    return ModbusServerContext(slaves=store, single=True)

def updater(context):
    while True:
        value = read_value()
        print(f"Odczytano: {value}")
        raw = struct.pack(">f", value)
        hi, lo = struct.unpack(">HH", raw)
        context[0x00].setValues(3, 20498, [hi, lo])
        time.sleep(1)

print(f"Daj mu 130 sekund")

for i in range(130, 0, -1):
    print(f"\r{i} ", end="", flush=True)
    time.sleep(1)
print("0")

value = read_value()
print(f"Pierwsza wartość: {value}")
context = build_context(value)

t = threading.Thread(target=updater, args=(context,), daemon=True)
t.start()

print("Serwer nasłuchuje na 0.0.0.0:1502 … (Ctrl+C aby zatrzymać)")
try:
    os.system("fuser -k 1502/tcp 2>/dev/null")
    time.sleep(1)
    StartTcpServer(context=context, address=("0.0.0.0", 1502))
except KeyboardInterrupt:
    print("\nZatrzymywanie serwera...")
    os.kill(os.getpid(), signal.SIGTERM)
    sys.exit(0)