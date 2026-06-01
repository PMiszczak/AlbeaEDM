import struct
from pymodbus.server.sync import StartTcpServer
from pymodbus.datastore import ModbusSlaveContext, ModbusServerContext
from pymodbus.datastore import ModbusSequentialDataBlock

raw = struct.pack(">f", 12.23)
hi, lo = struct.unpack(">HH", raw)

# blok od 0 do 20499, wypełniony zerami, wartość wstawiona na końcu
values = [0] * 20500
values[20498] = hi
values[20499] = lo

store = ModbusSlaveContext(
    hr=ModbusSequentialDataBlock(0, values)
)
context = ModbusServerContext(slaves=store, single=True)

print(f"12.13 → HR[20498]={hi:#06x}, HR[20499]={lo:#06x}")
print("Serwer nasłuchuje na 0.0.0.0:1502 …")
StartTcpServer(context=context, address=("0.0.0.0", 1502))