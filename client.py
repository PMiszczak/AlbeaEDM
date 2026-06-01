from pymodbus.client.sync import ModbusTcpClient
import struct

GATEWAY_IP = "10.161.140.100"
GATEWAY_PORT = 502

client = ModbusTcpClient(GATEWAY_IP, port=GATEWAY_PORT)

print('Hello, world!')

if client.connect():

    result = client.read_input_registers(
        address=0,
        count=2,
        #w starych wersjach było unit=1, ale teraz jest device_id=1
        unit=1
    )

    if not result.isError():

        reg1 = result.registers[0]
        reg2 = result.registers[1]

        raw = struct.pack(">HH", reg2, reg1)
        value = struct.unpack(">f", raw)[0]

        print(f"REAL @0 = {value}")

    else:
        print("Błąd:", result)

    client.close()

else:
    print("Nie można połączyć się z bramką")
