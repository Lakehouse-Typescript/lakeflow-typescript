"""Read TypeScript data and rebuild the corresponding records with native libraries."""
import json
import sys
from base64 import b64decode, b64encode
from datetime import datetime, timedelta, timezone
from decimal import Decimal, getcontext
from io import BytesIO

import fastavro
import google.protobuf as pb
import pyarrow as pa
from google.protobuf.json_format import MessageToDict
from google.protobuf.timestamp_pb2 import Timestamp
from google.protobuf.wrappers_pb2 import BytesValue, Int64Value, UInt64Value

getcontext().prec = 76
data = json.load(sys.stdin)
units = {"s": 10**9, "ms": 10**6, "us": 1000, "ns": 1}
schema = pa.schema([
    pa.field("id", pa.int64(), False),
    pa.field("cost", pa.decimal128(38, 7), False),
    pa.field("wide", pa.decimal256(76, 26)),
    pa.field("raw", pa.binary(), False),
    pa.field("label", pa.string()),
    *(pa.field(key, pa.timestamp(key, "UTC"), False) for key in units),
])
rows, packets, proto = [], [], []
epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
for index, raw in enumerate(data["values"]):
    row = dict(raw, id=int(raw["id"]), raw=b64decode(raw["raw"]))
    for key, scale in [("cost", 7), ("wide", 26)]:
        if row[key] is not None:
            row[key] = Decimal(row[key]).scaleb(-scale)
    msg = dict(raw, id=MessageToDict(Int64Value(value=row["id"])),
               raw=MessageToDict(BytesValue(value=row["raw"])))
    for key in ("cost", "wide"):
        if row[key] is not None:
            msg[key] = format(row[key], "f")
    for key, factor in units.items():
        row[key] = int(raw[key])
        stamp = Timestamp()
        stamp.FromNanoseconds(row[key] * factor)
        msg[key] = MessageToDict(stamp)
    rows.append(row)
    proto.append(msg)
    logical = dict(row, **{key: epoch + timedelta(microseconds=row[key] * units[key] // 1000)
                          for key in ("s", "ms", "us")})
    packet = BytesIO(b64decode(data["avro"][index]))
    assert fastavro.schemaless_reader(packet, data["schema"]) == logical
    assert not packet.read()
    output = BytesIO()
    fastavro.schemaless_writer(output, data["schema"], logical)
    packets.append(b64encode(output.getvalue()).decode())
assert proto == data["proto"]
table = pa.Table.from_pylist(rows, schema=schema)
assert pa.ipc.open_file(b64decode(data["ipc"])).read_all().equals(table)
unsigned = pa.ipc.open_stream(b64decode(data["unsigned"])).read_all()
assert unsigned.schema == pa.schema([pa.field("id", pa.uint64(), False)])
assert [MessageToDict(UInt64Value(value=int(row["id"]) + 2**63)) for row in rows] == data["unsignedProto"]
assert unsigned["id"].to_pylist() == list(map(int, data["unsignedProto"]))
sink = pa.BufferOutputStream()
with pa.ipc.new_stream(sink, schema) as writer:
    writer.write_table(table, max_chunksize=3)
json.dump(dict(ipc=b64encode(sink.getvalue()).decode(), avro=packets, proto=proto,
               versions=dict(pyarrow=pa.__version__, fastavro=fastavro.__version__,
                             protobuf=pb.__version__)), sys.stdout)
