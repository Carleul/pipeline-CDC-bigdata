import io, os, json, time
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import boto3, pyarrow as pa, pyarrow.parquet as pq
from botocore.config import Config

from pyflink.common import Types, Time, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows

TZ = ZoneInfo("America/Sao_Paulo")
EPOCH = datetime(1970, 1, 1)

SCHEMA = pa.schema([
    ("op", pa.string()), ("lsn", pa.int64()), ("ts_ms", pa.int64()),
    ("id", pa.int32()), ("nome_completo", pa.string()),
    ("dt_cadastro", pa.date32()), ("dt_ultima_compra", pa.timestamp("us")),
    ("total_gasto", pa.decimal128(15, 2)), ("qtd_compra", pa.int32()),
])

def parse(raw):
    ev = json.loads(raw)
    op = ev["op"]
    row = ev["after"] if op in ("c", "u", "r") else ev["before"]
    ts_ms = ev["ts_ms"]
    return {
        "op": op,
        "lsn": ev["source"]["lsn"],
        "ts_ms": ts_ms,
        "id": row["id"],
        "nome_completo": row.get("nome_completo"),
        "dt_cadastro": (date(1970, 1, 1) + timedelta(days=row["dt_cadastro"])) if row.get("dt_cadastro") is not None else None,
        "dt_ultima_compra": (EPOCH + timedelta(microseconds=row["dt_ultima_compra"])) if row.get("dt_ultima_compra") is not None else None,
        "total_gasto": Decimal(row["total_gasto"]) if row.get("total_gasto") is not None else None,
        "qtd_compra": row.get("qtd_compra"),
        "dt": datetime.fromtimestamp(ts_ms / 1000, TZ).strftime("%Y-%m-%d"),
    }

class GravaParquetS3(ProcessWindowFunction):
    def open(self, ctx):
        self.s3 = boto3.client(
            "s3", endpoint_url="http://alarik:8080", region_name="us-east-1",
            aws_access_key_id=os.environ["ALARIK_ACCESS_KEY"],
            aws_secret_access_key=os.environ["ALARIK_SECRET_KEY"],
            config=Config(s3={"addressing_style": "path"}),
        )

    def process(self, key, context, elements):
        rows = [{k: v for k, v in e.items() if k != "dt"} for e in elements]
        tabela = pa.Table.from_pylist(rows, schema=SCHEMA)
        buf = io.BytesIO()
        pq.write_table(tabela, buf, compression="snappy")
        chave = f"bronze/cdc/clientes_lake/dt={key}/eventos-{int(time.time()*1000)}.parquet"
        self.s3.put_object(Bucket="datalake", Key=chave, Body=buf.getvalue())
        yield chave

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = (KafkaSource.builder()
              .set_bootstrap_servers("kafka:9092")          # confira no compose
              .set_topics("cdc.public.clientes_lake")
              .set_group_id("g1_pipeline")
              .set_starting_offsets(KafkaOffsetsInitializer.earliest())
              .set_value_only_deserializer(SimpleStringSchema())
              .build())

    (env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-cdc")
        .filter(lambda v: v is not None and v.strip() != "")
        .map(parse)
        .key_by(lambda e: e["dt"], key_type=Types.STRING())
        .window(TumblingProcessingTimeWindows.of(Time.seconds(30)))
        .process(GravaParquetS3(), Types.STRING())
        .print())

    env.execute("g1_pipeline")

if __name__ == "__main__":
    main()