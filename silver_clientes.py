import io, os
from datetime import date
import boto3, pandas as pd
from botocore.config import Config

s3 = boto3.client(
    "s3", endpoint_url="http://localhost:9000", region_name="us-east-1",
    aws_access_key_id=os.environ["ALARIK_ACCESS_KEY"],
    aws_secret_access_key=os.environ["ALARIK_SECRET_KEY"],
    config=Config(s3={"addressing_style": "path"}),
)
BUCKET, PREFIX = "datalake", "bronze/cdc/clientes_lake/"

dfs = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX):
    for obj in page.get("Contents", []):
        body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
        dfs.append(pd.read_parquet(io.BytesIO(body)))

df = pd.concat(dfs, ignore_index=True)
df = df.sort_values(["lsn", "ts_ms"])
ultimo = df.drop_duplicates(subset="id", keep="last")
atual = ultimo[ultimo["op"] != "d"]
cols = ["id", "nome_completo", "dt_cadastro", "dt_ultima_compra", "total_gasto", "qtd_compra"]
atual = atual[cols]

buf = io.BytesIO()
atual.to_parquet(buf, compression="snappy", index=False)
chave = f"silver/clientes_lake/dt={date.today():%Y-%m-%d}/clientes.parquet"
s3.put_object(Bucket=BUCKET, Key=chave, Body=buf.getvalue())

print("Linhas:", len(atual))
print("Soma total_gasto:", atual["total_gasto"].sum())