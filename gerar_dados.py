import os, random
import psycopg2
from faker import Faker

fake = Faker("pt_BR")
conn = psycopg2.connect(host="localhost", port=5434, dbname="bigdata", user="admin", password=os.environ["PG_PASSWORD"])
cur = conn.cursor()

for _ in range(1000):
    dt_cad = fake.date_between(start_date="-3y", end_date="-30d")
    qtd = random.choice([0, 0, 1, 2, 3, 5, 8, 12])
    if qtd == 0:
        total, ultima = 0, None   # sem compra, sem última compra
    else:
        total = round(random.uniform(20, 5000), 2)
        ultima = fake.date_time_between(start_date=dt_cad, end_date="now")  # nunca antes do cadastro
    cur.execute(
        "INSERT INTO public.clientes_lake (nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) "
        "VALUES (%s,%s,%s,%s,%s)",
        (fake.name(), dt_cad, ultima, total, qtd),
    )
conn.commit()