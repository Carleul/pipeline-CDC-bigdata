import random
from faker import Faker
fake = Faker("pt_BR")
ids = list(range(1, 1001))   # ids existentes (ajuste conforme o seu banco)
linhas = []

# 50 INSERTs
for _ in range(50):
    qtd = random.randint(1, 5); total = round(random.uniform(30, 3000), 2)
    linhas.append(
        "INSERT INTO public.clientes_lake (nome_completo, dt_cadastro, dt_ultima_compra, total_gasto, qtd_compra) "
        f"VALUES ('{fake.name().replace(chr(39), chr(39)*2)}', CURRENT_DATE - 10, NOW(), {total}, {qtd});")

# separa ids: os que serão deletados e os que só serão atualizados
random.shuffle(ids)
a_deletar, restantes = ids[:30], ids[30:]
repetido = restantes[0]          # atualizado várias vezes
upd_e_del = a_deletar[0]         # atualizado e depois excluído

def update(i):
    v = round(random.uniform(20, 800), 2)
    return (f"UPDATE public.clientes_lake SET qtd_compra = qtd_compra + 1, "
            f"total_gasto = total_gasto + {v}, dt_ultima_compra = NOW() WHERE id = {i};")

for i in restantes[:97]: linhas.append(update(i))
for _ in range(3): linhas.append(update(repetido))   # total >= 100 UPDATEs
linhas.append(update(upd_e_del))
for i in a_deletar: linhas.append(f"DELETE FROM public.clientes_lake WHERE id = {i};")

open("sql/03_operacoes.sql", "w", encoding="utf-8").write("\n".join(linhas))