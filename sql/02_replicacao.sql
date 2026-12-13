CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD :'replicator_password';
GRANT SELECT ON public.clientes_lake TO replicator;
CREATE PUBLICATION pub_clientes_lake FOR TABLE public.clientes_lake;