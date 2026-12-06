#!/usr/bin/env bash
# Dispara N execuções da DAG ao mesmo tempo (simula o pico). Uso: ./disparar_pico.sh [N]
N=${1:-6}
docker exec airflow-scheduler airflow dags unpause atividade02_marketplace
echo "$(date +%T) disparando $N execuções simultâneas"
# Cada disparo precisa de run-id e data lógica ÚNICOS (o padrão tem resolução de 1 segundo
# e disparos no mesmo segundo colidem e falham). O Airflow ignora microssegundos na data
# lógica, então cada disparo recebe uma data diferente: agora menos $i minutos.
for i in $(seq 1 "$N"); do
  docker exec airflow-scheduler airflow dags trigger atividade02_marketplace \
    -r "pico_$(date +%s%N)_$i" -e "$(date -u -d "$i minutes ago" +%Y-%m-%dT%H:%M:%S+00:00)" > /dev/null &
done
wait
echo "$(date +%T) disparo concluído"
