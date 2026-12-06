#!/usr/bin/env python3
"""
Autoscaler de workers Celery do Airflow, guiado pela fila do Redis.

  demanda  = tasks esperando na fila (LLEN default) + tasks em execução (ZCARD unacked_index)
  desejado = clamp( ceil(demanda / CONCORRENCIA), MIN_WORKERS, MAX_WORKERS )

  - SOBE na hora (--no-recreate: não reinicia quem já está trabalhando);
  - DESCE só depois de DOWN_AFTER s seguidos de folga, 1 worker por ciclo,
    sempre o worker com menos tasks em execução, via docker stop (warm shutdown).

Uso:  python3 autoscaler.py 2>&1 | tee autoscaler.log
"""
import csv
import math
import os
import subprocess
import time
from datetime import datetime

# --- parâmetros --------------------------------------------------------------
MIN_WORKERS = 1
MAX_WORKERS = 5          # limite definido pela diretoria
CONCORRENCIA = 2         # igual a AIRFLOW__CELERY__WORKER_CONCURRENCY
INTERVALO = 10           # segundos entre medições
DOWN_AFTER = 60          # segundos de folga contínua antes de reduzir
PROJETO = "airflow-workers"
SERVICO = "airflow-worker"
REDIS = "airflow-redis"
POSTGRES = "airflow-postgres"
AQUI = os.path.dirname(os.path.abspath(__file__))
COMPOSE_FILE = os.path.join(AQUI, "..", "airflow-workers", "docker-compose-workers-dynamic.yaml")
CSV_PATH = os.path.join(AQUI, "autoscaler_metrics.csv")
# -----------------------------------------------------------------------------


def sh(cmd):
    return subprocess.run(cmd, capture_output=True, text=True)


def log(msg):
    print(f"{datetime.now():%H:%M:%S} | {msg}", flush=True)


def redis_int(*args):
    out = sh(["docker", "exec", REDIS, "redis-cli", *args]).stdout.strip()
    return int(out) if out.isdigit() else 0


def workers():
    """[(id_curto, nome)] dos containers de worker em execução."""
    out = sh(["docker", "ps",
              "--filter", f"label=com.docker.compose.project={PROJETO}",
              "--filter", f"label=com.docker.compose.service={SERVICO}",
              "--format", "{{.ID}} {{.Names}}"]).stdout.splitlines()
    return sorted((tuple(l.split()) for l in out if l.strip()), key=lambda w: w[1])


def rodando_por_host():
    """Tasks 'running' por hostname (o hostname do worker é o ID do container)."""
    q = "SELECT hostname, count(*) FROM task_instance WHERE state='running' GROUP BY 1"
    out = sh(["docker", "exec", POSTGRES, "psql", "-U", "airflow", "-d", "airflow",
              "-tA", "-F", "|", "-c", q]).stdout
    res = {}
    for linha in out.splitlines():
        if "|" in linha:
            host, n = linha.split("|")
            res[host.strip()] = int(n)
    return res


def subir_para(n):
    log(f"SCALE UP -> {n} workers")
    r = sh(["docker", "compose", "-p", PROJETO, "-f", COMPOSE_FILE, "up", "-d",
            "--no-recreate", "--scale", f"{SERVICO}={n}"])
    if r.returncode != 0:
        log(f"ERRO no scale up: {r.stderr.strip()[-300:]}")
    # registra quem está no ar (o hostname das tasks no banco é este id)
    log("workers no ar: " + ", ".join(f"{i}({nome.split('-')[-1]})" for i, nome in workers()))


def remover_o_mais_ocioso(ws):
    ocupacao = rodando_por_host()

    def carga(w):
        cid = w[0]
        return sum(n for h, n in ocupacao.items() if h.startswith(cid) or cid.startswith(h))

    alvo = min(ws, key=carga)
    log(f"SCALE DOWN: removendo {alvo[1]} id={alvo[0]} (tasks rodando nele: {carga(alvo)})")
    sh(["docker", "stop", "-t", "120", alvo[0]])  # warm shutdown: espera terminar as tasks
    sh(["docker", "rm", alvo[0]])


def main():
    novo = not os.path.exists(CSV_PATH)
    f = open(CSV_PATH, "a", newline="")
    w = csv.writer(f)
    if novo:
        w.writerow(["hora", "fila", "executando", "demanda", "workers", "desejado", "acao"])

    log(f"autoscaler iniciado | min={MIN_WORKERS} max={MAX_WORKERS} "
        f"concorrencia={CONCORRENCIA} intervalo={INTERVALO}s cooldown={DOWN_AFTER}s")
    folga_desde = None
    while True:
        ws = workers()
        atual = len(ws)
        fila = redis_int("LLEN", "default")
        executando = redis_int("ZCARD", "unacked_index")
        demanda = fila + executando
        desejado = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil(demanda / CONCORRENCIA)))
        acao = "-"

        log(f"fila={fila} executando={executando} demanda={demanda} | workers={atual} desejado={desejado}")

        if atual < MIN_WORKERS:
            subir_para(MIN_WORKERS)
            acao = f"up->{MIN_WORKERS}"
        elif desejado > atual:
            folga_desde = None
            subir_para(desejado)
            acao = f"up->{desejado}"
        elif desejado < atual:
            folga_desde = folga_desde or time.time()
            if time.time() - folga_desde >= DOWN_AFTER:
                remover_o_mais_ocioso(ws)
                acao = f"down->{atual - 1}"
        else:
            folga_desde = None

        w.writerow([datetime.now().strftime("%H:%M:%S"), fila, executando, demanda, atual, desejado, acao])
        f.flush()
        time.sleep(INTERVALO)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("autoscaler encerrado")