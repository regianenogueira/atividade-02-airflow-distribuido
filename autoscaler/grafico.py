"""Gera o gráfico workers x demanda a partir de autoscaler_metrics.csv.
Uso:  uv run --with matplotlib grafico.py
"""
import csv
import os
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

aqui = os.path.dirname(os.path.abspath(__file__))
rows = list(csv.DictReader(open(os.path.join(aqui, "autoscaler_metrics.csv"))))
# recorta na janela do teste (1 min antes do pico até 1 min depois de voltar a 1 worker)
ativos = [i for i, r in enumerate(rows) if r["demanda"] != "0" or r["workers"] != "1"]
rows = rows[max(ativos[0] - 6, 0): ativos[-1] + 7]
t = [datetime.strptime(r["hora"], "%H:%M:%S") for r in rows]

fig, ax = plt.subplots(figsize=(10, 4.5))
ax.step(t, [int(r["workers"]) for r in rows], where="post", lw=2.5, label="workers ativos", color="#0b6e99")
ax.step(t, [int(r["desejado"]) for r in rows], where="post", lw=1.2, ls="--", label="workers desejados", color="#a35a00")
ax.set_ylabel("workers"); ax.set_ylim(0, 6); ax.set_yticks(range(0, 7))
ax2 = ax.twinx()
ax2.fill_between(t, [int(r["demanda"]) for r in rows], step="post", alpha=.25, color="#5b3fa8", label="demanda (fila + executando)")
ax2.set_ylabel("tasks (fila + em execução)")
h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
ax.legend(h1 + h2, l1 + l2, loc="upper center", bbox_to_anchor=(0.5, -0.28), ncol=3, frameon=False)
ax.set_title("Autoscaling dos workers Celery: capacidade acompanhando a demanda")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
for r, x in zip(rows, t):
    if r["acao"].startswith("up"): ax.axvline(x, color="green", lw=.8, ls=":"); ax.text(x, 5.7, " scale up", color="green", fontsize=8)
    if r["acao"].startswith("down"): ax.axvline(x, color="red", lw=.8, ls=":")
ax.set_xlabel("hora (horário de São Paulo)"); fig.autofmt_xdate(); fig.tight_layout()
out = os.path.join(aqui, "..", "evidencias", "06-autoscaling", "cenario-B", "grafico-autoscaling.png")
fig.savefig(out, dpi=150); print("gerado:", os.path.abspath(out))