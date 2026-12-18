import os, time
from api._core import API, DB_PATH, KEY, _db, db_init, resposta


def handler(event, context):
    db_init()
    ordens = pagas = 0
    por_origem = {}
    try:
        with _db() as c:
            ordens = c.execute("SELECT COUNT(*) FROM checkout").fetchone()[0]
            pagas = c.execute("SELECT COUNT(*) FROM checkout WHERE pago=1").fetchone()[0]
            for r in c.execute("SELECT origem, COUNT(*) FROM checkout GROUP BY origem"):
                por_origem[r[0] or "?"] = r[1]
    except Exception as e:
        pass
    return resposta({"ok": True, "servico": "meta-recompensas-ar",
                     "runtime": "vercel-serverless",
                     "zenith": {"api": API, "chave": bool(KEY),
                                "db": DB_PATH},
                     "db": {"path": DB_PATH, "ordens": ordens, "pagas": pagas,
                            "por_origem": por_origem},
                     "agora": time.time()})
