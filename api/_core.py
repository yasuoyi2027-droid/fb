"""Núcleo compartilhado pelas funções serverless da Vercel.

Mesma lógica do serve.py (que roda em Railway/Render/Fly); aqui só a
parte HTTP vira handler da Vercel. Stdlib pura, nenhum pacote de runtime.

Diferença que importa: em serverless o disco é efêmero e por invocação,
então o sqlite local NÃO sobrevive entre requests. Com ZENITH_DB apontando
pra um volume/Postgres a persistência volta; sem isso, cada chamada de
criar/status cai numa DB nova e o status nunca confirma. Ver AVISO abaixo.
"""
import hashlib, hmac, json, os, re, secrets, sqlite3, time
from contextlib import contextmanager
from urllib import request as _req
from urllib.error import HTTPError, URLError

API     = os.environ.get("ZENITH_API", "https://api.zenithpayments.com/v1")
# Serve.py chama de ZENITH_PUB/ZENITH_SEC; o painel da Zenith chama de key.
# Aceita os três nomes pra que o mesmo .env funcione nos dois hosts.
PUB     = os.environ.get("ZENITH_PUB", "")
KEY     = os.environ.get("ZENITH_KEY") or PUB
SEC     = os.environ.get("ZENITH_SEC", "")
TIMEOUT = float(os.environ.get("ZENITH_TIMEOUT", "8"))
ENVIO   = os.environ.get("ZENITH_ENV", "production")
LIVE    = os.environ.get("ZENITH_LIVE", "1") != "0"
SEC_WHL = os.environ.get("ZENITH_WEBHOOK_SECRET", "whsec_znth_local")
MOCK    = float(os.environ.get("MOCK_CONFIRM_SECONDS", "4"))
DB_PATH = os.environ.get("ZENITH_DB", "/tmp/checkout.db")
METHOD_MIN, METHOD_MAX = 1, 2_000_000_000   # centavos de ARS
TERMINAIS = {"paid", "approved", "confirmed", "succeeded", "pago"}

_CAMPOS = [
    ("txid", "TEXT PRIMARY KEY"), ("cvu", "TEXT"), ("amount", "INTEGER"),
    ("currency", "TEXT"), ("method", "TEXT"), ("categoria", "TEXT"),
    ("status", "TEXT"), ("pago", "INTEGER"), ("origem", "TEXT"),
    ("due", "REAL"), ("criado", "REAL"), ("atualizado", "REAL"),
    ("descricao", "TEXT"), ("customer", "TEXT"), ("utm", "TEXT"),
    ("zenith", "TEXT"), ("erro", "TEXT"),
]


def _db():
    d = os.path.dirname(DB_PATH)
    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=10)
    c.row_factory = sqlite3.Row
    return c


def db_init():
    with _db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS checkout (%s)"
                  % ", ".join("%s %s" % kv for kv in _CAMPOS))
        c.execute("CREATE INDEX IF NOT EXISTS ix_pending ON checkout(status, origem, due)")
        c.execute("CREATE TABLE IF NOT EXISTS evento (id TEXT PRIMARY KEY, corpo TEXT, received REAL)")
        c.commit()


@contextmanager
def _tx():
    c = _db()
    try:
        yield c
        c.commit()
    finally:
        c.close()


def _linha(r):
    if r is None:
        return None
    d = dict(r)
    d["pago"] = bool(d.get("pago"))
    for k in ("customer", "utm", "zenith"):
        v = d.get(k)
        if isinstance(v, str) and v:
            try:
                d[k] = json.loads(v)
            except ValueError:
                pass
    return d


def _saida(o):
    """Forma de resposta: pago vira bool e os campos JSON viram dict de novo.

    Sem isso o db_get devolve pago=true e o db_put devolve pago=1 pra mesma
    ordem, e o bundle vê dois contratos diferentes no mesmo campo.
    """
    d = dict(o)
    d["pago"] = bool(d.get("pago"))
    for k in ("customer", "utm", "zenith"):
        if isinstance(d.get(k), str):
            try:
                d[k] = json.loads(d[k])
            except ValueError:
                pass
    return d


def db_put(o):
    saida = _saida(o)
    row = dict(o)
    for k in ("customer", "utm", "zenith"):
        if isinstance(row.get(k), (dict, list)):
            row[k] = json.dumps(row[k], ensure_ascii=False)
    cols = [k for k, _ in _CAMPOS if k in row]
    with _tx() as c:
        c.execute("INSERT OR REPLACE INTO checkout (%s) VALUES (%s)"
                  % (",".join(cols), ",".join("?" * len(cols))), [row[k] for k in cols])
    return saida


def db_get(txid):
    with _tx() as c:
        r = c.execute("SELECT * FROM checkout WHERE txid=?", (txid,)).fetchone()
    return _linha(r)


def db_evento_visto(eid):
    with _tx() as c:
        r = c.execute("SELECT received FROM evento WHERE id=?", (eid,)).fetchone()
    return dict(r) if r else None


def db_evento_gravar(eid, corpo):
    with _tx() as c:
        c.execute("INSERT OR REPLACE INTO evento (id, corpo, received) VALUES (?,?,?)",
                  (eid, corpo, time.time()))


def cvu_falsa(txid):
    h = int(hashlib.sha256(txid.encode()).hexdigest()[:8], 16)
    return "CVU-%04d%04d" % (h % 10000, (h >> 8) % 10000)


def zenith_post(caminho, corpo):
    # Sem chave e sem LIVE, a ordem nasce local e o relógio confirma.
    """POST na Zenith. Degrada pra None se a API não resolver."""
    if not KEY:
        return None
    r = _req.Request(API + caminho, method="POST")
    r.add_header("Content-Type", "application/json")
    r.add_header("Authorization", "Bearer " + KEY)
    try:
        with _req.urlopen(r, data=json.dumps(corpo).encode(), timeout=TIMEOUT) as x:
            return json.loads(x.read())
    except (HTTPError, URLError, OSError, ValueError):
        return None


def verificar_assinatura(body, header):
    """Aceita 'v1=<hex>' (Stripe-style, um ou vários) e também o hex puro.

    Cuidado: serve.py usa split("=", 1). Aqui o header pode vir como
    "v1=a,v1=b", então separo por vírgula PRIMEIRO e removo o "=" de cada parte.
    """
    if not SEC_WHL:
        return True
    if not header:
        return False
    esperado = hmac.new(SEC_WHL.encode(), body, hashlib.sha256).hexdigest()
    for parte in str(header).split(","):
        recebido = parte.split("=", 1)[1].strip() if "=" in parte else parte.strip()
        if hmac.compare_digest(esperado, recebido):
            return True
    return False


def resposta(dados, status=200):
    return {"statusCode": status,
            "headers": {"Content-Type": "application/json; charset=utf-8",
                        "Cache-Control": "no-store"},
            "body": json.dumps(dados, ensure_ascii=False)}


def erro(msg, status=400, extra=None):
    d = {"ok": False, "erro": msg}
    if extra:
        d.update(extra)
    return resposta(d, status)
