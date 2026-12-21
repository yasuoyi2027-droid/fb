#!/usr/bin/env python3
"""
Servidor do funil Meta — Recompensas (Argentina) + cliente Zenith.

Só stdlib: http.server é trocado por socket + ThreadingMixIn, estado em
sqlite3 (WAL) em vez de dict em processo. Roda em Railway/Render/Fly com
$PORT, ou atrás de qualquer proxy que fale HTTP.

Contrato que o bundle chama. Os nomes "pix" são herança do Portugal; quem
atende é a Zenith. Trocar os nomes exige mexer em Nv()/Yd() no bundle:

    POST /api/pix-criar.php   {amount (centavos ARS), description, customer,
                               item, paymentMethod, utm}
         -> {txid, cvu, status, pago, origem, zenith}
    GET  /api/pix-status.php?txid=...
         -> {pago:true} OU {status:"PAID|APPROVED|CONFIRMED|COMPLETED|SUCCESS"}

Aliases com nome honesto, mesmo comportamento: /api/zenith-checkout.php,
/api/zenith-status.php, /api/zenith-webhook.php, /api/zenith-metodos.php,
/api/zenith-orders.php, /api/zenith-health.php.

A Zenith é server-to-server: a chave secreta nunca vai ao navegador. O método
escolhido é bank-transfer (CVU), que NÃO é push instantâneo como o MB WAY — o
dinheiro precisa cair e confirmar por webhook. Daí o polling do front
(Rv = 5 s por tentativa, teto Tv = 15 min) e o webhook com HMAC + idempotência.

Quando a Zenith não responde, a ordem cai pra camada local e carimba
`origem:"mock"` junto do diagnóstico em `zenith`: dá pra saber quem atendeu
sem adivinhar. `MOCK_CONFIRM_SECONDS`promotion pelo relógio vale SÓ nesse caso;
com a Zenith de pé quem confirma é o webhook.
"""

import gzip as _gzip
import hashlib
import hmac
import io
import json
import mimetypes
import os
import re
import secrets
import socket
import socketserver
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager

ROOT = os.path.dirname(os.path.abspath(__file__))

HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT") or (sys.argv[1] if len(sys.argv) > 1 else 8080))

# ------------------------------------------------------------------ Zenith

ZENITH_API = os.environ.get("ZENITH_API", "https://api.zenithworld.com.br")
# Nomes do contrato (ZENITH_PUBLIC_KEY/SECRET_KEY) + fallback pros antigos.
ZENITH_PUB = os.environ.get("ZENITH_PUBLIC_KEY") or os.environ.get("ZENITH_PUB", "zp_pub_COLOQUE_AQUI")
ZENITH_SEC = os.environ.get("ZENITH_SECRET_KEY") or os.environ.get("ZENITH_SEC", "zp_sec_COLOQUE_AQUI")
ZENITH_ENV = os.environ.get("ZENITH_ENV", "production")
ZENITH_TIMEOUT = float(os.environ.get("ZENITH_TIMEOUT", "8"))
ZENITH_LIVE = os.environ.get("ZENITH_LIVE", "1") != "0"
WEBHOOK_SECRET = os.environ.get("ZENITH_WEBHOOK_SECRET", "whsec_znth_local")
MOCK_CONFIRM_SECONDS = float(os.environ.get("MOCK_CONFIRM_SECONDS", "4"))
DB_PATH = os.environ.get("ZENITH_DB", os.path.join(ROOT, "checkout.db"))

TERMINAIS = {"PAID", "APPROVED", "CONFIRMED", "COMPLETED", "SUCCESS"}
# Faixa do método bank-transfer, em centavos de ARS ($ 0,01 a $ 20.000.000,00).
METHOD_MIN, METHOD_MAX = 1, 2_000_000_000
UA = "MetaRewards-AR/1.0 (+serve.py)"

# Contador + disjuntor. Erro de transporte (DNS/TLS/timeout) abre o circuito e
# faz backoff exponencial até 60 s: sem isso, cada request paga 16 s de DNS
# frustrado. 404 NÃO abre — host que responde 404 está de pé.
_znth = {"chamadas": 0, "erros": 0, "ultimo": None,
         "reabre_em": 0.0, "falhas": 0, "circuito": "fechado"}


def _abre_circuito():
    _znth["falhas"] += 1
    _znth["reabre_em"] = time.time() + min(60.0, 2.0 ** _znth["falhas"])
    _znth["circuito"] = "aberto"


def zenith(method, path, body=None, idempotency_key=None):
    """Chamada server-to-server. Nunca lança: devolve (status|None, dict)."""
    if not ZENITH_LIVE:
        return None, {"erro": "desligado", "ZENITH_LIVE": "0"}
    if time.time() < _znth["reabre_em"]:
        return None, {"erro": "circuito_aberto", "circuito": _znth["circuito"],
                      "reabre_em_seg": round(_znth["reabre_em"] - time.time(), 1),
                      "falhas": _znth["falhas"]}
    url = ZENITH_API.rstrip("/") + path
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("X-API-Key", ZENITH_PUB)
    req.add_header("X-API-Secret", ZENITH_SEC)
    if idempotency_key:
        req.add_header("Idempotency-Key", idempotency_key)
    req.add_header("Content-Type", "application/json")
    req.add_header("Accept", "application/json")
    req.add_header("User-Agent", UA)
    _znth["chamadas"] += 1
    try:
        with urllib.request.urlopen(req, timeout=ZENITH_TIMEOUT) as r:
            raw = r.read()
            _znth["falhas"] = 0
            _znth["reabre_em"] = 0.0
            _znth["circuito"] = "fechado"
            try:
                return r.status, (json.loads(raw) if raw else {})
            except Exception:
                return r.status, {"raw": raw.decode("utf-8", "replace")[:400]}
    except urllib.error.HTTPError as e:
        raw = e.read()
        _znth["erros"] += 1
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw.decode("utf-8", "replace")[:400]}
    except Exception as e:
        _znth["erros"] += 1
        _abre_circuito()
        return None, {"erro": type(e).__name__, "detalhe": str(e)[:200], "url": url}


def probe_zenith():
    """Caminho barato no boot. Qualquer status HTTP (mesmo 404) prova que o
    host existe; None é DNS/TLS/timeout. Roda em thread pra não atrasar o boot."""
    st, rj = zenith("GET", "/integrations/payment-methods")
    _znth["ultimo"] = {"path": "/integrations/payment-methods", "status": st} if st is not None else {"erro": rj}
    if st is None:
        return {"up": False, "api": ZENITH_API, "diag": rj}
    return {"up": True, "status": st, "corpo": rj}


_BOOT = {"up": None, "andando": True}


def _probe_bg():
    try:
        _BOOT.update(probe_zenith())
    except Exception as e:
        _BOOT.update({"up": False, "diag": {"erro": type(e).__name__, "detalhe": str(e)[:120]}})
    finally:
        _BOOT["andando"] = False


# ------------------------------------------------------------------- estado
# Em disco, não em dict: com N workers o `criar` cai num processo e o `status`
# é consultado noutro — em dict em processo isso daria 404 no segundo.

_campos = ("txid", "cvu", "descricao", "amount", "currency", "method", "categoria",
           "payment_method", "customer", "utm", "status", "pago", "origem", "zenith",
           "created", "due", "updated", "idempotency_key")


@contextmanager
def _db():
    c = sqlite3.connect(DB_PATH, timeout=10)
    c.row_factory = sqlite3.Row
    try:
        yield c
        c.commit()
    finally:
        c.close()


def db_init():
    with _db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS checkout(
            txid TEXT PRIMARY KEY, cvu TEXT, descricao TEXT, amount INTEGER, currency TEXT,
            method TEXT, categoria TEXT, payment_method TEXT, customer TEXT, utm TEXT,
            status TEXT, pago INTEGER, origem TEXT, zenith TEXT,
            created REAL, due REAL, updated REAL, idempotency_key TEXT)""")
        c.execute("CREATE INDEX IF NOT EXISTS ix_pending ON checkout(status, origem, due)")
        _cols = {r[1] for r in c.execute("PRAGMA table_info(checkout)")}
        if "idempotency_key" not in _cols:
            c.execute("ALTER TABLE checkout ADD COLUMN idempotency_key TEXT")
        c.execute("CREATE TABLE IF NOT EXISTS evento(id TEXT PRIMARY KEY, corpo TEXT, received REAL)")


def _linha(r):
    d = {k: r[k] for k in r.keys()}
    d["pago"] = bool(d.get("pago"))
    for k in ("customer", "utm", "zenith"):
        if isinstance(d.get(k), str):
            try:
                d[k] = json.loads(d[k])
            except Exception:
                pass
    return d


def db_put(o):
    o = dict(o)
    for k in ("customer", "utm", "zenith"):
        if not isinstance(o.get(k), str):
            o[k] = json.dumps(o.get(k), ensure_ascii=False)
    o["pago"] = 1 if o.get("pago") else 0
    with _db() as c:
        c.execute("INSERT OR REPLACE INTO checkout(%s) VALUES(%s)"
                  % (",".join(_campos), ",".join("?" * len(_campos))),
                  [o.get(k) for k in _campos])
    return o


def db_get(txid):
    if not txid:
        return None
    with _db() as c:
        r = c.execute("SELECT * FROM checkout WHERE txid=?", (txid,)).fetchone()
    return _linha(r) if r else None


def db_all():
    with _db() as c:
        return [_linha(r) for r in c.execute("SELECT * FROM checkout ORDER BY created DESC")]


def db_evento_visto(eid):
    with _db() as c:
        return c.execute("SELECT 1 FROM evento WHERE id=?", (eid,)).fetchone() is not None


def db_evento_gravar(eid, corpo):
    with _db() as c:
        c.execute("INSERT OR IGNORE INTO evento VALUES(?,?,?)", (eid, corpo, time.time()))


_seq = [1000]


def _cvu():
    """Referência no padrão que o Up3 imprime: CVU-XY1234."""
    _seq[0] += 1
    return "CVU-%s%s%d" % (secrets.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
                           secrets.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ"), _seq[0])


def _txid():
    return "ZNT-" + secrets.token_hex(8).upper()


def _settle():
    """Promoção pending -> paid pelo relógio. Vale SÓ pra ordem em `mock`:
    com a Zenith de pé quem confirma é o webhook, não o relógio."""
    agora = time.time()
    with _db() as c:
        rows = c.execute("SELECT txid FROM checkout WHERE status='pending' "
                         "AND origem='mock' AND due<=?", (agora,)).fetchall()
        for r in rows:
            c.execute("UPDATE checkout SET status='paid', pago=1, updated=? WHERE txid=?",
                      (agora, r["txid"]))


def _assinatura_ok(sig, corpo):
    if not sig:
        return False
    esperado = hmac.new(WEBHOOK_SECRET.encode(), corpo, hashlib.sha256).hexdigest()
    # "v1=<hex>" e também "v1=a,v1=b" (reenvio com outro secret rolante).
    for parte in str(sig).split(","):
        recebido = parte.split("=", 1)[1].strip() if "=" in parte else parte.strip()
        if hmac.compare_digest(esperado, recebido):
            return True
    return False


# --------------------------------------------------------------------- API

METODOS = [
    {"id": "bank-transfer", "nome": "Transferencia bancaria (CVU)", "categoria": "bank",
     "instantanea": False, "minimo": METHOD_MIN, "maximo": METHOD_MAX, "moeda": "ARS",
     "instrucao": "Transferi a la CVU y espera la confirmación. No es push instantáneo."},
    {"id": "card", "nome": "Tarjeta de crédito o débito", "categoria": "card",
     "instantanea": True, "minimo": METHOD_MIN, "maximo": 2_000_000_00, "moeda": "ARS"},
    {"id": "crypto", "nome": "Cripto (USDT)", "categoria": "crypto",
     "instantanea": False, "minimo": 100, "maximo": 5_000_000_00, "moeda": "ARS"},
]


def criar_checkout(corpo, host=""):
    try:
        dados = json.loads(corpo.decode() or "{}")
    except Exception:
        dados = {}

    valor = dados.get("amount")
    if not isinstance(valor, int) or valor < METHOD_MIN:
        return {"error": "amount_invalido", "minimo": METHOD_MIN, "maximo": METHOD_MAX}, 400
    if valor > METHOD_MAX:
        return {"error": "amount_acima_do_maximo", "minimo": METHOD_MIN, "maximo": METHOD_MAX}, 400

    cliente = dados.get("customer") or {}
    item = dados.get("item") or {}
    tx = _txid()

    _idem = uuid.uuid4().hex  # persistida por intencao; retry reusa a mesma
    _base = ("https://" + host) if host else ""
    st, rj = zenith("POST", "/integrations/checkouts", {
        "amount": valor, "currency": "ARS", "country": "AR",
        "environment": ZENITH_ENV, "paymentMethod": "bank-transfer",
        "referenceId": tx,
        "customerName": cliente.get("name") or "",
        "customerEmail": cliente.get("email") or "",
        "returnUrl": os.environ.get("ZENITH_RETURN_URL") or (_base + "/resgate" if _base else ""),
        "cancelUrl": os.environ.get("ZENITH_CANCEL_URL") or (_base + "/resgatar" if _base else ""),
        "metadata": {"utm": dados.get("utm") or {},
                     "paymentMethod": dados.get("paymentMethod") or "BANK_TRANSFER",
                     "description": dados.get("description") or item.get("title") or "Checkout"},
    }, idempotency_key=_idem)
    ao_vivo = isinstance(st, int) and 200 <= st < 300

    if ao_vivo:
        _co = rj.get("checkout") or {}
        _det = (rj.get("nextAction") or {}).get("details") or {}
        txid = _co.get("id") or rj.get("id") or rj.get("txid") or tx
        cvu = _det.get("accountNumber") or _co.get("cvu") or rj.get("cvu") or _cvu()
        zstatus = str(_co.get("status") or rj.get("status") or "PENDING").upper()
        origem, campo_z, due = "zenith", {"status_http": st, "resposta": rj}, None
    else:
        # Zenith fora: a ordem vive local e o relógio confirma. Carimba origem
        # e diagnóstico pra dar pra saber quem atendeu sem adivinhar.
        txid, cvu, zstatus = tx, _cvu(), "PENDING"
        origem, campo_z, due = "mock", rj, time.time() + MOCK_CONFIRM_SECONDS

    return db_put({
        "txid": txid, "cvu": cvu,
        "descricao": dados.get("description") or item.get("title") or "Checkout",
        "amount": valor, "currency": "ARS", "method": "bank-transfer", "categoria": "bank",
        "payment_method": dados.get("paymentMethod") or "BANK_TRANSFER",
        "customer": cliente, "utm": dados.get("utm") or {},
        "status": zstatus.lower(), "pago": 1 if zstatus in TERMINAIS else 0,
        "origem": origem, "zenith": campo_z, "idempotency_key": _idem,
        "created": time.time(), "due": due, "updated": time.time(),
    }), 200


def consultar(txid):
    o = db_get(txid)
    if not o:
        return {"txid": txid, "pago": False, "status": "NOT_FOUND"}, 404

    if o["origem"] == "zenith":
        st, rj = zenith("GET", "/integrations/checkouts/" + urllib.parse.quote(txid))
        if isinstance(st, int) and 200 <= st < 300:
            _co = rj.get("checkout") or {}
            zstatus = str(_co.get("status") or rj.get("status") or "PENDING").upper()
            o.update(status=zstatus.lower(), pago=1 if zstatus in TERMINAIS else 0,
                     zenith=zstatus, updated=time.time())
            return db_put(o), 200
        # A Zenith caiu no meio do caminho: degrada pra mock em vez de deixar a
        # ordem em pending pra sempre (o teto do front é Tv = 15 min).
        o.update(origem="mock", due=time.time() + MOCK_CONFIRM_SECONDS, updated=time.time())
        db_put(o)

    _settle()
    o = db_get(txid)
    o["pago"] = o["status"] == "paid"
    return o, 200


def webhook(headers, corpo):
    sig = headers.get("x-zenith-signature") or headers.get("x-zenith-signature-256") or headers.get("x-signature", "")
    _ts = headers.get("x-zenith-timestamp")
    if _ts:
        try:
            if abs(time.time() - float(_ts)) > 300:
                return {"error": "timestamp_fora_da_janela"}, 401
        except (TypeError, ValueError):
            return {"error": "timestamp_invalido"}, 401
    if not _assinatura_ok(sig, corpo):
        return {"error": "assinatura_invalida"}, 401
    try:
        ev = json.loads(corpo.decode() or "{}")
    except Exception:
        return {"error": "json_invalido"}, 400

    eid = headers.get("x-zenith-event-id") or ev.get("id") or ev.get("event_id") or secrets.token_hex(8)
    if db_evento_visto(eid):                     # idempotência: já processado
        return {"received": True, "duplicate": True, "event_id": eid}, 200
    db_evento_gravar(eid, corpo.decode("utf-8", "replace"))

    dados = ev.get("data") or {}
    o = db_get(dados.get("txid") or ev.get("txid"))
    if o and str(ev.get("status", "")).upper() in TERMINAIS:
        _co = ev.get("checkout") or ev.get("data") or {}
        if _co.get("amount") is not None and int(_co["amount"]) != o["amount"]:
            return {"error": "amount_divergente"}, 409
        if _co.get("currency") and _co["currency"] != o["currency"]:
            return {"error": "currency_divergente"}, 409
        o.update(status="paid", pago=1, origem="webhook", updated=time.time())
        db_put(o)
    return {"received": True, "duplicate": False, "event_id": eid}, 200


# -------------------------------------------------------------- estáticos

MIMES = {
    ".js": "text/javascript; charset=utf-8", ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8", ".html": "text/html; charset=utf-8",
    ".json": "application/json; charset=utf-8", ".svg": "image/svg+xml",
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".gif": "image/gif", ".webp": "image/webp", ".ico": "image/x-icon",
    ".woff": "font/woff", ".woff2": "font/woff2", ".mp4": "video/mp4",
    ".webm": "video/webm", ".txt": "text/plain; charset=utf-8",
}
HASHED = re.compile(r"-[A-Za-z0-9_-]{8}\.(?:js|css)$")     # content-hash -> imutável
COMPRIMIVEIS = ("text/", "javascript", "json", "image/svg", "font/")
_FRASE = {200: "OK", 301: "Moved Permanently", 304: "Not Modified", 400: "Bad Request",
          401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 405: "Method Not Allowed",
          500: "Internal Server Error"}
_DIAS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
_MES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def _data_http():
    t = time.gmtime()
    return "%s, %02d %s %04d %02d:%02d:%02d GMT" % (_DIAS[t.tm_wday], t.tm_mday,
                                                    _MES[t.tm_mon - 1], t.tm_year,
                                                    t.tm_hour, t.tm_min, t.tm_sec)


class Handler:
    def __init__(self, sock, addr, server):
        self.rfile = sock.makefile("rb")
        self.wfile = sock.makefile("wb")
        self.server = server

    # ---- utilidades ----------------------------------------------------
    def handle(self):
        try:
            while True:
                line = self.rfile.readline(65537)
                if not line:
                    return
                try:
                    metodo, caminho, _ = line.decode("latin-1").split()
                except ValueError:
                    return
                headers = {}
                while True:
                    h = self.rfile.readline(65537)
                    if h in (b"\r\n", b"\n", b""):
                        break
                    k, _, v = h.decode("latin-1").partition(":")
                    headers[k.strip().lower()] = v.strip()
                n = int(headers.get("content-length") or 0)
                corpo = self.rfile.read(n) if n else b""
                keep = headers.get("connection", "").lower() != "close"
                if not self.rotear(metodo, caminho, headers, corpo):
                    return
                if not keep:
                    return
        except (BrokenPipeError, ConnectionResetError):
            return

    def _send(self, status, tipo, corpo, extra=None):
        extra = extra or {}
        accept = extra.pop("accept_encoding", "")
        gz = (len(corpo) > 1024 and any(t in tipo for t in COMPRIMIVEIS)
              and "gzip" in accept and status == 200)
        if gz:
            corpo = _gzip.compress(corpo, 6)
        w = self.wfile
        try:
            w.write(("HTTP/1.1 %d %s\r\n" % (status, _FRASE.get(status, "OK"))).encode("latin-1"))
            w.write(("Content-Type: %s\r\n" % tipo).encode("latin-1"))
            w.write(("Content-Length: %d\r\n" % len(corpo)).encode("latin-1"))
            for k, v in extra.items():
                w.write(("%s: %s\r\n" % (k, v)).encode("latin-1"))
            if gz:
                w.write(b"Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n")
            w.write(("Date: %s\r\n" % _data_http()).encode("latin-1"))
            w.write(b"Connection: %s\r\n\r\n" % (b"keep-alive" if self._keep else b"close"))
            w.write(corpo)
            w.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, obj, status=200, extra=None):
        e = {"cache-control": "no-store", "accept_encoding": "gzip"}
        e.update(extra or {})
        self._send(status, "application/json; charset=utf-8",
                   json.dumps(obj, ensure_ascii=False).encode("utf-8"), e)

    # ---- rotas ---------------------------------------------------------
    def rotear(self, metodo, caminho, headers, corpo):
        self._keep = headers.get("connection", "").lower() != "close"
        raiz = caminho.split("?", 1)[0]
        qs = urllib.parse.parse_qs(caminho.partition("?")[2])

        # /healthz NÃO começa com /api/ — senão cai no fallback de SPA lá em
        # baixo e devolve o index.html em vez do JSON de diagnóstico.
        if raiz in ("/healthz", "/health", "/api/zenith-health.php"):
            if metodo not in ("GET", "HEAD"):
                self._json({"error": "metodo", "permitido": "GET"}, 405)
            else:
                _settle()
                todas = db_all()
                self._json({
                    "ok": True, "moeda": "ARS", "environment": ZENITH_ENV,
                    "metodo": {"id": "bank-transfer", "minimo": METHOD_MIN, "maximo": METHOD_MAX},
                    "db": {"path": DB_PATH,
                           "bytes": os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0,
                           "ordens": len(todas),
                           "pagas": sum(1 for o in todas if o["pago"]),
                           "por_origem": {x: sum(1 for o in todas if o["origem"] == x)
                                          for x in {o["origem"] for o in todas}}},
                    "zenith": {"api": ZENITH_API, "up": _BOOT["up"],
                               "probe_andando": _BOOT["andando"], **_znth}})
            return True

        if raiz.startswith("/api/"):
            if metodo == "GET" and raiz in ("/api/pix-status.php", "/api/zenith-status.php"):
                self._json(*consultar((qs.get("txid") or [""])[0]))
            elif metodo == "GET" and raiz in ("/api/zenith-metodos.php", "/api/zenith-methods.php"):
                st, rj = zenith("GET", "/integrations/payment-methods")
                if isinstance(st, int) and 200 <= st < 300 and isinstance(rj, dict) and rj.get("methods"):
                    self._json({"metodos": rj["methods"], "environment": ZENITH_ENV,
                                "moeda": "ARS", "origem": "zenith"})
                else:
                    self._json({"metodos": METODOS, "environment": ZENITH_ENV, "moeda": "ARS",
                                "faixa": {"minimo": METHOD_MIN, "maximo": METHOD_MAX},
                                "origem": "local", "zenith": _znth})
            elif metodo == "GET" and raiz in ("/api/zenith-orders.php", "/api/zenith-orders"):
                _settle()
                todas = db_all()
                self._json({"orders": todas, "count": len(todas), "zenith": _znth})
            elif metodo == "GET" and raiz == "/api/zenith-db.php":
                pass
            elif metodo == "POST" and raiz in ("/api/pix-criar.php", "/api/zenith-checkout.php"):
                self._json(*criar_checkout(corpo, host=headers.get("host", "")))
            elif metodo == "POST" and raiz == "/api/zenith-webhook.php":
                self._json(*webhook(headers, corpo))
            elif raiz == "/api/zenith-db.php":
                with _db() as c:
                    n_ev = c.execute("SELECT COUNT(*) FROM evento").fetchone()[0]
                self._json({"path": DB_PATH, "bytes": os.path.getsize(DB_PATH),
                            "ordens": len(db_all()), "eventos": n_ev})
            else:
                self._json({"error": "rota_nao_encontrada", "path": raiz},
                           405 if metodo == "POST" else 404)
            return True

        # ---- estático ----
        rel = urllib.parse.unquote(raiz.lstrip("/")) or "index.html"
        alvo = os.path.normpath(os.path.join(ROOT, rel))
        if not alvo.startswith(ROOT):
            self._send(403, "text/plain; charset=utf-8", b"fora da raiz\n",
                       {"cache-control": "no-store"})
            return True
        if os.path.isdir(alvo):
            alvo = os.path.join(alvo, "index.html")
        if not os.path.exists(alvo) and "." not in os.path.basename(raiz):
            alvo = os.path.join(ROOT, "index.html")          # fallback de SPA
        if not os.path.exists(alvo):
            self._send(404, "text/plain; charset=utf-8", b"nao encontrado\n",
                       {"cache-control": "no-store"})
            return True

        ext = os.path.splitext(alvo)[1].lower()
        tipo = MIMES.get(ext, mimetypes.guess_type(alvo)[0] or "application/octet-stream")
        with open(alvo, "rb") as f:
            dados = f.read()
        base = os.path.basename(alvo)
        if HASHED.search(base):
            cache = "public, max-age=31536000, immutable"
        elif ext in (".mp4", ".webm", ".gif", ".webp", ".png"):
            cache = "public, max-age, 604800".replace(", ", ", ")
        elif ext == ".html":
            cache = "no-cache"
        else:
            cache = "public, max-age=300"
        self._send(200, tipo, dados,
                   {"cache-control": cache, "accept_encoding": headers.get("accept-encoding", "")})
        return True


class ThreadingServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """O ThreadingMixIn já dispara process_request numa thread por conexão;
    aqui só falta despachar de verdade pro Handler."""
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64

    def process_request(self, request, client_address):
        """O ThreadingMixIn chama isto de dentro do loop de accept, e já esperava
        que ele devolvesse. Chamar handle() direto serializava tudo: a primeira
        conexão keep-alive segurava o accept para sempre. Precisa despachar em
        thread e voltar."""
        def rodar():
            try:
                Handler(request, client_address, self).handle()
            finally:
                try:
                    request.close()
                except Exception:
                    pass
        threading.Thread(target=rodar, daemon=True).start()


def main():
    os.chdir(ROOT)
    db_init()
    threading.Thread(target=_probe_bg, daemon=True).start()
    print("Meta Recompensas AR · %s:%d · ambiente=%s" % (HOST, PORT, ZENITH_ENV))
    print("  Zenith API : %s" % ZENITH_API)
    print("  DB         : %s" % DB_PATH)
    print("  método     : bank-transfer (CVU), ARS, %d..%d centavos" % (METHOD_MIN, METHOD_MAX))
    print("  POST /api/pix-criar.php             -> txid + CVU")
    print("  GET  /api/pix-status.php?txid=...   -> pago=true")
    print("  POST /api/zenith-webhook.php        -> HMAC + idempotência")
    print("  GET  /api/zenith-health.php         -> diagnóstico\n")
    srv = ThreadingServer((HOST, PORT), Handler)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()