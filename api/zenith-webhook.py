import base64, json, secrets, time
from api._core import (TERMINAIS, db_evento_gravar, db_evento_visto, db_get,
                       db_init, db_put, erro, resposta, verificar_assinatura)


def handler(event, context):
    db_init()
    body = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode("utf-8")
    if not verificar_assinatura(body.encode(), (event.get("headers") or {}).get("x-zenith-signature")):
        return erro("assinatura_invalida", 401)
    try:
        ev = json.loads(body) if isinstance(body, str) else body
    except ValueError:
        return erro("json_invalido")

    eid = ev.get("id") or ev.get("event_id") or secrets.token_hex(8)
    visto = db_evento_visto(eid)
    if visto:
        # mesmo contrato do ramo feliz: quem lê "aplicado" não pode dar KeyError
        return resposta({"received": True, "duplicate": True, "id": eid,
                         "txid": ev.get("txid"), "aplicado": False})

    db_evento_gravar(eid, body if isinstance(body, str) else json.dumps(ev))
    txid = ev.get("txid") or ev.get("payment_id")
    o = db_get(txid) if txid else None
    st = str(ev.get("status") or "").lower()
    if o and st in TERMINAIS:
        o.update(status="paid", pago=1, origem="webhook",
                 zenith=ev, atualizado=time.time())
        o = db_put(o)
    return resposta({"received": True, "duplicate": False, "id": eid,
                     "txid": txid, "aplicado": bool(o and o["pago"])})
