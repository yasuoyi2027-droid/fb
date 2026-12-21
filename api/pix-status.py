import json, time
from api._core import MOCK, TERMINAIS, db_get, db_init, db_put, resposta, zenith_request, erro


def handler(event, context):
    db_init()
    qs = event.get("queryStringParameters") or {}
    txid = qs.get("txid") or ""
    if not txid:
        return erro("txid_ausente", 400)
    o = db_get(txid)
    if not o:
        return erro("NOT_FOUND", 404, {"txid": txid})

    agora = time.time()
    if o["origem"] == "zenith" and not o["pago"]:
        z = zenith_request("GET", "/integrations/checkouts/" + txid) or {}
        _co = z.get("checkout") or {}
        st = (_co.get("status") or z.get("status") or "").lower()
        if st in TERMINAIS:
            o.update(status="paid", pago=1, origem="zenith", zenith=z, atualizado=agora)
            o = db_put(o)
    elif not o["pago"] and o["origem"] == "mock" and agora >= (o["due"] or 0):
        o.update(status="paid", pago=1, atualizado=agora)
        o = db_put(o)

    return resposta({"ok": True, "txid": o["txid"], "cvu": o["cvu"],
                     "amount": o["amount"], "currency": o["currency"],
                     "method": o["method"], "categoria": o["categoria"],
                     "status": o["status"], "pago": o["pago"],
                     "origem": o["origem"], "atualizado": o["atualizado"]})
