from api._core import (METHOD_MAX, METHOD_MIN, MOCK, cvu_falsa, db_init,
                       db_put, erro, resposta, zenith_request, payload_checkout)
import json, time, secrets, uuid


def handler(event, context):
    db_init()
    try:
        corpo = event.get("body") or "{}"
        if event.get("isBase64Encoded"):
            import base64
            corpo = base64.b64decode(corpo).decode("utf-8")
        d = json.loads(corpo) if isinstance(corpo, str) else corpo
    except ValueError:
        return erro("json_invalido")

    bruto = d.get("amount")
    try:
        amount = int(round(float(bruto)))
    except (TypeError, ValueError):
        return erro("amount_invalido", extra={"recebido": bruto})
    if amount < METHOD_MIN:
        return erro("amount_invalido", extra={"minimo": METHOD_MIN, "recebido": amount})
    if amount > METHOD_MAX:
        return erro("amount_acima_do_maximo",
                    extra={"maximo": METHOD_MAX, "recebido": amount})

    txid = "ZNT-" + secrets.token_hex(8).upper()
    agora = time.time()
    _idem = uuid.uuid4().hex
    payload, _ = payload_checkout(amount, d.get("customer") or {}, txid, _idem,
                                  utm=d.get("utm") or {},
                                  host=(event.get("headers") or {}).get("host", ""),
                                  descricao=d.get("description") or "Retiro de recompensas")
    z = zenith_request("POST", "/integrations/checkouts", payload, idempotency_key=_idem)
    if z:
        _co = z.get("checkout") or {}
        _det = (z.get("nextAction") or {}).get("details") or {}
        origem = "zenith"
        cvu = _det.get("accountNumber") or _co.get("cvu") or z.get("cvu") or cvu_falsa(txid)
        status = (_co.get("status") or z.get("status") or "pending").lower()
        due = None  # com a Zenith de pe quem confirma e o webhook, nao o relogio
    else:
        origem = "mock"
        cvu = cvu_falsa(txid)
        status = "pending"
        due = agora + MOCK

    return resposta(db_put({
        "txid": txid, "cvu": cvu, "amount": amount, "currency": "ARS",
        "method": "bank-transfer", "categoria": "bank", "status": status,
        "pago": status in ("paid", "approved"), "origem": origem,
        "due": due, "criado": agora, "atualizado": agora,
        "descricao": d.get("description") or "Retiro de recompensas",
        "customer": d.get("customer") or {}, "utm": d.get("utm") or {},
        "zenith": z or {}, "idempotency_key": _idem, "erro": None,
    }))
