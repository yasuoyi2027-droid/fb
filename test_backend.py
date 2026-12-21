import os, sys, json, time, hashlib, hmac, importlib
os.environ["ZENITH_DB"]="/tmp/test-backend.db"
try: os.remove("/tmp/test-backend.db")
except FileNotFoundError: pass
sys.path.insert(0,".")
import serve
serve.db_init()
ok=lambda b,m: print(("PASS" if b else "FAIL"),m) or (_ for _ in ()).throw(AssertionError(m)) if not b else None

# 1) payload do contrato via criar_checkout com zenith mockado (sucesso + nextAction)
calls=[]
def fake_zenith(method, path, body=None, idempotency_key=None):
    calls.append((method,path,body,idempotency_key))
    return 200, {"checkout":{"id":"chk_1","referenceId":body["referenceId"],"status":"pending","amount":body["amount"],"currency":"ARS"},
                 "nextAction":{"type":"bank_transfer","details":{"accountNumber":"CVU-TESTE-1234","bankName":"Banco Test","reference":body["referenceId"]}}}
serve.zenith=fake_zenith
out,st=serve.criar_checkout(json.dumps({"amount":30005,"customer":{"name":"Ana","email":"ana@x.com"},"description":"Taxa"}).encode(), host="exemplo.com")
assert st==200, out
assert out["cvu"]=="CVU-TESTE-1234" and out["origem"]=="zenith" and out["idempotency_key"], out
p=calls[0][2]
for k in ["amount","currency","country","environment","paymentMethod","referenceId","customerName","customerEmail","returnUrl","cancelUrl"]:
    assert k in p, f"faltou {k}"
assert p["paymentMethod"]=="bank-transfer" and p["country"]=="AR" and p["currency"]=="ARS" and p["returnUrl"]=="https://exemplo.com/resgate", p
print("PASS sucesso + payload contrato + CVU do nextAction")
# 2) amount fora da faixa
_,st=serve.criar_checkout(json.dumps({"amount":0}).encode()); assert st==400
_,st=serve.criar_checkout(json.dumps({"amount":2000000001}).encode()); assert st==400
print("PASS amount 0 e acima do maximo -> 400")
# 3) falha/timeout: zenith None -> mock + due
serve.zenith=lambda *a, **k: (None, {"erro":"Timeout"})
out,st=serve.criar_checkout(json.dumps({"amount":1734}).encode())
assert out["origem"]=="mock" and out["due"], out
print("PASS timeout -> mock com due (relógio confirma)")
serve.WEBHOOK_SECRET="segredo"
# 4) assinatura: sha256= e v1= aceitam, errada rejeita
corpo=b'{"status":"PAID"}'
sig="sha256="+hmac.new(b"segredo",corpo,hashlib.sha256).hexdigest()
assert serve._assinatura_ok(sig, corpo) and serve._assinatura_ok("v1="+hmac.new(b"segredo",corpo,hashlib.sha256).hexdigest(), corpo)
assert not serve._assinatura_ok("sha256=000", corpo)
print("PASS assinatura sha256=/v1= e invalida")
# 5) webhook repetido -> duplicate; janela 300s
ev=json.dumps({"status":"PAID","data":{"txid":out["txid"],"amount":1734,"currency":"ARS"}}).encode()
sig="sha256="+hmac.new(b"segredo",ev,hashlib.sha256).hexdigest()
h={"x-zenith-signature":sig,"x-zenith-event-id":"evt-1","x-zenith-timestamp":str(int(time.time()))}
r1,_=serve.webhook(h, ev); r2,_=serve.webhook(h, ev)
assert r1["duplicate"]==False and r2["duplicate"]==True, (r1,r2)
print("PASS webhook repetido -> duplicate (idempotente)")
h2=dict(h); h2["x-zenith-timestamp"]=str(int(time.time())-301)
r,_=serve.webhook(h2, ev); assert _==401, r
print("PASS timestamp fora de 300s -> 401")
# 6) _core: payload_checkout + janela_ok
import importlib.util
spec=importlib.util.spec_from_file_location("core","api/_core.py"); core=importlib.util.module_from_spec(spec); spec.loader.exec_module(core)
p2,_=core.payload_checkout(930,{"name":"Bia","email":"b@x.com"},"ZNT-1","idem-1",host="exemplo.com")
assert p2["paymentMethod"]=="bank-transfer" and p2["country"]=="AR" and p2["environment"]=="production", p2
assert core.janela_ok(time.time()-60) and not core.janela_ok(time.time()-301) and not core.janela_ok("x")
print("PASS _core payload_checkout + janela_ok")
print("\nTODOS OS TESTES PASSARAM")
