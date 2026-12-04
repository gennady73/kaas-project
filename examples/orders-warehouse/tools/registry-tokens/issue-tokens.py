#!/usr/bin/env python3
"""Disabled by default. Future owner-invoked token/CA delivery only, never runs the demo."""
import argparse,base64,datetime,hashlib,http.cookiejar,json,secrets,ssl,subprocess,sys,time
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlencode,urlparse,parse_qs
from urllib.request import Request,build_opener,ProxyHandler,HTTPSHandler,HTTPRedirectHandler,HTTPCookieProcessor
from urllib.error import HTTPError
SSO='https://sso.apps.ocp.rddgh.sandbox3088.opentlc.com'
ISSUER=SSO+'/realms/kaas-c5-poc'
REG='https://kaas-c5-registry-api.apps.ocp.rddgh.sandbox3088.opentlc.com/apis/registry/v3'
UI='https://kaas-c5-registry-ui.apps.ocp.rddgh.sandbox3088.opentlc.com/'
class NoRedirect(HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs): return None

class LoginForm(HTMLParser):
 def __init__(self): super().__init__();self.action=None
 def handle_starttag(self,tag,attrs):
  a=dict(attrs)
  if tag=='form' and a.get('id')=='kc-form-login':self.action=a.get('action')

def opener(ctx,cookies=None):
 return build_opener(ProxyHandler({}),HTTPSHandler(context=ctx),NoRedirect(),*([HTTPCookieProcessor(cookies)] if cookies is not None else []))

def authenticate(user,password):
 op=opener(public,http.cookiejar.CookieJar()); verifier=secrets.token_urlsafe(48);state=secrets.token_urlsafe(24)
 challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
 query=urlencode({'client_id':'c5-registry-ui','redirect_uri':UI,'response_type':'code','scope':'openid','state':state,'code_challenge':challenge,'code_challenge_method':'S256'})
 s,b,_=req(op,'GET',ISSUER+'/protocol/openid-connect/auth?'+query)
 if s!=200:raise RuntimeError('oidc_login_page_'+str(s))
 p=LoginForm();p.feed(b.decode());u=urlparse(p.action or '')
 if u.scheme!='https' or u.netloc!=urlparse(SSO).netloc or not u.path.startswith('/realms/kaas-c5-poc/login-actions/'):raise RuntimeError('unsafe_login_action')
 s,b,h=req(op,'POST',p.action,urlencode({'username':user,'password':password,'credentialId':''}).encode(),{'Content-Type':'application/x-www-form-urlencoded'})
 loc=urlparse(h.get('Location',''));q=parse_qs(loc.query)
 if loc.netloc==urlparse(SSO).netloc and loc.path=='/realms/kaas-c5-poc/login-actions/required-action':
  action=q.get('execution',['unknown'])[0]
  if action not in ['UPDATE_PROFILE','VERIFY_PROFILE','UPDATE_PASSWORD','VERIFY_EMAIL','CONFIGURE_TOTP']:action='other'
  raise RuntimeError('required_action_'+action)
 if s not in [302,303] or (loc.scheme,loc.netloc,loc.path)!=(urlparse(UI).scheme,urlparse(UI).netloc,'/') or q.get('state')!=[state] or len(q.get('code',[]))!=1:raise RuntimeError('oidc_login_failed_'+str(s))
 s,b,_=req(op,'POST',ISSUER+'/protocol/openid-connect/token',urlencode({'grant_type':'authorization_code','client_id':'c5-registry-ui','redirect_uri':UI,'code':q['code'][0],'code_verifier':verifier}).encode(),{'Content-Type':'application/x-www-form-urlencoded'})
 if s!=200:raise RuntimeError('oidc_code_exchange_'+str(s))
 access=json.loads(b)['access_token'];claims=json.loads(base64.urlsafe_b64decode(access.split('.')[1]+'==='))
 roles=claims.get('realm_access',{}).get('roles',[]);aud=claims.get('aud',[]);aud=[aud] if isinstance(aud,str) else aud
 if claims.get('iss')!=ISSUER or 'c5-registry-api' not in aud:raise RuntimeError('token_claim_mismatch')
 return access,{'username':user,'registry_roles':[r for r in roles if r.startswith('sr-')],'audience_includes_api':True,'flow':'authorization_code_PKCE_S256','claim_check':'decoded sanity check; Registry independently validates bearer'}

def req(op,method,url,body=None,headers=None):
    h=dict(headers or {})
    if isinstance(body,dict):body=json.dumps(body).encode();h['Content-Type']='application/json'
    try:r=op.open(Request(url,data=body,headers=h,method=method),timeout=15)
    except HTTPError as e:r=e
    try:
        data=r.read(1048577)
        if len(data)>1048576:raise RuntimeError('response_limit')
        return r.code,data,r.headers
    finally:r.close()

def oc(args,body=None,absent_ok=False):
    p=subprocess.run(['oc','--request-timeout=15s']+args,input=body,capture_output=True,timeout=25)
    if p.returncode:
        if absent_ok and b'(NotFound)' in p.stderr:return None
        raise RuntimeError('kubernetes_operation_failed')
    return json.loads(p.stdout) if p.stdout.strip() else {}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--deliver',action='store_true')
    ap.add_argument('--authority',default='')
    a=ap.parse_args()
    if not a.deliver or not a.authority:
        print('DISABLED: explicit future --deliver and --authority required; no clients started')
        return 2
    global public
    here=Path(__file__).resolve().parent
    plan=json.loads((here/'delivery-plan.disabled.json').read_text())
    ca=(here/'registry-route-ca.pem').read_bytes()
    if hashlib.sha256(ca).hexdigest()!=plan['registry_ca_sha256']:raise RuntimeError('ca_pin_mismatch')
    public=ssl.create_default_context(cafile=str(here/'registry-route-ca.pem'))
    # Only fixed names are accepted; stop on existing objects, never overwrite/delete.
    names=['kaas-orders-warehouse-orders-registry-token','kaas-orders-warehouse-warehouse-registry-token']
    for name in names:
        if oc(['get','secret',name,'-n','kaas-demo','-o','json'],absent_ok=True) is not None:
            raise RuntimeError('delivery_secret_exists_stop_no_overwrite')
    cmname='kaas-orders-warehouse-registry-ca'
    cm=oc(['get','configmap',cmname,'-n','kaas-demo','-o','json'],absent_ok=True)
    if cm is not None and cm.get('data',{}).get('ca.crt')!=ca.decode():raise RuntimeError('ca_configmap_collision')
    secret=oc(['get','secret','kaas-c5-realm-bootstrap','-n','keycloak','-o','json'])
    password=base64.b64decode(secret['data']['c5-reader-password']).decode();secret=None
    tokens=[]
    try:
        for role in ['orders','warehouse']:
            token,_=authenticate('c5-reader',password)
            claims=json.loads(base64.urlsafe_b64decode(token.split('.')[1]+'==='))
            if sorted(r for r in claims.get('realm_access',{}).get('roles',[]) if r.startswith('sr-'))!=['sr-readonly']:raise RuntimeError('reader_role_mismatch')
            # Required publication readback, not a permission or compatibility test campaign.
            status,body,_=req(opener(public),'GET',REG+'/groups/orders-warehouse-sandbox/artifacts/order-created/versions/1/content',headers={'Authorization':'Bearer '+token})
            if status!=200:raise RuntimeError('schema_access_unavailable')
            actual=hashlib.sha256(json.dumps(json.loads(body),sort_keys=True,separators=(',',':')).encode()).hexdigest()
            if actual!=plan['schema_canonical_sha256']:raise RuntimeError('schema_pin_mismatch')
            tokens.append((role,token,int(claims['exp'])))
        if min(exp-time.time() for _,_,exp in tokens)<240:raise RuntimeError('token_remaining_validity_insufficient')
        if cm is None:
            oc(['create','-f','-','-o','json'],json.dumps({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':cmname,'namespace':'kaas-demo'},'immutable':True,'data':{'ca.crt':ca.decode()}}).encode())
        receipts=[]
        for (role,token,exp),name in zip(tokens,names):
            obj={'apiVersion':'v1','kind':'Secret','metadata':{'name':name,'namespace':'kaas-demo','annotations':{'kaas.example.com/token-expires-unix':str(exp)}},'type':'Opaque','stringData':{'token':token}}
            created=oc(['create','-f','-','-o','json'],json.dumps(obj).encode());obj=None
            receipts.append({'role':role,'name':name,'uid':created['metadata']['uid'],'expires_utc':datetime.datetime.fromtimestamp(exp,datetime.timezone.utc).isoformat()});created=None
        print(json.dumps({'status':'DELIVERED_RUNTIME_STILL_DISABLED','authority':a.authority,'token_receipts':receipts,'ca_sha256':plan['registry_ca_sha256'],'no_runtime_changes':True}))
    finally:
        password='';tokens.clear()
    return 0

if __name__=='__main__':
    try:sys.exit(main())
    except Exception as e:
        # Never include raw HTTP bodies, auth URLs, subprocess stdout or tokens in diagnostics.
        print('STOP delivery_incomplete_reconcile_named_objects_no_automatic_retry',file=sys.stderr)
        sys.exit(1)
