"""4.3 uses a local ratchet. Legacy two-factor helpers remain for 4.2 saves.
Local gating is for spoiler control, not a security boundary against a file owner.
"""
import base64
import json
import os
import re
import hashlib
import hmac
from pathlib import Path
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

def encode(raw):
    return base64.urlsafe_b64encode(raw).decode().rstrip('=')

def decode(token):
    return base64.urlsafe_b64decode(token+'='*(-len(token)%4))

def new_key():
    return encode(os.urandom(32))

def cipher(key):
    return Fernet(key+'=')

def dump(value):
    return json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()

def padding_mode():
    return padding.OAEP(mgf=padding.MGF1(hashes.SHA256()),algorithm=hashes.SHA256(),label=b'Flow42')

class Locked(ValueError):
    pass

def request(head):
    return 'FLOW42 '+head['slot']+' '+head['thread']+(' '+head['request'] if 'request' in head else '')

def earlier(key):
    return encode(hashlib.sha256(b'flow42/earlier/'+decode(key)).digest())

def ticket_from_prefix(key):
    return encode(hmac.digest(decode(key),b'flow42/one','sha256'))

def grant(head):
    slot=head['slot']
    for item in os.environ.get('FLOW_TICKETS','').split():
        name,_,key=item.partition('.')
        if name==slot:
            return key
        if (re.fullmatch(r'P[0-9]{3}',name) and re.fullmatch(r'S[0-9]{3}',slot)
                and int(name[1:])>=int(slot[1:])):
            if not re.fullmatch(r'[a-zA-Z0-9_-]{43}',key):
                raise ValueError('FLOW42: помилковий формат коду.')
            for _ in range(int(name[1:])-int(slot[1:])):
                key=earlier(key)
            return ticket_from_prefix(key)
    path=os.environ.get('FLOW_OWNER')
    if not path:
        raise Locked('Потрібен код · '+request(head))
    try:
        raw=Path(path).read_text(encoding='utf8')
        owner=json.loads(raw.split('<script id="private" type="application/json">',1)[1].split('</script>',1)[0])
        if 'request' not in head:
            return owner['codes'][slot]['key']
        private=serialization.load_der_private_key(decode(owner['rsa']),password=None)
        rec=json.loads(private.decrypt(decode(head['request']),padding_mode()))
        if rec['slot']!=slot: raise ValueError
        return rec['key']
    except Exception:
        raise ValueError('FLOW42: перевір приватний файл дозволів.') from None

def wrap(value,key):
    return cipher(key).encrypt(dump(value)).decode()

def unwrap(token,key):
    try:
        return json.loads(cipher(key).decrypt(token.encode()))
    except (InvalidToken,TypeError,ValueError,UnicodeError):
        raise ValueError('FLOW42: неправильний код або пошкоджений блок.') from None

def issue(state,head,owner=None):
    key=new_key()
    if owner is not None:
        old=owner.get(head['slot'],{})
        if 'prefix' in old: key=ticket_from_prefix(old['prefix'])
        owner[head['slot']]={**head,**old,'key':key}
    else:
        pub=serialization.load_der_public_key(decode(state['public']))
        message=dump(dict(slot=head['slot'],thread=head['thread'],t=head['t'],key=key))
        head['request']=encode(pub.encrypt(message,padding_mode()))
    return key

def seal_chain(state,rows,owner=None,slots=None):
    """Only the head is retained. A successor's random key lives inside its predecessor."""
    if not rows:return
    chain=encode(os.urandom(12))
    current=new_key()
    state['heads'][chain]=current
    ordered=sorted(rows,key=lambda r:(r['t'],r['i']))
    for pos,row in enumerate(ordered):
        slot=slots[row['i']] if slots else 'R'+encode(os.urandom(10))
        head=dict(slot=slot,thread=row['thread'],chain=chain,t=row['t'],i=row['i'])
        key=None if state.get("auto") else issue(state,head,owner)
        successor=new_key() if pos+1<len(rows) else None
        locked=wrap(dict(header=head,body=row,next=successor),current)
        state['q'].append(dict(head,box=locked if key is None else wrap(locked,key)))
        current=successor

def open_step(state,head):
    if state.get('auto'):
        if state.get('pending') or next_header(state)!=head:
            raise ValueError('FLOW: попередній крок не завершено.')
        token=head['box']
    else:
        token=unwrap(head['box'],grant(head))
    link=state['heads'].get(head['chain'])
    if not link: raise ValueError('FLOW42: немає попередньої ланки.')
    clear=unwrap(token,link)
    expected={k:v for k,v in head.items() if k!='box'}
    if 'delay' in clear['body'] and head['slot'].startswith('D'):
        expected.pop('i')
        expected.pop('t')
        expected.pop('chain')
        clear['body'].update(t=head['t'],i=head['i'])
    if clear['header']!=expected:
        raise ValueError('FLOW42: невідповідність розкладу.')
    return clear['body'],[head['chain'],clear['next']]

def release(state,link):
    chain,key=link
    state['heads'].pop(chain,None)
    if key and any(n['chain']==chain for n in state['q']):state['heads'][chain]=key

def local_effect(row,slot):
    meta=dict(thread=row['thread'],slot=slot)
    first=new_key()
    token=wrap(dict(header=meta,body=row,next=None),first)
    return dict(delay=row['delay'],first=first,head=dict(meta,box=token))

def seal_actions(state,actions,owner=None):
    state['actions']={}
    for index,(name,rule) in enumerate(actions.items(),1):
        head=dict(slot='A%03d'%index,thread=rule['thread'],at=rule['at'])
        key=state.setdefault("action_key",new_key()) if state.get("auto") else issue(state,head,owner)
        if rule.get('emit'):
            sealed=[]
            for j,row in enumerate(rule['emit']):
                # The action grants a first factor, never the contents of the resulting step.
                meta=dict(thread=row['thread'],slot='D%03d%s'%(index,chr(65+j)))
                if state.get('auto'):
                    sealed.append(local_effect(row,meta['slot']))
                    continue
                second=issue(state,meta,owner)
                first=new_key()
                token=wrap(dict(header=meta,body=row,next=None),first)
                sealed.append(dict(delay=row['delay'],first=first,head=dict(meta,box=wrap(token,second))))
            rule={**rule,'emit':sealed}
        # Store only the trigger label and eligibility expression outside the box.
        state['actions'][name]={**head,'if':rule['if'],'box':wrap([name,rule],key)}

def action(name,header,state=None):
    key=state['action_key'] if state and state.get('auto') else grant(header)
    check,rule=unwrap(header['box'],key)
    if check!=name or any(header[k]!=rule[k] for k in ('thread','at','if')):
        raise ValueError('FLOW42: змінився опис умови.')
    return rule

def next_header(s):
    return min(s['q'],key=lambda r:(r['t'],r['i']),default=None)

def inspect_state(s):
    issues=[]
    chains={n['chain'] for n in s['q']}
    if s.get('pending'):
        chains.add(s['staged'][0])
    if chains!=set(s['heads']): issues.append('FLOW42: broken chain')
    if bool(s.get('pending'))!=bool(s.get('staged')): issues.append('FLOW42: pending')
    for n in s['q']:
        if set(n)-{'i','t','thread','slot','chain','box','request'} or not n.get('box'):
            issues.append('FLOW42: unsealed step')
    if any(set(d)!={'thread','at','slot','if','box'} for d in s['actions'].values()):
        issues.append('FLOW42: unsealed action')
    return issues


def enqueue_effect(state,packet,t):
    chain=encode(os.urandom(12))
    state['serial']+=1
    state['heads'][chain]=packet['first']
    state['q'].append(dict(packet['head'],chain=chain,i=state['serial'],t=t+packet['delay']))
