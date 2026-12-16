"""Flow 4.4. The SQLite snapshot carries sealed event chains and public timing metadata."""
import locks
import base64, hashlib, json, zlib

KEY="flow_chain_42"
PC="PC-MIKATA"

def pack(obj):
    raw=zlib.compress(json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode(),9)
    return hashlib.sha256(raw).hexdigest()+'.'+base64.b85encode(raw).decode()

def unpack(s):
    digest,data=s.split('.',1)
    raw=base64.b85decode(data)
    if hashlib.sha256(raw).hexdigest()!=digest:
        raise ValueError("FLOW: damaged packet")
    return json.loads(zlib.decompress(raw))

def stamp(t):
    return t//1440+1, "%02d:%02d"%(t//60%24,t%60)

def label(t):
    return "Д%s %s"%stamp(t)

def npc(short):
    return "NPC-JJK-"+short.lstrip('@')

def holds(s,cond):
    return all((key.lstrip('!') in s['flags']) != key.startswith('!') for key in cond.split())

def apply(s,changes):
    for key in changes.split():
        if key.startswith('!'):
            s['flags'].pop(key[1:],None)
        else:
            s['flags'][key]=True

def current(e,c):
    return e.to_abs_min(int(e.get_meta(c,'world_day')),e.get_meta(c,'world_time_jst'))

def read(e,c):
    data=e.get_meta(c,KEY)
    if data:
        return unpack(data)
    if c.execute("select 1 from sqlite_master where name='flow_origin'").fetchone() and c.execute("select 1 from events where event_id='O-194_1'").fetchone():
        raise ValueError('FLOW: відсутній план цієї версії. Віднови C-468 або пізніший знімок.')
    return None

def save(e,c,s):
    e.set_meta(c,KEY,pack(s))

def key_used(s,header,t,ref):
    s.setdefault('key_log',[]).append([t,header['thread'],header['slot'],ref])

def show_keys(s,start=0):
    for t,tid,slot,_ in s.get('key_log',[])[start:]:
        print('Використано ключ ·',label(t),'·',tid,'·',slot)

def key_history(e,c):
    s=read(e,c) or {}
    if not s.get('key_log'): print('Від початку журналу ключі ще не використовувалися.')
    show_keys(s)

def now(e,c):
    s=read(e,c)
    if not s: return
    p=s.get('pending')
    print('СВІТ ·',label(current(e,c)))
    if p:
        print('СТОП',p['thread'],p['loc'],p['cue'])
        if not p.get('renew'):
            if p.get('anchor'): print('Опора для ГМ ·',p['anchor'])
            if p.get('season'): print('Для adapt · учасники',', '.join(p.get('obs',{})))
            if p.get('guest'): print('Окремі ролі ·',', '.join(p['guest']))
            if p.get('gm'): print('Для ведучого ·',p['gm'])
            print('Умова поточного кроку для ГМ ·',p.get('why',''))
            print('Лише якщо дія відбудеться без змін ·',p['text'])
        if p.get('renew'):
            print('Потрібна нова гілка через reroute.')
    else:
        h=locks.next_header(s)
        wait='На поточній хвилині є крок. Виконай tick.' if s.get('auto') else 'СТОП · потрібен дозвіл на поточний крок.'
        print(wait if h and h['t']==current(e,c) else 'Немає незавершеного кроку біля камери.')
    loc=e.get_meta(c,'pc_location')
    for tid,brief in s.get('field',{}).items():
        if brief['loc']==loc and (not p or p['thread']!=tid):
            print('На місці · лише ГМ ·',tid,brief['gm'])
    opts=[a for a,d in s['actions'].items() if loc in d['at'] and holds(s,d['if'])]
    if not p and s['q']:
        head=locks.next_header(s)
        print('Найближча межа ·',label(head['t']),head['thread'] if s.get('auto') else locks.request(head))
    opts=[s['actions'][a]['slot']+' '+a for a in opts]
    if opts: print('Позначки для зіграних дій у цій локації (лише ГМ)',', '.join(opts))
    if s.get('notice'): print('Наслідок останньої дії для сцени:',s['notice'])
    print('Гравцю передай тільки нові сповіщення про ключі і доступну йому сцену. Для кожної ролі окремий brief.')

def clock(e,c,t):
    day,tm=stamp(t)
    e.set_meta(c,'world_day',day)
    e.set_meta(c,'world_time_jst',tm)

def append(s,n):
    s['serial']+=1
    n['i']=s['serial']
    locks.seal_chain(s,[n])

def track(c,tid,summary,ref,status='active'):
    c.execute("UPDATE threads SET summary=?, updated_at=?, status=?, next_trigger=? WHERE thread_id=?",
        (summary,ref,status,'Черга світу' if status=='active' else '',tid))

def guest(e,c,args):
    """Read one supporting role's own observations in this timeline."""
    s=read(e,c) or {}
    if not args.role:
        print('Ролі зі зіграними спостереженнями ·',', '.join(sorted(s.get('guests',{}))) or 'поки немає')
        return
    key=args.role.upper()
    rows=s.get('guests',{}).get(key,[])
    if not rows:
        print('Немає зіграних спостережень для цієї ролі.')
    for t,ref,msg in rows:
        print(label(t),ref,key,msg)

def dispatch(e,c,s,n):
    t=n['t']
    tid=n['thread']
    eid="O-F%05d"%n['i']
    loc=n['loc']
    obs=n.get('obs',{})
    access=[]
    updates=[]
    for key,body in obs.items():
        ident=npc(key)
        if not body.strip(): raise ValueError('FLOW: empty observation')
        role='RECIPIENT' if key.startswith('@') else 'PARTICIPANT'
        access.append(dict(entity_id=ident,access_role=role,observed_summary=body))
        if c.execute('select 1 from entities where entity_id=?',(ident,)).fetchone():
            u=dict(entity_id=ident,situational_state=body)
            if key in n.get('goals',{}): u['current_goal']=n['goals'][key]
            updates.append(u)
    for short in n.get('closed',[]):
        updates.append(dict(entity_id=npc(short),current_goal='Дії припинено.',activity_mode='INACTIVE'))
    if not access: access=[dict(entity_id="WORLD",access_role="MENTIONED")]
    items=[it for it in n.get('items',[]) if c.execute("select state from items where item_id=?",(it['item_id'],)).fetchone()[0]=='unverified']
    prev=s['last'].get(tid)
    links=[dict(to_event_id=prev,relation_type='cause')] if prev else []
    e._commit_event(c,eid,*stamp(t),loc,'OFFSCREEN',[a['entity_id'] for a in access],
        n['text'],tags=tid,consequences=n.get('why',''),payload=dict(access_list=access,entity_updates=updates,
        item_updates=items,links=links,knowledge_updates=n.get('know',[]),secret_updates=n.get('learn',[]),acquaintance_updates=n.get('meet',[])),rebuild_md=False)
    for key,msg in n.get('guest',{}).items():
        s.setdefault('guests',{}).setdefault(key,[]).append([t,eid,msg])
    if n.get('anchor'): s.setdefault('used',{})[eid]=n['anchor']
    s['last'][tid]=eid
    if n.get('season') and not n.get('field'): s.get('field',{}).pop(tid,None)
    if n.get('field'):
        s.setdefault('field',{})[tid]=dict(loc=loc,gm=n['field'])
    apply(s,n.get('set',''))
    trigger(s,t)
    for effect in n.get('after',[]):
        locks.enqueue_effect(s,effect,t)
    track(c,tid,n['text'],eid,n.get('status','active'))
    if n.get('end'):
        drop(s,tid)

def trigger(s,t):
    for cond,packets in list(s.get('on',{}).items()):
        if holds(s,cond):
            del s['on'][cond]
            for packet in packets:
                locks.enqueue_effect(s,packet,t)

def drop(s,tid):
    s.get('field',{}).pop(tid,None)
    for cond,packets in list(s.get('on',{}).items()):
        rest=[p for p in packets if p['head']['thread']!=tid]
        if rest: s['on'][cond]=rest
        else: del s['on'][cond]
    for n in s['q']:
        if n['thread']==tid: s['heads'].pop(n['chain'],None)
    s['q']=[n for n in s['q'] if n['thread']!=tid]
    for a,d in list(s['actions'].items()):
        if d['thread']==tid: del s['actions'][a]

def pump(e,c,s,target):
    """Consume only eligible nodes. Never silently pass a point of player agency."""
    if s.get('pending'): return
    if 'notice' in s: s['notice']=''
    while s['q']:
        header=locks.next_header(s)
        if header['t']>target: break
        n,link=locks.open_step(s,header)
        key_used(s,header,header['t'],'O-F%05d'%n['i'])
        s['q'].remove(header)
        if n.get('requires') and not holds(s,n['requires']):
            n=dict(i=n['i'],t=n['t'],thread=n['thread'],loc='GM',renew=True,
                   cue='Змінилися передумови. Звір останній факт цієї лінії та перебудуй її через reroute. Не відновлюй пропущений результат.')
        if not holds(s,n.get('if','')):
            locks.release(s,link)
            continue
        if n['t']<current(e,c): raise ValueError("FLOW: overdue node")
        clock(e,c,n['t'])
        present=set(e.get_meta(c,'pc_present_entities').split(', '))
        here=e.get_meta(c,'pc_location')
        actors={npc(k) for k in n.get('obs',{}) if not k.startswith('@')}
        if n.get('season') and any(c.execute("SELECT 1 FROM entities WHERE entity_id=? AND activity_mode='INACTIVE'",(who,)).fetchone() for who in actors):
            n=dict(i=n['i'],t=n['t'],thread=n['thread'],loc='GM',renew=True,
                   cue='Учасник недоступний. Переплануй гілку за актуальним складом і станом персонажів.')
        collision=(here==n['loc'] or here in n.get('near',[]) or bool(present & actors))
        if not collision and n.get('zone'):
            collision=here.startswith(n['zone'])
        if collision or n.get('contact') or n.get('renew'):
            s['pending']=n
            s['staged']=link
            return
        dispatch(e,c,s,n)
        locks.release(s,link)
    clock(e,c,target)

def advance(e,c,minutes,execute):
    if not read(e,c): return False
    if execute:
        with c:
            c.execute('BEGIN IMMEDIATE')
            s=read(e,c)
            before=len(s.get('key_log',[]))
            try:
                pump(e,c,s,current(e,c)+minutes)
            except locks.Locked as exc:
                clock(e,c,locks.next_header(s)['t'])
                print('СТОП ·',exc)
            save(e,c,s)
        show_keys(s,before)
    else:
        print('Попередній перегляд. Ціль',label(current(e,c)+minutes),'· без розкриття майбутніх подій.')
    now(e,c)
    return True

def repl(e,c,s,r,t,ref):
    tid=r['thread']
    if not c.execute('select 1 from threads where thread_id=?',(tid,)).fetchone():
        raise ValueError('FLOW: unknown thread')
    if not r.get('reason','').strip(): raise ValueError('FLOW: поясни зміну обставин')
    steps=r.get('steps',[])
    if not steps and r.get('status') not in ('resolved','latent'):
        raise ValueError('FLOW: потрібен наступник або явне закриття')
    drop(s,tid)
    if tid not in s['managed']: s['managed'].append(tid)
    last=t
    registered={r[0] for r in c.execute("select entity_id from entities")}
    fresh=[]
    for row in steps:
        when=e.to_abs_min(row['day'],row['time'],True)
        if when<=last or not row.get('loc') or len(row.get('text','').strip())<15:
            raise ValueError('FLOW: неправильна дата, місце або текст')
        if not row.get('cue') or not row.get('why'): raise ValueError('FLOW: потрібні cue та why')
        for k,v in row.get('obs',{}).items():
            if npc(k) not in registered or not v.strip() or e.NpcView(c,npc(k)).findings(v):
                raise ValueError('FLOW: перевір особисте спостереження')
        node={k:row[k] for k in ('loc','cue','text','why','obs','contact','gm','field','guest','goals','near','zone') if k in row}
        fresh.append(dict(node,t=when,thread=tid))
        last=when
    if steps:
        fresh.append(dict(t=last+1,thread=tid,loc='GM',renew=True,cue='Оціни наслідок останньої події. Продовж або заверши гілку.'))
        for row in fresh:
            s['serial']+=1
            row['i']=s['serial']
        locks.seal_chain(s,fresh)
    track(c,tid,r['reason'],ref,'active' if steps else r['status'])
    s['last'][tid]=ref

def adapt(p,changes):
    """Keep the milestone and timing, replace only how the scene happened."""
    actual=changes.get('actual',{})
    if not p.get('season') or p.get('renew') or not isinstance(actual,dict):
        raise ValueError('FLOW: adapt лише для відкритої сцени сезону.')
    allowed={'text','why','obs','goals','guest','field'}
    if set(actual)-allowed or len(actual.get('text','').strip())<15 or not actual.get('why','').strip():
        raise ValueError('FLOW: вкажи фактичний результат і підставу.')
    if not isinstance(actual.get('obs'),dict) or not set(actual['obs'])<=set(p.get('obs',{})):
        raise ValueError('FLOW: потрібен список реальних спостерігачів цього кроку.')
    guests=actual.get('guest',{})
    if not isinstance(guests,dict) or not set(guests)<=set(p.get('guest',{})):
        raise ValueError('FLOW: невідома додаткова роль.')
    out={k:v for k,v in p.items() if k not in allowed}
    out.update(actual)
    witnessed={npc(k) for k in actual['obs']}
    out['learn']=[{**x,'add_knowers':[i for i in x.get('add_knowers',[]) if i in witnessed]} for x in p.get('learn',[])]
    out['know']=[x for x in p.get('know',[]) if x['entity_id'] in witnessed]
    out['meet']=[x for x in p.get('meet',[]) if {x['entity_id'],x['other_id']}<=witnessed]
    if not set(out.get('goals',{}))<=set(actual['obs']):
        raise ValueError('FLOW: ціль без спостерігача.')
    return out

def commit(e,c,**kw):
    if not read(e,c): return e._commit_event(c,**kw)
    t=e.to_abs_min(kw['day'],kw['time_jst'],True)
    scene=kw['event_type']=='SCENE'
    payload=kw.get('payload') or {}
    changes=payload.get('flow',{})
    rebuild=kw['rebuild_md']
    kw['rebuild_md']=False
    checkpoint=kw['checkpoint']
    kw['checkpoint']=''
    with c:
        c.execute('BEGIN IMMEDIATE')
        s=read(e,c)
        before=len(s.get("key_log",[]))
        start=current(e,c)
        if t<start or (not scene and t!=start): raise ValueError('FLOW: подія поза поточним часом')
        if set(changes)-{'resolve','actions','reroute','actual'}: raise ValueError('FLOW: невідомий ключ')
        if any(x['thread_id'] in s['managed'] for x in payload.get('thread_updates',[])):
            raise ValueError('FLOW: зміни керованої лінії через reroute')
        if scene and t>start:
            pump(e,c,s,t-1)
        p=s.get('pending')
        if p and (t!=p['t'] or not scene and not p.get('renew')):
            raise ValueError('FLOW: перетин зі сценою. Виконай advance --apply до межі й now.')
        if not p and 'resolve' in changes: raise ValueError('FLOW: немає відкритого кроку')
        if 'actual' in changes and changes.get('resolve')!='adapt': raise ValueError('FLOW: actual потребує adapt')
        reroutes=changes.get('reroute',[])
        changed={r['thread'] for r in reroutes}
        actions=changes.get('actions',[])
        if len(changed)!=len(reroutes): raise ValueError('FLOW: повтор гілки')
        if p:
            resolution=changes.get('resolve')
            if resolution=='play' and not p.get('renew') and p['thread'] not in changed:
                dispatch(e,c,s,p)
            elif resolution=='adapt' and p['thread'] not in changed:
                dispatch(e,c,s,adapt(p,changes))
            elif resolution=='intervene' and actions and not p.get('renew'):
                pass
            elif resolution!='replace' or p['thread'] not in changed:
                raise ValueError('FLOW: потрібен play або replace з наступником')
            if resolution not in ('play','adapt'):
                for row in reversed(s.get('key_log',[])):
                    if row[3]=='O-F%05d'%p['i']:
                        row[3]=kw['event_id']
                        break
            locks.release(s,s.pop('staged'))
            del s['pending']
        s['notice']=''
        for a in changes.get('actions',[]):
            d=s['actions'].get(a)
            if not scene or not d or kw['loc'] not in d['at'] or not holds(s,d['if']):
                raise ValueError('FLOW: дія недоступна тут або зараз')
            d=locks.action(a,d,s)
            key_used(s,s["actions"][a],t,kw['event_id'])
            s.setdefault('action_notes',{})[str(len(s['key_log']))]=d['result']
            apply(s,d['set'])
            trigger(s,t)
            s['notice']+=d['result']+' '
            for row in d.get('emit',[]):
                locks.enqueue_effect(s,row,t)
        if p and changes.get('resolve')=='intervene' and holds(s,p.get('if','')):
            raise ValueError('FLOW: передумова чинна. Для іншого результату потрібен replace.')
        if any(a.get('entity_id','').startswith('NPC-') and not a.get('observed_summary','').strip()
               and a.get('access_role','PARTICIPANT')!='MENTIONED' for a in
               (payload.get('access_list') or [dict(entity_id=i) for i in kw['participants']])):
            raise ValueError('FLOW: для кожного NPC потрібне власне observed_summary')
        if kw['event_id'].startswith('O-F') or checkpoint=='C-468':
            raise ValueError('FLOW: reserved id')
        if checkpoint and c.execute('select 1 from checkpoints where checkpoint_id=?',(checkpoint,)).fetchone():
            raise ValueError('FLOW: обери новий номер знімка')
        seq=e._commit_event(c,**kw)
        for r in reroutes: repl(e,c,s,r,t,kw['event_id'])
        if scene:
            note=s['notice']
            try:
                pump(e,c,s,t)
            except locks.Locked:
                # An action at this minute precedes the next unopened step.
                # No later timestamp may be committed without clearing the gate.
                pass
            s['notice']=note
        save(e,c,s)
        if checkpoint:
            e.set_meta(c,'current_checkpoint',checkpoint)
            e.save_checkpoint_snapshot(c,checkpoint,*stamp(t))
    show_keys(s,before)
    if rebuild: e.rebuild_derived_markdown(c)
    return seq


def validate(e,c):
    issues=[]
    try:
        s=read(e,c)
        if not s: return issues
        issues.extend(locks.inspect_state(s))
        pending=s.get('pending')
        t=current(e,c)
        for packets in s.get('on',{}).values():
            for packet in packets:
                if packet['head']['thread'] not in s['managed'] or packet['delay']<0 or not packet['head']['box']:
                    issues.append('FLOW: invalid trigger')
        for logs in s.get('guests',{}).values():
            for at,eid,msg in logs:
                if at>t or not msg.strip() or not c.execute('select 1 from events where event_id=? and abs_min=? and is_active=1',(eid,at)).fetchone():
                    issues.append('FLOW: guest history')
        if pending and pending['t']!=t: issues.append('FLOW: pending time')
        rows=s['q']+([pending] if pending else [])
        if len({n['i'] for n in rows})!=len(rows): issues.append('FLOW: duplicate')
        if any(n['t']<t or n['thread'] not in s['managed'] for n in rows):
            issues.append('FLOW: overdue or unbound')
        for tid in s['managed']:
            row=c.execute('select status from threads where thread_id=?',(tid,)).fetchone()
            if not row: issues.append('FLOW: unknown thread '+tid)
            elif row[0]=='active' and not any(n['thread']==tid for n in rows):
                issues.append('FLOW: no successor '+tid)
        if c.execute("select 1 from events where event_id like 'O-F%' and abs_min>?",(t,)).fetchone():
            issues.append('FLOW: future in history')
        for key in s['last'].values():
            if not c.execute('select 1 from events where event_id=?',(key,)).fetchone():
                issues.append('FLOW: missing history')
    except Exception as ex:
        issues.append('FLOW: invalid saved state '+type(ex).__name__)
    return issues

def journals(c,base):
    from pathlib import Path
    base=Path(base)
    import engine as e
    s=read(e,c) or {}
    p=s.get('pending') or {}
    current_ref='O-F%05d'%p.get('i',-1)
    lines=['# Сюжет · журнал ведучого', '', 'Час JST. Номер позначає крок. Цей журнал не передає знань персонажам.', '']
    for ix,(t,tid,slot,ref) in enumerate(s.get('key_log',[]),1):
        lines.append(f"### {label(t)} · {tid} · {slot} · ключ використано")
        lines.append('')
        event=c.execute('select summary from events where event_id=? and is_active=1',(ref,)).fetchone()
        if ref==current_ref:
            lines.extend(['**Поточна сцена · результат ще відкритий**', '', p['cue']])
            if p.get('gm'): lines.extend(['',p['gm']])
            if p.get('why'): lines.extend(['',p['why']])
            if p.get('text') and p['text']!=p['cue']: lines.extend(['','За відсутності втручання — '+p['text']])
        elif event:
            lines.extend([f'**Зіграно · {ref}**','',event[0]])
        else:
            lines.append('Умова не справдилася. Події не було.')
        if note:=s.get('action_notes',{}).get(str(ix)):
            lines.extend(['','Для ведучого · '+note])
        lines.append('')
    lines.extend(['## Ще закрито',''])
    for h in sorted(s.get('q',[]),key=lambda x:(x['t'],x['i'])):
        lines.append(f"- {label(h['t'])} · {h['thread']} · {h['slot']} · зашифровано")
    (base/'STORY.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
    marker='\n<!-- flow-live -->\n' 
    def refresh(path,rows):
        if not path.exists(): return
        original=path.read_text(encoding='utf8').split(marker)[0]
        suffix=marker+'## Події від C-468\n\n'+'\n'.join(rows)+'\n' if rows else ''
        path.write_text(original+suffix,encoding='utf8')
    refresh(base/'OFFSCREEN.md',[
        f"- {eid} · Д{day} {tm} · {loc} · {txt}" for eid,day,tm,loc,txt in c.execute(
        "select event_id,day,time_jst,location_id,summary from events where (event_id='O-194_1' or seq>1089) and event_type='OFFSCREEN' and is_active=1 order by abs_min,seq")])
    for ident,source in c.execute("select entity_id,source_file from entities where entity_id like 'NPC-%'"):
        dest=(base/source).resolve()
        if dest.parent!=(base/'characters').resolve(): continue
        rows=c.execute('''select e.event_id,e.day,e.time_jst,a.observed_summary from events e join event_access a using(event_id)
          where a.entity_id=? and e.is_active=1 and a.access_role in ('PARTICIPANT','WITNESS','RECIPIENT')
          and (e.event_id='O-194_1' or e.seq>1089) and trim(a.observed_summary)!='' order by e.abs_min,e.seq''',(ident,))
        refresh(dest,[f"- {eid} · Д{day} {tm} · {txt}" for eid,day,tm,txt in rows])


def source(e,c,args):
    state=read(e,c) or {}
    ref=state.get('used',{}).get(args.event)
    if not ref or not c.execute('SELECT 1 FROM events WHERE is_active=1 AND event_id=? AND abs_min<=?',(args.event,current(e,c))).fetchone():
        print('Немає доступного посилання на зіграну подію.')
        return
    print(args.event,ref,'·',state['basis']['repo'],state['basis']['sha'])

def schedule(e,c):
    state=read(e,c)
    if not state:return
    for head in sorted(state['q'],key=lambda x:(x['t'],x['i'])):
        print(label(head['t']),head['thread'],head['slot'])
