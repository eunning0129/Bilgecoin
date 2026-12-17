import calendar
import csv, io
import os, json, asyncio, logging, hmac
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
import time
import discord
from discord import app_commands
from discord.ext import commands, tasks
import aiosqlite
from aiohttp import web

logging.basicConfig(level=logging.INFO)
TOKEN=os.getenv('DISCORD_TOKEN','')
GUILD_ID=int(os.getenv('GUILD_ID','0'))
LOG_ID=int(os.getenv('LOG_CHANNEL_ID','0'))
SHOP_ID=int(os.getenv('SHOP_CHANNEL_ID','0'))
NEWBIE_ROLE_ID=int(os.getenv('NEWBIE_ROLE_ID','0'))
ADMIN_IDS={int(x) for x in os.getenv('ADMIN_ROLE_IDS','').split(',') if x.strip().isdigit()}
DB_PATH=os.getenv('DATABASE_PATH','./bilgecoin.sqlite3')
SECRET=os.getenv('INTEGRATION_SECRET','')
PORT=int(os.getenv('PORT','8080'))
BOOST_REWARD=int(os.getenv('BOOST_REWARD','0'))
intents=discord.Intents.default(); intents.members=True; intents.voice_states=True
bot=commands.Bot(command_prefix='!',intents=intents)
db=None
lock=asyncio.Lock()

async def setup_db():
 global db
 os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)),exist_ok=True)
 db=await aiosqlite.connect(DB_PATH)
 await db.execute('PRAGMA journal_mode=WAL')
 await db.executescript('''
 CREATE TABLE IF NOT EXISTS balances(guild INTEGER,user INTEGER,points INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild,user));
 CREATE TABLE IF NOT EXISTS transactions(id INTEGER PRIMARY KEY AUTOINCREMENT,guild INTEGER,user INTEGER,delta INTEGER,balance INTEGER,reason TEXT,actor INTEGER,event_key TEXT UNIQUE,created TEXT DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY AUTOINCREMENT,guild INTEGER,name TEXT,price INTEGER,description TEXT,stock INTEGER,active INTEGER DEFAULT 1);
 CREATE TABLE IF NOT EXISTS inventory(guild INTEGER,user INTEGER,product INTEGER,qty INTEGER,PRIMARY KEY(guild,user,product));
 CREATE TABLE IF NOT EXISTS purchases(id INTEGER PRIMARY KEY AUTOINCREMENT,guild INTEGER,user INTEGER,product INTEGER,name TEXT,price INTEGER,created TEXT DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS settings(guild INTEGER,key TEXT,value TEXT,PRIMARY KEY(guild,key));
 CREATE TABLE IF NOT EXISTS point_features(id INTEGER PRIMARY KEY AUTOINCREMENT,guild INTEGER NOT NULL,name TEXT NOT NULL,points INTEGER NOT NULL,description TEXT,active INTEGER NOT NULL DEFAULT 1);
 CREATE TABLE IF NOT EXISTS feature_requests(id INTEGER PRIMARY KEY AUTOINCREMENT,guild INTEGER NOT NULL,user INTEGER NOT NULL,feature INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'pending',note TEXT,reviewer INTEGER,created TEXT DEFAULT CURRENT_TIMESTAMP,reviewed TEXT);
 CREATE TABLE IF NOT EXISTS invitations(guild INTEGER,invitee INTEGER,inviter INTEGER,PRIMARY KEY(guild,invitee));
 CREATE TABLE IF NOT EXISTS events(event_key TEXT PRIMARY KEY,created TEXT DEFAULT CURRENT_TIMESTAMP);
 CREATE TABLE IF NOT EXISTS match_announcements(guild INTEGER NOT NULL,match_id TEXT NOT NULL,channel_id INTEGER NOT NULL,participant_ids TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,created TEXT DEFAULT CURRENT_TIMESTAMP,PRIMARY KEY(guild,match_id));
 ''')
 await db.commit()
 await economy_setup()
 await ticket_setup()
 await feature_migration()

# Each paid approval owns one immutable fulfillment decision.
async def feature_item(conn,g,u,rid,name,price,created,state):
 cur=await conn.execute('INSERT INTO feature_delivery(guild,request,user,name,price,created,state) VALUES(?,?,?,?,?,?,?) ON CONFLICT(guild,request) DO NOTHING',(g,rid,u,name,price,created,state))
 if not cur.rowcount:return False
 if state!='refunded':
  await deliver_unit(conn,g,u,rid,name,price,created,hold=state=='review')
 return True

async def deliver_unit(conn,g,u,rid,name,price,created,hold=False):
 linked=await conn.execute_fetchall("SELECT product FROM feature_delivery WHERE guild=? AND request=?",(g,rid))
 if linked[0][0] is not None:
  if not hold:
   await conn.execute('INSERT INTO inventory VALUES(?,?,?,1) ON CONFLICT(guild,user,product) DO UPDATE SET qty=qty+1',(g,u,linked[0][0]))
  return
 # Hidden catalog entry avoids listing the same feature twice or touching manual grants.
 marker='bilge-feature-inventory-v1'
 row=await conn.execute_fetchall('SELECT id FROM products WHERE guild=? AND name=? AND price=? AND description=? AND active=0 ORDER BY id LIMIT 1',(g,name,price,marker))
 if name==TICKET_NAME:
  existing=await conn.execute_fetchall('SELECT id FROM products WHERE guild=? AND name=? ORDER BY id LIMIT 1',(g,name))
  if existing:row=existing
 if row:p=row[0][0]
 else:
  cur=await conn.execute('INSERT INTO products(guild,name,price,description,stock,active) VALUES(?,?,?,?,-1,0)',(g,name,price,marker))
  p=cur.lastrowid
 if not hold:await conn.execute('INSERT INTO inventory VALUES(?,?,?,1) ON CONFLICT(guild,user,product) DO UPDATE SET qty=qty+1',(g,u,p))
 await conn.execute('INSERT INTO purchases(guild,user,product,name,price,created) VALUES(?,?,?,?,?,?)',(g,u,p,name,price,created))
 await conn.execute('UPDATE feature_delivery SET product=? WHERE guild=? AND request=?',(p,g,rid))

async def feature_migration():
 await db.execute("""CREATE TABLE IF NOT EXISTS feature_delivery(
 guild INTEGER, request INTEGER, user INTEGER, name TEXT, price INTEGER, created TEXT,
 state TEXT, product INTEGER, reviewer INTEGER, PRIMARY KEY(guild,request))""")
 await db.commit()
 if not GUILD_ID:
  logging.warning('과거 상품 복구 보류: GUILD_ID 미설정')
  return
 g=GUILD_ID
 await db.execute('BEGIN IMMEDIATE')
 try:
  paid=await db.execute_fetchall("""SELECT r.id,r.user,t.reason,-t.delta,t.created FROM feature_requests r
   JOIN transactions t ON t.event_key='feature-request:'||r.guild||':'||r.id AND t.guild=r.guild AND t.user=r.user
   LEFT JOIN feature_delivery d ON d.guild=r.guild AND d.request=r.id
   WHERE r.guild=? AND r.status='approved' AND t.delta<0 AND d.request IS NULL ORDER BY r.id""",(g,))
  normalize=lambda text: ''.join(text.split()).casefold()
  past=await db.execute_fetchall("""SELECT i.user,p.name,i.product,i.qty FROM inventory i JOIN products p ON i.product=p.id WHERE i.guild=?""",(g,))
  legacy={}
  if await db.execute_fetchall("SELECT 1 FROM sqlite_master WHERE type='table' AND name='legacy_item_restore_safe_v2'"):
   legacy={(u,p):q for u,p,q in await db.execute_fetchall('SELECT user,product,qty FROM legacy_item_restore_safe_v2')}
  seen={(u,normalize(n)) for u,n,p,q in past if n and legacy.get((u,p))!=q}
  seen.update((u,normalize(n)) for u,n in await db.execute_fetchall("SELECT user,name FROM purchases WHERE guild=?",(g,)) if n)
  refunds=await db.execute_fetchall("SELECT user,reason,delta,created FROM transactions WHERE guild=? AND delta>0 AND (reason LIKE '%환불%' OR reason LIKE '%취소%')",(g,))
  review_users={u for u,r,_,_ in refunds if any(x in normalize(r) for x in ('응모','5060','이벤트상품'))}
  for u,r,amount,ts in refunds:
   if g==1492112051806666752 and u==472997072673439776 and amount==10000 and ts=='2026-12-15 19:48:28' and '내전취소권' in r:
    await db.execute("UPDATE feature_delivery SET state='refunded' WHERE guild=? AND request=72 AND user=? AND state='review'",(g,u))
  auto=manual=0
  for rid,u,reason,price,created in paid:
   prefix='포인트상품 승인: '; suffix=f' · 요청 #{rid}'
   if not reason or not reason.startswith(prefix) or not reason.endswith(suffix):
    logging.warning('거래명 불일치로 복구 제외 #%s',rid);continue
   name=reason[len(prefix):-len(suffix)]
   key=normalize(name)
   safe=(key=='이벤트상품응모권(rtx5060ti)' and price==10000 and (u,key) not in seen and u not in review_users)
   if g==1492112051806666752 and rid==72 and u==472997072673439776 and key=='내전취소권' and price==10000 and any(a==u and '내전취소권' in r and v==price and ts=='2026-12-15 19:48:28' for a,r,v,ts in refunds):
    await feature_item(db,g,u,rid,name,price,created,'refunded')
    continue
   await feature_item(db,g,u,rid,name,price,created,'restored' if safe else 'review')
   auto+=int(safe);manual+=int(not safe)
  await db.commit()
  logging.info('포인트상품 복구 신규 %s건 / 신규 검토 %s건',auto,manual)
 except Exception:
  await db.rollback();raise

@bot.tree.command(name='상품복구현황',description='[관리자] 구매 복구 및 수동 검토 목록 CSV')
async def recovery_report(inter:discord.Interaction):
 if not await require_admin(inter):return
 await inter.response.defer(ephemeral=True)
 data=await rows("""SELECT r.id,r.user,coalesce(d.name,f.name),d.price,coalesce(d.state,'check'),d.product,r.reviewed
 FROM feature_requests r LEFT JOIN feature_delivery d ON r.id=d.request AND r.guild=d.guild
 LEFT JOIN point_features f ON f.id=r.feature
 LEFT JOIN transactions t ON t.event_key='feature-request:'||r.guild||':'||r.id AND t.guild=r.guild AND t.user=r.user
 WHERE r.guild=? AND r.status='approved' AND (t.delta<0 OR t.id IS NULL) ORDER BY r.id""",(inter.guild_id,))
 labels={'refunded':'환불 완료','restored':'자동 복구','review':'검토 대기','issued':'신규 지급','manual':'수동 복구','skip':'기지급 또는 사용','check':'거래 대조 필요'}
 buf=io.StringIO();w=csv.writer(buf);w.writerow(['요청번호','유저ID','상품','차감액','처리','아이템번호','승인시각 UTC'])
 for rid,u,n,p,s,pid,t in data:w.writerow([rid,"'"+str(u),"'"+(n or ''),p,labels[s],pid,t])
 summary=' · '.join(f'{label} {sum(x[4]==key for x in data)}건' for key,label in labels.items())
 await inter.followup.send(summary+'\n검토 대기 건만 /상품복구처리 가능 · 지급 기록은 현재 잔여 수량과 다를 수 있습니다.',file=discord.File(io.BytesIO(buf.getvalue().encode('utf-8-sig')),filename='feature_recovery.csv'),ephemeral=True)

@bot.tree.command(name='상품복구처리',description='[관리자] 검토 대기 중인 과거 승인 1건을 추가 차감 없이 처리')
@app_commands.choices(처리=[app_commands.Choice(name='미지급 확인 · 1개 지급',value='manual'),app_commands.Choice(name='이미 지급·사용·환불됨 · 지급 제외',value='skip')])
async def resolve_recovery(inter:discord.Interaction,요청번호:int,유저:discord.Member,처리:str):
 if not await require_admin(inter):return
 if 처리 not in ('manual','skip'):return
 await inter.response.defer(ephemeral=True)
 g,u=inter.guild_id,유저.id
 async with lock,aiosqlite.connect(DB_PATH,timeout=10) as conn:
  await conn.execute('BEGIN IMMEDIATE')
  found=await conn.execute_fetchall("SELECT name,price,created FROM feature_delivery WHERE guild=? AND request=? AND user=? AND state='review'",(g,요청번호,u))
  if not found:
   await conn.rollback()
   return await reply(inter,'유저와 요청번호가 일치하는 검토 대기 건이 없습니다.')
  if 처리=='manual':await deliver_unit(conn,g,u,요청번호,*found[0])
  await conn.execute('UPDATE feature_delivery SET state=?,reviewer=? WHERE guild=? AND request=?',(처리,inter.user.id,g,요청번호))
  await conn.commit()
 await reply(inter,f'#{요청번호} {found[0][0]} · '+('1개 복구' if 처리=='manual' else '지급 제외')+' · 포인트 변동 없음')


async def setting(guild,key,default=None):
 async with db.execute('SELECT value FROM settings WHERE guild=? AND key=?',(guild,key)) as c: row=await c.fetchone()
 return row[0] if row else default
async def set_setting(guild,key,value):
 await db.execute('INSERT INTO settings VALUES(?,?,?) ON CONFLICT(guild,key) DO UPDATE SET value=excluded.value',(guild,key,str(value)));await db.commit()
async def balance(guild,user):
 async with db.execute('SELECT points FROM balances WHERE guild=? AND user=?',(guild,user)) as c: r=await c.fetchone()
 return r[0] if r else 0
async def post_log(guild,user,delta,total,reason,actor):
 channel_id=int(await setting(guild,'log_channel',LOG_ID) or 0)
 if not channel_id:return
 ch=bot.get_channel(channel_id)
 if ch is None:
  try:ch=await bot.fetch_channel(channel_id)
  except Exception: return
 em=discord.Embed(title='🪙 빌지코인 포인트 기록',color=discord.Color.green() if delta>=0 else discord.Color.red(),timestamp=datetime.now(timezone.utc))
 em.add_field(name='대상',value=f'<@{user}>',inline=True);em.add_field(name='변동',value=f'{delta:+,} P',inline=True)
 em.add_field(name='잔액',value=f'{total:,} P',inline=True);em.add_field(name='사유',value=reason[:1000],inline=False)
 em.set_footer(text=f'처리자: {actor or "자동 시스템"}')
 try:await ch.send(embed=em,allowed_mentions=discord.AllowedMentions.none())
 except Exception:logging.exception('log send failed')

async def change(guild,user,delta,reason,actor=0,event_key=None,allow_negative=False):
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   if event_key:
    async with db.execute('SELECT 1 FROM transactions WHERE event_key=?',(event_key,)) as c:
     if await c.fetchone():await db.rollback();return None
   async with db.execute('SELECT points FROM balances WHERE guild=? AND user=?',(guild,user)) as c:r=await c.fetchone()
   old=r[0] if r else 0;new=old+delta
   if new<0 and not allow_negative:await db.rollback();raise ValueError('포인트가 부족합니다.')
   await db.execute('INSERT INTO balances VALUES(?,?,?) ON CONFLICT(guild,user) DO UPDATE SET points=excluded.points',(guild,user,new))
   await db.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor,event_key) VALUES(?,?,?,?,?,?,?)',(guild,user,delta,new,reason,actor,event_key))
   await db.commit()
  except Exception:
   await db.rollback();raise
 await post_log(guild,user,delta,new,reason,actor)
 return new

def admin(inter:discord.Interaction):
 if not isinstance(inter.user,discord.Member):return False
 return inter.user.id==inter.guild.owner_id or inter.user.guild_permissions.administrator or inter.user.guild_permissions.manage_guild or bool(ADMIN_IDS.intersection(r.id for r in inter.user.roles))
async def require_admin(inter):
 if admin(inter):return True
 await inter.response.send_message('⛔ 관리자 전용 명령어입니다.',ephemeral=True);return False
async def reply(inter,msg):
 if inter.response.is_done():await inter.followup.send(msg,ephemeral=True)
 else:await inter.response.send_message(msg,ephemeral=True)

@bot.tree.command(name='포인트',description='포인트 및 보유 아이템 조회')
async def points(inter:discord.Interaction,유저:discord.Member|None=None):
 target=유저 or inter.user
 if target.id!=inter.user.id and not admin(inter):return await reply(inter,'타인의 포인트는 관리자만 조회할 수 있습니다.')
 p=await balance(inter.guild_id,target.id)
 async with db.execute('SELECT p.name,sum(i.qty) FROM inventory i JOIN products p ON p.id=i.product WHERE i.guild=? AND i.user=? AND i.qty>0 GROUP BY p.name ORDER BY max(p.id) DESC',(inter.guild_id,target.id)) as c:rows=await c.fetchall()
 em=discord.Embed(title=f'🪙 {target.display_name}의 보물상자',description=f'**잔액: {p:,} P**',color=discord.Color.gold())
 em.add_field(name='보유 아이템',value='\n'.join(f'{n} × {q}' for n,q in rows)[:1000] or '없음',inline=False)
 await inter.response.send_message(embed=em,ephemeral=True)

@bot.tree.command(name='포인트지급',description='[관리자] 포인트 지급')
async def give(inter:discord.Interaction,유저:discord.Member,포인트:app_commands.Range[int,1,100000000],사유:str):
 if not await require_admin(inter):return
 new=await change(inter.guild_id,유저.id,포인트,사유,inter.user.id)
 await reply(inter,f'✅ {유저.mention}에게 {포인트:,}P 지급 (잔액 {new:,}P)')
@bot.tree.command(name='포인트차감',description='[관리자] 포인트 차감')
async def deduct(inter:discord.Interaction,유저:discord.Member,포인트:app_commands.Range[int,1,100000000],사유:str):
 if not await require_admin(inter):return
 try:new=await change(inter.guild_id,유저.id,-포인트,사유,inter.user.id)
 except ValueError as e:return await reply(inter,str(e))
 await reply(inter,f'✅ {유저.mention}에게서 {포인트:,}P 차감 (잔액 {new:,}P)')
@bot.tree.command(name='포인트수정',description='[관리자] 잔액을 지정 값으로 변경')
async def set_points(inter:discord.Interaction,유저:discord.Member,포인트:app_commands.Range[int,0,100000000],사유:str):
 if not await require_admin(inter):return
 async with lock:
  current=await balance(inter.guild_id,유저.id)
  # lock must not be nested; calculate difference and apply below
 new=await change(inter.guild_id,유저.id,포인트-current,'잔액 수정: '+사유,inter.user.id)
 await reply(inter,f'잔액을 {new:,}P로 변경했습니다.')
def history_source(key):
 if not (key or '').startswith('legacy-pointbot-'):return '빌지코인'
 return '복구 보정' if key.endswith((':gap',':final')) else '이전 봇'

class PointHistoryView(discord.ui.View):
 def __init__(self,inter,target,data,total):
  super().__init__(timeout=900)
  self.owner=inter.user.id;self.guild=inter.guild_id;self.target=target.id;self.name=target.display_name
  self.data=data;self.total=total;self.page=0;self.source='전체';self.kind='전체';self.guard=asyncio.Lock()
 async def interaction_check(self,inter):
  if inter.user.id==self.owner and inter.guild_id==self.guild and (self.target==inter.user.id or admin(inter)):return True
  await reply(inter,'조회 권한이 없습니다.');return False
 def filtered(self):
  return [r for r in self.data if (self.source=='전체' or r[4]==self.source) and (self.kind=='전체' or (self.kind=='지급' and r[1]>0) or (self.kind=='차감' and r[1]<0))]
 def embed(self):
  data=self.filtered();pages=max(1,(len(data)+9)//10);self.page=max(0,min(self.page,pages-1))
  self.prev.disabled=self.page==0;self.next.disabled=self.page>=pages-1
  em=discord.Embed(title=f'🪙 {self.name} 포인트 내역'[:256],description=f'현재 잔액 **{self.total:,}P** · 조회 {len(data):,}건\n선택 내역 지급 {sum(max(0,r[1]) for r in data):,}P / 차감 {sum(max(0,-r[1]) for r in data):,}P',color=discord.Color.gold())
  for dt,d,b,reason,source in data[self.page*10:self.page*10+10]:
   em.add_field(name=f'{dt} · {source} · {d:+,}P',value=discord.utils.escape_mentions(reason or '사유 없음')[:300]+f'\n기록 잔액 {b:,}P',inline=False)
  em.set_footer(text=f'{self.page+1}/{pages} 페이지 · 한국시간 · 복구 보정은 실제 활동 보상과 구분')
  return em
 @discord.ui.select(placeholder='거래 출처',options=[discord.SelectOption(label=x,value=x) for x in ['전체','이전 봇','빌지코인','복구 보정']])
 async def source_select(self,inter,select):
  async with self.guard:
   self.source=select.values[0];self.page=0
   await inter.response.edit_message(embed=self.embed(),view=self)
 @discord.ui.select(placeholder='지급 / 차감',options=[discord.SelectOption(label=x,value=x) for x in ['전체','지급','차감']])
 async def kind_select(self,inter,select):
  async with self.guard:
   self.kind=select.values[0];self.page=0
   await inter.response.edit_message(embed=self.embed(),view=self)
 @discord.ui.button(label='이전',style=discord.ButtonStyle.secondary)
 async def prev(self,inter,button):
  async with self.guard:
   self.page-=1;await inter.response.edit_message(embed=self.embed(),view=self)
 @discord.ui.button(label='다음',style=discord.ButtonStyle.secondary)
 async def next(self,inter,button):
  async with self.guard:
   self.page+=1;await inter.response.edit_message(embed=self.embed(),view=self)
 @discord.ui.button(label='CSV 저장',style=discord.ButtonStyle.primary)
 async def export(self,inter,button):
  out=io.StringIO();w=csv.writer(out);w.writerow(['일시(KST)','변동','기록 잔액','사유','출처'])
  for dt,d,b,r,source in self.filtered():
   r=r or '';w.writerow([dt,d,b,"'"+r if r.lstrip().startswith(('=','+','-','@')) else r,source])
  await inter.response.send_message(file=discord.File(io.BytesIO(out.getvalue().encode('utf-8-sig')),filename='point_history.csv'),ephemeral=True)

@bot.tree.command(name='포인트내역',description='전체 포인트 변동 내역 및 이전 봇 기록 조회')
async def history(inter:discord.Interaction,유저:discord.Member|None=None):
 target=유저 or inter.user
 if not inter.guild_id:return await reply(inter,'서버에서 사용해 주세요.')
 if target.id!=inter.user.id and not admin(inter):return await reply(inter,'관리자만 타인의 기록을 볼 수 있습니다.')
 await inter.response.defer(ephemeral=True)
 async with lock:
  total=await balance(inter.guild_id,target.id)
  async with db.execute("SELECT datetime(created,'+9 hours'),delta,balance,reason,event_key FROM transactions WHERE guild=? AND user=? ORDER BY created DESC,id DESC",(inter.guild_id,target.id)) as c:data=await c.fetchall()
 view=PointHistoryView(inter,target,[(dt or '일시 미상',d,b,r,history_source(k)) for dt,d,b,r,k in data],total)
 await inter.followup.send(embed=view.embed(),view=view,ephemeral=True,allowed_mentions=discord.AllowedMentions.none())

async def shop_embed(guild):
 async with db.execute('SELECT id,name,price,description,stock FROM products WHERE guild=? AND active=1 ORDER BY price,id',(guild,)) as c:rows=await c.fetchall()
 em=discord.Embed(title='🏴‍☠️ 빌지코인 보물상점',description='관리자가 등록한 상점 상품 안내입니다.\n포인트 기능 사용은 `/포인트상품`에서 별도로 요청하세요.',color=discord.Color.gold())
 if not rows:em.add_field(name='상품 준비 중',value='등록된 상품이 없습니다.',inline=False)
 for pid,name,price,desc,stock in rows[:25]:
  em.add_field(name=f'#{pid} · {name} — {price:,}P',value=(desc or '설명 없음')[:850]+f'\n재고: {stock if stock>=0 else "무제한"}',inline=False)
 if len(rows)>25:em.set_footer(text=f'전체 {len(rows)}개 중 25개 표시')
 return em
async def refresh_shop(guild):
 cid=int(await setting(guild,'shop_channel',SHOP_ID) or 0)
 if not cid:return False
 if cid==int(os.getenv('FEATURE_SHOP_CHANNEL_ID','0') or 0):
  # 동일 채널에는 포인트 이용 패널만 유지. 기존 일반 상점 명령어는 유지.
  mid=await setting(guild,'shop_message')
  panel=await setting(guild,'panel:FEATURE_SHOP_CHANNEL_ID')
  if mid and mid!=panel:
   try:
    ch=bot.get_channel(cid) or await bot.fetch_channel(cid)
    msg=await ch.fetch_message(int(mid))
    if msg.author.id==bot.user.id and msg.embeds and '보물상점' in (msg.embeds[0].title or ''):await msg.delete()
   except discord.NotFound:pass
   except discord.HTTPException:logging.exception('legacy shop cleanup failed')
  return True
 try:
  ch=bot.get_channel(cid) or await bot.fetch_channel(cid)
  em=await shop_embed(guild)
  mid=await setting(guild,'shop_message')
  if mid:
   try:
    msg=await ch.fetch_message(int(mid));await msg.edit(embed=em);return True
   except discord.NotFound:pass
  msg=await ch.send(embed=em);await set_setting(guild,'shop_message',msg.id);return True
 except Exception:logging.exception('shop refresh failed');return False

@bot.tree.command(name='상점',description='포인트 상점 목록 조회')
async def shop(inter:discord.Interaction):await inter.response.send_message(embed=await shop_embed(inter.guild_id),ephemeral=True)
@bot.tree.command(name='상점설정',description='[관리자] 상점 임베드 채널 지정')
async def shop_set(inter:discord.Interaction,채널:discord.TextChannel):
 if not await require_admin(inter):return
 await set_setting(inter.guild_id,'shop_channel',채널.id)
 await reply(inter,'상점 채널 지정 완료. '+('임베드 게시 성공' if await refresh_shop(inter.guild_id) else '게시 실패: 봇 채널 권한을 확인하세요.'))
@bot.tree.command(name='로그설정',description='[관리자] 포인트 로그 채널 지정')
async def log_set(inter:discord.Interaction,채널:discord.TextChannel):
 if not await require_admin(inter):return
 await set_setting(inter.guild_id,'log_channel',채널.id);await reply(inter,'로그 채널을 지정했습니다.')
@bot.tree.command(name='상품추가',description='[관리자] 상점 상품 추가')
async def add_product(inter:discord.Interaction,이름:str,가격:app_commands.Range[int,0,100000000],설명:str,재고:int=-1):
 if not await require_admin(inter):return
 if 재고 < -1:return await reply(inter,'재고는 -1(무제한) 이상이어야 합니다.')
 cur=await db.execute('INSERT INTO products(guild,name,price,description,stock) VALUES(?,?,?,?,?)',(inter.guild_id,이름,가격,설명,재고));await db.commit()
 ok=await refresh_shop(inter.guild_id);await reply(inter,f'상품 #{cur.lastrowid} 등록 완료 · 상점 갱신: {ok}')
@bot.tree.command(name='상품수정',description='[관리자] 상품 이름·가격·설명·재고 수정')
async def edit_product(inter:discord.Interaction,상품번호:int,이름:str,가격:app_commands.Range[int,0,100000000],설명:str,재고:int=-1):
 if not await require_admin(inter):return
 if 재고 < -1:return await reply(inter,'재고는 -1 이상이어야 합니다.')
 cur=await db.execute('UPDATE products SET name=?,price=?,description=?,stock=? WHERE guild=? AND id=? AND active=1',(이름,가격,설명,재고,inter.guild_id,상품번호));await db.commit()
 if not cur.rowcount:return await reply(inter,'상품을 찾을 수 없습니다.')
 await refresh_shop(inter.guild_id);await reply(inter,'상품 수정 완료')
@bot.tree.command(name='상품삭제',description='[관리자] 상품 판매 중지')
async def remove_product(inter:discord.Interaction,상품번호:int):
 if not await require_admin(inter):return
 cur=await db.execute('UPDATE products SET active=0 WHERE guild=? AND id=?',(inter.guild_id,상품번호));await db.commit();await refresh_shop(inter.guild_id)
 await reply(inter,'판매 중지 완료' if cur.rowcount else '상품 없음')
@bot.tree.command(name='상점새로고침',description='[관리자] 상점 임베드 수동 갱신')
async def refresh_cmd(inter:discord.Interaction):
 if not await require_admin(inter):return
 await reply(inter,'상점 임베드 갱신 '+('성공' if await refresh_shop(inter.guild_id) else '실패'))

@bot.tree.command(name='구매',description='상점 상품 안내 (관리자 지급 방식)')
async def buy(inter:discord.Interaction,상품번호:int):
 async with db.execute('SELECT name FROM products WHERE guild=? AND id=? AND active=1',(inter.guild_id,상품번호)) as c:r=await c.fetchone()
 if not r:return await reply(inter,'상점 상품을 찾을 수 없습니다.')
 await reply(inter,f'🛒 **{r[0]}**은(는) 상점 안내 상품입니다. 관리진에게 지급을 문의해 주세요.\n포인트로 특정 기능을 이용하려면 `/포인트상품` → `/포인트상품요청`을 사용하세요.')

@bot.tree.command(name='구매기록',description='[관리자] 유저 구매 기록 조회')
async def purchase_history(inter:discord.Interaction,유저:discord.Member):
 if not await require_admin(inter):return
 async with db.execute('SELECT name,price,created FROM purchases WHERE guild=? AND user=? ORDER BY created DESC,id DESC LIMIT 15',(inter.guild_id,유저.id)) as c:rows=await c.fetchall()
 await reply(inter,'\n'.join(f'{t} · {n} ({p:,}P)' for n,p,t in rows)[:1900] or '구매 기록 없음')
@bot.tree.command(name='보유현황',description='[관리자] 전체 보유 아이템 현황')
async def inventory_all(inter:discord.Interaction):
 if not await require_admin(inter):return
 async with db.execute('SELECT i.user,p.name,sum(i.qty) FROM inventory i JOIN products p ON i.product=p.id WHERE i.guild=? AND i.qty>0 GROUP BY i.user,p.name ORDER BY i.user LIMIT 40',(inter.guild_id,)) as c:rows=await c.fetchall()
 await reply(inter,'\n'.join(f'<@{u}> · {n} ×{q}' for u,n,q in rows)[:1900] or '보유 아이템 없음')
@bot.tree.command(name='아이템지급',description='[관리자] 상품을 유저 인벤토리에 지급')
async def item_give(inter:discord.Interaction,유저:discord.Member,상품번호:int,수량:app_commands.Range[int,1,100]=1):
 if not await require_admin(inter):return
 async with db.execute('SELECT name FROM products WHERE guild=? AND id=?',(inter.guild_id,상품번호)) as c:r=await c.fetchone()
 if not r:return await reply(inter,'상품 없음')
 await db.execute('INSERT INTO inventory VALUES(?,?,?,?) ON CONFLICT(guild,user,product) DO UPDATE SET qty=qty+excluded.qty',(inter.guild_id,유저.id,상품번호,수량));await db.commit()
 await reply(inter,f'{유저.mention}에게 {r[0]} ×{수량} 지급 완료')
@bot.tree.command(name='아이템회수',description='[관리자] 아이템 회수 (선택적으로 포인트 환불)')
async def item_take(inter:discord.Interaction,유저:discord.Member,상품번호:int,환불:bool=False):
 if not await require_admin(inter):return
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   async with db.execute('SELECT i.qty,p.name,p.price FROM inventory i JOIN products p ON i.product=p.id WHERE i.guild=? AND i.user=? AND i.product=?',(inter.guild_id,유저.id,상품번호)) as c:r=await c.fetchone()
   if not r or r[0]<1:raise ValueError('해당 아이템을 보유하고 있지 않습니다.')
   qty,name,price=r
   await db.execute('UPDATE inventory SET qty=qty-1 WHERE guild=? AND user=? AND product=?',(inter.guild_id,유저.id,상품번호))
   new=None
   if 환불:
    async with db.execute('SELECT points FROM balances WHERE guild=? AND user=?',(inter.guild_id,유저.id)) as c:b=await c.fetchone()
    new=(b[0] if b else 0)+price
    await db.execute('INSERT INTO balances VALUES(?,?,?) ON CONFLICT(guild,user) DO UPDATE SET points=excluded.points',(inter.guild_id,유저.id,new))
    await db.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor) VALUES(?,?,?,?,?,?)',(inter.guild_id,유저.id,price,new,f'아이템 회수 환불: {name}',inter.user.id))
   await db.commit()
  except ValueError as e:await db.rollback();return await reply(inter,str(e))
  except Exception:await db.rollback();raise
 if 환불:await post_log(inter.guild_id,유저.id,price,new,f'아이템 회수 환불: {name}',inter.user.id)
 await reply(inter,f'{name} 1개 회수 완료'+(f' · {price:,}P 환불' if 환불 else ''))
class ItemUseQuantity(discord.ui.Modal, title='사용 수량 입력'):
 quantity=discord.ui.TextInput(label='사용 수량',default='1',max_length=9)
 def __init__(self,view):
  super().__init__(timeout=120);self.panel=view
 async def on_submit(self,inter):
  v=self.panel
  if not await v.interaction_check(inter):return
  async with v.guard:
   if v.finished or not v.selected or v.selected[0]!=self.selected_id:return await reply(inter,'선택이 변경되었거나 종료된 요청입니다.')
   try:q=int(str(self.quantity.value))
   except ValueError:return await reply(inter,'정수를 입력하세요.')
   if not 1<=q<=v.selected[2]:return await reply(inter,'보유 수량 이내로 입력하세요.')
   v.quantity=q;v.rebuild()
   await inter.response.edit_message(content=v.summary(),view=v)

class ItemUsePanel(discord.ui.View):
 def __init__(self,inter,target,items):
  super().__init__(timeout=300);self.owner=inter.user.id;self.guild=inter.guild_id;self.target=target;self.items=items;self.page=0;self.selected=None;self.quantity=1;self.finished=False;self.guard=asyncio.Lock();self.rebuild()
 async def interaction_check(self,inter):
  if inter.guild_id==self.guild and inter.user.id==self.owner and admin(inter):return True
  await reply(inter,'요청한 관리자만 사용할 수 있습니다.');return False
 def summary(self):
  name=discord.utils.escape_markdown(self.target.display_name)
  if not self.selected:return f'**{name}** · 사용할 아이템을 선택하세요. ({self.page+1}/{(len(self.items)+24)//25})'
  _,item,qty=self.selected
  return f'**{name}**\n상품: {discord.utils.escape_markdown(item)}\n보유: {qty:,}개 · 사용: {self.quantity:,}개\n확정 시 아이템만 차감됩니다.'
 def rebuild(self):
  self.clear_items()
  select=discord.ui.Select(placeholder='보유 아이템 선택',options=[discord.SelectOption(label=n[:100],value=str(p),description=f'상품 #{p} · 보유 {q:,}개',default=bool(self.selected and self.selected[0]==p)) for p,n,q in self.items[self.page*25:(self.page+1)*25]])
  async def choose(inter):
   async with self.guard:
    if self.finished:return await reply(inter,'이미 종료된 요청입니다.')
    self.selected=next(r for r in self.items if str(r[0])==select.values[0]);self.quantity=1;self.rebuild();await inter.response.edit_message(content=self.summary(),view=self)
  select.callback=choose;self.add_item(select)
  for label,step in [('이전',-1),('다음',1)]:
   b=discord.ui.Button(label=label,disabled=not 0<=self.page+step<(len(self.items)+24)//25,row=1)
   async def move(inter,step=step):
    async with self.guard:
     if self.finished:return await reply(inter,'이미 종료된 요청입니다.')
     self.page=max(0,min((len(self.items)-1)//25,self.page+step));self.selected=None;self.quantity=1;self.rebuild();await inter.response.edit_message(content=self.summary(),view=self)
   b.callback=move;self.add_item(b)
  b=discord.ui.Button(label='수량 입력',disabled=self.selected is None,row=1)
  async def quantity(inter):
   if self.finished or not self.selected:return await reply(inter,'아이템을 먼저 선택하세요.')
   modal=ItemUseQuantity(self);modal.selected_id=self.selected[0];await inter.response.send_modal(modal)
  b.callback=quantity;self.add_item(b)
  b=discord.ui.Button(label='사용 확정',style=discord.ButtonStyle.success,disabled=self.selected is None,row=2);b.callback=self.confirm;self.add_item(b)
  b=discord.ui.Button(label='취소',style=discord.ButtonStyle.danger,row=2);b.callback=self.cancel;self.add_item(b)
 async def cancel(self,inter):
  async with self.guard:
   if self.finished:return await reply(inter,'이미 종료된 요청입니다.')
   self.finished=True;self.stop();await inter.response.edit_message(content='아이템 사용을 취소했습니다.',view=None)
 async def confirm(self,inter):
  async with self.guard:
   if self.finished or not self.selected:return await reply(inter,'이미 종료되었거나 선택되지 않은 요청입니다.')
   await inter.response.defer()
   p,n,_=self.selected;q=self.quantity
   try:
    # Separate connection isolates this transaction from other bot commands.
    async with aiosqlite.connect(DB_PATH,timeout=10) as conn:
     await conn.execute('BEGIN IMMEDIATE')
     cur=await conn.execute('UPDATE inventory SET qty=qty-? WHERE guild=? AND user=? AND product=? AND qty>=? AND EXISTS (SELECT 1 FROM products WHERE id=? AND guild=?)',(q,self.guild,self.target.id,p,q,p,self.guild))
     if cur.rowcount!=1:
      await conn.rollback();self.finished=True;self.stop();return await inter.edit_original_response(content='보유 수량이 변경되었습니다. 명령어를 다시 실행하세요.',view=None)
     async with conn.execute('SELECT qty FROM inventory WHERE guild=? AND user=? AND product=?',(self.guild,self.target.id,p)) as c:remaining=(await c.fetchone())[0]
     await conn.commit()
   except Exception:
    logging.exception('item use failed');self.finished=True;self.stop();return await inter.edit_original_response(content='사용 처리 오류. 보유 수량을 확인한 뒤 다시 시도하세요.',view=None)
   self.finished=True;self.stop()
   msg=f'{n} {q:,}개 사용 완료 · 남은 수량 {remaining:,}개'
   try:
    channel_id=int(await setting(self.guild,'log_channel',LOG_ID) or 0)
    if not channel_id:raise RuntimeError('log channel not configured')
    ch=bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
    em=discord.Embed(title='🪙 아이템 사용 기록',color=discord.Color.gold(),description=f'대상: <@{self.target.id}>\n상품: {n}\n사용: {q:,}개\n잔여: {remaining:,}개\n처리 관리자: <@{inter.user.id}>',timestamp=datetime.now(timezone.utc))
    await ch.send(embed=em,allowed_mentions=discord.AllowedMentions.none())
   except Exception:
    logging.exception('item use log failed');msg+='\n아이템 차감 완료, 로그 전송 실패. 관리자가 기록을 확인해 주세요.'
   await inter.edit_original_response(content=msg,view=None)

@bot.tree.command(name='아이템사용',description='[관리자] 보유 아이템 선택 및 사용 처리')
async def item_use(inter:discord.Interaction,유저:discord.Member):
 if not await require_admin(inter):return
 async with db.execute('SELECT p.id,p.name,i.qty FROM inventory i JOIN products p ON p.id=i.product AND p.guild=i.guild WHERE i.guild=? AND i.user=? AND i.qty>0 ORDER BY p.id',(inter.guild_id,유저.id)) as c:items=await c.fetchall()
 if not items:return await reply(inter,'보유 아이템 없음')
 panel=ItemUsePanel(inter,유저,items)
 await inter.response.send_message(panel.summary(),view=panel,ephemeral=True,allowed_mentions=discord.AllowedMentions.none())

# 포인트상품은 상점(products)과 별도 테이블에서 관리하며 관리자 승인 전에는 포인트가 움직이지 않습니다.
@bot.tree.command(name='포인트상품',description='포인트로 이용 가능한 기능 목록 조회')
async def point_features(inter:discord.Interaction):
 async with db.execute('SELECT id,name,points,description FROM point_features WHERE guild=? AND active=1 ORDER BY id',(inter.guild_id,)) as c:rows=await c.fetchall()
 em=discord.Embed(title='🪙 빌지코인 포인트상품',description='기능 사용은 `/포인트상품요청`으로 신청하고 관리자 승인 후 정산됩니다.\n양수는 지급, 음수는 차감입니다.',color=discord.Color.gold())
 for fid,name,points,description in rows[:25]:
  em.add_field(name=f'#{fid} {name} · {points:+,}P',value=(description or '설명 없음')[:900],inline=False)
 if not rows:em.description='등록된 포인트상품이 없습니다.'
 await inter.response.send_message(embed=em,ephemeral=True)

@bot.tree.command(name='포인트상품추가',description='[관리자] 기능과 정산 포인트 등록 (음수=차감)')
async def feature_add(inter:discord.Interaction,이름:str,포인트:app_commands.Range[int,-100000000,100000000],설명:str):
 if not await require_admin(inter):return
 cur=await db.execute('INSERT INTO point_features(guild,name,points,description) VALUES(?,?,?,?)',(inter.guild_id,이름,포인트,설명));await db.commit()
 await reply(inter,f'포인트상품 #{cur.lastrowid} 등록 완료 ({포인트:+,}P)')

@bot.tree.command(name='포인트상품수정',description='[관리자] 포인트상품 정보 변경')
async def feature_edit(inter:discord.Interaction,상품번호:int,이름:str,포인트:app_commands.Range[int,-100000000,100000000],설명:str):
 if not await require_admin(inter):return
 cur=await db.execute('UPDATE point_features SET name=?,points=?,description=? WHERE guild=? AND id=? AND active=1',(이름,포인트,설명,inter.guild_id,상품번호));await db.commit()
 await reply(inter,'수정 완료' if cur.rowcount else '상품을 찾지 못했습니다.')

@bot.tree.command(name='포인트상품삭제',description='[관리자] 포인트상품 비활성화')
async def feature_delete(inter:discord.Interaction,상품번호:int):
 if not await require_admin(inter):return
 cur=await db.execute('UPDATE point_features SET active=0 WHERE guild=? AND id=?',(inter.guild_id,상품번호));await db.commit()
 await reply(inter,'삭제 완료' if cur.rowcount else '상품을 찾지 못했습니다.')

@bot.tree.command(name='포인트상품요청',description='기능 사용 요청 (관리자 확인 후 정산)')
async def feature_request(inter:discord.Interaction,상품번호:int,요청내용:str=''):
 async with db.execute('SELECT name,points FROM point_features WHERE guild=? AND id=? AND active=1',(inter.guild_id,상품번호)) as c:r=await c.fetchone()
 if not r:return await reply(inter,'사용 가능한 포인트상품이 아닙니다.')
 cur=await db.execute('INSERT INTO feature_requests(guild,user,feature,note) VALUES(?,?,?,?)',(inter.guild_id,inter.user.id,상품번호,요청내용[:500]));await db.commit()
 await reply(inter,f'신청 #{cur.lastrowid} 접수 완료: **{r[0]}** ({r[1]:+,}P)\n관리자가 확인하기 전까지 포인트는 변동되지 않습니다.')
 # 관리자가 요청을 확인할 수 있도록 로그 채널에 별도 알림
 cid=int(await setting(inter.guild_id,'log_channel',LOG_ID) or 0)
 if cid:
  try:
   ch=bot.get_channel(cid) or await bot.fetch_channel(cid)
   role=discord.utils.get(inter.guild.roles,name='관리자')
   prefix=role.mention+' ' if role else ''
   await ch.send(f'{prefix}📩 **포인트상품 신청 #{cur.lastrowid}** · <@{inter.user.id}> · {r[0]} ({r[1]:+,}P)\n관리자: `/포인트상품승인` 또는 `/포인트상품거절`',allowed_mentions=discord.AllowedMentions(everyone=False,users=False,roles=[role] if role else [],replied_user=False))
  except Exception:logging.exception('feature request notification failed')

@bot.tree.command(name='포인트상품요청목록',description='[관리자] 처리 대기 중인 요청 조회')
async def feature_pending(inter:discord.Interaction):
 if not await require_admin(inter):return
 async with db.execute('SELECT r.id,r.user,f.name,f.points,r.note FROM feature_requests r JOIN point_features f ON f.id=r.feature WHERE r.guild=? AND r.status="pending" ORDER BY r.id LIMIT 25',(inter.guild_id,)) as c:rows=await c.fetchall()
 await reply(inter,('\n'.join(f'#{rid} · <@{uid}> · {name} ({pts:+,}P) · {(note or "-")[:45]}' for rid,uid,name,pts,note in rows) or '대기 중인 요청 없음')[:1900])

@bot.tree.command(name='포인트상품승인',description='[관리자] 요청 승인 및 포인트 정산')
async def feature_approve(inter:discord.Interaction,요청번호:int):
 if not await require_admin(inter):return
 await feature_approve_impl(inter,요청번호)

async def feature_approve_impl(inter:discord.Interaction,요청번호:int):
 await inter.response.defer(ephemeral=True)
 async with lock,aiosqlite.connect(DB_PATH,timeout=10) as conn:
  try:
   await conn.execute('BEGIN IMMEDIATE')
   async with conn.execute('SELECT r.user,r.status,f.name,f.points FROM feature_requests r JOIN point_features f ON f.id=r.feature WHERE r.guild=? AND r.id=?',(inter.guild_id,요청번호)) as c:r=await c.fetchone()
   if not r or r[1]!='pending':raise ValueError('처리 대기 중인 요청이 아닙니다.')
   uid,_,name,delta=r
   async with conn.execute('SELECT points FROM balances WHERE guild=? AND user=?',(inter.guild_id,uid)) as c:b=await c.fetchone()
   new=(b[0] if b else 0)+delta
   if new<0:raise ValueError('요청자의 포인트가 부족합니다.')
   await conn.execute('INSERT INTO balances VALUES(?,?,?) ON CONFLICT(guild,user) DO UPDATE SET points=excluded.points',(inter.guild_id,uid,new))
   await conn.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor,event_key) VALUES(?,?,?,?,?,?,?)',(inter.guild_id,uid,delta,new,f'포인트상품 승인: {name} · 요청 #{요청번호}',inter.user.id,f'feature-request:{inter.guild_id}:{요청번호}'))
   await conn.execute('UPDATE feature_requests SET status="approved",reviewer=?,reviewed=CURRENT_TIMESTAMP WHERE guild=? AND id=?',(inter.user.id,inter.guild_id,요청번호))
   if delta<0:
    created=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    if not await feature_item(conn,inter.guild_id,uid,요청번호,name,-delta,created,'issued'):
     raise ValueError('이미 지급된 상품입니다.')
   await conn.commit()
  except ValueError as e:
   await conn.rollback();return await inter.followup.send(str(e),ephemeral=True)
  except Exception:
   await conn.rollback();raise
 await post_log(inter.guild_id,uid,delta,new,f'포인트상품 승인: {name} · 요청 #{요청번호}',inter.user.id)
 await inter.followup.send(f'승인 완료: <@{uid}> · {name} · {delta:+,}P · 잔액 {new:,}P'+('\n인벤토리 1개 지급 완료 · 혜택 제공 시 /아이템사용 처리' if delta<0 else ''),ephemeral=True)

@bot.tree.command(name='포인트상품거절',description='[관리자] 요청 거절 (포인트 변동 없음)')
async def feature_reject(inter:discord.Interaction,요청번호:int,사유:str):
 if not await require_admin(inter):return
 await feature_reject_impl(inter,요청번호,사유)

async def feature_reject_impl(inter:discord.Interaction,요청번호:int,사유:str):
 async with lock:
  cur=await db.execute('UPDATE feature_requests SET status="rejected",reviewer=?,reviewed=CURRENT_TIMESTAMP,note=COALESCE(note,"") || ? WHERE guild=? AND id=? AND status="pending"',(inter.user.id,' | 거절 사유: '+사유[:200],inter.guild_id,요청번호));await db.commit()
 await reply(inter,'요청 거절 완료 (포인트 변동 없음)' if cur.rowcount else '대기 중인 요청을 찾지 못했습니다.')

@bot.tree.command(name='후원지급',description='[관리자] 후원 금액에 따라 포인트 지급 (1원=1P)')
async def donation(inter:discord.Interaction,유저:discord.Member,후원금액:app_commands.Range[int,1,100000000]):
 if not await require_admin(inter):return
 p=await change(inter.guild_id,유저.id,후원금액,f'후원 보상: {후원금액:,}원',inter.user.id);await reply(inter,f'후원 포인트 지급 완료 · 잔액 {p:,}P')
@bot.tree.command(name='부스트지급',description='[관리자] 서버 부스트 포인트 지급')
async def boost(inter:discord.Interaction,유저:discord.Member,포인트:app_commands.Range[int,1,100000000]):
 if not await require_admin(inter):return
 p=await change(inter.guild_id,유저.id,포인트,'서버 부스트 보상',inter.user.id);await reply(inter,f'부스트 보상 지급 완료 · 잔액 {p:,}P')
@bot.tree.command(name='초대자등록',description='[관리자] 신규 유저의 초대자 지정')
async def invite_register(inter:discord.Interaction,신규유저:discord.Member,초대자:discord.Member):
 if not await require_admin(inter):return
 if 신규유저.id==초대자.id:return await reply(inter,'자기 자신을 초대할 수 없습니다.')
 await db.execute('INSERT INTO invitations VALUES(?,?,?) ON CONFLICT(guild,invitee) DO UPDATE SET inviter=excluded.inviter',(inter.guild_id,신규유저.id,초대자.id));await db.commit()
 await reply(inter,f'초대자 등록 완료: {신규유저.mention} → {초대자.mention}')
@bot.tree.command(name='내전완료',description='[관리자] 내전 자동 지급 실패 시 수동 처리 (경기 ID 중복 방지)')
async def match_manual(inter:discord.Interaction,경기아이디:str,참가자아이디목록:str,내전유형:str="mobashi"):
 if not await require_admin(inter):return
 try:users=list(dict.fromkeys(int(x.strip()) for x in 참가자아이디목록.split(',') if x.strip()))
 except ValueError:return await reply(inter,'참가자 ID를 쉼표로 구분해 입력하세요.')
 if 내전유형 not in MATCH_REWARDS or len(users)!=MATCH_REWARDS[내전유형][1]:return await reply(inter,'내전 유형 또는 참가자 수를 확인하세요.')
 await inter.response.defer(ephemeral=True)
 n=await reward_match(inter.guild_id,경기아이디,users,내전유형)
 await inter.followup.send(f'경기 보상 처리 완료: {n}명 신규 지급',ephemeral=True)

async def reward_match(guild,match_id,users,match_type="legacy"):
 amount, size = MATCH_REWARDS[match_type] if match_type in MATCH_REWARDS else (0,0)
 users = [int(u) for u in users]
 if not match_id or len(users)!=size or len(set(users))!=size or any(u<=0 for u in users):raise ValueError('고유 경기 ID와 유형에 맞는 중복 없는 참가자가 필요합니다.')
 count=0
 for uid in users:
  result=await change(guild,int(uid),amount,f'내전 완료 보상 · 경기 {match_id}',0,f'match:{guild}:{match_id}:{uid}')
  if result is not None:count+=1
 return count
async def reward_invite(guild,invitee,inviter=None):
 if inviter is None:
  async with db.execute('SELECT inviter FROM invitations WHERE guild=? AND invitee=?',(guild,invitee)) as c:r=await c.fetchone()
  if not r:return None  # 초대자 미등록: 졸업 정상 처리, 초대 보상 없음
  inviter=r[0]
 if invitee==inviter:raise ValueError('자기 자신은 초대자가 될 수 없습니다.')
 # Only award once per invitee, even if inviter is later changed.
 return await change(guild,inviter,300,f'뉴비 3경기 졸업 초대 보상 · 신규 유저 {invitee}',0,f'invite-graduation:{guild}:{invitee}')

# Bilgecoin itself posts the completion announcement, with durable retries.
announcement_lock=asyncio.Lock()
async def queue_match_announcement(guild,match_id,channel_id,users):
 if channel_id<=0:return
 async with announcement_lock:
  await db.execute("""INSERT INTO match_announcements(guild,match_id,channel_id,participant_ids)
    VALUES(?,?,?,?) ON CONFLICT(guild,match_id) DO NOTHING""",
    (guild,match_id,channel_id,json.dumps(users)))
  await db.commit()

async def send_match_announcement(guild,match_id):
 async with announcement_lock:
  async with db.execute('SELECT channel_id,participant_ids,status FROM match_announcements WHERE guild=? AND match_id=?',(guild,match_id)) as cur:
   row=await cur.fetchone()
  if not row or row[2]=='sent':return True
  channel_id,raw,_=row
  try:
   if not bot.is_ready():raise RuntimeError('Discord gateway is not ready')
   ch=bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
   if getattr(ch,'guild',None) is None or ch.guild.id!=guild:raise ValueError('channel does not belong to guild')
   users=json.loads(raw)
   async with db.execute('SELECT delta FROM transactions WHERE event_key=?',(f'match:{guild}:{match_id}:{users[0]}',)) as cur: reward=await cur.fetchone()
   amount=reward[0] if reward else 100
   mentions=' '.join(f'<@{uid}>' for uid in users)
   await ch.send('🏴‍☠️ **빌지코인 | 내전 참가 완료 보상**\n'
                 f'{mentions}\n\n'
                 f'🪙 **내전 참가 완료 보상 {amount:,}P가 지급 완료되었습니다!**\n'
                 '참여해 주셔서 감사합니다! 💰',
                 allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
   await db.execute("UPDATE match_announcements SET status='sent',last_error=NULL WHERE guild=? AND match_id=?",(guild,match_id))
   await db.commit()
   return True
  except Exception as exc:
   logging.exception('빌지코인 내전 완료 채널 알림 실패 match=%s',match_id)
   await db.execute('UPDATE match_announcements SET attempts=attempts+1,last_error=? WHERE guild=? AND match_id=?',(str(exc)[:400],guild,match_id))
   await db.commit()
   return False

@tasks.loop(seconds=60)
async def retry_match_announcements():
 if not bot.is_ready():return
 async with db.execute("SELECT guild,match_id FROM match_announcements WHERE status='pending' ORDER BY created LIMIT 20") as cur:
  rows=await cur.fetchall()
 for guild,match_id in rows:
  await send_match_announcement(guild,match_id)

@retry_match_announcements.before_loop
async def before_announcement_retry():
 await bot.wait_until_ready()

async def api_inviter(req):
 data=await req.json()
 guild=int(data.get('guild_id',0));invitee=int(data.get('invitee_id',0));inviter=int(data.get('inviter_id',0))
 if not guild or guild != GUILD_ID or not invitee or not inviter or invitee==inviter or data.get('inviter_joined_before_invitee') is not True:
  raise web.HTTPBadRequest(text='invalid invitation')
 async with lock:
  await db.execute('INSERT INTO invitations(guild,invitee,inviter) VALUES(?,?,?) ON CONFLICT(guild,invitee) DO NOTHING',(guild,invitee,inviter))
  await db.commit()
 return web.json_response({'ok':True})

async def api_match(req):
 data=await req.json()
 guild=int(data.get('guild_id',GUILD_ID));users=data.get('participant_ids',[])
 if not guild or guild != GUILD_ID or not isinstance(users,list):raise web.HTTPBadRequest(text='invalid guild or participants')
 try:n=await reward_match(guild,str(data['match_id']),users,data.get('match_type','legacy'))
 except (ValueError,KeyError,TypeError) as e:raise web.HTTPBadRequest(text=str(e))
 logging.info('내전 보상 처리 guild=%s match=%s newly_awarded=%s',guild,data['match_id'],n)
 channel_id=int(data.get('channel_id') or 0)
 if channel_id:
  await queue_match_announcement(guild,str(data['match_id']),channel_id,users)
  announced=await send_match_announcement(guild,str(data['match_id']))
 else:announced=False
 return web.json_response({'ok':True,'awarded':n,'already_awarded':len(users)-n,'announcement_sent':announced})
async def api_graduate(req):
 data=await req.json();guild=int(data.get('guild_id',GUILD_ID));invitee=int(data['invitee_id'])
 if not guild or guild != GUILD_ID:raise web.HTTPBadRequest(text='invalid guild')
 # Require the sender to assert completion AND role removal; this endpoint is not a Discord verification oracle.
 if data.get('completed_matches',0)<3 or data.get('newbie_role_removed') is not True:raise web.HTTPBadRequest(text='graduation not confirmed')
 try:result=await reward_invite(guild,invitee,None)
 except ValueError as e:raise web.HTTPBadRequest(text=str(e))
 return web.json_response({'ok':True,'awarded':result is not None})
@web.middleware
async def authenticate(req,handler):
 if not SECRET or not hmac.compare_digest(req.headers.get('X-Integration-Secret',''),SECRET):raise web.HTTPUnauthorized()
 return await handler(req)
async def start_api():
 app=web.Application(middlewares=[authenticate]);app.router.add_post('/events/inviter-registered',api_inviter);app.router.add_post('/events/match-completed',api_match);app.router.add_post('/events/newbie-graduated',api_graduate)
 app.router.add_post("/events/tickets",ticket_api)
 runner=web.AppRunner(app);await runner.setup();site=web.TCPSite(runner,'0.0.0.0',PORT);await site.start()
 logging.info('Integration API listening on %s',PORT)

@bot.event
async def on_ready():
 logging.info('Logged in as %s',bot.user)
 if not retry_match_announcements.is_running():retry_match_announcements.start()
 if GUILD_ID:
  await refresh_shop(GUILD_ID)
 if not economy_tick.is_running():economy_tick.start()
 await publish_panels()
 if not calendar_refresh.is_running():calendar_refresh.start()

async def main():
 if not TOKEN:raise RuntimeError('DISCORD_TOKEN required')
 await setup_db()
 async def setup_hook():
  if GUILD_ID:
   guild=discord.Object(id=GUILD_ID)
   bot.tree.copy_global_to(guild=guild)
   await bot.tree.sync(guild=guild)
  else:await bot.tree.sync()
 bot.setup_hook=setup_hook
 await start_api()
 await bot.start(TOKEN)



# 여운 경제 시스템: 기존 테이블을 유지하고 신규 테이블만 추가.
KST=ZoneInfo('Asia/Seoul')
MATCH_REWARDS={'legacy':(100,10),'mobashi':(1000,10),'low':(1000,10),'high':(2000,10),'single':(300,10),'twenty':(1000,20)}
async def rows(sql,args=()):
 async with db.execute(sql,args) as c:return await c.fetchall()
async def economy_setup():
 await db.executescript('''
 CREATE TABLE IF NOT EXISTS attendance(guild INTEGER,user INTEGER,day TEXT,rank INTEGER,PRIMARY KEY(guild,user,day),UNIQUE(guild,day,rank));
 CREATE TABLE IF NOT EXISTS attendance_awards(guild INTEGER,month TEXT,body TEXT,posted INTEGER DEFAULT 0,PRIMARY KEY(guild,month));
 CREATE TABLE IF NOT EXISTS voice_total(guild INTEGER,user INTEGER,seconds INTEGER DEFAULT 0,remainder INTEGER DEFAULT 0,PRIMARY KEY(guild,user));
 CREATE TABLE IF NOT EXISTS voice_daily(guild INTEGER,user INTEGER,day TEXT,seconds INTEGER,PRIMARY KEY(guild,user,day));
 CREATE TABLE IF NOT EXISTS icons(guild INTEGER,role INTEGER,active INTEGER DEFAULT 1,PRIMARY KEY(guild,role));
 CREATE TABLE IF NOT EXISTS icon_owned(guild INTEGER,user INTEGER,role INTEGER,PRIMARY KEY(guild,user,role));
 ''')
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   if not await rows('SELECT 1 FROM settings WHERE guild=? AND key=?',(GUILD_ID,'economy_v1')):
    await db.execute('UPDATE products SET price=price*10 WHERE guild=?',(GUILD_ID,))
    await db.execute('UPDATE point_features SET points=points*10 WHERE guild=?',(GUILD_ID,))
    for name,price in [('내전취소권',10000),('지인 내전 개최권',30000),('전적 초기화권',50000),('전용방',100000)]:
     await db.execute('UPDATE point_features SET points=? WHERE guild=? AND replace(name," ","") LIKE ?',( -price,GUILD_ID,'%'+name.replace(' ','')+'%'))
    await db.execute('UPDATE point_features SET active=0 WHERE guild=? AND replace(name," ","") LIKE "%닉네임꾸미기%"',(GUILD_ID,))
    await db.execute('UPDATE products SET active=0 WHERE guild=? AND replace(name," ","") LIKE "%닉네임꾸미기%"',(GUILD_ID,))
    await db.execute('INSERT INTO settings VALUES(?,?,?)',(GUILD_ID,'economy_v1','1'))
   await db.commit()
  except Exception:await db.rollback();raise

async def credit_tx(g,u,delta,reason,key):
 old=await balance(g,u); new=old+delta
 if new<0 and delta<0:raise ValueError('포인트가 부족합니다.')
 await db.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor,event_key) VALUES(?,?,?,?,?,0,?)',(g,u,delta,new,reason,key))
 await db.execute('INSERT INTO balances VALUES(?,?,?) ON CONFLICT(guild,user) DO UPDATE SET points=excluded.points',(g,u,new))
 return new

@bot.tree.command(name='출석',description='매일 선착순 출석 체크')
async def attendance(inter:discord.Interaction):
 async with attendance_panel_lock:
  g,u=inter.guild_id,inter.user.id; day=datetime.now(KST).date().isoformat()
  async with lock:
   try:
    await db.execute('BEGIN IMMEDIATE')
    old=await rows('SELECT rank FROM attendance WHERE guild=? AND user=? AND day=?',(g,u,day))
    if old:await db.rollback();return await reply(inter,f'이미 출석했습니다. 오늘 {old[0][0]}등')
    rank=(await rows('SELECT COALESCE(MAX(rank),0)+1 FROM attendance WHERE guild=? AND day=?',(g,day)))[0][0]
    amount={1:3000,2:2000,3:1000}.get(rank,50)
    await db.execute('INSERT INTO attendance VALUES(?,?,?,?)',(g,u,day,rank))
    total=await credit_tx(g,u,amount,'일일 출석',f'attendance:{g}:{u}:{day}:{inter.id}')
    await db.commit()
   except Exception:await db.rollback();raise
  await reply(inter,f'🎉 출석 완료! 오늘 {rank}등 · +{amount:,}P · 잔액 {total:,}P')
  try:
   await attendance_notice(inter,day,rank,amount)
  except Exception:logging.exception('attendance notice failed')
  await post_log(g,u,amount,total,'일일 출석',0)

@bot.tree.command(name='출석초기화',description='[관리자] 오늘 출석 기록 및 지급 포인트 회수')
async def attendance_reset(inter:discord.Interaction):
 if not await require_admin(inter):return
 await inter.response.defer(ephemeral=True)
 g=inter.guild_id; day=datetime.now(KST).date().isoformat(); recovered=[]
 async with attendance_panel_lock:
  async with lock:
   try:
    await db.execute('BEGIN IMMEDIATE')
    entries=await rows('SELECT user,rank FROM attendance WHERE guild=? AND day=?',(g,day))
    for u,rank in entries:
     prefix=f'attendance:{g}:{u}:{day}'
     tx=await rows('SELECT id,delta FROM transactions WHERE guild=? AND user=? AND delta>0 AND (event_key=? OR event_key LIKE ?) ORDER BY id DESC LIMIT 1',(g,u,prefix,prefix+':%'))
     if not tx:raise ValueError(f'출석 지급 기록 누락: {u}. 전체 초기화를 취소했습니다.')
     tid,amount=tx[0]; total=await balance(g,u)-amount
     await db.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor,event_key) VALUES(?,?,?,?,?,?,?)',(g,u,-amount,total,'출석 초기화: '+day,inter.user.id,f'attendance-reset:{tid}'))
     await db.execute('INSERT INTO balances VALUES(?,?,?) ON CONFLICT(guild,user) DO UPDATE SET points=excluded.points',(g,u,total))
     recovered.append((u,amount,total))
    await db.execute('DELETE FROM attendance WHERE guild=? AND day=?',(g,day))
    await db.commit()
   except Exception as exc:
    await db.rollback();logging.exception('attendance reset failed')
    return await reply(inter,f'초기화 실패: {exc}' if isinstance(exc,ValueError) else '초기화 실패: DB 변경을 취소했습니다.')
  if recovered:
   await update_panel('ATTENDANCE_CHANNEL_ID',move=True)
 await reply(inter,f'✅ {day} 출석 초기화 완료: {len(recovered)}명 · 총 {sum(a for _,a,_ in recovered):,}P 회수. 다시 출석할 수 있습니다.')
 for u,amount,total in recovered:
  await post_log(g,u,-amount,total,'출석 초기화: '+day,inter.user.id)

@bot.tree.command(name='출석순위',description='이번 달 출석 순위')
async def attendance_rank(inter:discord.Interaction):
 month=datetime.now(KST).strftime('%Y-%m')
 data=await rows('SELECT user,COUNT(*) n FROM attendance WHERE guild=? AND day LIKE ? GROUP BY user ORDER BY n DESC,user LIMIT 25',(inter.guild_id,month+'%'))
 await reply(inter,rank_text(data))
def rank_text(data):
 last=None; rank=0; lines=[]
 for i,(u,n) in enumerate(data,1):
  if n!=last:rank=i;last=n
  lines.append(f'{rank}위 · <@{u}> · {n}일')
 return '\n'.join(lines)[:3900] or '출석 기록 없음'
@bot.tree.command(name='출석현황',description='나의 월간 출석 일수')
async def attendance_status(inter:discord.Interaction):
 n=(await rows('SELECT COUNT(*) FROM attendance WHERE guild=? AND user=? AND day LIKE ?',(inter.guild_id,inter.user.id,datetime.now(KST).strftime('%Y-%m')+'%')))[0][0]
 await inter.response.send_message(embed=await attendance_calendar(inter.guild_id,inter.user.id),ephemeral=True)

async def monthly(g,now):
 if now.day<10:return
 month=(now.replace(day=1)-timedelta(days=1)).strftime('%Y-%m')
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   saved=await rows('SELECT body,posted FROM attendance_awards WHERE guild=? AND month=?',(g.id,month))
   if not saved:
    data=await rows('SELECT user,COUNT(*) n FROM attendance WHERE guild=? AND day LIKE ? GROUP BY user ORDER BY n DESC,user',(g.id,month+'%'))
    data=[(u,n) for u,n in data if g.get_member(u) is not None]
    for u,n in data:
     if n!=data[0][1]:break
     await credit_tx(g.id,u,5000,'월간 공동 출석왕',f'attendance-king:{g.id}:{month}:{u}')
    body='공동 1위 전원 5,000P 지급\n'+rank_text(data[:25]) if data else '출석 기록 없음'
    await db.execute('INSERT INTO attendance_awards VALUES(?,?,?,0)',(g.id,month,body));saved=[(body,0)]
   await db.commit()
  except Exception:await db.rollback();raise
 if saved[0][1]:return
 cid=int(os.getenv('ATTENDANCE_RESULT_CHANNEL_ID','0') or 0);ch=g.get_channel(cid)
 if ch:
  await ch.send(embed=discord.Embed(title=f'🏆 {month} 출석왕',description=saved[0][0],color=discord.Color.gold()),allowed_mentions=discord.AllowedMentions.none())
  async with lock:
   await db.execute('UPDATE attendance_awards SET posted=1 WHERE guild=? AND month=?',(g.id,month));await db.commit()

voice_clock={}
async def voice_checkpoint(g):
 stamp=time.monotonic(); now=datetime.now(KST); day=now.date().isoformat()
 eligible=set()
 for ch in g.voice_channels:
  if ch==g.afk_channel:continue
  members=[m for m in ch.members if not m.bot and m.voice and not m.voice.self_deaf and not m.voice.deaf]
  if len(members)>=2:eligible.update(m.id for m in members)
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   for (gid,u),start in list(voice_clock.items()):
    if gid!=g.id:continue
    sec=max(0,min(90,int(stamp-start)))
    if sec:
     old=await rows('SELECT remainder FROM voice_total WHERE guild=? AND user=?',(gid,u)); rem=(old[0][0] if old else 0)+sec; amount=(rem//360)*5
     await db.execute('INSERT INTO voice_total VALUES(?,?,?,?) ON CONFLICT(guild,user) DO UPDATE SET seconds=seconds+excluded.seconds,remainder=excluded.remainder',(gid,u,sec,rem%360))
     await db.execute('INSERT INTO voice_daily VALUES(?,?,?,?) ON CONFLICT(guild,user,day) DO UPDATE SET seconds=seconds+excluded.seconds',(gid,u,day,sec))
     if amount:await credit_tx(gid,u,amount,'음성 활동 보상',None)
   await db.commit()
  except Exception:await db.rollback();raise
  for k in list(voice_clock):
   if k[0]==g.id:del voice_clock[k]
  voice_clock.update({(g.id,u):stamp for u in eligible})
@bot.event
async def on_voice_state_update(member,before,after):
 if db is not None:await voice_checkpoint(member.guild)
@tasks.loop(seconds=30)
async def economy_tick():
 for g in bot.guilds:
  try:
   await voice_checkpoint(g);await monthly(g,datetime.now(KST))
  except Exception:logging.exception('economy tick failed')
@bot.tree.command(name='음성활동',description='나의 음성 활동 시간')
async def voice_status(inter:discord.Interaction):
 r=await rows('SELECT seconds FROM voice_total WHERE guild=? AND user=?',(inter.guild_id,inter.user.id));s=r[0][0] if r else 0
 await reply(inter,f'누적 음성 활동 {s//3600}시간 {s%3600//60}분 · 시간당 50P')

def safe_icon(g,role):
 return role and not role.managed and not role.is_default() and role<g.me.top_role and role.permissions.value==0 and bool(role.icon)
@bot.tree.command(name='꾸미기등록',description='[관리자] 역할 아이콘 등록')
async def icon_register(inter:discord.Interaction,역할:discord.Role):
 if not await require_admin(inter):return
 if not safe_icon(inter.guild,역할):return await reply(inter,'권한 없는 아이콘 역할만 등록 가능합니다. 봇 역할 순서도 확인하세요.')
 async with lock:
  await db.execute('INSERT INTO icons VALUES(?,?,1) ON CONFLICT(guild,role) DO UPDATE SET active=1',(inter.guild_id,역할.id));await db.commit()
 await reply(inter,'아이콘 등록 완료')
 await update_panel('ICON_SHOP_CHANNEL_ID')
@bot.tree.command(name='꾸미기삭제',description='[관리자] 아이콘 판매 중지')
async def icon_remove(inter:discord.Interaction,역할:discord.Role):
 if not await require_admin(inter):return
 async with lock:
  await db.execute('UPDATE icons SET active=0 WHERE guild=? AND role=?',(inter.guild_id,역할.id));await db.commit()
 await reply(inter,'판매 중지 완료 · 기존 소장 유지')
 await update_panel('ICON_SHOP_CHANNEL_ID')
@bot.tree.command(name='꾸미기상점',description='영구 소장 아이콘 목록')
async def icon_shop(inter:discord.Interaction):
 data=await rows('SELECT role FROM icons WHERE guild=? AND active=1',(inter.guild_id,))
 await reply(inter,('모든 아이콘 50,000P · /꾸미기구매\n'+'\n'.join(f'<@&{r}>' for r, in data))[:1900])
@bot.tree.command(name='꾸미기구매',description='아이콘 영구 소장권 구매')
async def icon_buy(inter:discord.Interaction,역할:discord.Role):
 g,u,r=inter.guild_id,inter.user.id,역할.id
 if not safe_icon(inter.guild,역할):return await reply(inter,'구매할 수 없는 역할입니다.')
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE')
   if not await rows('SELECT 1 FROM icons WHERE guild=? AND role=? AND active=1',(g,r)):raise ValueError('판매 중인 아이콘이 아닙니다.')
   if await rows('SELECT 1 FROM icon_owned WHERE guild=? AND user=? AND role=?',(g,u,r)):raise ValueError('이미 소장 중입니다.')
   total=await credit_tx(g,u,-50000,f'아이콘 구매: {역할.name}',None)
   await db.execute('INSERT INTO icon_owned VALUES(?,?,?)',(g,u,r));await db.commit()
  except ValueError as e:await db.rollback();return await reply(inter,str(e))
  except Exception:await db.rollback();raise
 await reply(inter,f'영구 소장 완료 · 잔액 {total:,}P');await post_log(g,u,-50000,total,f'아이콘 구매: {역할.name}',0)
@bot.tree.command(name='꾸미기장착',description='소장 아이콘 장착')
async def icon_equip(inter:discord.Interaction,역할:discord.Role):
 if not safe_icon(inter.guild,역할) or not await rows('SELECT 1 FROM icon_owned WHERE guild=? AND user=? AND role=?',(inter.guild_id,inter.user.id,역할.id)):return await reply(inter,'소장 중인 안전한 아이콘 역할만 장착할 수 있습니다.')
 await inter.response.defer(ephemeral=True)
 async with icon_lock:
  ids={r for r, in await rows('SELECT role FROM icons WHERE guild=?',(inter.guild_id,))}
  member=await inter.guild.fetch_member(inter.user.id)
  await member.edit(roles=[r for r in member.roles if not r.is_default() and r.id not in ids]+[역할],reason='빌지코인 아이콘 장착')
 await reply(inter,'장착 완료')
icon_lock=asyncio.Lock()
@bot.tree.command(name='꾸미기해제',description='장착한 아이콘 해제')
async def icon_unequip(inter:discord.Interaction):
 await inter.response.defer(ephemeral=True)
 async with icon_lock:
  ids={r for r, in await rows('SELECT role FROM icons WHERE guild=?',(inter.guild_id,))}
  member=await inter.guild.fetch_member(inter.user.id)
  roles=[r for r in member.roles if r.id in ids]
  if roles:await member.remove_roles(*roles,reason='빌지코인 아이콘 해제')
 await reply(inter,'해제 완료')
@bot.tree.command(name='인벤토리',description='보유 아이템 및 구매·사용 기록')
async def unified_inventory(inter:discord.Interaction):
 g,u=inter.guild_id,inter.user.id
 items=await rows('SELECT p.name,sum(i.qty) FROM inventory i JOIN products p ON p.id=i.product WHERE i.guild=? AND i.user=? AND i.qty>0 GROUP BY p.name ORDER BY max(p.id) DESC',(g,u))
 icons=await rows('SELECT role FROM icon_owned WHERE guild=? AND user=?',(g,u))
 requests=await rows('SELECT f.name,r.status,r.reviewed FROM feature_requests r JOIN point_features f ON f.id=r.feature WHERE r.guild=? AND r.user=? ORDER BY r.id DESC LIMIT 15',(g,u))
 em=discord.Embed(title='🎒 통합 인벤토리',color=discord.Color.gold())
 em.add_field(name='보유 상품',value=('\n'.join(f'{n} ×{q}' for n,q in items) or '없음')[:1024],inline=False)
 em.add_field(name='소장 아이콘',value=('\n'.join(f'<@&{r}>' for r, in icons) or '없음')[:1024],inline=False)
 em.add_field(name='기능 신청 및 처리 내역',value=('\n'.join(f'{n} · {s} · {t or "대기"}' for n,s,t in requests) or '없음')[:1024],inline=False)
 await inter.response.send_message(embed=em,ephemeral=True)
@bot.tree.command(name='빌지코인순위',description='포인트 보유량 순위')
async def coin_rank(inter:discord.Interaction):
 data=await rows('SELECT user,points FROM balances WHERE guild=? ORDER BY points DESC LIMIT 20',(inter.guild_id,))
 await reply(inter,'\n'.join(f'{i}위 · <@{u}> · {p:,}P' for i,(u,p) in enumerate(data,1)) or '기록 없음')

# 채널 구성만 변경. 기존 명령어와 보상 로직은 그대로 사용합니다.
async def usage_guide(inter:discord.Interaction):
 await reply(inter,'출석: 선착순 3,000 / 2,000 / 1,000P, 이후 50P\n월간 공동 출석왕: 각 5,000P\n음성 활동: 시간당 50P, 일일 한도 없음\n내전: 일반 1,000P, 단판 300P (지급 조건 충족 시)\n역할 아이콘: 영구 소장 50,000P\n포인트상품 신청: /포인트상품요청')

async def attendance_calendar(g,u=None):
 now=datetime.now(KST); month=now.strftime('%Y-%m')
 if u is None:
  data=await rows('SELECT DISTINCT day FROM attendance WHERE guild=? AND day LIKE ?',(g,month+'%'))
 else:
  data=await rows('SELECT day FROM attendance WHERE guild=? AND user=? AND day LIKE ?',(g,u,month+'%'))
 checked={int(d[-2:]) for d, in data}
 lines=['월  화  수  목  금  토  일']
 for week in calendar.Calendar().monthdayscalendar(now.year,now.month):
  lines.append(' '.join('  ' if not d else f'{d:02d}' for d in week))
  lines.append(' '.join('  ' if not d else ' ✓' if d in checked else ' ·' for d in week))
 em=discord.Embed(title=f'📅 {now.year}년 {now.month}월 출석 달력',description='```\n'+'\n'.join(lines)+'\n```\n✓ 출석 기록 있음 · 한국시간 기준',color=discord.Color.gold())
 em.add_field(name='출석 보상',value='1등 3,000P · 2등 2,000P · 3등 1,000P\n4등부터 50P · 매일 자정 초기화',inline=False)
 em.add_field(name='월간 출석왕',value='공동 1위 각각 5,000P · 다음 달 10일 발표',inline=False)
 em.set_footer(text=f'이번 달 {len(checked)}일 '+('출석' if u else '출석 기록 있음'))
 return em

attendance_panel_lock=asyncio.Lock()
async def attendance_notice(inter,day,rank,amount):
 ch=bot.get_channel(int(os.getenv('ATTENDANCE_CHANNEL_ID','0') or 0))
 if not ch or ch.guild.id!=inter.guild_id:return
 em=discord.Embed(title='✅ 출석 완료',description=f'{inter.user.display_name}님이 출석했습니다!',color=discord.Color.green())
 em.set_thumbnail(url=inter.user.display_avatar.url)
 em.add_field(name='오늘의 순서',value=f'{rank}등');em.add_field(name='획득 포인트',value=f'+{amount:,}P');em.set_footer(text=day+' · KST')
 await ch.send(embed=em,allowed_mentions=discord.AllowedMentions.none())
 await update_panel('ATTENDANCE_CHANNEL_ID',move=True)

async def listed_icons(guild):
 data=await rows('SELECT role FROM icons WHERE guild=? AND active=1 ORDER BY rowid',(guild.id,))
 return [role for rid, in data if (role:=guild.get_role(rid)) and safe_icon(guild,role)]

async def icon_select(inter):
 roles=await listed_icons(inter.guild)
 if not roles:return await reply(inter,'판매 중인 역할이 없습니다.')
 view=discord.ui.View(timeout=120)
 for start in range(0,min(len(roles),125),25):
  select=discord.ui.Select(placeholder=f'구매할 역할 선택 ({start+1}~{min(start+25,len(roles))})',options=[discord.SelectOption(label=f'#{i} {r.name}'[:100],value=str(r.id),description='영구 소장 · 50,000P') for i,r in enumerate(roles[start:start+25],start+1)])
  async def chosen(i,sel=select):
   role=i.guild.get_role(int(sel.values[0]))
   if not role:return await reply(i,'삭제된 역할입니다.')
   await icon_buy.callback(i,role)
  select.callback=chosen;view.add_item(select)
 await inter.response.send_message('구매할 역할을 선택하면 50,000P가 차감됩니다. 125개 초과 상품은 /꾸미기구매로 구매하세요.',view=view,ephemeral=True)

class FeatureRequestModal(discord.ui.Modal, title='포인트상품 이용 신청'):
 note=discord.ui.TextInput(label='요청 내용',placeholder='관리진에게 전달할 내용 (선택)',required=False,max_length=500,style=discord.TextStyle.paragraph)
 def __init__(self,feature_id):
  super().__init__(timeout=300)
  self.feature_id=feature_id
 async def on_submit(self,inter):
  await feature_request.callback(inter,self.feature_id,str(self.note.value or ''))

async def feature_select(inter):
 data=await rows('SELECT id,name,points FROM point_features WHERE guild=? AND active=1 ORDER BY id',(inter.guild_id,))
 if not data:return await reply(inter,'등록된 포인트상품이 없습니다.')
 view=discord.ui.View(timeout=180)
 for start in range(0,min(len(data),125),25):
  select=discord.ui.Select(placeholder=f'이용할 상품 선택 ({start+1}~{min(start+25,len(data))})',options=[discord.SelectOption(label=f'#{fid} {name}'[:100],value=str(fid),description=f'{pts:+,}P') for fid,name,pts in data[start:start+25]])
  async def chosen(i,sel=select):
   await i.response.send_modal(FeatureRequestModal(int(sel.values[0])))
  select.callback=chosen;view.add_item(select)
 await inter.response.send_message('이용할 상품을 선택하고 요청 내용을 제출하세요. 관리자 승인 후 정산됩니다.'+(' 125개 초과 상품은 /포인트상품요청으로 신청하세요.' if len(data)>125 else ''),view=view,ephemeral=True)

# 포인트 상점 관리진 버튼: 기존 승인/거절 명령어를 그대로 호출합니다.
def feature_panel_admin(inter):
 return isinstance(inter.user,discord.Member) and any(r.name=='관리자' for r in inter.user.roles)

async def feature_panel_guard(inter):
 if feature_panel_admin(inter):return True
 await reply(inter,'⛔ 관리자 역할을 가진 유저만 사용할 수 있습니다.');return False

class FeatureRejectModal(discord.ui.Modal,title='포인트상품 신청 거절'):
 reason=discord.ui.TextInput(label='거절 사유',required=True,max_length=200,style=discord.TextStyle.paragraph)
 def __init__(self,rid):
  super().__init__(timeout=300);self.rid=rid
 async def on_submit(self,inter):
  if not await feature_panel_guard(inter):return
  await feature_reject_impl(inter,self.rid,str(self.reason.value))

async def feature_admin_detail(inter,rid):
 if not await feature_panel_guard(inter):return
 data=await rows('SELECT r.user,f.name,f.points,r.note FROM feature_requests r JOIN point_features f ON f.id=r.feature WHERE r.guild=? AND r.id=? AND r.status="pending"',(inter.guild_id,rid))
 if not data:return await reply(inter,'이미 처리되었거나 존재하지 않는 요청입니다.')
 uid,name,pts,note=data[0]
 em=discord.Embed(title=f'포인트상품 신청 #{rid}',color=discord.Color.gold())
 em.add_field(name='신청자',value=f'<@{uid}>');em.add_field(name='상품',value=name[:1024]);em.add_field(name='정산 포인트',value=f'{pts:+,}P')
 em.add_field(name='현재 잔액',value=f'{await balance(inter.guild_id,uid):,}P');em.add_field(name='요청 내용',value=(note or '없음')[:1024],inline=False)
 view=discord.ui.View(timeout=180)
 approve=discord.ui.Button(label='승인',style=discord.ButtonStyle.success)
 reject=discord.ui.Button(label='거절',style=discord.ButtonStyle.danger)
 async def approve_click(i):
  if not await feature_panel_guard(i):return
  await feature_approve_impl(i,rid)
 async def reject_click(i):
  if not await feature_panel_guard(i):return
  await i.response.send_modal(FeatureRejectModal(rid))
 approve.callback=approve_click;reject.callback=reject_click
 view.add_item(approve);view.add_item(reject)
 await inter.response.send_message(embed=em,view=view,ephemeral=True,allowed_mentions=discord.AllowedMentions.none())

async def feature_admin_panel(inter):
 if not await feature_panel_guard(inter):return
 data=await rows('SELECT r.id,r.user,f.name,f.points FROM feature_requests r JOIN point_features f ON f.id=r.feature WHERE r.guild=? AND r.status="pending" ORDER BY r.id LIMIT 126',(inter.guild_id,))
 if not data:return await reply(inter,'대기 중인 포인트상품 신청이 없습니다.')
 view=discord.ui.View(timeout=180)
 for start in range(0,min(len(data),125),25):
  options=[]
  for rid,uid,name,pts in data[start:min(start+25,125)]:
   member=inter.guild.get_member(uid)
   options.append(discord.SelectOption(label=f'#{rid} {name}'[:100],value=str(rid),description=f'{member.display_name if member else uid} · {pts:+,}P'[:100]))
  select=discord.ui.Select(placeholder=f'신청 선택 ({start+1}~{start+len(options)})',options=options)
  async def chosen(i,sel=select):
   await feature_admin_detail(i,int(sel.values[0]))
  select.callback=chosen;view.add_item(select)
 await inter.response.send_message('처리할 신청을 선택하세요.'+(' 최초 125건 표시 · 처리 후 다시 열어 주세요.' if len(data)>125 else ''),view=view,ephemeral=True)

PANELS={
 'GUIDE_CHANNEL_ID':('빌지코인 이용안내','출석·음성 활동·내전 보상으로 포인트를 모으고 상점에서 사용하세요.',[]),
 'ATTENDANCE_CHANNEL_ID':('출석 체크','매일 자정 · 3,000 / 2,000 / 1,000P · 일반 50P',[('출석 체크',attendance),('월간 순위',attendance_rank),('내 출석',attendance_status)]),
 'FEATURE_SHOP_CHANNEL_ID':('포인트 상점','상품 목록 조회 및 이용 신청',[('상품 목록',point_features),('포인트 이용',feature_select),('관리진 승인',feature_admin_panel)]),
 'ICON_SHOP_CHANNEL_ID':('역할 상점','영구 소장 50,000P · /꾸미기구매 · /꾸미기장착',[('구매',icon_select)]),
 'INVENTORY_CHANNEL_ID':('내 인벤토리','소장 아이템과 기능 신청 내역',[('내 인벤토리',unified_inventory),('아이콘 해제',icon_unequip)]),
 'BALANCE_CHANNEL_ID':('포인트 잔액·내역 조회','잔액과 거래 내역 및 음성 활동 조회 · 시간당 50P',[('잔액 조회',points),('거래 내역',history),('내 음성 활동',voice_status)]),
 'RANK_CHANNEL_ID':('포인트 순위','포인트 및 출석 순위',[('포인트 순위',coin_rank),('출석 순위',attendance_rank)])}
# 기존 음성 패널 버튼도 재시작 후 작동하도록 등록하되 새 패널은 게시하지 않습니다.
LEGACY_VOICE_PANEL=('음성 활동','시간당 50P · 일일 한도 없음',[('내 활동',voice_status)])
def panel_view(key):
 view=discord.ui.View(timeout=None)
 for i,(label,command) in enumerate((LEGACY_VOICE_PANEL if key=='VOICE_CHANNEL_ID' else PANELS[key])[2]):
  if key=='EVENT_TICKET_CHANNEL_ID':i={'응모권 확인':0,'이용 안내':2,'전체 지급 내역':3}[label]
  button=discord.ui.Button(label=label,custom_id=f'bc:{key}:{i}',style=discord.ButtonStyle.success if key=='FEATURE_SHOP_CHANNEL_ID' and label=='관리진 승인' else discord.ButtonStyle.primary)
  async def callback(inter,cmd=command):
   await (cmd.callback if isinstance(cmd,app_commands.Command) else cmd)(inter)
  button.callback=callback;view.add_item(button)
 return view
panels_registered=False
async def update_panel(key,move=False):
 title,desc,_=PANELS[key]
 cid=int(os.getenv(key,'0') or 0);ch=bot.get_channel(cid)
 if not ch or ch.guild.id!=GUILD_ID:return
 try:
  view=panel_view(key) if PANELS[key][2] else None
  em=discord.Embed(title=title,description=desc,color=discord.Color.gold())
  if key=='GUIDE_CHANNEL_ID':
   em.description='**포인트 획득 방법**\n• 출석: 1등 3,000P / 2등 2,000P / 3등 1,000P / 이후 50P\n• 월간 공동 출석왕: 각각 5,000P (다음 달 10일)\n• 음성 활동: 시간당 50P, 일일 한도 없음. 봇·AFK·헤드셋 음소거 제외, 조건 충족 인원 2명 이상.\n• 모바시·저티어·고티어·20인 정상 종료: 1,000P\n• 단판: 팀 입력 후 종료 시 300P\n\n**포인트 사용 방법**\n• 포인트 상점에서 상품 확인 후 /포인트상품요청, 관리자 승인 후 정산\n• 역할 상점: 영구 소장 50,000P, 중복 구매 불가\n• /꾸미기장착 및 /꾸미기해제: 무료, 한 번에 하나 장착\n• 내 인벤토리와 잔액·내역 채널에서 개인 기록 확인'
  elif key=='ATTENDANCE_CHANNEL_ID':em=await attendance_calendar(GUILD_ID)
  elif key=='FEATURE_SHOP_CHANNEL_ID':
   em.description='**상품 목록** · 이용 가능한 포인트상품과 가격을 확인하세요.\n**포인트 이용** · 상품을 선택하고 관리진에게 이용을 신청하세요.\n**관리진 승인** · 관리자 전용 신청 승인 및 거절\n관리자 승인 후 정산됩니다.'
  elif key=='ICON_SHOP_CHANNEL_ID':
   roles=await listed_icons(ch.guild)
   lines=[f'**#{i}** {r.mention} — 구매: **50,000P**' for i,r in enumerate(roles,1)]
   em.description='영구 소장 · 구매 후 /꾸미기장착으로 장착\n━━━━━━━━━━━━\n'+('\n'.join(lines)[:3800] or '등록된 역할이 없습니다.')
   if len('\n'.join(lines))>3800:em.set_footer(text='전체 목록은 /꾸미기상점에서 확인')
  mid=await setting(GUILD_ID,'panel:'+key);old=None
  if mid:
   try:old=await ch.fetch_message(int(mid))
   except discord.NotFound:pass
  if old and not move:
   await old.edit(embed=em,view=view);return
  msg=await ch.send(embed=em,view=view,allowed_mentions=discord.AllowedMentions.none());await set_setting(GUILD_ID,'panel:'+key,msg.id)
  if old and old.author.id==bot.user.id:await old.delete()
 except Exception:logging.exception('panel publish failed %s',key)

async def publish_panels():
 global panels_registered
 if not panels_registered:
  bot.add_view(panel_view('VOICE_CHANNEL_ID'))
  for key in PANELS:
   if PANELS[key][2]:bot.add_view(panel_view(key))
  panels_registered=True
 for key in PANELS:await update_panel(key)

@tasks.loop(minutes=1)
async def calendar_refresh():
 async with attendance_panel_lock:await update_panel('ATTENDANCE_CHANNEL_ID')


TICKET_NAME='저티어 내전 신청권'
PRIZES='🥇 배민 상품권 30,000원\n🥈 배민 상품권 20,000원\n🥉 서사급 롤 스킨\n4등 카페 상품권\n5등 카페 상품권'
async def ticket_setup():
 await db.executescript("""CREATE TABLE IF NOT EXISTS ticket_ops(id TEXT PRIMARY KEY,guild INTEGER,user INTEGER,product INTEGER,state TEXT);
 CREATE TABLE IF NOT EXISTS event_entries(guild INTEGER,match TEXT,user INTEGER,day TEXT,state TEXT,PRIMARY KEY(guild,match,user));
 CREATE TABLE IF NOT EXISTS cancelled_events(guild INTEGER,match TEXT,PRIMARY KEY(guild,match));""")
 await db.commit()
async def ticket_product(g):
 r=await rows('SELECT id FROM products WHERE guild=? AND name=? ORDER BY id LIMIT 1',(g,TICKET_NAME))
 if r:return r[0][0]
 cur=await db.execute('INSERT INTO products(guild,name,price,description,stock) VALUES(?,?,?,?,?)',(g,TICKET_NAME,1500,'저티어 참가 시 1장 사용',-1));return cur.lastrowid
async def ticket_qty(g,u,p):
 r=await rows('SELECT qty FROM inventory WHERE guild=? AND user=? AND product=?',(g,u,p));return r[0][0] if r else 0
async def ticket_buy(inter):
 if inter.guild_id!=GUILD_ID:return await reply(inter,'서버 제한')
 await inter.response.defer(ephemeral=True)
 g,u=inter.guild_id,inter.user.id
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE');p=await ticket_product(g);old=await balance(g,u)
   if old<1500:raise ValueError('포인트가 부족합니다.')
   await db.execute('UPDATE balances SET points=points-1500 WHERE guild=? AND user=?',(g,u))
   await db.execute('INSERT INTO inventory VALUES(?,?,?,1) ON CONFLICT(guild,user,product) DO UPDATE SET qty=qty+1',(g,u,p))
   await db.execute('INSERT INTO purchases(guild,user,product,name,price) VALUES(?,?,?,?,1500)',(g,u,p,TICKET_NAME))
   await db.execute('INSERT INTO transactions(guild,user,delta,balance,reason,actor,event_key) VALUES(?,?,?,?,?,?,?)',(g,u,-1500,old-1500,TICKET_NAME,u,'ticket-buy:'+str(inter.id)))
   q=await ticket_qty(g,u,p);await db.commit()
  except Exception as e:
   await db.rollback();return await reply(inter,str(e))
 await post_log(g,u,-1500,old-1500,TICKET_NAME,u);await reply(inter,f'신청권 1장 구매 완료 (현재 {q}장)')
async def ticket_api(req):
 d=await req.json();g=int(d['guild_id']);u=int(d.get('user_id',0));k=str(d['key']);op=d['op']
 if g!=GUILD_ID or g!=1492112051806666752:raise web.HTTPForbidden()
 async with lock:
  try:
   await db.execute('BEGIN IMMEDIATE');result={'ok':True}
   if op=='check':
    r=await rows('SELECT id FROM products WHERE guild=? AND name=? ORDER BY id LIMIT 1',(g,TICKET_NAME))
    qty=await ticket_qty(g,u,r[0][0]) if r else 0
    if qty<1:raise ValueError('저티어 내전 신청권이 부족합니다.')
    result['qty']=qty
   elif op in ('use','refund'):
    p=await ticket_product(g);r=await rows('SELECT state,product FROM ticket_ops WHERE id=? AND guild=? AND user=?',(k,g,u))
    if r:p=r[0][1]
    if op=='use' and not r:
     if await ticket_qty(g,u,p)<1:raise ValueError('저티어 내전 신청권이 부족합니다.')
     await db.execute('UPDATE inventory SET qty=qty-1 WHERE guild=? AND user=? AND product=?',(g,u,p));await db.execute('INSERT INTO ticket_ops VALUES(?,?,?,?,?)',(k,g,u,p,'used'))
    elif op=='use' and r[0][0]!='used':raise ValueError('취소된 신청입니다.')
    elif op=='refund':
     if r and r[0][0]=='used':
      await db.execute('INSERT INTO inventory VALUES(?,?,?,1) ON CONFLICT(guild,user,product) DO UPDATE SET qty=qty+1',(g,u,p));await db.execute("UPDATE ticket_ops SET state='refunded' WHERE id=?",(k,))
     elif not r:await db.execute('INSERT INTO ticket_ops VALUES(?,?,?,?,?)',(k,g,u,p,'refunded'))
    result['qty']=await ticket_qty(g,u,p)
   else:raise ValueError('unknown operation')
   await db.commit()
  except ValueError as e:await db.rollback();return web.json_response({'ok':False,'error':str(e)})
  except Exception:await db.rollback();raise
 return web.json_response(result)
async def event_count(inter):
 g,u=inter.guild_id,inter.user.id;day=datetime.now(KST).date().isoformat()
 r=await rows("SELECT COUNT(*),COALESCE(SUM(day=?),0) FROM event_entries WHERE guild=? AND user=? AND state='earned'",(day,g,u))
 await reply(inter,f'💌 전체 응모권 {r[0][0]}장\n오늘 {r[0][1]}/3장\n보유 수량만큼 자동 응모')
def event_history_allowed(inter):
 return inter.guild_id==GUILD_ID and isinstance(inter.user,discord.Member) and (inter.user.id==inter.guild.owner_id or any(r.name=='관리자' for r in inter.user.roles))

class EventHistoryPages(discord.ui.View):
 def __init__(self, owner, guild, data):
  super().__init__(timeout=900)
  self.owner=owner; self.guild=guild; self.data=data; self.page=0
  self.pages=max(1,(len(data)+19)//20)
  self.sync_buttons()
 def sync_buttons(self):
  self.previous.disabled=self.page==0
  self.next_page.disabled=self.page>=self.pages-1
 def embed(self):
  data=self.data
  em=discord.Embed(title='💌 전체 응모권 지급 내역',description=f'누적 지급 인원: **{len(data)}명**\n누적 지급: **{sum(r[1] for r in data)}장**\n오늘 지급: **{sum(r[2] for r in data)}장** (KST)',color=discord.Color.gold())
  start=self.page*20
  lines=[]
  for i,(u,n,t) in enumerate(data[start:start+20],start+1):
   member=self.guild.get_member(int(u))
   name=discord.utils.escape_mentions(discord.utils.escape_markdown(member.display_name if member else f'유저 {u}'))
   lines.append(f'{i:02d}. {name} · {n}장 (오늘 {t}장)')
  for offset in range(0,len(lines),5):
   em.add_field(name=f'지급 명단 {start+offset+1}~{start+min(offset+5,len(lines))}',value='\n'.join(lines[offset:offset+5]),inline=False)
  if not lines:em.add_field(name='지급 명단',value='지급 내역 없음',inline=False)
  em.set_footer(text=f'{self.page+1}/{self.pages} 페이지 · 전체 {len(data)}명 · CSV 전체 내역 첨부')
  return em
 async def interaction_check(self,inter):
  if inter.user.id!=self.owner or not event_history_allowed(inter):
   await reply(inter,'관리자 전용 버튼입니다.');return False
  return True
 @discord.ui.button(label='이전',style=discord.ButtonStyle.secondary)
 async def previous(self,inter,button):
  self.page=max(0,self.page-1);self.sync_buttons()
  await inter.response.edit_message(embed=self.embed(),view=self,allowed_mentions=discord.AllowedMentions.none())
 @discord.ui.button(label='다음',style=discord.ButtonStyle.secondary)
 async def next_page(self,inter,button):
  self.page=min(self.pages-1,self.page+1);self.sync_buttons()
  await inter.response.edit_message(embed=self.embed(),view=self,allowed_mentions=discord.AllowedMentions.none())

async def event_admin_history(inter):
 if not event_history_allowed(inter):
  return await reply(inter,'관리자 전용 버튼입니다.')
 await inter.response.defer(ephemeral=True)
 day=datetime.now(KST).date().isoformat()
 async with lock:
  data=await rows("SELECT user,COUNT(*),SUM(day=?) FROM event_entries WHERE guild=? AND state='earned' GROUP BY user ORDER BY COUNT(*) DESC,user",(day,inter.guild_id))
  details=await rows("SELECT user,day,match FROM event_entries WHERE guild=? AND state='earned' ORDER BY day,match,user",(inter.guild_id,))
 view=EventHistoryPages(inter.user.id,inter.guild,data)
 files=[]
 for name,header,records in [('event_totals.csv',['유저 ID','닉네임','누적 지급','오늘 지급'],[(str(u),inter.guild.get_member(u).display_name if inter.guild.get_member(u) else str(u),n,t) for u,n,t in data]),('event_history.csv',['유저 ID','지급일(KST)','경기 ID'],[(str(u),d,k) for u,d,k in details])]:
  buf=io.StringIO();writer=csv.writer(buf);writer.writerow(header)
  for record in records:writer.writerow(["'"+v if isinstance(v,str) and v.startswith(('=','+','-','@','\t','\r')) else v for v in record])
  files.append(discord.File(io.BytesIO(buf.getvalue().encode('utf-8-sig')),filename=name))
 await inter.followup.send(embed=view.embed(),view=view,files=files,ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
async def event_prizes(inter):await reply(inter,PRIZES)
async def event_guide(inter):await reply(inter,'이벤트 내전 종료 · 기존 응모권 및 지급 내역은 계속 조회할 수 있습니다.')
os.environ.setdefault('EVENT_TICKET_CHANNEL_ID','1577707482447478954')
PANELS['EVENT_TICKET_CHANNEL_ID']=('💌 여 운 EVENT',PRIZES+'\n\n이벤트 내전 종료 · 기존 응모권 조회 가능',[('응모권 확인',event_count),('이용 안내',event_guide),('전체 지급 내역',event_admin_history)])
PANELS['FEATURE_SHOP_CHANNEL_ID'][2].append(('저티어 신청권 구매 · 1,500P',ticket_buy))

if __name__=='__main__':asyncio.run(main())
