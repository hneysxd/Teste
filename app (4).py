"""Unigram Clássico: grupo de publicações → canal, com separador transparente.
Substitui apenas app.py no projeto anterior. Sem cadastro, prévia ou feed próprio.
"""
import base64
import hmac
import logging
import os
import re
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

load_dotenv()
logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log=logging.getLogger("unigram-classico")
VERSION="3.3"


# Static WebP lossless 512x512, RGBA entirely transparent.
STICKER_WEBP=base64.b64decode("UklGRiwAAABXRUJQVlA4TB8AAAAv/8F/EAcQEREQCCT7e89QRP8z/vOf//znP//5z/8BAA==")
ALBUM_DELAY=2.5
OLD_MENU={"📷 Publicar","👤 Meu perfil","📰 Feed","🔎 Buscar personagem",
          "📌 Minhas publicações","🔔 Notificações","❔ Ajuda","⚙️ Administração"}
COMMANDS=[{"command":"start","description":"Como publicar"},
          {"command":"ajuda","description":"Instruções"},
          {"command":"id","description":"Seu ID do Telegram"},
          {"command":"chatid","description":"ID do grupo de publicações"},
          {"command":"sticker","description":"Trocar separador (ADM)"},
          {"command":"status","description":"Ver origem e destino (ADM)"}]

def custom_emoji_count(message):
    """Registra somente a quantidade de entidades, nunca o texto da postagem."""
    def count(value):
        if isinstance(value,dict):
            own=int(value.get("type")=="custom_emoji" or (value.get("type") is None and "custom_emoji_id" in value))
            return own+sum(count(v) for v in value.values())
        if isinstance(value,list):
            return sum(count(v) for v in value)
        return 0
    return sum(count(message.get(field)) for field in ("entities","caption_entities","rich_message"))

class Database:
    """Fila local SQLite, sem servidor, credenciais ou configuração externa."""
    def __init__(self,path="data/unigram.db"):
        self.path=path
        Path(path).parent.mkdir(parents=True,exist_ok=True)

    @contextmanager
    def connection(self):
        conn=sqlite3.connect(self.path,timeout=10)
        conn.row_factory=sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def execute(self,conn,sql,args=()):
        return conn.execute(sql,args)

    def one(self,sql,args=()):
        with self.connection() as conn:
            row=self.execute(conn,sql,args).fetchone()
            return dict(row) if row else None

    def run(self,sql,args=()):
        with self.connection() as conn:
            return self.execute(conn,sql,args).rowcount

class APIError(Exception):
    def __init__(self,method,status=0,retry=0,uncertain=False):
        super().__init__(f"{method}: erro {status}")
        self.status=status
        self.retry=retry
        self.uncertain=uncertain

class Telegram:
    def __init__(self,token):
        self.url="https://api.telegram.org/bot"+token+"/"
        self.client=httpx.Client(timeout=httpx.Timeout(18,connect=8))
    def call(self,method,upload=None,**data):
        data={k:v for k,v in data.items() if v is not None}
        for attempt in range(2):
            try:
                if upload:
                    response=self.client.post(self.url+method,data=data,files=upload)
                else:
                    response=self.client.post(self.url+method,json=data)
                body=response.json()
            except (httpx.HTTPError,ValueError):
                raise APIError(method,uncertain=True) from None
            if body.get("ok"):return body["result"]
            retry=body.get("parameters",{}).get("retry_after",0)
            status=body.get("error_code",response.status_code)
            if status==429 and 0<retry<=15 and attempt==0:
                time.sleep(retry);continue
            raise APIError(method,status,retry,uncertain=status>=500)
    def close(self):self.client.close()

class Classic:
    def __init__(self,db,tg,feed,admins=(),source=None,topic=None,
                 sticker_id="",forward_fallback=False,source_topic=None,repost_mode="forward"):
        self.db,self.tg=db,tg
        self.feed,self.admins=feed,set(admins)
        self.source=source
        self.source_topic=source_topic
        self.topic=topic
        self.sticker_id=sticker_id
        self.forward_fallback=forward_fallback
        self.repost_mode=repost_mode
        self.source_title=""
        self.feed_title=""
        self.stop=threading.Event()
        self.wake=threading.Event()
        self.lock=threading.Lock()
        self.sticker_setup=set()

    def init(self):
        # Tabelas locais, sem conexão com banco externo.
        self.db.run("""CREATE TABLE IF NOT EXISTS classic_group_queue (
            update_id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL,
            source_chat BIGINT NOT NULL, source_message BIGINT NOT NULL,
            batch TEXT NOT NULL, ready_at DOUBLE PRECISION NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            UNIQUE(source_chat,source_message))""")
        self.db.run("CREATE INDEX IF NOT EXISTS classic_group_queue_status ON classic_group_queue(status,ready_at)")
        self.db.run("CREATE TABLE IF NOT EXISTS classic_settings (key TEXT PRIMARY KEY,value TEXT NOT NULL)")
        if not self.sticker_id:
            row=self.db.one("SELECT value FROM classic_settings WHERE key='sticker_id'")
            if row:self.sticker_id=row["value"]

    def save_sticker(self,file_id):
        self.db.run("""INSERT INTO classic_settings(key,value) VALUES('sticker_id',?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value""",(file_id,))
        self.sticker_id=file_id

    def safe(self,method,**data):
        try:return self.tg.call(method,**data)
        except APIError:
            log.warning("Ação auxiliar %s não concluída.",method)
            return None

    def tell(self,user,text,remove=False):
        return self.safe("sendMessage",chat_id=user,text=text,
                         reply_markup={"remove_keyboard":True} if remove else None)

    @staticmethod
    def forwarded(m):
        return bool(m.get("forward_origin") or m.get("forward_date") or m.get("forward_from")
                    or m.get("forward_from_chat") or m.get("forward_sender_name")
                    or m.get("is_automatic_forward"))

    def group_notice(self,chat_id,mid,text,topic=None):
        return self.safe("sendMessage",chat_id=chat_id,text=text,message_thread_id=topic,
                         reply_parameters={"message_id":mid,"allow_sending_without_reply":True})

    def private_message(self,m,uid,cmd,forwarded):
        """O privado é exclusivamente para ajuda e configuração; nunca publica."""
        if cmd=="/id":return self.tell(uid,f"Seu ID do Telegram: {uid}")
        if cmd=="/status":
            if uid not in self.admins:return self.tell(uid,"Comando reservado aos administradores.")
            return self.tell(uid,f"Unigram Clássico v{VERSION}\n"
                             f"Origem: {self.source_title} ({self.source})\n"
                             f"Destino: {self.feed_title} ({self.feed})\n"
                             f"Modo: {self.repost_mode}\n"
                             f"Sticker: {'configurado' if self.sticker_id else 'transparente embutido'}")
        if cmd=="/sticker":
            if uid not in self.admins:return self.tell(uid,"Apenas administradores podem trocar o sticker.")
            sticker=m.get("reply_to_message",{}).get("sticker")
            if sticker:
                self.save_sticker(sticker["file_id"])
                return self.tell(uid,"Separador atualizado!")
            self.sticker_setup.add(uid)
            return self.tell(uid,"Envie agora o sticker transparente. Ele será salvo como separador, sem publicar no canal.")
        if uid in self.sticker_setup:
            if cmd=="/cancelar":
                self.sticker_setup.discard(uid)
                return self.tell(uid,"Alteração cancelada.")
            if m.get("sticker"):
                self.save_sticker(m["sticker"]["file_id"])
                self.sticker_setup.discard(uid)
                return self.tell(uid,"Separador atualizado!")
            return self.tell(uid,"Envie um sticker ou /cancelar.")
        return self.tell(uid,"✦ UNIGRAM\n\nEnvie suas publicações no grupo oficial de envios. O bot encaminhará automaticamente para o canal. O privado serve apenas para ajuda e configuração.",remove=True)

    def receive(self,update):
        m=update.get("message")
        if not isinstance(m,dict):return
        chat=m.get("chat",{})
        source=chat.get("id")
        typ=chat.get("type")
        sender=m.get("from",{})
        # Aceita pessoas, administradores anônimos e membros postando como canal.
        # Bots automáticos e a própria publicação do canal são ignorados.
        as_chat=m.get("sender_chat",{}).get("id") if typ in ("group","supergroup") else None
        if sender.get("is_bot") and as_chat is None:return
        uid=sender.get("id",as_chat)
        mid=m.get("message_id")
        update_id=update.get("update_id")
        if not all(isinstance(x,int) for x in (uid,mid,update_id,source)):return
        text=m.get("text") or ""
        forwarded=self.forwarded(m)
        cmd=text.strip().split(maxsplit=1)[0].split("@",1)[0].lower() if text.strip() and not forwarded else ""
        if typ=="private":
            return self.private_message(m,uid,cmd,forwarded)
        if typ not in ("group","supergroup"):return
        # Ignora a cópia automática do canal no grupo de discussão, impedindo loops.
        if m.get("is_automatic_forward"):return
        # Permite obter o ID mesmo sem configurar o grupo de origem.
        if cmd=="/chatid":
            topic=m.get("message_thread_id")
            details=f"ID do grupo: {source}"+(f"\nID do tópico: {topic}" if topic is not None else "")
            return self.group_notice(source,mid,details,topic)
        # Somente o grupo de envios explicitamente autorizado.
        if self.source is None or source!=self.source:
            return
        if self.source_topic is not None and m.get("message_thread_id")!=self.source_topic:return
        if cmd.startswith("/"):return
        # Tipos de conteúdo, não eventos de serviço (entrada/saída, pins, etc.).
        if not any(k in m for k in ("text","rich_message","photo","video","animation","document",
                    "audio","voice","sticker","video_note","live_photo","contact","location",
                    "venue","poll","dice","game","story","checklist")):return
        if m.get("has_protected_content"):
            return self.group_notice(source,mid,"O Telegram protege este conteúdo contra cópia ou encaminhamento.",m.get("message_thread_id"))
        album=m.get("media_group_id")
        batch=f"a:{source}:{album}" if album else f"m:{source}:{mid}"
        ready=time.time()+(ALBUM_DELAY if album else 0.15)
        self.db.run("""INSERT INTO classic_group_queue(update_id,user_id,source_chat,source_message,batch,ready_at)
            VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING""",(update_id,uid,source,mid,batch,ready))
        log.info("Recebido do grupo %s: mensagem %s%s | emojis personalizados: %s",source,mid," (álbum)" if album else "",custom_emoji_count(m))
        self.wake.set()

    def report(self,rows,text):
        # Somente falhas recebem resposta no grupo. Não adiciona mensagens ao canal.
        first=rows[0]
        self.group_notice(first["source_chat"],first["source_message"],text,self.source_topic)

    def sticker(self):
        if self.sticker_id:
            self.tg.call("sendSticker",chat_id=self.feed,sticker=self.sticker_id,message_thread_id=self.topic)
            return
        result=self.tg.call("sendSticker",chat_id=self.feed,message_thread_id=self.topic,
                            upload={"sticker":("transparente.webp",STICKER_WEBP,"image/webp")})
        file_id=result.get("sticker",{}).get("file_id")
        if file_id:self.save_sticker(file_id)

    def remove_partial(self,items):
        ok=True
        for item in items:
            if not self.safe("deleteMessage",chat_id=self.feed,message_id=item["message_id"]):
                ok=False
        return ok

    def native_post(self,mode,source,ids):
        payload=dict(chat_id=self.feed,from_chat_id=source,message_thread_id=self.topic)
        if mode=="forward" and len(ids)==1:
            # Método original: forwardMessage retorna um Message completo.
            result=self.tg.call("forwardMessage",message_id=ids[0],**payload)
            if not isinstance(result,dict) or not isinstance(result.get("message_id"),int):
                raise APIError("forwardMessage",uncertain=True)
            log.info("forwardMessage: origem %s, destino %s | emojis personalizados na resposta do Telegram: %s",
                     ids[0],result["message_id"],custom_emoji_count(result))
            return [result]
        # O método em lote é necessário para preservar um álbum inteiro.
        method="forwardMessages" if mode=="forward" else "copyMessages"
        result=self.tg.call(method,message_ids=ids,**payload)
        if not isinstance(result,list):
            raise APIError(method,uncertain=True)
        log.info("%s: %s de %s item(ns) retornados pelo Telegram.",method,len(result),len(ids))
        return result

    def publish(self,rows):
        source=rows[0]["source_chat"]
        ids=sorted(set(r["source_message"] for r in rows))
        # API nativa: não reconstruímos texto, legenda, entidades ou mídia.
        try:
            copied=self.native_post(self.repost_mode,source,ids)
        except APIError as e:
            if e.uncertain or e.status in (401,403,429):
                self.report(rows,"Não consegui confirmar a publicação. Confira o canal antes de reenviar.")
                return "uncertain" if e.uncertain else "failed"
            copied=[]
        if len(copied)!=len(ids):
            if copied and not self.remove_partial(copied):
                self.report(rows,"O Telegram copiou apenas parte da postagem e não consegui removê-la. Confira o canal.")
                return "uncertain"
            if self.repost_mode=="forward" or not self.forward_fallback:
                self.report(rows,"O Telegram não permitiu publicar a postagem completa.")
                return "failed"
            try:
                copied=self.native_post("forward",source,ids)
            except APIError as e:
                self.report(rows,"Não consegui encaminhar esse conteúdo. Confira o canal antes de tentar novamente.")
                return "uncertain" if e.uncertain else "failed"
            if len(copied)!=len(ids):
                if copied:self.remove_partial(copied)
                self.report(rows,"Este formato não pôde ser publicado integralmente pelo Telegram.")
                return "failed"
        try:
            self.sticker()
        except APIError:
            self.report(rows,"A postagem foi publicada, mas o sticker separador falhou. Peça a um ADM para usar /sticker e cadastrar um sticker transparente válido.")
            return "posted_no_sticker"
        log.info("Publicado no canal %s: %s item(ns) e sticker separador.",self.feed,len(ids))
        return "posted"

    def process_one(self,now=None):
        """Uma única publicação por vez, com fila SQLite e lock local."""
        if self.source is None:return False
        now=time.time() if now is None else now
        with self.lock:
            with self.db.connection() as c:
                row=self.db.execute(c,"""SELECT batch FROM classic_group_queue WHERE status='queued' AND source_chat=?
                    GROUP BY batch HAVING MAX(ready_at)<=? ORDER BY MIN(update_id) LIMIT 1""",(self.source,now)).fetchone()
                if not row:return False
                batch=row["batch"]
                rows=[dict(r) for r in self.db.execute(c,"""SELECT * FROM classic_group_queue WHERE batch=?
                            AND status='queued' ORDER BY source_message LIMIT 100""",(batch,)).fetchall()]
                if not rows or max(r["ready_at"] for r in rows)>now:return False
                row_ids=[r["update_id"] for r in rows]
                placeholders=",".join("?" for _ in row_ids)
                claimed=self.db.execute(c,f"UPDATE classic_group_queue SET status='sending' WHERE update_id IN ({placeholders}) AND status='queued'",tuple(row_ids)).rowcount
                if claimed!=len(row_ids):
                    c.rollback()
                    return False
                c.commit()
                try:status=self.publish(rows)
                except Exception:
                    log.error("Falha inesperada na publicação; confira o canal antes de repetir.")
                    self.report(rows,"Não foi possível confirmar a publicação. Confira o canal antes de reenviar.")
                    status="uncertain"
                self.db.execute(c,f"UPDATE classic_group_queue SET status=? WHERE update_id IN ({placeholders}) AND status='sending'",(status,*row_ids))
                c.commit()
                return True

    def worker(self):
        # Ao ficar ocioso, espera novos webhooks e verifica o banco periodicamente.
        while not self.stop.is_set():
            self.wake.clear()
            try:
                if self.process_one():
                    continue
                row=self.db.one("""SELECT MIN(ready) AS next FROM
                    (SELECT MAX(ready_at) AS ready FROM classic_group_queue WHERE status='queued' AND source_chat=? GROUP BY batch) q""",
                                (self.source,))
                delay=max(0.2,min(20.0,float(row["next"])-time.time())) if row and row["next"] is not None else 20.0
            except Exception:
                log.error("Fila temporariamente indisponível.")
                delay=5
            self.wake.wait(delay)

# Nomes explícitos das variáveis do Render. O nome canônico tem prioridade.
# Os aliases permitem reutilizar configurações antigas sem duplicar segredos.
SOURCE_KEYS=("FEED_CHAT_ID","SOURCE_CHAT_ID","GROUP_ID","GROUP_CHAT_ID","SOURCE_GROUP_ID","UNIGRAM_BOT_ID","SOURCE_ID")
FEED_KEYS=("FEED_CHANELID","FEED_CHANNELID","FEED_CHANNEL_ID","CHANNEL_ID","CHANNEL_CHAT_ID","TARGET_CHAT_ID","DESTINATION_CHAT_ID","UNIGRAM_CHANNEL_ID","DESTINATION_ID")
TOKEN_KEYS=("TELEGRAM_BOT_TOKEN","BOT_TOKEN","TELEGRAM_TOKEN")
ADMIN_KEYS=("ADMIN_IDS","ADM_IDS","ADM_ID","ADMIN_ID","ADMS_IDS","ADMINS_IDS")
STICKER_KEYS=("TRANSPARENT_STICKER_ID","STICKER_FILE_ID","STICKER_ID","TRANSPARENT_STICKER_FILE_ID")

def env_value(keys,required=False,prefer_first=False):
    values=[(key,os.getenv(key,"").strip()) for key in keys if os.getenv(key,"").strip()]
    if not values:
        if required:raise ValueError("Variável ausente: "+keys[0]+" (ou "+", ".join(keys[1:])+")")
        return "",keys[0]
    key,value=values[0]
    conflicts=[other for other,other_value in values[1:] if other_value!=value]
    if conflicts:
        if prefer_first and key==keys[0]:
            log.warning("Usando %s; aliases divergentes ignorados: %s",key,", ".join(conflicts))
        else:
            raise ValueError("Variáveis conflitantes: "+key+" e "+", ".join(conflicts)+". Deixe somente o valor correto.")
    return value,key

def chat_value(value,key):
    if re.fullmatch(r"-[0-9]+",value):return int(value)
    if re.fullmatch(r"@[A-Za-z0-9_]+",value):return value
    raise ValueError(key+" deve conter apenas o ID negativo do Telegram (ou @username), não um link.")

def resolve_chat(tg,value,key,types):
    try:chat=tg.call("getChat",chat_id=chat_value(value,key))
    except APIError as e:raise ValueError(f"Não consegui acessar o chat de {key}. Confira o ID e adicione o bot ao chat (Telegram: {e.status}).") from None
    if chat.get("type") not in types:
        raise ValueError(key+" está apontando para um chat do tipo incorreto.")
    return chat

def get_member(tg,chat,bot_id,key):
    try:return tg.call("getChatMember",chat_id=chat["id"],user_id=bot_id)
    except APIError as e:raise ValueError(f"Não consegui verificar as permissões do bot em {key} (Telegram: {e.status}).") from None

def boot():
    token,_=env_value(TOKEN_KEYS,True)
    raw_source,source_key=env_value(SOURCE_KEYS,True,prefer_first=True)
    raw_feed,feed_key=env_value(FEED_KEYS,True,prefer_first=True)
    raw_admins,_=env_value(ADMIN_KEYS)
    sticker_id,_=env_value(STICKER_KEYS)
    secret=os.getenv("WEBHOOK_SECRET","").strip()
    public=(os.getenv("PUBLIC_BASE_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
    if not re.fullmatch(r"[A-Za-z0-9_-]{24,256}",secret):raise ValueError("Configure WEBHOOK_SECRET.")
    if not public.startswith("https://"):raise ValueError("Configure PUBLIC_BASE_URL/RENDER_EXTERNAL_URL.")
    mode=(os.getenv("REPOST_MODE") or "forward").strip().lower()
    if mode not in ("copy","forward"):raise ValueError("REPOST_MODE precisa ser copy ou forward.")
    db=Database(path=os.getenv("SQLITE_PATH","data/unigram.db") or "data/unigram.db")
    log.info("Fila SQLite local ativa. Nenhuma conexão a banco externo.")
    tg=Telegram(token)
    try:
        admins={int(x) for x in re.split(r"[,;\s]+",raw_admins) if x}
        me=tg.call("getMe")
        origin=resolve_chat(tg,raw_source,source_key,("group","supergroup"))
        destination=resolve_chat(tg,raw_feed,feed_key,("channel",))
        source,feed=origin["id"],destination["id"]
        if source==feed:raise ValueError("Grupo e canal precisam ser diferentes.")
        origin_member=get_member(tg,origin,me["id"],source_key)
        if origin_member.get("status") not in ("administrator","creator"):
            if origin_member.get("status")!="member" or not me.get("can_read_all_group_messages"):
                raise ValueError("Faça o bot administrador do grupo de origem para ler todas as mensagens.")
        channel_member=get_member(tg,destination,me["id"],feed_key)
        if channel_member.get("status")!="creator" and (channel_member.get("status")!="administrator" or not channel_member.get("can_post_messages")):
            raise ValueError("Faça o bot administrador do canal com permissão de publicar.")
        if channel_member.get("status")=="administrator" and not channel_member.get("can_delete_messages"):
            log.warning("Conceda ao bot a permissão de excluir mensagens no canal para corrigir publicações parciais.")
        source_topic=int(os.environ["SOURCE_THREAD_ID"]) if os.getenv("SOURCE_THREAD_ID") else None
        bot=Classic(db,tg,feed,admins,source,
                    int(os.environ["FEED_THREAD_ID"]) if os.getenv("FEED_THREAD_ID") else None,
                    sticker_id,os.getenv("ALLOW_FORWARD_FALLBACK","false").lower()=="true",source_topic,mode)
        bot.source_title=origin.get("title","")
        bot.feed_title=destination.get("title","")
        bot.init()
        tg.call("setMyCommands",commands=COMMANDS)
        tg.call("setWebhook",url=public+"/webhook",secret_token=secret,allowed_updates=["message"],
                max_connections=1,drop_pending_updates=False)
        log.info("Unigram Clássico v%s | Origem: %s (%s) — %s | Destino: %s (%s) — %s | Modo: %s",
                 VERSION,bot.source_title,source,source_key,bot.feed_title,feed,feed_key,mode)
        return bot,secret
    except Exception:
        tg.close()
        raise

@asynccontextmanager
async def lifespan(app):
    bot,secret=await run_in_threadpool(boot)
    app.state.bot,app.state.secret=bot,secret
    thread=threading.Thread(target=bot.worker,daemon=True,name="unigram-classico-worker")
    thread.start()
    log.info("Unigram Clássico (grupo → canal) iniciado.")
    try:yield
    finally:
        bot.stop.set();bot.wake.set()
        await run_in_threadpool(lambda:thread.join(timeout=25))
        bot.tg.close()

app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None,openapi_url=None)
@app.get("/")
@app.get("/health")
def health():return {"status":"ok","service":"Unigram Classico Grupo → Canal","version":VERSION}

@app.post("/webhook")
async def webhook(request:Request):
    if not hmac.compare_digest(request.headers.get("X-Telegram-Bot-Api-Secret-Token","").encode(),
                               request.app.state.secret.encode()):
        raise HTTPException(403,"Forbidden")
    raw=await request.body()
    if len(raw)>2_000_000:raise HTTPException(413,"Too large")
    try:update=await request.json()
    except ValueError:raise HTTPException(400,"Invalid JSON")
    if not isinstance(update,dict):raise HTTPException(400,"Invalid update")
    try:await run_in_threadpool(request.app.state.bot.receive,update)
    except Exception:
        log.error("Falha ao registrar atualização.")
        raise HTTPException(503,"Temporary unavailable") from None
    return {"ok":True}

if __name__=="__main__":
    import uvicorn
    uvicorn.run(app,host="0.0.0.0",port=int(os.getenv("PORT","10000")))
