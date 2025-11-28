import asyncio
import random
import json
import re
from pathlib import Path
from datetime import datetime
from protocol import encode_message, decode_messages
from chatserver import persistence
from chatserver.bot import RoomBot

class ChatServer:
    def __init__(self, data_dir=None, history_limit=50):
        self.CLIENTS = {}
        self.ROOMS = {}
        self.MESSAGES = {}
        self.MESSAGE_COUNTERS = {}
        self.PINS = {}
        self.TOPICS = {}
        self.SCHEDULED = []
        self.ROOM_OWNERS = {}
        self.BANNED = {}
        self.HISTORY_LIMIT = history_limit
        self.DEFAULT_ROOM = 'lobby'
        self.BOT_NAME = 'RoomBot'
        self.DATA_DIR = Path(data_dir) if data_dir else Path(__file__).parent.parent / 'data'
        self.MENTION_RE = re.compile(r"@([A-Za-z0-9_\-]+)")
        self.bot = RoomBot(self.BOT_NAME)
        persistence.load_persisted(self)

    def save_room(self, room: str):
        return persistence.save_room(self, room)

    def save_pins(self, room: str):
        return persistence.save_pins(self, room)

    def save_topic(self, room: str):
        return persistence.save_topic(self, room)

    def export_room(self, room: str) -> str:
        return persistence.export_room(self, room)

    async def disconnect_peer(self, pid: str, reason: str = None):
        entry = self.CLIENTS.get(pid)
        if not entry:
            return
        name, room, writer = entry
        try:
            if reason:
                writer.write(encode_message({'type':'system','text':reason}))
                await writer.drain()
        except Exception:
            pass
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    def _gather_targets(self, room):
        if room is None:
            return list(self.CLIENTS.items())
        pids = list(self.ROOMS.get(room, []))
        return [(pid, self.CLIENTS[pid]) for pid in pids if pid in self.CLIENTS]

    def broadcast(self, obj: dict, room: str = None):
        async def _b():
            data = encode_message(obj)
            to_remove = []
            targets = self._gather_targets(room)
            for pid, (name, wroom, w) in targets:
                try:
                    w.write(data)
                    await w.drain()
                except Exception:
                    to_remove.append(pid)
            for pid in to_remove:
                if pid in self.CLIENTS:
                    del self.CLIENTS[pid]
        return _b()

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        addr = writer.get_extra_info('peername')
        peer_id = f"{addr[0]}:{addr[1]}"
        print(f"New connection: {peer_id}")
        buffer = b""
        name = None
        room = None
        try:
            while True:
                data = await reader.read(1024)
                if not data:
                    break
                buffer += data
                messages, buffer = decode_messages(buffer)
                for msg in messages:
                    mtype = msg.get('type')
                    if mtype == 'hello':
                        name = msg.get('name') or peer_id
                        room = msg.get('room') or self.DEFAULT_ROOM
                        banned = self.BANNED.get(room, set())
                        if name in banned:
                            writer.write(encode_message({'type':'system','text':'You are banned from this room'}))
                            await writer.drain()
                            writer.close()
                            await writer.wait_closed()
                            return
                        self.CLIENTS[peer_id] = (name, room, writer)
                        self.ROOMS.setdefault(room, set()).add(peer_id)
                        self.MESSAGES.setdefault(room, [])
                        self.MESSAGE_COUNTERS.setdefault(room, 1)
                        self.PINS.setdefault(room, [])
                        self.TOPICS.setdefault(room, '')
                        self.BANNED.setdefault(room, set())
                        if room not in self.ROOM_OWNERS or self.ROOM_OWNERS[room] not in self.CLIENTS:
                            self.ROOM_OWNERS[room] = peer_id
                        print(f"{peer_id} set name to {name} and joined room {room}")
                        await self.broadcast({'type':'system','text':f"{name} приєднався"}, room=room)
                        recent = self.MESSAGES[room][-10:]
                        if recent:
                            writer.write(encode_message({'type':'history','messages':recent}))
                            await writer.drain()
                        if self.PINS.get(room):
                            writer.write(encode_message({'type':'pins','pins':self.PINS[room]}))
                            await writer.drain()
                        writer.write(encode_message({'type':'topic','topic':self.TOPICS.get(room, '')}))
                        await writer.drain()

                    elif mtype == 'join':
                        new_room = msg.get('room') or self.DEFAULT_ROOM
                        if peer_id not in self.CLIENTS:
                            continue
                        old_name, old_room, w = self.CLIENTS[peer_id]
                        if old_room == new_room:
                            continue
                        if old_name in self.BANNED.get(new_room, set()):
                            writer.write(encode_message({'type':'system','text':'You are banned from this room'}))
                            await writer.drain()
                            continue
                        self.ROOMS.get(old_room, set()).discard(peer_id)
                        await self.broadcast({'type':'system','text':f"{old_name} вийшов"}, room=old_room)
                        self.CLIENTS[peer_id] = (old_name, new_room, w)
                        self.ROOMS.setdefault(new_room, set()).add(peer_id)
                        self.MESSAGES.setdefault(new_room, [])
                        self.MESSAGE_COUNTERS.setdefault(new_room, 1)
                        self.PINS.setdefault(new_room, [])
                        self.TOPICS.setdefault(new_room, '')
                        self.BANNED.setdefault(new_room, set())
                        if new_room not in self.ROOM_OWNERS or self.ROOM_OWNERS[new_room] not in self.CLIENTS:
                            self.ROOM_OWNERS[new_room] = peer_id
                        await self.broadcast({'type':'system','text':f"{old_name} приєднався"}, room=new_room)
                        recent = self.MESSAGES[new_room][-10:]
                        if recent:
                            writer.write(encode_message({'type':'history','messages':recent}))
                            await writer.drain()
                        if self.PINS.get(new_room):
                            writer.write(encode_message({'type':'pins','pins':self.PINS[new_room]}))
                            await writer.drain()
                        writer.write(encode_message({'type':'topic','topic':self.TOPICS.get(new_room, '')}))
                        await writer.drain()

                    elif mtype == 'msg':
                        text = msg.get('text','')
                        if peer_id not in self.CLIENTS:
                            continue
                        name, cur_room, w = self.CLIENTS[peer_id]
                        mid = self.MESSAGE_COUNTERS.setdefault(cur_room, 1)
                        mobj = {'type':'msg','id':mid,'from':name,'text':text}
                        self.MESSAGE_COUNTERS[cur_room] = mid + 1
                        self.MESSAGES.setdefault(cur_room, []).append(mobj)
                        if len(self.MESSAGES[cur_room]) > self.HISTORY_LIMIT:
                            self.MESSAGES[cur_room].pop(0)
                        self.save_room(cur_room)
                        await self.broadcast(mobj, room=cur_room)

                        mentions = set(m.group(1) for m in self.MENTION_RE.finditer(text))
                        for mention in mentions:
                            for pid,(n,r,wr) in self.CLIENTS.items():
                                if n == mention:
                                    try:
                                        wr.write(encode_message({'type':'mention','from':name,'id':mid,'text':text,'room':cur_room}))
                                        await wr.drain()
                                    except Exception:
                                        pass

                        if isinstance(text, str) and text.strip().lower().startswith('@bot'):
                            try:
                                bot_reply = self.bot.handle_command(name, text)
                            except Exception:
                                bot_reply = "Я RoomBot. Помилка обробки команди."
                            bmid = self.MESSAGE_COUNTERS.setdefault(cur_room, 1)
                            bot_msg = {'type':'msg','id':bmid,'from':self.BOT_NAME,'text':bot_reply}
                            self.MESSAGE_COUNTERS[cur_room] = bmid + 1
                            self.MESSAGES.setdefault(cur_room, []).append(bot_msg)
                            if len(self.MESSAGES[cur_room]) > self.HISTORY_LIMIT:
                                self.MESSAGES[cur_room].pop(0)
                            self.save_room(cur_room)
                            await self.broadcast(bot_msg, room=cur_room)

                    elif mtype == 'reply':
                        to_id = msg.get('to')
                        text = msg.get('text','')
                        if to_id is None or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        exists = any(m.get('id') == to_id for m in self.MESSAGES.get(cur_room, []))
                        if not exists:
                            continue
                        mid = self.MESSAGE_COUNTERS.setdefault(cur_room, 1)
                        mobj = {'type':'msg','id':mid,'from':sender_name,'text':text,'reply_to':to_id}
                        self.MESSAGE_COUNTERS[cur_room] = mid + 1
                        self.MESSAGES.setdefault(cur_room, []).append(mobj)
                        if len(self.MESSAGES[cur_room]) > self.HISTORY_LIMIT:
                            self.MESSAGES[cur_room].pop(0)
                        self.save_room(cur_room)
                        await self.broadcast(mobj, room=cur_room)

                    elif mtype == 'kick':
                        target_name = msg.get('name')
                        if not target_name or peer_id not in self.CLIENTS:
                            continue
                        owner_pid = self.ROOM_OWNERS.get(self.CLIENTS[peer_id][1])
                        if owner_pid != peer_id:
                            writer.write(encode_message({'type':'system','text':'Only room owner can kick'}))
                            await writer.drain()
                            continue
                        _, cur_room, _ = self.CLIENTS[peer_id]
                        targ = None
                        for pid,(n,r,wr) in self.CLIENTS.items():
                            if n == target_name and r == cur_room:
                                targ = pid
                                break
                        if targ:
                            await self.disconnect_peer(targ, 'You have been kicked')
                            await self.broadcast({'type':'system','text':f"{target_name} був вигнаний"}, room=cur_room)

                    elif mtype == 'ban':
                        target_name = msg.get('name')
                        if not target_name or peer_id not in self.CLIENTS:
                            continue
                        owner_pid = self.ROOM_OWNERS.get(self.CLIENTS[peer_id][1])
                        if owner_pid != peer_id:
                            writer.write(encode_message({'type':'system','text':'Only room owner can ban'}))
                            await writer.drain()
                            continue
                        _, cur_room, _ = self.CLIENTS[peer_id]
                        self.BANNED.setdefault(cur_room, set()).add(target_name)
                        self.save_pins(cur_room)
                        for pid,(n,r,wr) in list(self.CLIENTS.items()):
                            if n == target_name and r == cur_room:
                                await self.disconnect_peer(pid, 'You have been banned')
                            await self.broadcast({'type':'system','text':f"{target_name} забанений"}, room=cur_room)

                    elif mtype == 'export':
                        if peer_id not in self.CLIENTS:
                            continue
                        _, cur_room, w = self.CLIENTS[peer_id]
                        path = self.export_room(cur_room)
                        writer.write(encode_message({'type':'export','path':path}))
                        await writer.drain()

                    elif mtype == 'edit':
                        target_id = msg.get('id')
                        new_text = msg.get('text')
                        if target_id is None or new_text is None or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        found = None
                        for m in self.MESSAGES.get(cur_room, []):
                            if m.get('id') == target_id:
                                found = m
                                break
                        if not found:
                            continue
                        if found.get('from') != sender_name:
                            continue
                        found['text'] = new_text
                        found['edited'] = True
                        self.save_room(cur_room)
                        await self.broadcast({'type':'edit','id':target_id,'text':new_text,'from':sender_name}, room=cur_room)

                    elif mtype == 'delete':
                        target_id = msg.get('id')
                        if target_id is None or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        removed = False
                        new_list = []
                        for m in self.MESSAGES.get(cur_room, []):
                            if m.get('id') == target_id:
                                if m.get('from') != sender_name:
                                    removed = False
                                    new_list = self.MESSAGES.get(cur_room, [])
                                    break
                                else:
                                    removed = True
                                    continue
                            new_list.append(m)
                        if removed:
                            self.MESSAGES[cur_room] = new_list
                            self.save_room(cur_room)
                            pins = self.PINS.setdefault(cur_room, [])
                            if target_id in pins:
                                pins.remove(target_id)
                                self.save_pins(cur_room)
                            await self.broadcast({'type':'delete','id':target_id,'by':sender_name}, room=cur_room)

                    elif mtype == 'schedule':
                        delay = float(msg.get('delay', 0))
                        text = msg.get('text', '')
                        if peer_id not in self.CLIENTS or not text:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        async def _scheduled_post(d, sender, roomname, content):
                            await asyncio.sleep(d)
                            mid = self.MESSAGE_COUNTERS.setdefault(roomname, 1)
                            mobj = {'type':'msg','id':mid,'from':sender,'text':content}
                            self.MESSAGE_COUNTERS[roomname] = mid + 1
                            self.MESSAGES.setdefault(roomname, []).append(mobj)
                            if len(self.MESSAGES[roomname]) > self.HISTORY_LIMIT:
                                self.MESSAGES[roomname].pop(0)
                            self.save_room(roomname)
                            await self.broadcast(mobj, room=roomname)
                        task = asyncio.create_task(_scheduled_post(delay, sender_name, self.CLIENTS[peer_id][1], text))
                        self.SCHEDULED.append(task)
                        writer.write(encode_message({'type':'system','text':f"Scheduled message in {delay} sec"}))
                        await writer.drain()

                    elif mtype == 'topic':
                        if peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        new_topic = msg.get('topic')
                        if new_topic is None:
                            writer.write(encode_message({'type':'topic','topic': self.TOPICS.get(cur_room, '')}))
                            await writer.drain()
                            continue
                        self.TOPICS[cur_room] = new_topic
                        self.save_topic(cur_room)
                        await self.broadcast({'type':'topic','topic':new_topic,'by':sender_name}, room=cur_room)

                    elif mtype == 'pins':
                        if peer_id not in self.CLIENTS:
                            continue
                        _, cur_room, w = self.CLIENTS[peer_id]
                        writer.write(encode_message({'type':'pins','pins':self.PINS.get(cur_room, [])}))
                        await writer.drain()

                    elif mtype == 'nick':
                        new_nick = msg.get('name')
                        if not new_nick or peer_id not in self.CLIENTS:
                            continue
                        old_name, cur_room, w = self.CLIENTS[peer_id]
                        self.CLIENTS[peer_id] = (new_nick, cur_room, w)
                        await self.broadcast({'type':'system','text':f"{old_name} змінив ім'я на {new_nick}"}, room=cur_room)

                    elif mtype == 'search':
                        if peer_id not in self.CLIENTS:
                            continue
                        q = msg.get('q','').strip()
                        limit = int(msg.get('limit', 10))
                        _, cur_room, w = self.CLIENTS[peer_id]
                        if not q:
                            writer.write(encode_message({'type':'search','results':[]}))
                            await writer.drain()
                            continue
                        ql = q.lower()
                        results = []
                        for m in self.MESSAGES.get(cur_room, []):
                            if ql in str(m.get('text','')).lower() or ql in str(m.get('from','')).lower():
                                results.append({'id': m.get('id'), 'from': m.get('from'), 'text': m.get('text')})
                                if len(results) >= limit:
                                    break
                        writer.write(encode_message({'type':'search','results':results}))
                        await writer.drain()

                    elif mtype == 'stats':
                        if peer_id not in self.CLIENTS:
                            continue
                        _, cur_room, w = self.CLIENTS[peer_id]
                        users_cnt = len(self.ROOMS.get(cur_room, []))
                        msgs_cnt = len(self.MESSAGES.get(cur_room, []))
                        writer.write(encode_message({'type':'stats','users':users_cnt,'messages':msgs_cnt,'pins': len(self.PINS.get(cur_room, []))}))
                        await writer.drain()

                    elif mtype == 'react':
                        target_id = msg.get('id')
                        emoji = msg.get('emoji')
                        if target_id is None or emoji is None or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        found = None
                        for m in self.MESSAGES.get(cur_room, []):
                            if m.get('id') == target_id:
                                found = m
                                break
                        if not found:
                            continue
                        reactions = found.setdefault('reactions', {})
                        users = reactions.setdefault(emoji, [])
                        if sender_name not in users:
                            users.append(sender_name)
                        self.save_room(cur_room)
                        counts = {e: len(u) for e,u in reactions.items()}
                        await self.broadcast({'type':'react','id':target_id,'emoji':emoji,'from':sender_name,'counts':counts}, room=cur_room)

                    elif mtype == 'typing':
                        status = msg.get('status')
                        if status not in ('start','stop') or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        await self.broadcast({'type':'typing','user':sender_name,'status':status}, room=cur_room)

                    elif mtype == 'pm':
                        target = msg.get('to')
                        text = msg.get('text','')
                        if not target or peer_id not in self.CLIENTS:
                            continue
                        sender_name, cur_room, w = self.CLIENTS[peer_id]
                        found = None
                        for pid,(n,r,wr) in self.CLIENTS.items():
                            if n == target:
                                found = pid
                                break
                        if found:
                            target_writer = self.CLIENTS[found][2]
                            pmobj = {'type':'pm','from':sender_name,'text':text}
                            try:
                                target_writer.write(encode_message(pmobj))
                                await target_writer.drain()
                                w.write(encode_message(pmobj))
                                await w.drain()
                            except Exception:
                                pass

                    elif mtype == 'list':
                        if peer_id not in self.CLIENTS:
                            continue
                        name, cur_room, w = self.CLIENTS[peer_id]
                        users = [self.CLIENTS[pid][0] for pid in self.ROOMS.get(cur_room, [])]
                        writer.write(encode_message({'type':'list','users':users}))
                        await writer.drain()

                    elif mtype == 'rooms':
                        rooms = list(self.ROOMS.keys())
                        writer.write(encode_message({'type':'rooms','rooms':rooms}))
                        await writer.drain()

                    elif mtype == 'hist':
                        if peer_id not in self.CLIENTS:
                            continue
                        _, cur_room, w = self.CLIENTS[peer_id]
                        count = int(msg.get('count', 10))
                        recent = self.MESSAGES.get(cur_room, [])[-count:]
                        writer.write(encode_message({'type':'history','messages':recent}))
                        await writer.drain()
        except Exception as e:
            print('Error in client handler', e)
        finally:
            print(f"Connection closed: {peer_id}")
            if peer_id in self.CLIENTS:
                left_name = self.CLIENTS[peer_id][0]
                left_room = self.CLIENTS[peer_id][1]
                del self.CLIENTS[peer_id]
                self.ROOMS.get(left_room, set()).discard(peer_id)
                if self.ROOM_OWNERS.get(left_room) == peer_id:
                    self.ROOM_OWNERS.pop(left_room, None)
                    remain = next(iter(self.ROOMS.get(left_room, set())), None)
                    if remain:
                        self.ROOM_OWNERS[left_room] = remain
                await self.broadcast({'type':'system','text':f"{left_name} вийшов"}, room=left_room)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass