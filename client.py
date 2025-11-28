import asyncio
import argparse
from protocol import encode_message, decode_messages

async def client_loop(host, port):
    reader, writer = await asyncio.open_connection(host, port)
    name = input('Ваше ім\'я: ').strip() or 'anonymous'
    writer.write(encode_message({'type':'hello','name':name}))
    await writer.drain()

    recent_ids = []

    async def read_task():
        nonlocal recent_ids
        buffer = b''
        try:
            while True:
                data = await reader.read(1024)
                if not data:
                    print('Server closed')
                    return
                buffer += data
                msgs, buffer = decode_messages(buffer)
                for m in msgs:
                    mtype = m.get('type')
                    if mtype == 'msg':
                        mid = m.get('id')
                        if mid is not None:
                            recent_ids.append(mid)
                            recent_ids = recent_ids[-20:]
                        print(f"[{m.get('from')}] {m.get('text')} (id={mid})")
                    elif mtype == 'system':
                        print(f"* {m.get('text')}")
                    elif mtype == 'list':
                        print('Users:', ', '.join(m.get('users',[])))
                    elif mtype == 'rooms':
                        print('Rooms:', ', '.join(m.get('rooms',[])))
                    elif mtype == 'history':
                        print('--- recent history ---')
                        for it in m.get('messages', []):
                            if it.get('type') == 'msg':
                                print(f"[{it.get('from')}] {it.get('text')} (id={it.get('id')})")
                                if it.get('id') is not None:
                                    recent_ids.append(it.get('id'))
                        print('--- end history ---')
                    elif mtype == 'pm':
                        print(f"(private) [{m.get('from')}] {m.get('text')}")
                    elif mtype == 'react':
                        print(f"(react) {m.get('from')} reacted {m.get('emoji')} to id={m.get('id')} counts={m.get('counts')}")
                    elif mtype == 'typing':
                        print(f"(typing) {m.get('user')} is {m.get('status')}")
                    else:
                        print('?', m)
        except Exception as e:
            print('Read error', e)

    async def write_task():
        try:
            while True:
                line = await asyncio.get_event_loop().run_in_executor(None, input)
                if not line:
                    continue
                if line == '/quit':
                    writer.close()
                    await writer.wait_closed()
                    return
                if line.startswith('/list'):
                    writer.write(encode_message({'type':'list'}))
                    await writer.drain()
                    continue
                if line.startswith('/rooms'):
                    writer.write(encode_message({'type':'rooms'}))
                    await writer.drain()
                    continue
                if line.startswith('/join'):
                    parts = line.split(maxsplit=1)
                    room = parts[1].strip() if len(parts) > 1 else ''
                    writer.write(encode_message({'type':'join','room':room}))
                    await writer.drain()
                    continue
                if line.startswith('/hist'):
                    parts = line.split()
                    count = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 10
                    writer.write(encode_message({'type':'hist','count':count}))
                    await writer.drain()
                    continue
                if line.startswith('/pm'):
                    parts = line.split(maxsplit=2)
                    if len(parts) < 3:
                        print('Usage: /pm <name> <message>')
                        continue
                    to = parts[1]
                    text = parts[2]
                    writer.write(encode_message({'type':'pm','to':to,'text':text}))
                    await writer.drain()
                    continue
                if line.startswith('/react'):
                    # /react <id> <emoji>
                    parts = line.split(maxsplit=2)
                    if len(parts) < 3:
                        print('Usage: /react <id> <emoji>')
                        continue
                    try:
                        mid = int(parts[1])
                    except ValueError:
                        print('id must be integer')
                        continue
                    emoji = parts[2]
                    writer.write(encode_message({'type':'react','id':mid,'emoji':emoji}))
                    await writer.drain()
                    continue
                if line.startswith('/typing'):
                    parts = line.split()
                    if len(parts) < 2 or parts[1] not in ('start','stop'):
                        print('Usage: /typing start|stop')
                        continue
                    status = parts[1]
                    writer.write(encode_message({'type':'typing','status':status}))
                    await writer.drain()
                    continue
                writer.write(encode_message({'type':'msg','text':line}))
                await writer.drain()
        except Exception as e:
            print('Write error', e)

    await asyncio.gather(read_task(), write_task())

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', default=8888, type=int)
    args = parser.parse_args()
    try:
        asyncio.run(client_loop(args.host, args.port))
    except KeyboardInterrupt:
        print('Client stopped')
