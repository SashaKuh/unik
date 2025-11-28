import asyncio
from chatserver.app import ChatServer
from protocol import encode_message, decode_messages
from datetime import datetime

RESET = "\033[0m"
COLORS = {
    'Alice': "\033[95m",
    'Bob': "\033[94m",
    'SERVER': "\033[92m",
    'RoomBot': "\033[96m",
}

def now():
    return datetime.now().strftime('%H:%M:%S')

def pretty_print(who: str, content: dict):
    color = COLORS.get(who, "\033[93m")
    ts = now()
    mtype = content.get('type')
    if mtype == 'system':
        text = content.get('text','')
        print(f"{color}[{ts}] [{who}] * {text}{RESET}")
    elif mtype == 'msg':
        sender = content.get('from', who)
        text = content.get('text','')
        print(f"{color}[{ts}] [{who}] <{sender}>: {text}{RESET}")
    elif mtype == 'list':
        users = ', '.join(content.get('users', []))
        print(f"{color}[{ts}] [{who}] (users): {users}{RESET}")
    elif mtype == 'history':
        print(f"{color}[{ts}] [{who}] --- recent history ---{RESET}")
        for it in content.get('messages', []):
            if it.get('type') == 'msg':
                print(f"    [{it.get('from')}] {it.get('text')}")
        print(f"{color}[{ts}] [{who}] --- end history ---{RESET}")
    elif mtype == 'pm':
        print(f"{color}[{ts}] [{who}] (private) <{content.get('from')}>: {content.get('text')}{RESET}")
    else:
        print(f"{color}[{ts}] [{who}] {content}{RESET}")

async def client_sim(name, host, port):
    reader, writer = await asyncio.open_connection(host, port)
    pretty_print('SERVER', {'type':'system','text': f"{name} connected"})
    writer.write(encode_message({'type':'hello','name':name}))
    await writer.drain()

    async def reader_task():
        buf = b''
        try:
            while True:
                data = await reader.read(1024)
                if not data:
                    break
                buf += data
                msgs, buf = decode_messages(buf)
                for m in msgs:
                    pretty_print(name, m)
        except asyncio.CancelledError:
            return
        except Exception as e:
            pretty_print(name, {'type':'system','text':f'read error: {e}'})

    rtask = asyncio.create_task(reader_task())

    try:
        messages = [f"Привіт від {name}", f"Друге повідомлення від {name}"]
        for m in messages:
            writer.write(encode_message({'type':'msg','text':m}))
            await writer.drain()
            await asyncio.sleep(0.3)

        if name == 'Alice':
            writer.write(encode_message({'type':'msg','text':'@bot roll'}))
            await writer.drain()
            await asyncio.sleep(0.2)
            writer.write(encode_message({'type':'msg','text':'@bot echo Hello world'}))
            await writer.drain()
            await asyncio.sleep(0.2)

        writer.write(encode_message({'type':'list'}))
        await writer.drain()

        await asyncio.sleep(0.5)
    finally:
        writer.close()
        await writer.wait_closed()
        rtask.cancel()
        try:
            await rtask
        except Exception:
            pass
        pretty_print('SERVER', {'type':'system','text': f"{name} done"})

async def main():
    chat = ChatServer()
    server = await asyncio.start_server(chat.handle_client, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    pretty_print('SERVER', {'type':'system','text': f"Server listening on 127.0.0.1:{port}"})

    async with server:
        c1 = asyncio.create_task(client_sim('Alice', '127.0.0.1', port))
        await asyncio.sleep(0.1)
        c2 = asyncio.create_task(client_sim('Bob', '127.0.0.1', port))

        await asyncio.gather(c1, c2)

        await asyncio.sleep(0.2)

if __name__ == '__main__':
    asyncio.run(main())
