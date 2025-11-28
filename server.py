import argparse
import asyncio
from chatserver.app import ChatServer

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Simple asyncio chat server (wrapper)')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', default=8888, type=int)
    parser.add_argument('--data-dir', default=None, help='Path to data directory')
    args = parser.parse_args()

    server = ChatServer(data_dir=args.data_dir)

    async def main():
        srv = await asyncio.start_server(server.handle_client, args.host, args.port)
        addrs = ', '.join(str(s.getsockname()) for s in srv.sockets)
        print(f"Serving on {addrs}")
        async with srv:
            await srv.serve_forever()

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print('Server stopped')
