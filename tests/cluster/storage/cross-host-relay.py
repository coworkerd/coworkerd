import asyncio
import sys
async def copy(a,b):
    while chunk := await a.read(65536):
        b.write(chunk)
        await b.drain()
async def run(inr,inw,p):
    outw = None
    try:
        outr,outw = await asyncio.open_connection("127.0.0.1",p)
        a=asyncio.create_task(copy(inr,outw)); b=asyncio.create_task(copy(outr,inw))
        done,pending=await asyncio.wait({a,b},return_when=asyncio.FIRST_COMPLETED)
        for task in pending: task.cancel()
        await asyncio.gather(*done,*pending,return_exceptions=True)
    except OSError:
        pass
    finally:
        inw.close()
        if outw: outw.close()
async def main():
    for pair in sys.argv[1:]:
        ip, port, listen = pair.split(":")
        await asyncio.start_server(lambda r,w,p=int(port): run(r,w,p),ip,int(listen))
    print("relay ready",flush=True)
    reader=asyncio.StreamReader()
    await asyncio.get_running_loop().connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader),sys.stdin.buffer)
    await reader.read()
asyncio.run(main())
