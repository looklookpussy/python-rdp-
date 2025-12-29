import asyncio
import struct
import time

h1 = '90.0.0.1'
p1 = 10000
h2 = '127.0.0.1'
p2 = 3389

c1 = 0x01
c2 = 0x02
c3 = 0x03

cw = None
us = {}

tbi = 0
tbo = 0
st = time.time()

async def sl():
    global tbi, tbo
    while True:
        await asyncio.sleep(5)
        si = tbi / 5
        so = tbo / 5
        cs = "OK" if cw and not cw.is_closing() else "NO"
        uc = len(us)
        print(f"S: {cs} | U: {uc}")
        print(f"V: I:{si/1024:.2f}K O:{so/1024:.2f}K")
        tbi = 0
        tbo = 0

async def sc(t, p=b''):
    global cw
    if cw and not cw.is_closing():
        try:
            h = struct.pack('!BI', t, len(p))
            cw.write(h + p)
            await cw.drain()
        except: cw = None

async def fs(r, w, d):
    global tbi, tbo
    try:
        while True:
            dt = await r.read(32768)
            if not dt: break
            if d == 'i': tbi += len(dt)
            else: tbo += len(dt)
            w.write(dt)
            await w.drain()
    except: pass
    finally: w.close()

async def bt(cid):
    try:
        lr, lw = await asyncio.open_connection(h2, p2)
        tr, tw = await asyncio.open_connection(h1, p1)
        tw.write(b'DATA' + cid)
        await tw.drain()
        t1 = asyncio.create_task(fs(lr, tw, 'o'))
        t2 = asyncio.create_task(fs(tr, lw, 'i'))
        await asyncio.gather(t1, t2)
    except: pass

class UC(asyncio.DatagramProtocol):
    def __init__(self, sid): self.sid = sid
    def connection_made(self, t): self.t = t
    def datagram_received(self, d, a):
        global tbo
        tbo += len(d)
        p = struct.pack('!I', self.sid) + d
        asyncio.create_task(sc(c2, p))

async def rc():
    global cw, tbi
    asyncio.create_task(sl())
    while True:
        try:
            print(f"C: {h1}:{p1}")
            r, w = await asyncio.open_connection(h1, p1)
            w.write(b'CTRL')
            await w.drain()
            cw = w
            print("OK")
            while True:
                h = await r.read(5)
                if len(h) < 5: break
                t, l = struct.unpack('!BI', h)
                p = await r.readexactly(l)
                if t == c1:
                    asyncio.create_task(bt(p))
                elif t == c2:
                    sid, = struct.unpack('!I', p[:4])
                    dt = p[4:]
                    tbi += len(dt)
                    if sid not in us:
                        l = asyncio.get_running_loop()
                        t, pr = await l.create_datagram_endpoint(lambda: UC(sid), remote_addr=(h2, p2))
                        us[sid] = (t, pr)
                    t, _ = us[sid]
                    t.sendto(dt)
        except: pass
        print("R...")
        cw = None
        for t, p in us.values(): t.close()
        us.clear()
        await asyncio.sleep(3)

if __name__ == '__main__':
    try: asyncio.run(rc())
    except: pass
