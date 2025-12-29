import asyncio
import struct
import uuid
import time

p1 = 10000
p2 = 13389
h1 = '0.0.0.0'

c1 = 0x01
c2 = 0x02
c3 = 0x03

cw = None
pc = {}
us = {}
usr = {}
ut = None
nid = 1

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
        tc = len(pc)
        uc = len(us)
        print(f"S: {cs} | T: {tc} | U: {uc}")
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
        except:
            cw = None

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

async def htc(r, w):
    global cw, tbo
    try:
        h = await r.read(4)
        if not h:
            w.close()
            return
        if h == b'CTRL':
            print(f"C: {w.get_extra_info('peername')}")
            if cw:
                try: cw.close()
                except: pass
            cw = w
            try:
                while True:
                    h = await r.read(5)
                    if len(h) < 5: break
                    t, l = struct.unpack('!BI', h)
                    p = await r.readexactly(l)
                    if t == c2:
                        sid, = struct.unpack('!I', p[:4])
                        dt = p[4:]
                        a = usr.get(sid)
                        if a and ut:
                            ut.sendto(dt, a)
                            tbo += len(dt)
                    elif t == c3: pass
            except: pass
            finally:
                if cw == w: cw = None
                w.close()
        elif h == b'DATA':
            cid = await r.read(16)
            if len(cid) != 16:
                w.close()
                return
            if cid in pc:
                f = pc[cid]
                if not f.done(): f.set_result((r, w))
                else: w.close()
            else: w.close()
        else: w.close()
    except: w.close()

async def hut(r, w):
    global cw
    if not cw:
        w.close()
        return
    cid = uuid.uuid4().bytes
    print(f"U: {cid.hex()[:8]}")
    f = asyncio.Future()
    pc[cid] = f
    await sc(c1, cid)
    try:
        tr, tw = await asyncio.wait_for(f, timeout=10)
        del pc[cid]
        t1 = asyncio.create_task(fs(r, tw, 'i'))
        t2 = asyncio.create_task(fs(tr, w, 'o'))
        await asyncio.gather(t1, t2)
    except: pass
    finally:
        if cid in pc: del pc[cid]
        w.close()

class UP(asyncio.DatagramProtocol):
    def connection_made(self, t):
        global ut
        ut = t
        print(f"U L: {p2}")
    def datagram_received(self, d, a):
        global nid, tbi
        if not cw: return
        tbi += len(d)
        sid = us.get(a)
        if sid is None:
            sid = nid
            nid += 1
            us[a] = sid
            usr[sid] = a
        p = struct.pack('!I', sid) + d
        asyncio.create_task(sc(c2, p))

async def main():
    asyncio.create_task(sl())
    ts = await asyncio.start_server(htc, h1, p1)
    print(f"T L: {p1}")
    usv = await asyncio.start_server(hut, h1, p2)
    print(f"U T L: {p2}")
    l = asyncio.get_running_loop()
    await l.create_datagram_endpoint(lambda: UP(), local_addr=(h1, p2))
    async with ts, usv:
        await asyncio.gather(ts.serve_forever(), usv.serve_forever())

if __name__ == '__main__':
    try: asyncio.run(main())
    except: pass
