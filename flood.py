#!/usr/bin/env python3
import asyncio, time, sys, collections, subprocess
import aiohttp

URL   = "https://controledu.com/plataforma/"
DATA  = {"usuario": "admin", "password": "x"}
HDRS  = {"Content-Type": "application/x-www-form-urlencoded",
         "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}

CONC    = int(sys.argv[1]) if len(sys.argv) > 1 else 300
DUR     = int(sys.argv[2]) if len(sys.argv) > 2 else 900
TIMEOUT = float(sys.argv[3]) if len(sys.argv) > 3 else 8.0

stats = collections.Counter()
t0 = time.time()

async def worker(session, sem, deadline):
    while time.time() < deadline:
        async with sem:
            try:
                async with session.post(URL, data=DATA, headers=HDRS,
                                        allow_redirects=False,
                                        timeout=aiohttp.ClientTimeout(total=TIMEOUT)) as r:
                    await r.read()
                    stats[r.status] += 1
            except asyncio.TimeoutError:
                stats["timeout"] += 1
            except asyncio.CancelledError:
                raise
            except Exception as e:
                stats[type(e).__name__] += 1

def summary():
    el = max(time.time() - t0, 0.001)
    total = sum(stats.values())
    print("\n--- resumen ---")
    print(f"duración: {el:.1f}s  completadas: {total}  media: {total/el:.1f} req/s")
    ok = stats.get(302, 0) + stats.get(200, 0)
    if total:
        print(f"éxito: {ok} ({100*ok/total:.1f}%)  fallo: {100*(total-ok)/total:.1f}%")
    for k, v in sorted(stats.items(), key=str):
        print(f"  {k}: {v}")

async def report(deadline):
    while time.time() < deadline:
        await asyncio.sleep(2)
        el = time.time() - t0
        total = sum(stats.values())
        print(f"[{el:6.1f}s] {total/el:7.1f} req/s  " +
              " ".join(f"{k}={v}" for k, v in sorted(stats.items(), key=str)),
              flush=True)

async def main():
    if subprocess.run(["curl","-sS","--connect-timeout","6","-o","/dev/null",URL]).returncode != 0:
        print("Preflight falló, sigo igual.")
    else:
        print("Preflight OK.")
    print(f"Arrancando: {CONC} conexiones durante {DUR}s.")
    deadline = time.time() + DUR
    sem = asyncio.Semaphore(CONC)
    conn = aiohttp.TCPConnector(limit=CONC, limit_per_host=CONC, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=conn) as s:
        tasks = [asyncio.create_task(worker(s, sem, deadline)) for _ in range(CONC)]
        rep = asyncio.create_task(report(deadline))
        try:
            await asyncio.gather(*tasks, rep)
        except asyncio.CancelledError:
            pass

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    summary()
