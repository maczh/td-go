#!/usr/bin/env python3
"""Round 2: pin down the exact 2.6 spellings the first pass mis-guessed."""
import base64
import json
import urllib.request

AUTH = "root:taosdata"
BASE = "http://127.0.0.1:6341/rest/sql"


def sql(stmt, db=None):
    url = BASE + ("/" + db if db else "")
    req = urllib.request.Request(url, data=stmt.encode())
    req.add_header("Authorization", "Basic " + base64.b64encode(AUTH.encode()).decode())
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def run(stmt, db=None):
    try:
        res = sql(stmt, db)
    except Exception as e:
        print(f"FAIL  conn  {stmt!r}: {e}")
        return None
    if res.get("status") == "succ":
        rows = res.get("rows", 0)
        data = res.get("data", [])
        tail = ""
        if rows:
            head = [h[0] for h in res.get("column_meta", [])]
            tail = f"  cols={head} first={data[0] if data else None}"
        print(f"OK    [{rows:>3} rows] {stmt}{tail}")
        return data
    print(f"ERR       {stmt}\n          -> {res.get('desc')}")
    return None


def main():
    db = "td260r2"
    run(f"create database if not exists {db} keep 365 days 10 blocks 4 update 1")
    run(f"create stable if not exists {db}.m (ts timestamp, cur float, volt int) "
        f"tags (loc binary(16), gid int)")
    run(f"create table {db}.d1 using {db}.m tags('beijing',1)")
    run(f"create table {db}.d2 using {db}.m tags('shanghai',2)")
    run(f"insert into {db}.d1 values (now-9m,1,220) (now-8m,2,221) (now-7m,3,222) (now-5m,4,223)")
    run(f"insert into {db}.d2 values (now-9m,10,230) (now-4m,11,231)")

    print("== auto-create insert spellings ==")
    run(f"insert into {db}.d3 using {db}.m tags('gz',3) values (now-3m, 20, 240)")
    run(f'insert into {db}.d4 using {db}.m tags("gz",3) values (now-3m, 20, 240)')
    run(f"insert into {db}.d5 using{db}.m tags('gz',3) values (now-3m, 20, 240)")

    print("== interval without _wend ==")
    run("select _wstart, avg(cur) from d1 interval(2m)", db=db)
    run("select _wstart, _wend, avg(cur) from d1 interval(2m)", db=db)

    print("== fill with explicit range ==")
    lo, hi = "2026-12-05 00:00:00", "2026-12-06 00:00:00"
    for f in ["fill(prev)", "fill(next)", "fill(null)", "fill(linear)", "fill(value,-1)", "fill(none)"]:
        run(f"select _wstart, avg(cur) from d1 where ts >= '{lo}' and ts <= '{hi}' interval(2m) {f}", db=db)
    run(f"select _wstart, last_row(cur) from d1 where ts >= '{lo}' and ts <= '{hi}' interval(2m) fill(prev)", db=db)

    print("== windows on a child table ==")
    run("select _wstart, _wend, count(*) from d1 session(ts, 2m)", db=db)
    run("select _wstart, count(*) from d1 session(ts, 2m)", db=db)
    run("select _wstart, count(*) from d1 state_window(volt)", db=db)
    run("select _wstart, count(*) from d2 state_window(gid)", db=db)

    print("== percentile family ==")
    run("select percentile(cur, 50) from d1", db=db)
    run("select apercentile(cur, 50) from d1", db=db)
    run("select percentile(cur, 50), apercentile(cur, 50) from d1", db=db)
    run("select percentile(cur, 50) from m", db=db)  # super table, single func

    print("== derivative spellings ==")
    run("select derivative(cur, 1m) from d1", db=db)
    run("select derivative(cur, 60s) from d1", db=db)
    run("select derivative(cur) from d1", db=db)
    run("select derivative(cur, 1m, 0) from d1", db=db)

    print("== other functions ==")
    run("select hyperloglog(cur) from d1", db=db)
    run("select hyperloglog(gid) from m", db=db)
    run("select avg(cur) from d1 interval(2m) interpolate(prev)", db=db)
    run("select avg(cur) from d1 interval(2m) interpolate(linear)", db=db)
    run("select avg(cur) from d1 interval(2m) interpolate(value, 0)", db=db)
    run("select _wstart, interpolate(avg(cur)) from d1 interval(2m)", db=db)

    print("== drop stable ==")
    run("drop stable if exists m", db=db)
    run(f"drop stable if exists {db}.m")
    run(f"drop database if exists {db}")


if __name__ == "__main__":
    main()
