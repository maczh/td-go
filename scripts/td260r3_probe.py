#!/usr/bin/env python3
"""Round 3: fill the REST coverage matrix for 2.6 -- bulk insert, NULLs,
joins, subqueries, index DDL, and the remaining time-series functions."""
import base64
import json
import urllib.request

AUTH = "root:taosdata"
BASE = "http://127.0.0.1:6341/rest/sql"


def sql(stmt, db=None):
    url = BASE + ("/" + db if db else "")
    req = urllib.request.Request(url, data=stmt.encode())
    req.add_header("Authorization", "Basic " + base64.b64encode(AUTH.encode()).decode())
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def run(stmt, db=None, quiet=False):
    try:
        res = sql(stmt, db)
    except Exception as e:
        print(f"FAIL  conn  {stmt!r}: {e}")
        return None
    if res.get("status") == "succ":
        rows = res.get("rows", 0)
        data = res.get("data", [])
        tail = ""
        if rows and not quiet:
            head = [h[0] for h in res.get("column_meta", [])]
            tail = f"  cols={head} first={data[0] if data else None}"
        print(f"OK    [{rows:>4} rows] {stmt}{tail}")
        return data
    print(f"ERR       {stmt}\n          -> {res.get('desc')}")
    return None


def main():
    db = "td260r3"
    run(f"create database if not exists {db} keep 365 days 10 blocks 4 update 1")
    run(f"create stable if not exists {db}.m (ts timestamp, cur float, volt int, note nchar(32)) "
        f"tags (loc binary(16), gid int)")
    run(f"create table {db}.d1 using {db}.m tags('bj',1)")
    run(f"create table {db}.d2 using {db}.m tags('sh',2)")

    print("== insert: bulk 1000 rows, one statement ==")
    base_ms = 1700000000000
    rows = " ".join(f"(now-{900-i}s, {i}.5, 220+{i//100}, NULL)" for i in range(900))
    run(f"insert into {db}.d1 values {rows}", db=db, quiet=True)
    run("select count(*) from d1", db=db)

    print("== insert: NULL handling ==")
    run(f"insert into {db}.d1 values (now-1s, NULL, NULL, 'hi')")
    run("select count(note), count(cur), count(volt) from d1", db=db)

    print("== insert: column-list form and explicit db ==")
    run(f"insert into {db}.d1 (ts, cur) values (now, 5.5)")

    print("== query: order/limit/offset ==")
    run("select ts, cur from d1 order by ts asc limit 3 offset 5", db=db)
    run("select loc, count(*) from m group by loc limit 1", db=db)
    run("select last(cur), first(cur) from d1", db=db)
    run("select ts, cur from d1 order by ts desc limit 1", db=db)

    print("== query: joins and subqueries (expected unsupported in 2.6) ==")
    run("select * from d1 a, d2 b where a.ts = b.ts", db=db)
    run("select * from (select ts, cur from d1)", db=db)

    print("== DDL: index and schema ==")
    run("create index idx_loc on m(loc)", db=db)
    run("show indexes", db=db)
    run("show create stable m", db=db)
    run("show dnodes", db=db)
    run("show vgroups", db=db)
    run("show connections", db=db)

    print("== time-series functions: the rest ==")
    run("select leastsquares(cur, 1, 1) from d1", db=db)
    run("select mode(volt) from d1", db=db)
    run("select state_count(volt), state_duration(volt) from d1", db=db)
    run("select window_offset from d1 interval(1m)", db=db)
    run("select top(volt, 3), bottom(volt, 3) from d1", db=db)
    run("select avg(cur) from d1 interval(1m) sliding(30s)", db=db, quiet=True)
    run("select count(*) from d1 interval(1n)", db=db)
    run("select count(*) from d1 interval(1y)", db=db)
    run("select _qtime, count(*) from d1 interval(1m) where ts >= now-30m and ts <= now", db=db)

    print("== cleanup ==")
    run("drop stable if exists m", db=db)
    run(f"drop database if exists {db}")


if __name__ == "__main__":
    main()
