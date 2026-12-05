#!/usr/bin/env python3
"""TDengine 2.6 DDL/DML/query pass over the adapter's REST route.

2.6 syntax notes baked in (each divergence from 3.x found empirically):
  - no PRECISION on create database (millisecond only)
  - binary/nchar sizes need parentheses: binary(32), not binary 32
  - no PARTITION BY in queries
  - REST has no session state: the database goes in the URL, `use` is a no-op

Every statement is reported separately: ok / err with the server's own
message, so the run doubles as a 2.6-vs-3.x SQL compatibility log.
"""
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
    db = "td260rest"

    print("======== connection ========")
    run("select server_version()")
    run("show databases")

    print("======== DDL ========")
    run(f"create database if not exists {db} keep 365 days 10 blocks 4 update 1")
    run(f"create stable if not exists {db}.meters (ts timestamp, cur float, volt int, phase float) "
        f"tags (loc binary(32), groupid int)")
    run(f"create table {db}.d1 using {db}.meters tags ('beijing', 1)")
    run(f"create table {db}.d2 using {db}.meters tags ('shanghai', 2)")
    run(f"create table if not exists {db}.plain (ts timestamp, val double)")
    run("show stables", db=db)
    run("show tables", db=db)
    run("describe meters", db=db)
    run(f"alter stable {db}.meters add tag region binary(16)")
    run(f"alter table {db}.d1 set tag region='north'")
    run(f"alter table {db}.d1 add column note nchar(16)")
    run("describe meters", db=db)
    run(f"drop table if exists {db}.nosuch", db=db)

    print("======== DML ========")
    run(f"insert into {db}.d1 values (now-10m, 10.3, 220, 0.31) (now-9m, 11.4, 221, 0.32) (now-8m, 12.1, 222, 0.33)")
    run(f"insert into {db}.d2 values (now-10m, 20.1, 230, 0.41) (now-9m, 21.2, 231, 0.42)")
    # multi-table in one statement, a 2.x staple
    run(f"insert into {db}.d1 values (now-7m, 13.5, 223, 0.34) {db}.d2 values (now-8m, 22.3, 232, 0.43)")
    # duplicate ts overwrite (update 1)
    run(f"insert into {db}.d1 values (now-10m, 99.9, 220, 0.31)")
    run(f"insert into {db}.plain values (now-1m, 3.14)")
    # auto-create child on insert
    run(f"insert into {db}.d3 using {db}.meters tags ('guangzhou', 3) values (now-5m, 30.7, 240, 0.5)")

    print("======== query: basic ========")
    run("select count(*) from meters", db=db)
    run("select * from d1 order by ts desc limit 2", db=db)
    run("select loc, groupid, region from d1", db=db)
    run("select first(cur), last(cur), min(cur), max(cur), sum(volt), avg(phase) from meters", db=db)
    run("select count(*) from meters where loc = 'beijing'", db=db)
    run("select groupid, count(*) from meters group by groupid", db=db)
    run("select tbname, count(*) from meters group by tbname", db=db)
    run("select distinct loc from meters", db=db)
    run("select last_row(cur) from meters group by tbname", db=db)

    print("======== query: time windows ========")
    run("select _wstart, _wend, avg(cur) from meters interval(2m)", db=db)
    run("select _wstart, avg(cur) from meters interval(2m) sliding(1m)", db=db)
    run("select _wstart, last_row(cur) from meters interval(2m) fill(prev)", db=db)
    run("select _wstart, avg(cur) from meters interval(2m) fill(value, -1)", db=db)
    run("select _wstart, avg(cur) from meters interval(2m) fill(linear)", db=db)
    run("select _wstart, avg(cur) from meters interval(2m) fill(next)", db=db)
    run("select _wstart, count(*) from meters session(ts, 1m)", db=db)
    run("select _wstart, _wend, count(*) from meters session(ts, 1m)", db=db)
    run("select _wstart, count(*) from meters state_window(volt)", db=db)
    run("select _wstart, count(*) from meters state_window(groupid)", db=db)

    print("======== query: time-series functions ========")
    run("select top(cur, 2) from meters", db=db)
    run("select bottom(cur, 2) from meters", db=db)
    run("select percentile(cur, 50), apercentile(cur, 50) from meters", db=db)
    run("select stddev(cur) from meters", db=db)
    run("select median(cur) from meters", db=db)
    run("select spread(cur) from meters", db=db)
    run("select diff(cur) from d1", db=db)
    run("select elapsed(ts) from d1", db=db)
    run("select twa(cur) from d1", db=db)
    run("select csum(volt) from d1", db=db)
    run("select mavg(cur, 2) from d1", db=db)
    run("select derivative(cur, 1m) from d1", db=db)
    run("select hyperloglog(loc) from meters", db=db)
    run("select interpolate(avg(cur)) from meters interval(1m)", db=db)

    print("======== cleanup ========")
    run("drop stable if exists meters cascade", db=db)
    run(f"drop table if exists {db}.plain", db=db)
    run(f"drop database if exists {db}")
    run("show databases")


if __name__ == "__main__":
    main()
