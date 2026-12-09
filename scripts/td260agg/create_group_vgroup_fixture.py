#!/usr/bin/env python3
"""Provision the isolated 2.6 multi-vgroup GROUP BY fixture."""

import os
import subprocess
import tempfile


container = os.environ.get("TD260_CONTAINER", "td-go-td260")
database = os.environ.get("TD260_GROUP_DB", "tdgo_p2_vg_probe")
password = os.environ.get("TD260_PASSWORD", "taosdata")
table_count = 1005

sql = [
    f"create database if not exists {database} keep 3650 precision 'ms';",
    f"use {database};",
    "create stable if not exists meters (ts timestamp, voltage int) tags (bucket int);",
    "create stable if not exists p3meters (ts timestamp, current int) tags (bucket int);",
]
for index in range(table_count):
    bucket = index % 2
    voltage = 221 if bucket == 0 else 231
    sql.append(
        f"insert into c{index:04d} using meters tags ({bucket}) "
        f"values (1796600000001, {voltage}) (1796600001001, {voltage});"
    )
    sql.append(
        f"insert into p3c{index:04d} using p3meters tags ({bucket}) "
        f"values (1796600000001, {index}) (1796600001001, {index});"
    )

with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".sql") as script:
    script.write("\n".join(sql))
    script.flush()
    remote = f"/tmp/{database}-group-vgroup.sql"
    subprocess.run(["docker", "cp", script.name, f"{container}:{remote}"], check=True)
    load = subprocess.run(
        ["docker", "exec", "-i", container, "taos", "-u", "root", "-p", "-f", remote],
        input=password + "\n",
        text=True,
        capture_output=True,
        check=True,
    )
    print("\n".join(load.stdout.splitlines()[-8:]))

show = subprocess.run(
    ["docker", "exec", "-i", container, "taos", "-u", "root", "-p", "-d", database, "--commands=show vgroups"],
    input=password + "\n",
    text=True,
    capture_output=True,
    check=True,
)
print("\n".join(show.stdout.splitlines()[-8:]))
