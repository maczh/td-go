package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func mn(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func diff(a, b []byte, label string) {
	fmt.Printf("%s: len a=%d b=%d\n", label, len(a), len(b))
	n := mn(len(a), len(b))
	regions := 0
	i := 0
	for i < n && regions < 10 {
		if a[i] != b[i] {
			j := i
			for j < n && a[j] != b[j] {
				j++
			}
			fmt.Printf("  @%d..%d enc=%x cap=%x\n", i, j, a[i:mn(j+4, n)], b[i:mn(j+4, n)])
			regions++
			i = j
		}
		i++
	}
	if len(a) != len(b) {
		fmt.Printf("  length differs\n")
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := proto.DialLegacyAuth(ctx, "127.0.0.1:6430", "root", "taosdata")
	if err != nil {
		fmt.Fprintln(os.Stderr, "dial:", err)
		os.Exit(1)
	}
	defer c.Close()
	cr, err := c.ConnectLegacy(ctx, proto.LegacyConnectReq{ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "offprobe", PID: int32(os.Getpid())})
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	d20 := struct {
		Uid      uint64
		Tid      int32
		VGroupID int32
	}{2251799880912735, 4, 8}
	metas, vgs, err := c.TablesMeta(ctx, []string{cr.AccountID + ".tdgo_fan6.m6"})
	if err != nil {
		fmt.Fprintln(os.Stderr, "meta m6:", err)
		os.Exit(1)
	}
	fmt.Printf("m6 uid=%d vgroups=%v\n", metas[0].Uid, vgs[0].VGroups)

	ts := proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8}
	cur := proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeFloat), Bytes: 4}

	child, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: d20.VGroupID, UID: d20.Uid, TID: d20.Tid,
		Cols: []proto.LegacyQueryCol{ts, cur}, Order: 1, Limit: 3, Offset: 4,
		SQL: "select ts, cur from tdgo_fan6.d20 order by ts asc limit 3 offset 4;",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "enc child:", err)
		os.Exit(1)
	}
	cap0, _ := os.ReadFile("/tmp/cap4/offg/q0.bin")
	diff(child, cap0, "child-limit-offset q0")

	cap1, _ := os.ReadFile("/tmp/cap4/offg/q1.bin")
	for _, ord := range []int16{1, 0} {
		li, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, TID: 0,
			Cols: []proto.LegacyQueryCol{ts, cur}, StableScan: true, Order: ord, Limit: 3,
			SQL: "select ts, cur from tdgo_fan6.m6 limit 3;",
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "enc limit-only:", err)
			continue
		}
		diff(li, cap1, fmt.Sprintf("stable-limit-only q1 order=%d", ord))
	}

	cap2, _ := os.ReadFile("/tmp/cap4/offg/q2.bin")
	li, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, TID: 0,
		Cols: []proto.LegacyQueryCol{ts, cur}, StableScan: true, OrderBy: true, IncludeTbname: true, Order: 1, Limit: 4,
		SQL: "select tbname, ts, cur from tdgo_fan6.m6 order by ts limit 4;",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "enc tbname-order:", err)
	} else {
		diff(li, cap2, "tbname-ordered q2")
	}
	capL1, _ := os.ReadFile("/tmp/cap4/log/q0.bin")
	l1, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, TID: 0,
		Cols: []proto.LegacyQueryCol{ts, cur}, StableScan: true, Order: 1, Limit: 4, Offset: 3,
		SQL: "select ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "enc lo-leg1:", err)
	} else {
		diff(l1, capL1, "stable-limit-offset leg1 log/q0")
	}
	capN, _ := os.ReadFile("/tmp/cap4/tb2g/q0.bin")
	ln, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, TID: 0,
		Cols: []proto.LegacyQueryCol{ts, cur}, StableScan: true, OrderBy: true, IncludeTbname: true, Order: 1,
		SQL: "select tbname, ts, cur from tdgo_fan6.m6 order by ts;",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "enc tb-nolimit:", err)
	} else {
		diff(ln, capN, "tbname-ordered-nolimit tb2g/q0")
	}
	capD, _ := os.ReadFile("/tmp/cap4/tb2g/q3.bin")
	vol := proto.LegacyQueryCol{ColID: 2, Type: int16(proto.LegacyTypeInt), Bytes: 4}
	ld, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, TID: 0,
		Cols: []proto.LegacyQueryCol{ts, vol}, StableScan: true, OrderBy: true, IncludeTbname: true, Order: 2, Limit: 3,
		SQL: "select tbname, ts, vol from tdgo_fan6.m6 order by ts desc limit 3;",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "enc tb-desc-limit:", err)
	} else {
		diff(ld, capD, "tbname-desc-limit tb2g/q3")
	}
	tblogCases := []struct {
		file string
		vg   int32
		in   proto.LegacyQueryInput
	}{
		{"/tmp/cap4/tblog/q0.bin", vgs[0].VGroups[0].ID, proto.LegacyQueryInput{
			UID: metas[0].Uid, StableScan: true, IncludeTbname: true, Order: 1, Limit: 3,
			Cols: []proto.LegacyQueryCol{ts, cur},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 3;",
		}},
		{"/tmp/cap4/tblog/q1.bin", vgs[0].VGroups[0].ID, proto.LegacyQueryInput{
			UID: metas[0].Uid, StableScan: true, IncludeTbname: true, Order: 1, Limit: 7,
			Cols: []proto.LegacyQueryCol{ts, cur},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		{"/tmp/cap4/tblog/q2.bin", vgs[0].VGroups[1].ID, proto.LegacyQueryInput{
			UID: metas[0].Uid, StableScan: true, IncludeTbname: true, Order: 1, Limit: 3,
			Cols: []proto.LegacyQueryCol{ts, cur},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		{"/tmp/cap4/tblog/q3.bin", vgs[0].VGroups[0].ID, proto.LegacyQueryInput{
			UID: metas[0].Uid, StableScan: true, IncludeTbname: true, Order: 1, Limit: 4, Offset: 3,
			Cols: []proto.LegacyQueryCol{ts, cur},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
		{"/tmp/cap4/tblog/q4.bin", vgs[0].VGroups[1].ID, proto.LegacyQueryInput{
			UID: metas[0].Uid, StableScan: true, IncludeTbname: true, Order: 1, Limit: 3,
			Cols: []proto.LegacyQueryCol{ts, cur},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
	}
	stdMeta, err := c.TableMeta(ctx, cr.AccountID+".tdgo_fan6.off10", false, nil)
	if err == nil {
		stdCols := []proto.LegacyQueryCol{{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 5, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}}
		s0, e0 := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: stdMeta.VGroupID, UID: stdMeta.Uid, TID: stdMeta.Tid, Cols: stdCols, Aggregate: true, Order: 1,
			SQL: "select stddev(cur) from tdgo_fan6.off10;",
		})
		if e0 != nil {
			fmt.Println("enc stddev:", e0)
		} else {
			capS, _ := os.ReadFile("/tmp/cap4/std/q0.bin")
			diff(s0, capS, "stddev std/q0")
			capS2, _ := os.ReadFile("/tmp/cap4/std2/q0.bin")
			s2, e2 := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
				VGroupId: stdMeta.VGroupID, UID: stdMeta.Uid, TID: stdMeta.Tid, Cols: stdCols, Aggregate: true, Order: 1,
				Skey: 1796544950003, Ekey: 1796544950007, // the parser folds ts < X to X-1
				SQL: "select stddev(cur) from tdgo_fan6.off10 where ts >= 1796544950003 and ts < 1796544950008;",
			})
			if e2 != nil {
				fmt.Println("enc stddev-win:", e2)
			} else {
				diff(s2, capS2, "stddev std2/q0")
			}
		}
		stdBoth := []proto.LegacyQueryCol{
			{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 5, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4},
			{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 0, ColType: int16(proto.LegacyTypeTime), ColBytes: 8},
		}
		s1, e1 := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: stdMeta.VGroupID, UID: stdMeta.Uid, TID: stdMeta.Tid, Cols: stdBoth, Aggregate: true, Order: 1,
			SQL: "select stddev(cur), count(*) from tdgo_fan6.off10;",
		})
		if e1 != nil {
			fmt.Println("enc stddev-count:", e1)
		} else {
			capS1, _ := os.ReadFile("/tmp/cap4/std/q1.bin")
			diff(s1, capS1, "stddev+count std/q1")
		}
	} else {
		fmt.Println("meta off10:", err)
	}
	spTs := proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 13, ColType: int16(proto.LegacyTypeTime), ColBytes: 8}
	spTsBin := spTs
	spTsBin.Type = 8
	spTsBin.Bytes = 24
	for _, tc := range []struct {
		file string
		in   proto.LegacyQueryInput
	}{
		{"/tmp/cap4/sp/q0.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{spTs}, Aggregate: true, Order: 1,
			SQL: "select spread(ts) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/sp/q2.bin", proto.LegacyQueryInput{
			VGroupId: vgs[0].VGroups[0].ID, UID: metas[0].Uid, Cols: []proto.LegacyQueryCol{spTsBin}, StableScan: true, Aggregate: true, Order: 1,
			SQL: "select spread(ts) from tdgo_fan6.m6;",
		}},
		{"/tmp/cap4/sp/q3.bin", proto.LegacyQueryInput{
			VGroupId: vgs[0].VGroups[2].ID, UID: metas[0].Uid, Cols: []proto.LegacyQueryCol{spTsBin}, StableScan: true, Aggregate: true, Order: 1,
			SQL: "select spread(ts) from tdgo_fan6.m6;",
		}},
	} {
		got, e := proto.EncodeLegacyQuery(tc.in)
		if e != nil {
			fmt.Println("enc spread:", tc.file, e)
			continue
		}
		capS, _ := os.ReadFile(tc.file)
		diff(got, capS, "spread "+tc.file)
	}
	twaCol := proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 14, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}
	tw0, e14 := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{twaCol}, Aggregate: true, Order: 1,
		TimeWindowInterpo: true,
		SQL:               "select twa(cur) from tdgo_fan6.off10;",
	})
	if e14 != nil {
		fmt.Println("enc twa:", e14)
	} else {
		capT, _ := os.ReadFile("/tmp/cap4/twa/q0.bin")
		diff(tw0, capT, "twa q0")
	}
	tw1, e15 := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: 8, UID: 2251799880916913, TID: 4, Aggregate: true, Order: 1, TimeWindowInterpo: true,
		Cols: []proto.LegacyQueryCol{
			twaCol,
			{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 0, ColType: int16(proto.LegacyTypeTime), ColBytes: 8},
		},
		SQL: "select twa(cur), count(*) from tdgo_fan6.off10;",
	})
	if e15 != nil {
		fmt.Println("enc twa-count:", e15)
	} else {
		capT1, _ := os.ReadFile("/tmp/cap4/twa/q1.bin")
		diff(tw1, capT1, "twa+count q1")
	}
	rowBase := func(cols []proto.LegacyQueryCol, sql string, agg bool) proto.LegacyQueryInput {
		return proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: cols,
			Aggregate: agg, Order: 1, RowScan: !agg, SQL: sql,
		}
	}
	diffCol2 := proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeFloat), Bytes: 4, Fn: 24, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}
	for _, tc := range []struct {
		file string
		in   proto.LegacyQueryInput
	}{
		{"/tmp/cap4/row/q0.bin", rowBase([]proto.LegacyQueryCol{diffCol2}, "select diff(cur) from tdgo_fan6.off10;", false)},
		{"/tmp/cap4/row/q0.bin", rowBase([]proto.LegacyQueryCol{
			{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8},
			diffCol2,
		}, "select ts, diff(cur) from tdgo_fan6.off10;", false)},
		{"/tmp/cap4/row/q1.bin", rowBase([]proto.LegacyQueryCol{
			{ColID: 2, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Fn: 33, ColType: int16(proto.LegacyTypeInt), ColBytes: 4},
		}, "select csum(vol) from tdgo_fan6.off10;", false)},
		{"/tmp/cap4/row/q2.bin", rowBase([]proto.LegacyQueryCol{
			{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Fn: 34, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4, ParamK: 3},
		}, "select mavg(cur,3) from tdgo_fan6.off10;", false)},
		{"/tmp/cap4/row/q3.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Aggregate: true, Order: 1, TimeWindowInterpo: true,
			Cols: []proto.LegacyQueryCol{{ColID: 0, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 37, ColType: int16(proto.LegacyTypeTime), ColBytes: 8}},
			SQL:  "select elapsed(ts) from tdgo_fan6.off10;",
		}},
	} {
		got, err := proto.EncodeLegacyQuery(tc.in)
		if err != nil {
			fmt.Println("enc row:", tc.file, err)
			continue
		}
		capR, _ := os.ReadFile(tc.file)
		diff(got, capR, "row "+tc.file)
		_ = os.WriteFile("/tmp/cap4/row/enc_"+tc.file[len("/tmp/cap4/row/"):], got, 0o644)
	}
	pctBase := func(fn int16, col proto.LegacyQueryCol, sql string) proto.LegacyQueryInput {
		col.Agg, col.Fn, col.ParamD = true, fn, 50
		return proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{col},
			Aggregate: true, Order: 1, SQL: sql,
		}
	}
	for _, tc := range []struct {
		file string
		in   proto.LegacyQueryInput
	}{
		{"/tmp/cap4/perc/q0.bin", pctBase(6, proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}, "select percentile(cur,50) from tdgo_fan6.off10;")},
		{"/tmp/cap4/perc/q1.bin", pctBase(6, proto.LegacyQueryCol{ColID: 2, Type: int16(proto.LegacyTypeDouble), Bytes: 8, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}, "select percentile(vol,50) from tdgo_fan6.off10;")},
		{"/tmp/cap4/perc/q2.bin", pctBase(7, proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}, "select apercentile(cur,50) from tdgo_fan6.off10;")},
		{"/tmp/cap4/mode/q0.bin", proto.LegacyQueryInput{
			VGroupId: 6, UID: 1688849877061629, TID: 1, Cols: []proto.LegacyQueryCol{{ColID: 1, Type: int16(proto.LegacyTypeFloat), Bytes: 4, Agg: true, Fn: 40, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}},
			Aggregate: true, Order: 1, SQL: "select mode(cur) from tdgo_fan6.d1;",
		}},
		{"/tmp/cap4/mode/q1.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799847287836, TID: 2, Cols: []proto.LegacyQueryCol{{ColID: 1, Type: int16(proto.LegacyTypeBinary), Bytes: 18, Agg: true, Fn: 40, ColType: int16(proto.LegacyTypeBinary), ColBytes: 18}},
			Aggregate: true, Order: 1, SQL: "select mode(note) from tdgo_fan6.d10;",
		}},
		{"/tmp/cap4/mode/q2.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{{ColID: 2, Type: int16(proto.LegacyTypeInt), Bytes: 4, Agg: true, Fn: 40, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}},
			Aggregate: true, Order: 1, SQL: "select mode(vol) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/hll/q0.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{{ColID: 1, Type: int16(proto.LegacyTypeUBigInt), Bytes: 8, Agg: true, Fn: 50, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}},
			Aggregate: true, Order: 1, SQL: "select hyperloglog(cur) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/hll/q1.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{{ColID: 2, Type: int16(proto.LegacyTypeUBigInt), Bytes: 8, Agg: true, Fn: 50, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}},
			Aggregate: true, Order: 1, SQL: "select hyperloglog(vol) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/hll/q2.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4,
			Cols: []proto.LegacyQueryCol{
				{ColID: 1, Type: int16(proto.LegacyTypeUBigInt), Bytes: 8, Agg: true, Fn: 50, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4},
				{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, ColType: int16(proto.LegacyTypeTime), ColBytes: 8},
			},
			Aggregate: true, Order: 1, SQL: "select hyperloglog(cur), count(*) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/perc/q3.bin", func() proto.LegacyQueryInput {
			in := pctBase(6, proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}, "select percentile(cur,50), count(*) from tdgo_fan6.off10;")
			in.Cols = append(in.Cols, proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, ColType: int16(proto.LegacyTypeTime), ColBytes: 8})
			return in
		}()},
		{"/tmp/cap4/lst/q0.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{{ColID: 1, Type: int16(proto.LegacyTypeBinary), Bytes: 128, Agg: true, Fn: 15, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4, ParamD: 0, ParamD2: 1}},
			Aggregate: true, Order: 1, SQL: "select leastsquares(cur,0,1) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/lst/q1.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: []proto.LegacyQueryCol{{ColID: 2, Type: int16(proto.LegacyTypeBinary), Bytes: 128, Agg: true, Fn: 15, ColType: int16(proto.LegacyTypeInt), ColBytes: 4, ParamD: 1, ParamD2: 2}},
			Aggregate: true, Order: 1, SQL: "select leastsquares(vol,1,2) from tdgo_fan6.off10;",
		}},
		{"/tmp/cap4/lst/q2.bin", proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4,
			Cols: []proto.LegacyQueryCol{
				{ColID: 1, Type: int16(proto.LegacyTypeBinary), Bytes: 128, Agg: true, Fn: 15, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4, ParamD: 0, ParamD2: 1},
				{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, ColType: int16(proto.LegacyTypeTime), ColBytes: 8},
			},
			Aggregate: true, Order: 1, SQL: "select leastsquares(cur,0,1), count(*) from tdgo_fan6.off10;",
		}},
	} {
		got, err := proto.EncodeLegacyQuery(tc.in)
		if err != nil {
			fmt.Println("enc perc:", tc.file, err)
			continue
		}
		capP, _ := os.ReadFile(tc.file)
		diff(got, capP, "perc "+tc.file)
	}
	for _, tc := range tblogCases {
		in := tc.in
		in.VGroupId = tc.vg
		got, err := proto.EncodeLegacyQuery(in)
		if err != nil {
			fmt.Println("enc tblog:", tc.file, err)
			continue
		}
		cap, _ := os.ReadFile(tc.file)
		diff(got, cap, "tblog "+tc.file)
	}
	offIn := func(cols []proto.LegacyQueryCol, agg, rowScan bool, sql string) proto.LegacyQueryInput {
		return proto.LegacyQueryInput{
			VGroupId: 8, UID: 2251799880916913, TID: 4, Cols: cols,
			Aggregate: agg, RowScan: rowScan, Order: 1, SQL: sql,
		}
	}
	rc := proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: proto.LegacyFuncRate, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4}
	ic := rc
	ic.Fn = proto.LegacyFuncIRate
	ic.ParamK = 0
	cntCol := proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 0, ColType: int16(proto.LegacyTypeTime), ColBytes: 8}
	dummy := proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8, Fn: proto.LegacyFuncTsDummy, ColType: int16(proto.LegacyTypeTime), ColBytes: 8, RowInterBytes: 8}
	dc := proto.LegacyQueryCol{ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Fn: proto.LegacyFuncDerivative, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4, ParamK: 1000, ParamK2: 1}
	dv := proto.LegacyQueryCol{ColID: 2, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Fn: proto.LegacyFuncDerivative, ColType: int16(proto.LegacyTypeInt), ColBytes: 4, ParamK: 2000, ParamK2: 0}
	for _, tc := range []struct {
		file string
		in   proto.LegacyQueryInput
	}{
		{"/tmp/cap4/rate2g/q0.bin", offIn([]proto.LegacyQueryCol{rc}, true, false, "select rate(cur) from tdgo_fan6.off10;")},
		{"/tmp/cap4/rate2g/q1.bin", offIn([]proto.LegacyQueryCol{ic}, true, false, "select irate(cur) from tdgo_fan6.off10;")},
		{"/tmp/cap4/rate2g/q2.bin", offIn([]proto.LegacyQueryCol{dummy, dc}, false, true, "select derivative(cur,1000000000,1) from tdgo_fan6.off10;")},
		{"/tmp/cap4/rate2g/q3.bin", offIn([]proto.LegacyQueryCol{dummy, dv}, false, true, "select derivative(vol,2000000000,0) from tdgo_fan6.off10;")},
		{"/tmp/cap4/rate3g/q0.bin", offIn([]proto.LegacyQueryCol{rc, cntCol}, true, false, "select rate(cur), count(*) from tdgo_fan6.off10;")},
	} {
		got, err := proto.EncodeLegacyQuery(tc.in)
		if err != nil {
			fmt.Println("enc rate:", tc.file, err)
			continue
		}
		capR, _ := os.ReadFile(tc.file)
		diff(got, capR, "rate "+tc.file)
	}
}
