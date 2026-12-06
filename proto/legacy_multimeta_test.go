package proto

import (
	"bytes"
	"os"
	"testing"
)

// TestEncodeLegacyMultiTableMetaReqGolden pins SMultiTableInfoMsg against the
// captured CM_TABLES_META(87) request for `select tbname, ts, cur from m6;`:
// 14-byte header (extend, metaClone=1, zero vgroup/udf lists, one table) and
// the bare full name without padding or trailing separator.
func TestEncodeLegacyMultiTableMetaReqGolden(t *testing.T) {
	golden, err := os.ReadFile("testdata/legacy_multimeta_req.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	got, err := EncodeLegacyMultiTableMetaReq([]string{"0.tdgo_fan6.m6"}, true)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !bytes.Equal(got, golden) {
		t.Fatalf("request mismatch:\n got %x\nwant %x", got, golden)
	}
}

// TestDecodeLegacyMultiTableMetaRspGolden decodes the captured LZ4-compressed
// CM_TABLES_META(88) response: one zero-vgroup stable STableMetaMsg entry plus
// the SVgroupsMsg section listing vnode groups 6, 7 and 8 on td260c1:6030.
func TestDecodeLegacyMultiTableMetaRspGolden(t *testing.T) {
	rsp, err := os.ReadFile("testdata/legacy_multimeta_rsp.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	tables, svs, err := DecodeLegacyMultiTableMetaRsp(rsp)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(tables) != 1 {
		t.Fatalf("tables = %d, want 1", len(tables))
	}
	m := tables[0]
	if m.TableFName != "0.tdgo_fan6.m6" || m.Uid != 17489292474156338304 || m.Tid != 0 {
		t.Fatalf("stable identity: %q uid=%d tid=%d", m.TableFName, m.Uid, m.Tid)
	}
	if m.VGroupID != 0 || len(m.VGroupEps) != 0 {
		t.Fatalf("stable entry must carry a zeroed vgroup, got %d with %d eps", m.VGroupID, len(m.VGroupEps))
	}
	if m.NumOfCols != 3 || m.NumOfTags != 1 || len(m.Columns) != 3 || len(m.Tags) != 1 {
		t.Fatalf("schema: cols=%d/%d tags=%d/%d", m.NumOfCols, len(m.Columns), m.NumOfTags, len(m.Tags))
	}
	wantCols := []LegacyField{
		{Name: "ts", Type: 9, ColId: 0, Bytes: 8},
		{Name: "cur", Type: 6, ColId: 1, Bytes: 4},
		{Name: "vol", Type: 4, ColId: 2, Bytes: 4},
	}
	for i, w := range wantCols {
		if m.Columns[i].Name != w.Name || m.Columns[i].Type != w.Type || m.Columns[i].ColId != w.ColId || m.Columns[i].Bytes != w.Bytes {
			t.Fatalf("col %d = %+v, want %+v", i, m.Columns[i], w)
		}
	}
	if tag := m.Tags[0]; tag.Name != "city" || tag.Type != 8 || tag.ColId != 3 || tag.Bytes != 18 {
		t.Fatalf("tag 0 = %+v", tag)
	}

	if len(svs) != 1 {
		t.Fatalf("vgroup sections = %d, want 1", len(svs))
	}
	sv := svs[0]
	if sv.Name != "0.tdgo_fan6.m6" {
		t.Fatalf("vgroup section name = %q", sv.Name)
	}
	if len(sv.VGroups) != 3 {
		t.Fatalf("vgroups = %d, want 3", len(sv.VGroups))
	}
	for i, want := range []int32{6, 7, 8} {
		vg := sv.VGroups[i]
		if vg.ID != want {
			t.Fatalf("vgroup %d id = %d, want %d", i, vg.ID, want)
		}
		if len(vg.Eps) != 1 || vg.Eps[0].FQDN != "td260c1" || vg.Eps[0].Port != 6030 {
			t.Fatalf("vgroup %d eps = %+v", want, vg.Eps)
		}
	}
}
