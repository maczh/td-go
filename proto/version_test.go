package proto

import (
	"errors"
	"testing"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/transport"
)

func TestParseVersion(t *testing.T) {
	tests := []struct {
		text    string
		num     int32
		edition string
		bad     bool
	}{
		// What the two protocol generations actually report. 3.3 builds
		// td_version from the number alone; 3.4 appends the edition word.
		{text: "3.3.6.0", num: 3030600, edition: "0"},
		{text: "3.4.4.2.community", num: 3040402, edition: "community"},
		{text: "3.4.4.2", num: 3040402, edition: "2"},
		{text: "3.0.0.0", num: 3000000, edition: "0"},
		// Only four segments are read, so a build number of 100 or more leaks
		// into the patch place, exactly as it does in C.
		{text: "3.4.4.128", num: 3040528, edition: "128"},
		// A trailing empty segment is read as zero, not as an error.
		{text: "3.4.4.", num: 3040400, edition: ""},
		{text: "3.4.4", num: 3040400, edition: "4"},
		// strtoll stops at the first non-digit, so a release tag inside the
		// build segment still packs.
		{text: "3.4.4.2-rc1.community", num: 3040402, edition: "community"},

		{text: "", bad: true},
		{text: "x.4.4.2", bad: true},
		{text: "3..4.2", bad: true},
		{text: "0.4.4.2", bad: true},
		{text: "-3.4.4.2", bad: true},
		{text: "3.4.4.99999999999999", bad: true},
		{text: "3.4.4.2.8", num: 3040402, edition: "8"},
	}
	for _, tt := range tests {
		v, err := ParseVersion(tt.text)
		if tt.bad {
			if err == nil {
				t.Errorf("ParseVersion(%q) = %d, want an error", tt.text, v.Num)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseVersion(%q): %v", tt.text, err)
			continue
		}
		if v.Num != tt.num {
			t.Errorf("ParseVersion(%q).Num = %d, want %d", tt.text, v.Num, tt.num)
		}
		if v.Edition != tt.edition {
			t.Errorf("ParseVersion(%q).Edition = %q, want %q", tt.text, v.Edition, tt.edition)
		}
		if v.Text != tt.text {
			t.Errorf("ParseVersion(%q).Text = %q", tt.text, v.Text)
		}
	}
}

func TestVersionSegments(t *testing.T) {
	v := MustParseVersion("3.4.4.2.community")
	if v.Major != 3 || v.Minor != 4 || v.Patch != 4 || v.Build != 2 {
		t.Errorf("segments = %d.%d.%d.%d", v.Major, v.Minor, v.Patch, v.Build)
	}
	if v.CompatVer() != v.Num {
		t.Errorf("CompatVer() = %d, want %d", v.CompatVer(), v.Num)
	}
}

func TestVersion2Capabilities(t *testing.T) {
	v := MustParseVersion("2.6.0.0")
	if !v.IsV2() {
		t.Fatal("2.6.0.0 was not classified as TDengine 2.x")
	}
	if v.NativeProtocol() != ProtocolLegacyRPC {
		t.Fatal("2.x did not select legacy RPC protocol")
	}
	if v.AtLeast33() {
		t.Fatal("2.6.0.0 unexpectedly classified as 3.3+")
	}
	if got := v.Seal(); got != transport.SealMagicV2 {
		t.Fatalf("2.x seal = %v, want legacy magic seal", got)
	}
	if err := v.CompareTo(MustParseVersion("2.6.0.0")); err != nil {
		t.Fatalf("2.x versions should compare equal: %v", err)
	}
}

func TestVersion3NativeProtocol(t *testing.T) {
	if got := MustParseVersion("3.4.4.2.community").NativeProtocol(); got != ProtocolNative3 {
		t.Fatalf("3.x protocol = %d, want native 3", got)
	}
}

// TestSealTracksTransVer pins protocol gate 1 to the releases it was measured
// on: TRANS_VER is 2 up to 3.3.x and 3 from 3.4.0.0.
func TestSealTracksTransVer(t *testing.T) {
	tests := []struct {
		text string
		want transport.Seal
	}{
		{"3.3.6.0", transport.SealMagicV2},
		{"3.3.7.0", transport.SealMagicV2},
		{"3.4.0.0", transport.SealCRC},
		{"3.4.4.2.community", transport.SealCRC},
		{"3.10.0.0", transport.SealCRC},
		{"4.0.0.0", transport.SealCRC},
	}
	for _, tt := range tests {
		if got := MustParseVersion(tt.text).Seal(); got != tt.want {
			t.Errorf("%s seal = %s, want %s", tt.text, got, tt.want)
		}
	}
}

func TestCompareTo(t *testing.T) {
	tests := []struct {
		name        string
		client      string
		server      string
		wantErrCode errs.Code
	}{
		{name: "identical", client: "3.4.4.2.community", server: "3.4.4.2.community"},
		{name: "3.3 exact", client: "3.3.6.0", server: "3.3.6.0"},
		// The first three segments are compared after dividing the number by
		// 100, so the build segment is free here but not in the edition check.
		{name: "same patch", client: "3.3.6.9", server: "3.3.6.0", wantErrCode: errs.EditionNotCompatible},
		{name: "other patch", client: "3.3.5.0", server: "3.3.6.0", wantErrCode: errs.VersionNotCompatible},
		{name: "other minor", client: "3.3.6.0", server: "3.4.4.2.community", wantErrCode: errs.VersionNotCompatible},
		// A build number of 100 or more crosses the /100 boundary.
		{name: "build over 100", client: "3.4.4.2", server: "3.4.4.102", wantErrCode: errs.VersionNotCompatible},
		// strrchr finds ".community" against ".0", which is the edition gate.
		{name: "edition word", client: "3.4.4.2", server: "3.4.4.2.community", wantErrCode: errs.EditionNotCompatible},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := MustParseVersion(tt.client).CompareTo(MustParseVersion(tt.server))
			if tt.wantErrCode == errs.Success {
				if err != nil {
					t.Fatalf("CompareTo(%q, %q) = %v, want compatible", tt.client, tt.server, err)
				}
				return
			}
			if !errors.Is(err, tt.wantErrCode) {
				t.Fatalf("CompareTo(%q, %q) = %v, want %v", tt.client, tt.server, err, tt.wantErrCode)
			}
			// The whole point of wrapping is that the fix is in the message.
			if got := err.Error(); got == "" {
				t.Error("empty error text")
			}
		})
	}
}
