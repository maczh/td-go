package driver

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// oneEP asserts that a config names exactly one endpoint, which is what every DSN in the
// grammar table below does. A list is its own case, tested where the order is the point.
func oneEP(c Config, addr string) bool {
	return len(c.Endpoints) == 1 && c.Endpoints[0] == addr
}

func TestParseDSNLaysOutTheGrammar(t *testing.T) {
	for _, tc := range []struct {
		dsn  string
		note string
		want func(Config) bool
	}{
		{"", "an empty DSN is the adapter on this host, as root", func(c Config) bool {
			return oneEP(c, "127.0.0.1:6041") && c.User == "root" && c.Password == "" &&
				c.DB == "" && c.InterpolateParams
		}},
		{"/weather", "no net, no credentials", func(c Config) bool {
			return oneEP(c, "127.0.0.1:6041") && c.DB == "weather"
		}},
		{"root:taosdata@/weather", "@ with no net", func(c Config) bool {
			return oneEP(c, "127.0.0.1:6041") && c.DB == "weather"
		}},
		{"root:taosdata@ws(127.0.0.1:6041)/weather", "the canonical form", func(c Config) bool {
			return oneEP(c, "127.0.0.1:6041") && c.User == "root" && c.Password == "taosdata" &&
				c.DB == "weather" && !c.TLS
		}},
		{"taosadmin:s3cret@wss(adapter.example.com)/db1", "wss means TLS, no port means the default", func(c Config) bool {
			return oneEP(c, "adapter.example.com:6041") && c.User == "taosadmin" &&
				c.Password == "s3cret" && c.TLS && c.DB == "db1"
		}},
		{"ws([::1]:6141)/x", "a bracketed IPv6 literal", func(c Config) bool {
			return oneEP(c, "[::1]:6141")
		}},
		{"ws(::1)/x", "a bare IPv6 literal gets the default port", func(c Config) bool {
			return oneEP(c, "[::1]:6041")
		}},
		{"root:p@ws(10.0.0.8:6041)/db?app=svc", "a parameter section after the name", func(c Config) bool {
			return oneEP(c, "10.0.0.8:6041") && c.DB == "db" && c.App == "svc"
		}},
	} {
		cfg, err := ParseDSN(tc.dsn)
		if err != nil {
			t.Errorf("ParseDSN(%q) (%s): %v", tc.dsn, tc.note, err)
			continue
		}
		if !tc.want(cfg) {
			t.Errorf("ParseDSN(%q) (%s) = %+v", tc.dsn, tc.note, cfg)
		}
	}
}

func TestParseDSNRejectsWhatItCannotHonor(t *testing.T) {
	for _, tc := range []struct {
		dsn string
		err error
	}{
		{"weather", ErrInvalidDSN},                           // no slash before the database
		{"root:taosdata@ws(127.0.0.1:abc)/x", ErrInvalidDSN}, // a port that is not a number
		{"root:taosdata@ws(127.0.0.1:99999)/x", ErrInvalidDSN},
		{"root:taosdata@http(127.0.0.1:6041)/x", ErrInvalidDSN},       // not a net this driver speaks
		{"root:taosdata@ws(127.0.0.1:6041/x", ErrInvalidDSN},          // unterminated address
		{"root:taosdata@ws(db.internal,db.backup,)/x", ErrInvalidDSN}, // an empty entry in the list
		{"ws()x/db", ErrInvalidDSN},
		{"/x?enableCompression=true", ErrUnsupportedParam},
		{"/x?bogus=1", ErrUnsupportedParam},
		{"/x?readTimeout=3", ErrInvalidDSN}, // a duration needs its unit
		{"/x?interpolateParams=maybe", ErrInvalidDSN},
		{"/x?maxFrameBytes=0", ErrInvalidDSN},
		{"/x?timezone=Mars/Olympus", ErrInvalidDSN},
		{"/x?timezone", ErrInvalidDSN}, // no = at all
	} {
		_, err := ParseDSN(tc.dsn)
		if !errors.Is(err, tc.err) {
			t.Errorf("ParseDSN(%q) err = %v, want it to be %v", tc.dsn, err, tc.err)
		}
	}
	cfg, err := ParseDSN("root:taosdata@tcp(127.0.0.1)/x?serverVersion=3.4.4.2")
	if err != nil || !cfg.Native || !oneEP(cfg, "127.0.0.1:6030") || cfg.NativeVersion != "3.4.4.2" {
		t.Fatalf("native DSN = %+v, err=%v", cfg, err)
	}
}

func TestParseDSNMapsTheParametersItKnows(t *testing.T) {
	cfg, err := ParseDSN("u:p@wss(h:6041)/d?timezone=Asia%2FShanghai&readTimeout=90s" +
		"&writeTimeout=15s&dialTimeout=3s&app=svc&maxFrameBytes=4096&skipVerify=true" +
		"&interpolateParams=false")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.Timezone != "Asia/Shanghai" {
		t.Errorf("Timezone = %q, want Asia/Shanghai (the slash was escaped)", cfg.Timezone)
	}
	if cfg.ReadTimeout != 90*time.Second || cfg.WriteTimeout != 15*time.Second || cfg.DialTimeout != 3*time.Second {
		t.Errorf("timeouts = %v %v %v", cfg.ReadTimeout, cfg.WriteTimeout, cfg.DialTimeout)
	}
	if cfg.App != "svc" || cfg.MaxFrameBytes != 4096 || !cfg.SkipVerify || cfg.InterpolateParams {
		t.Errorf("flags = %+v", cfg)
	}
	if !cfg.TLS {
		t.Error("wss lost its TLS")
	}
	// The TLS relaxation has to reach the transport, not stay in the DSN.
	if tc := cfg.td(); tc.TLSConfig == nil || !tc.TLSConfig.InsecureSkipVerify {
		t.Errorf("td.Config.TLSConfig = %+v, want InsecureSkipVerify", tc.TLSConfig)
	}
	if got := cfg.td(); len(got.Endpoints) != 1 || got.Endpoints[0] != "h:6041" ||
		got.DB != "d" || got.User != "u" || got.Password != "p" {
		t.Errorf("td.Config = %+v", got)
	}
}

func TestParseDSNNumericOffsetTimezone(t *testing.T) {
	if _, err := ParseDSN("/x?timezone=%2B08%3A00"); err != nil {
		t.Errorf("an offset timezone: %v", err)
	}
	if _, err := ParseDSN("/x?timezone=+25:00"); err == nil {
		t.Error("an out-of-range offset was accepted")
	}
}

func TestParseDSNKeepsAnUnescapedPasswordVerbatim(t *testing.T) {
	// A password with a % in it that is not an escape must survive, since a silently
	// mangled credential fails as an auth error far from here.
	cfg, err := ParseDSN("root:p%ss@ws(x:1)/y")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.Password != "p%ss" {
		t.Errorf("Password = %q, want p%%ss", cfg.Password)
	}
	cfg, err = ParseDSN("root:p%40ss%3Axd@ws(x:1)/y")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.Password != "p@ss:xd" {
		t.Errorf("Password = %q, want p@ss:xd", cfg.Password)
	}
}

func TestParseDSNKeepsAnEndpointListInOrder(t *testing.T) {
	// Failover dials the list in the order it was written, so a DSN that names a preferred
	// adapter first has to keep that first rather than collapse to one address.
	cfg, err := ParseDSN("ws(a:6041,b:6042,c)/x")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if len(cfg.Endpoints) != 3 {
		t.Fatalf("Endpoints = %v, want all three", cfg.Endpoints)
	}
	// The bare entry picks up the default port, which is what makes a list of mixed
	// spellings readable.
	if cfg.Endpoints[0] != "a:6041" || cfg.Endpoints[1] != "b:6042" || cfg.Endpoints[2] != "c:6041" {
		t.Errorf("Endpoints = %v", cfg.Endpoints)
	}
	// The list has to survive the hop into the session config, and a Connector must be able to
	// be built from it, since that is what sweeps it.
	td := cfg.td()
	if len(td.Endpoints) != 3 || td.Endpoints[2] != "c:6041" {
		t.Errorf("td.Config.Endpoints = %v", td.Endpoints)
	}
	if td.Endpoints[0] == cfg.Endpoints[0] && &td.Endpoints[0] == &cfg.Endpoints[0] {
		t.Error("Config.td shares its endpoint slice, so a Pool could grow the caller's array")
	}
	c, err := NewConnector("ws(a:6041,b:6042)/x")
	if err != nil {
		t.Fatalf("NewConnector with a list: %v", err)
	}
	if got := strings.Join(c.Endpoints(), ","); got != "a:6041,b:6042" {
		t.Errorf("Connector.Endpoints() = %q", got)
	}
}

func TestParseDSNMapsTheCloudAndReconnectParameters(t *testing.T) {
	cfg, err := ParseDSN("ws(h:6041)/x?token=t%26o&totpCode=123456&bearerToken=b" +
		"&adapterHa=true&autoReconnect=false&reconnectIntervalMs=250&reconnectRetryCount=7")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.Token != "t&o" || cfg.TOTPCode != "123456" || cfg.BearerToken != "b" || !cfg.AdapterHA {
		t.Errorf("auth parameters = %+v", cfg)
	}
	if cfg.Dial.AutoReconnect || cfg.Dial.Interval != 250*time.Millisecond || cfg.Dial.Retries != 7 {
		t.Errorf("dial policy = %+v", cfg.Dial)
	}
	// The same claims one level down: a parameter that stops at driver.Config is a DSN option
	// that does nothing.
	td := cfg.td()
	if td.Token != "t&o" || td.TOTPCode != "123456" || td.BearerToken != "b" || !td.AdapterHA {
		t.Errorf("td.Config lost the authentication fields: %+v", td)
	}
	if td.Dial.AutoReconnect || td.Dial.Interval != 250*time.Millisecond || td.Dial.Retries != 7 {
		t.Errorf("td.Config lost the dial policy: %+v", td.Dial)
	}
}

func TestParseDSNDefaultDialPolicyIsTaosWS(t *testing.T) {
	// The reference driver retries three times, two seconds apart, and a DSN that says nothing
	// inherits that rather than a single attempt -- a deployment with one adapter is exactly a
	// one-entry list where the retries are the only resilience there is.
	cfg, err := ParseDSN("/x")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if !cfg.Dial.AutoReconnect || cfg.Dial.Interval != 2*time.Second || cfg.Dial.Retries != 3 {
		t.Errorf("default dial policy = %+v", cfg.Dial)
	}
	for _, dsn := range []string{
		"/x?reconnectIntervalMs=-1", "/x?reconnectRetryCount=-1",
		"/x?reconnectIntervalMs=abc", "/x?reconnectRetryCount=abc",
		"/x?adapterHa=yes", "/x?autoReconnect=nope",
	} {
		if _, err := ParseDSN(dsn); !errors.Is(err, ErrInvalidDSN) {
			t.Errorf("ParseDSN(%q) = %v, want it refused", dsn, err)
		}
	}
}

func TestConfigTDdefaults(t *testing.T) {
	// A DSN that says nothing about TLS must not hand the transport a config, and one
	// that says skipVerify must.
	plain, err := ParseDSN("ws(h:1)/d")
	if err != nil {
		t.Fatal(err)
	}
	if plain.td().TLSConfig != nil {
		t.Error("a plain DSN produced a TLS config")
	}
}
