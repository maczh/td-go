package driver

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/td"
	"github.com/maczh/td-go/v2/transport"
)

// Defaults shared with the transports.
const (
	// DefaultPort is where taosadapter listens, and what an address in a DSN that
	// names no port is taken to mean.
	DefaultPort = td.DefaultPort
	// DefaultUser is TDengine's own default.
	DefaultUser = "root"
)

var (
	// ErrInvalidDSN reports a DSN this driver cannot make sense of. Every parse
	// failure is or wraps it, so a caller can tell a bad config string from a server
	// refusing a connection.
	ErrInvalidDSN = errors.New("driver: invalid DSN")
	// ErrUnsupportedParam reports a DSN parameter whose meaning this driver does not
	// implement. Refusing is deliberate: a caller who asked for compression and got
	// none would have nothing to observe the difference.
	ErrUnsupportedParam = errors.New("driver: DSN parameter not supported")
)

// Config is a parsed DSN. It is td.Config plus the two things a DSN can say that a
// connection cannot: whether to interpolate arguments, and the TLS verification
// shortcut.
type Config struct {
	// Endpoints are the adapter addresses to dial, in configuration order. More than one
	// means failover: Dial walks the list and td-go's pool remembers which one answered.
	Endpoints     []string
	User          string
	Password      string
	DB            string
	Native        bool
	NativeVersion string
	Timezone      string
	App           string

	// Dial is the retry policy across Endpoints. ParseDSN initialises it to what taosWS
	// does -- reconnect, three sweeps, two seconds apart -- and the DSN params below move it.
	Dial transport.DialPolicy

	// Token is a cloud adapter's access token; TOTPCode and BearerToken are the two-factor
	// and enterprise-auth handshake fields. A community server ignores the last two.
	Token       string
	TOTPCode    string
	BearerToken string
	// AdapterHA asks each adapter for the instances behind it and adds them to Endpoints.
	// Measured: a 3.4 adapter names its own address, a 3.3 one names none.
	AdapterHA bool

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	ReadTimeout  time.Duration
	// MaxFrameBytes is 0 until the transport fills in its own bound.
	MaxFrameBytes int64

	// TLS is set by a wss:// endpoint or by skipVerify; TLSConfig is the certificate
	// policy, which skipVerify relaxes.
	TLS        bool
	TLSConfig  *tls.Config
	SkipVerify bool

	// InterpolateParams sends arguments inside the statement text, which is the only
	// way the WebSocket route carries them. It is on by default, matching taosWS.
	InterpolateParams bool
}

// td returns the session config for this DSN. The driver always dials, so it is the
// transport config that matters, not the name.
func (c Config) td() td.Config {
	return td.Config{
		Endpoints: func() []string {
			if c.Native {
				return nil
			}
			return append([]string(nil), c.Endpoints...)
		}(),
		Native: func() []string {
			if c.Native {
				return append([]string(nil), c.Endpoints...)
			}
			return nil
		}(),
		NativeVersion: c.NativeVersion,
		Dial:          c.Dial,
		TLS:           c.TLS,
		TLSConfig:     c.tlsConfig(),
		User:          c.User,
		Password:      c.Password,
		DB:            c.DB,
		Timezone:      c.Timezone,
		App:           c.App,
		Token:         c.Token,
		TOTPCode:      c.TOTPCode,
		BearerToken:   c.BearerToken,
		AdapterHA:     c.AdapterHA,
		DialTimeout:   c.DialTimeout,
		WriteTimeout:  c.WriteTimeout,
		ReadTimeout:   c.ReadTimeout,
		MaxFrameBytes: c.MaxFrameBytes,
	}
}

// ParseDSN reads the grammar taosWS uses:
//
//	[user[:password]@][net[(host:port[,host:port])]]/dbname[?k=v&k=v]
//
// net is ws or wss; the port defaults to 6041. A DSN with no address at all is legal
// and means an adapter on localhost. Several addresses are the failover list, tried in the
// order written until one answers.
//
// The parameters, all optional:
//
//	user, dbname, app        identity, where the net part and the credentials do not say it
//	timezone                 an IANA name or +/-HH:MM, sent with the handshake
//	dialTimeout, readTimeout, writeTimeout
//	                         Go durations (5s, 500ms); readTimeout is an idle guard
//	maxFrameBytes            the largest single inbound frame to accept
//	skipVerify               wss without checking the adapter's certificate
//	interpolateParams        quote arguments into the statement (default true)
//	token, totpCode, bearerToken
//	                         cloud and enterprise authentication
//	adapterHa                ask each adapter for the instances behind it, and join them
//	autoReconnect, reconnectIntervalMs, reconnectRetryCount
//	                         the sweep across the endpoint list; the defaults are taosWS's,
//	                         three passes two seconds apart
//
// enableCompression and chanLength are named by driver-go and refused here because this
// implementation does not expose those adapter knobs. serverVersion is accepted for tcp DSNs.
func ParseDSN(dsn string) (Config, error) {
	cfg := Config{
		User:              DefaultUser,
		InterpolateParams: true,
		Dial:              transport.DefaultDialPolicy(),
	}
	if dsn == "" {
		cfg.Endpoints = []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(DefaultPort))}
		return cfg, nil
	}

	// The section that holds the net part ends at the last '@' before the last slash:
	// a password or an escaped timezone may contain either, so neither marker can be
	// the first one found.
	slash := strings.LastIndexByte(dsn, '/')
	if slash < 0 {
		return Config{}, fmt.Errorf("%w: %q has no / before the database name", ErrInvalidDSN, dsn)
	}
	head, rest := dsn[:slash], dsn[slash+1:]

	//dbname[?params]
	db, params, hasParams := strings.Cut(rest, "?")
	cfg.DB = tryUnescape(db)

	if at := strings.LastIndexByte(head, '@'); at >= 0 {
		cred, netPart := head[:at], head[at+1:]
		user, pass, _ := strings.Cut(cred, ":")
		cfg.User, cfg.Password = tryUnescape(user), tryUnescape(pass)
		if cfg.User == "" {
			cfg.User = DefaultUser
		}
		if err := cfg.parseNet(netPart); err != nil {
			return Config{}, err
		}
	} else {
		// A DSN that is only /db?params, or only the net part.
		if err := cfg.parseNet(head); err != nil {
			return Config{}, err
		}
	}

	if hasParams {
		if err := cfg.parseParams(params); err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

// parseNet reads ws(host:port) or wss(host:port), the address included. An empty net
// section is what a DSN like root:pass@/db says, and it means the adapter on this
// host, which is what every other TDengine client takes it to mean.
func (c *Config) parseNet(s string) error {
	if s == "" {
		c.Endpoints = []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(DefaultPort))}
		return nil
	}
	// The last parenthesis, because the credentials before the '@' can contain one and
	// the address after it cannot be mistaken for anything else.
	open := strings.LastIndexByte(s, '(')
	if open < 0 {
		return fmt.Errorf("%w: %q is not net(address)", ErrInvalidDSN, s)
	}
	if !strings.HasSuffix(s, ")") {
		return fmt.Errorf("%w: address is missing its closing parenthesis", ErrInvalidDSN)
	}
	netType := s[:open]
	switch netType {
	case "ws", "":
		c.TLS = false
	case "wss":
		c.TLS = true
	case "tcp":
		c.Native = true
	case "udp":
		return fmt.Errorf("%w: unknown network %q", ErrInvalidDSN, netType)
	default:
		return fmt.Errorf("%w: unknown network %q", ErrInvalidDSN, netType)
	}

	list := s[open+1 : len(s)-1]
	addrs, err := parseAddrs(list)
	if err != nil {
		return err
	}
	if c.Native && list == "" {
		addrs = []string{net.JoinHostPort("127.0.0.1", "6030")}
	} else if c.Native {
		for i, addr := range addrs {
			h, p, _ := net.SplitHostPort(addr)
			if p == strconv.Itoa(DefaultPort) && !strings.Contains(list, ":") {
				addrs[i] = net.JoinHostPort(h, "6030")
			}
		}
	}
	c.Endpoints = addrs
	return nil
}

// parseAddrs turns "h1:6041,localhost" into dialable "host:port" strings, filling the
// defaults a DSN leaves out.
func parseAddrs(list string) ([]string, error) {
	if list == "" {
		return []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(DefaultPort))}, nil
	}
	var out []string
	for _, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return nil, fmt.Errorf("%w: empty address in the endpoint list", ErrInvalidDSN)
		}
		host, port, err := splitHostPort(item)
		if err != nil {
			return nil, err
		}
		if port == "" {
			port = strconv.Itoa(DefaultPort)
		}
		if host == "" {
			host = "127.0.0.1"
		}
		out = append(out, net.JoinHostPort(host, port))
	}
	return out, nil
}

// splitHostPort accepts both "127.0.0.1:6041" and the bare host forms, including the
// bracketed IPv6 literals net.SplitHostPort insists on.
func splitHostPort(s string) (host, port string, err error) {
	if !strings.ContainsRune(s, ':') {
		return s, "", nil
	}
	h, p, err := net.SplitHostPort(s)
	if err != nil {
		// A bare IPv6 literal, "[::1]:6041" being the normal case that parses, so what
		// is left is "::1" with no port.
		if strings.Count(s, ":") > 1 && net.ParseIP(s) != nil {
			return s, "", nil
		}
		return "", "", fmt.Errorf("%w: %v", ErrInvalidDSN, err)
	}
	if p == "" {
		return h, "", nil
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 0 || n > 65535 {
		return "", "", fmt.Errorf("%w: port %q is not a port number", ErrInvalidDSN, p)
	}
	return h, p, nil
}

// parseParams reads the query section. Durations are Go durations, so a timeout reads
// the same way it does in a Config.
func (c *Config) parseParams(params string) error {
	for _, pair := range strings.Split(params, "&") {
		if pair == "" {
			continue
		}
		key, value, ok := strings.Cut(pair, "=")
		if !ok {
			return fmt.Errorf("%w: parameter %q has no value", ErrInvalidDSN, pair)
		}
		switch key {
		case "interpolateParams":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("%w: interpolateParams=%q is not a bool", ErrInvalidDSN, value)
			}
			c.InterpolateParams = b
		case "timezone":
			zone, err := url.QueryUnescape(value)
			if err != nil {
				return fmt.Errorf("%w: timezone=%q cannot be unescaped: %v", ErrInvalidDSN, value, err)
			}
			if err := validZone(zone); err != nil {
				return err
			}
			c.Timezone = zone
		case "app":
			c.App = value
		case "readTimeout", "writeTimeout", "dialTimeout":
			d, err := time.ParseDuration(value)
			if err != nil {
				return fmt.Errorf("%w: %s=%q is not a duration: %v", ErrInvalidDSN, key, value, err)
			}
			switch key {
			case "readTimeout":
				c.ReadTimeout = d
			case "writeTimeout":
				c.WriteTimeout = d
			case "dialTimeout":
				c.DialTimeout = d
			}
		case "maxFrameBytes":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n <= 0 {
				return fmt.Errorf("%w: maxFrameBytes=%q is not a positive byte count", ErrInvalidDSN, value)
			}
			c.MaxFrameBytes = n
		case "skipVerify":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("%w: skipVerify=%q is not a bool", ErrInvalidDSN, value)
			}
			c.SkipVerify = b
			if b {
				c.TLS = true
			}
		case "token":
			// Percent-decoded like the password: a cloud token is opaque text that
			// routinely carries '&', '=' or '%', and '&' would otherwise read as the
			// start of the next parameter.
			c.Token = tryUnescape(value)
		case "totpCode":
			c.TOTPCode = tryUnescape(value)
		case "bearerToken":
			c.BearerToken = tryUnescape(value)
		case "serverVersion":
			if !c.Native {
				return fmt.Errorf("%w: serverVersion is only valid for tcp DSNs", ErrUnsupportedParam)
			}
			c.NativeVersion = tryUnescape(value)
		case "adapterHa":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("%w: adapterHa=%q is not a bool", ErrInvalidDSN, value)
			}
			c.AdapterHA = b
		case "autoReconnect":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("%w: autoReconnect=%q is not a bool", ErrInvalidDSN, value)
			}
			c.Dial.AutoReconnect = b
		case "reconnectIntervalMs":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 0 {
				return fmt.Errorf("%w: reconnectIntervalMs=%q is not a wait in milliseconds", ErrInvalidDSN, value)
			}
			c.Dial.Interval = time.Duration(n) * time.Millisecond
		case "reconnectRetryCount":
			n, err := strconv.ParseInt(value, 10, 32)
			if err != nil || n < 0 {
				return fmt.Errorf("%w: reconnectRetryCount=%q is not a count", ErrInvalidDSN, value)
			}
			c.Dial.Retries = int(n)
		default:
			return fmt.Errorf("%w: %s", ErrUnsupportedParam, paramHint(key))
		}
	}
	return nil
}

// tlsConfig is what skipVerify means on the wire: the certificate is not checked. It is
// built here rather than stored so a Config copied by value cannot carry a shared
// *tls.Config into two sessions.
func (c Config) tlsConfig() *tls.Config {
	if !c.SkipVerify {
		return nil
	}
	return &tls.Config{InsecureSkipVerify: true} //nolint:gosec // the DSN asked for it by name
}

// paramHint names the DSN parameters this driver does not honour, and says why in terms a
// caller can act on. Everything taosWS accepts that the WebSocket route can carry is implemented
// above; what is left is either a different transport or a knob this design has no use for.
func paramHint(key string) string {
	switch key {
	case "enableCompression":
		return key + ": adapter-side compression is not implemented yet"
	case "chanLength":
		return key + ": this driver multiplexes every request on its own channel, so there is no " +
			"queue to size -- the number of concurrent statements is the pool's, not the socket's"
	case "serverVersion":
		return key + ": only valid for tcp DSNs"
	default:
		return "unknown parameter " + key
	}
}

// validZone accepts what the adapter accepts: an IANA name or a numeric offset.
func validZone(zone string) error {
	if zone == "" {
		return nil
	}
	if _, err := time.LoadLocation(zone); err == nil {
		return nil
	}
	// An offset is +/-HH:MM, which LoadLocation rejects and the adapter takes.
	if len(zone) == 6 && (zone[0] == '+' || zone[0] == '-') && zone[3] == ':' {
		h, err1 := strconv.Atoi(zone[1:3])
		m, err2 := strconv.Atoi(zone[4:6])
		if err1 == nil && err2 == nil && h >= 0 && h < 24 && m >= 0 && m < 60 {
			return nil
		}
	}
	return fmt.Errorf("%w: timezone %q is neither an IANA name nor an offset", ErrInvalidDSN, zone)
}

// tryUnescape percent-decodes a DSN part, keeping it as-is when it is not encoded,
// which is what lets a plain password containing % round-trip.
func tryUnescape(s string) string {
	if !strings.ContainsRune(s, '%') {
		return s
	}
	if out, err := url.QueryUnescape(s); err == nil {
		return out
	}
	return s
}
