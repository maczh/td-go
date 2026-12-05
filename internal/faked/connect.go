package faked

import (
	"net"
	"strconv"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

// answerConnect is mndProcessConnectReq (source/dnode/mnode/impl/src/mndProfile.c:647)
// in the order the C runs it: deserialize, version gate, signature, identity, password,
// database privilege, then build SConnectRsp. The SASL rounds, the cached-token path,
// TOTP, and mndCheckConnectPrivilege's grant table are not modelled; everything else
// answers with the code the real check uses.
func (s *Server) answerConnect(st *connState, req *Request) Response {
	f, err := proto.DecodeConnectReq(req.Body)
	if err != nil {
		return Fail(errs.InvalidMsg)
	}

	// Gate 3, both halves of it: the packed version after /100 and the edition word.
	claimed, err := proto.ParseVersion(f.ServerVer)
	if err != nil {
		return Fail(errs.VersionNotCompatible)
	}
	if err := claimed.CompareTo(s.ver); err != nil {
		return Fail(codeOf(err))
	}

	// Only 3.4 computes a signature (tVerifyConnectReqSignature is called from the 3.4
	// mnode); a 3.3 peer signs nothing and an empty signature field is legitimate there.
	if s.frameVer == transport.Version34 {
		if err := f.VerifySignature(s.cfg.SignatureSalt, time.Now()); err != nil {
			return Fail(codeOf(err))
		}
	}

	// transSvr.c copies the frame's user field into SRpcConnInfo and mndAcquireUser
	// looks that up, not connReq.user. libtaos fills both from one string, so a
	// connection where they disagree is a broken client rather than an attack. A token
	// connection is the exception: the field carries the 128-byte identifier, so the
	// payload's user name is the only copy the fake has.
	switch {
	case st.isToken:
		if s.cfg.Token == "" || f.Token != s.cfg.Token {
			return Fail(errs.MndTokenNotExist)
		}
		if f.User != s.cfg.User {
			return Fail(errs.MndUserNotExist)
		}
	default:
		if req.User != f.User {
			return Fail(errs.InvalidMsg)
		}
		if f.User != s.cfg.User {
			return Fail(errs.MndUserNotExist)
		}
		// verifyPassword memcmps 31 bytes of the hex MD5, which is the whole field the
		// wire can carry: TSDB_PASSWORD_LEN is 32 and tstrncpy keeps size-1.
		if f.PassHash != proto.PassHash(s.cfg.Password)[:proto.MaxPasswdLen-1] {
			return Fail(errs.MndAuthFailure)
		}
	}

	if f.DB != "" && !s.hasDB(f.DB) {
		return Fail(errs.MndDbNotExist)
	}

	// CONN_TYPE__AUTH_TEST checks the credentials and stops there: no connection row, so
	// no session id, which is what the C's early goto _OVER produces.
	if f.ConnType == proto.ConnTypeAuthTest {
		return OK(proto.EncodeConnectRsp(&proto.ConnectRsp{
			AcctID: s.cfg.AcctID, ClusterID: s.cfg.ClusterID, ConnType: f.ConnType,
			Version: s.cfg.Version, DetailVer: s.cfg.Version,
			PassVer: s.cfg.PassVer, AuthVer: s.cfg.AuthVer,
		}))
	}

	st.connected = true
	st.connID = s.nextSession()
	super := !s.cfg.Restrict
	return OK(proto.EncodeConnectRsp(&proto.ConnectRsp{
		AcctID:    s.cfg.AcctID,
		ClusterID: s.cfg.ClusterID,
		ConnID:    st.connID,
		DnodeNum:  s.cfg.DnodeNum,
		SuperUser: super,
		SysInfo:   super,
		ConnType:  f.ConnType,
		EpSet:     s.epSet(),
		SvrTime:   int32(time.Now().Unix()),
		Version:   s.cfg.Version,
		// A real td_version_detail carries the git describe suffix as well; the fake has
		// no build to describe, so it repeats the version.
		DetailVer: s.cfg.Version,
		PassVer:   s.cfg.PassVer,
		AuthVer:   s.cfg.AuthVer,
	}))
}

// hasDB reports whether the fake knows a database, including the two the C always
// allows through without a catalog entry. A login names a database the way a user types it, so
// either form counts, and a database a test added with AddDB is as available as one the config
// listed at startup.
func (s *Server) hasDB(db string) bool {
	if db == "information_schema" || db == "performance_schema" {
		return true
	}
	if s.DB(db) != nil {
		return true
	}
	for _, d := range s.cfg.Databases {
		if d == db {
			return true
		}
	}
	return false
}

func (s *Server) nextSession() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.nextSID
	s.nextSID++
	return id
}

// epSet is the mnode endpoint set the CONNECT reply advertises: Config.Eps, or the
// listener itself, which keeps a client that follows redirects on the same fake.
func (s *Server) epSet() transport.EpSet {
	if len(s.cfg.Eps) > 0 {
		return transport.EpSet{Eps: s.cfg.Eps}
	}
	host, port, err := net.SplitHostPort(s.addr)
	if err != nil {
		return transport.EpSet{Eps: []transport.Ep{{FQDN: s.addr}}}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return transport.EpSet{Eps: []transport.Ep{{FQDN: host}}}
	}
	return transport.EpSet{Eps: []transport.Ep{{FQDN: host, Port: uint16(n)}}}
}
