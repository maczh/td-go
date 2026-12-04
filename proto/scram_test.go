package proto

import (
	"errors"
	"testing"
)

// RFC 7677 section 3's independently published SHA-256 exchange.
func TestSCRAMRFC7677(t *testing.T) {
	c := &scramClient{nonce: "rOprNGfwEbeRWgbNEkqO", first: "n=user,r=rOprNGfwEbeRWgbNEkqO"}
	server := "r=" + c.nonce + "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	got, e := c.challenge(server, "pencil")
	if e != nil {
		t.Fatal(e)
	}
	want := "c=biws,r=" + c.nonce + "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	if got != want {
		t.Fatalf("proof=%s", got)
	}
	if e = c.verify("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="); e != nil {
		t.Fatal(e)
	}
	for _, bad := range []string{"", "e=invalid-proof", "v=forged", "v=one,v=two"} {
		if c.verify(bad) == nil {
			t.Fatal("accepted", bad)
		}
	}
}
func TestSCRAMRejectsChallenge(t *testing.T) {
	c := &scramClient{nonce: "client", first: "n=user,r=client"}
	for _, bad := range []string{
		"r=other,s=c2FsdA==,i=4096", "r=client,s=c2FsdA==,i=4096",
		"r=clientserver,s=!!!,i=4096", "r=clientserver,s=c2FsdA==,i=0",
		"r=clientserver,s=c2FsdA==,i=1000001", "r=clientserver,s=c2FsdA==,i=4096,m=extension",
	} {
		if _, e := c.challenge(bad, "password"); !errors.Is(e, ErrSCRAM) {
			t.Fatalf("%q: %v", bad, e)
		}
	}
}
