package main

import "testing"

func TestPeerBindAddr(t *testing.T) {
	if got := peerBindAddr("peer1:7000", ""); got != "peer1:7000" {
		t.Errorf("default = %q, want the node's own --peers entry", got)
	}
	if got := peerBindAddr("peer1:7000", "0.0.0.0:7000"); got != "0.0.0.0:7000" {
		t.Errorf("with --peer-listen = %q, want the flag", got)
	}
}
