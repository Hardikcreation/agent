package main

import "testing"

func TestServerAddressUsesLoopbackAndDefaultPort(t *testing.T) {
	address, err := serverAddress("")
	if err != nil {
		t.Fatalf("serverAddress() error = %v", err)
	}
	if address != "127.0.0.1:8080" {
		t.Fatalf("serverAddress() = %q, want loopback default", address)
	}
	address, err = serverAddress("18080")
	if err != nil || address != "127.0.0.1:18080" {
		t.Fatalf("serverAddress(18080) = %q, %v", address, err)
	}
}

func TestServerAddressRejectsInvalidPorts(t *testing.T) {
	for _, port := range []string{"invalid", "0", "65536", "-1"} {
		if _, err := serverAddress(port); err == nil {
			t.Errorf("serverAddress(%q) error = nil, want invalid-port error", port)
		}
	}
}
