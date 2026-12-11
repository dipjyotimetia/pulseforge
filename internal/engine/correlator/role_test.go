package correlator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRoleComplementaryKeys(t *testing.T) {
	eng := New()
	r0 := &Role{Eng: eng, N: 2, ID: 0}
	r1 := &Role{Eng: eng, N: 2, ID: 1}
	keys := make([]string, 2)
	found := 0
	for i := 0; found < 2 && i < 100000; i++ {
		k := fmt.Sprintf("k-%d", i)
		s := Shard(k, 2)
		if keys[s] == "" {
			keys[s] = k
			found++
		}
	}
	if found != 2 {
		t.Fatal("did not find both partitions")
	}
	if !r0.Accept(keys[0], []byte("one")) {
		t.Fatal("role 0 rejected its key")
	}
	if r1.Accept(keys[0], []byte("two")) {
		t.Fatal("role 1 accepted role 0 key")
	}
	if !r1.Accept(keys[1], []byte("three")) {
		t.Fatal("role 1 rejected its key")
	}
	if r0.Accept(keys[1], []byte("four")) {
		t.Fatal("role 0 accepted role 1 key")
	}
	got, err := eng.Await(context.Background(), keys[0], time.Second)
	if err != nil || string(got) != "one" {
		t.Fatalf("await %q %v", got, err)
	}
	got, err = eng.Await(context.Background(), keys[1], time.Second)
	if err != nil || string(got) != "three" {
		t.Fatalf("await %q %v", got, err)
	}
}

func TestRoleHTTPDeliverAwait(t *testing.T) {
	role := &Role{Eng: New(), N: 1, ID: 0}
	srv := httptest.NewServer(role.Handler())
	t.Cleanup(srv.Close)
	c := &Client{BaseURL: srv.URL}
	payload := []byte{0, 1, 255, 'z'}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Deliver(ctx, "alpha", payload); err != nil {
		t.Fatal(err)
	}
	got, err := c.Await(ctx, "alpha", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload %v", got)
	}

	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	_, err = c.Await(cctx, "missing", 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}

func TestRoleTokenAndBodyLimit(t *testing.T) {
	role := &Role{Eng: New(), N: 1, ID: 0, Token: "s3cret", MaxBodyBytes: 1024}
	srv := httptest.NewServer(role.Handler())
	defer srv.Close()
	ctx := context.Background()
	if err := (&Client{BaseURL: srv.URL}).Deliver(ctx, "k", []byte("v")); err == nil {
		t.Fatal("request without a token accepted")
	}
	if err := (&Client{BaseURL: srv.URL, Token: "s3cret"}).Deliver(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("authorized deliver: %v", err)
	}
	if err := (&Client{BaseURL: srv.URL, Token: "s3cret"}).Deliver(ctx, "k2", make([]byte, 4096)); err == nil {
		t.Fatal("oversized body accepted")
	}
}
