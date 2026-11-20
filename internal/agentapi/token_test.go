package agentapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestClusterTokenIsPerCluster(t *testing.T) {
	const key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	a := ClusterToken(key, "team-a", "cache", "uid-1")
	if len(a) != 64 || strings.Trim(a, "0123456789abcdef") != "" {
		t.Fatalf("not 32 bytes of hex: %q", a)
	}
	if again := ClusterToken(key, "team-a", "cache", "uid-1"); again != a {
		t.Fatalf("not stable: %q, %q", a, again)
	}
	if a == key || strings.Contains(a, key) {
		t.Fatal("the token is the key")
	}
	seen := map[string]string{a: "team-a/cache/uid-1"}
	for _, other := range [][4]string{
		{key, "team-b", "cache", "uid-1"},  // the same name in another namespace
		{key, "team-a", "cache2", "uid-1"}, // another name
		{key, "team-a", "cache", "uid-2"},  // made again under the same name
		{key, "team-a", "cach", "euid-1"},  // the parts cannot run together
		{key, "team-acache", "", "uid-1"},
		{"another key", "team-a", "cache", "uid-1"},
	} {
		tok := ClusterToken(other[0], other[1], other[2], other[3])
		if prev, ok := seen[tok]; ok {
			t.Errorf("%v has the token of %s", other[1:], prev)
		}
		seen[tok] = strings.Join(other[1:], "/")
	}
	if ClusterToken("", "team-a", "cache", "uid-1") != "" {
		t.Error("an empty key gave a token")
	}
}

// agentFake accepts only the token in accept, and counts what it was sent.
type agentFake struct {
	mu     sync.Mutex
	accept string
	got    []string // "<auth> <body>"
}

func (f *agentFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.got = append(f.got, r.Header.Get("Authorization")+" "+string(body))
	accept := f.accept
	f.mu.Unlock()
	if !TokenMatches(r, accept) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"missing or wrong agent token"}`))
		return
	}
	_, _ = w.Write([]byte(`{}`))
}

func TestTokenTransportFallsBackOnlyOn401(t *testing.T) {
	fake := &agentFake{accept: "old"}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	hc := &http.Client{Transport: &TokenTransport{Tokens: []string{"new", "", "old"}}}

	post := func() int {
		t.Helper()
		resp, err := hc.Post(srv.URL+"/exec", "application/json", strings.NewReader(`{"args":["PING"]}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	// An agent still on the old token: refused with the new one, then
	// sent again, body and all, with the old one.
	if code := post(); code != http.StatusOK {
		t.Fatalf("status %d", code)
	}
	want := []string{`Bearer new {"args":["PING"]}`, `Bearer old {"args":["PING"]}`}
	if strings.Join(fake.got, "|") != strings.Join(want, "|") {
		t.Fatalf("sent %q, want %q", fake.got, want)
	}

	// Once it takes the new one, the old one is not sent at all.
	fake.got, fake.accept = nil, "new"
	if code := post(); code != http.StatusOK || len(fake.got) != 1 {
		t.Fatalf("status %d, sent %q", code, fake.got)
	}

	// Neither: the last 401 is the answer.
	fake.got, fake.accept = nil, "something else"
	if code := post(); code != http.StatusUnauthorized || len(fake.got) != 2 {
		t.Fatalf("status %d, sent %q", code, fake.got)
	}
}

func TestTokenTransportDoesNotRetryOtherAnswers(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	hc := &http.Client{Transport: &TokenTransport{Tokens: []string{"new", "old"}}}
	resp, err := hc.Get(srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || calls != 1 {
		t.Fatalf("status %d after %d calls", resp.StatusCode, calls)
	}
}

func TestTokenTransportWithoutTokens(t *testing.T) {
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
	}))
	defer srv.Close()
	hc := &http.Client{Transport: &TokenTransport{Tokens: []string{""}}}
	resp, err := hc.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(auth) != 1 || auth[0] != "" {
		t.Fatalf("sent %q", auth)
	}
}
