package agentapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
)

// TokenEnv is the environment variable the agent and the backup-trigger
// Job read their cluster's agent token from.
const TokenEnv = "AGENT_TOKEN"

// PreviousTokenEnv is the environment variable the backup-trigger Job
// reads the cluster's previous agent token from, while its agents may
// still require it (see PreviousTokenSecretKey).
const PreviousTokenEnv = "AGENT_TOKEN_PREVIOUS"

// TokenSecretKey is the key of the agent token in a KividbCluster's auth
// Secret. In the operator's own Secret it is the value operator 0.7.0 and
// 0.7.1 wrote into each cluster's auth Secret; this version only reads it
// there (the GUI does), to reach agents still on it while they move to
// their own (see PreviousTokenSecretKey).
const TokenSecretKey = "agent-token"

// TokenKeySecretKey is the key, in the operator's own Secret, of the key
// each cluster's agent token is derived from (ClusterToken). It never
// leaves the operator's namespace.
const TokenKeySecretKey = "token-key"

// PreviousTokenSecretKey is the key, in a KividbCluster's auth Secret, of
// the token that Secret held before its current one: the operator and the
// backup Job fall back to it on a 401 while the cluster's agents read the
// new one from their updated mount. The operator removes it once every
// agent of the cluster has taken the new token.
const PreviousTokenSecretKey = "agent-token-previous"

// clusterTokenContext separates the agent token from any other use of
// the key.
const clusterTokenContext = "kividb-operator/agent-token/v1"

// ClusterToken is the agent token of the KividbCluster namespace/name with
// the given UID: HMAC-SHA256 under key, hex. A cluster made again under
// the same name has a new UID, so a new token; and one cluster's token
// tells nothing about another's, or about key. An empty key gives no
// token.
func ClusterToken(key, namespace, name, uid string) string {
	if key == "" {
		return ""
	}
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(clusterTokenContext))
	for _, part := range []string{namespace, name, uid} {
		// Names and UIDs never hold a NUL: the parts cannot run together.
		m.Write([]byte{0})
		m.Write([]byte(part))
	}
	return hex.EncodeToString(m.Sum(nil))
}

// SetToken puts token on req as a bearer token. An empty token sets nothing.
func SetToken(req *http.Request, token string) {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

// TokenMatches reports whether req carries want as its bearer token. An
// empty want never matches.
func TokenMatches(req *http.Request, want string) bool {
	if want == "" {
		return false
	}
	got, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

// TokenTransport sends each request with the first of Tokens and, only
// when the agent answers 401, again with the next, and so on: the first
// is the cluster's current token, a later one what its agents may still
// require while their mounted Secret catches up. Empty tokens are skipped;
// with none, requests go as they are. A request whose body cannot be
// read again (no GetBody) is sent once.
type TokenTransport struct {
	Tokens []string
	// Base sends the requests; nil is http.DefaultTransport.
	Base http.RoundTripper
}

func (t *TokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	var tokens []string
	for _, tok := range t.Tokens {
		if tok != "" {
			tokens = append(tokens, tok)
		}
	}
	if len(tokens) == 0 {
		return base.RoundTrip(req)
	}
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		tokens = tokens[:1]
	}
	for i, tok := range tokens {
		r := req.Clone(req.Context())
		if i > 0 && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			r.Body = body
		}
		r.Header.Set("Authorization", "Bearer "+tok)
		resp, err := base.RoundTrip(r)
		if err != nil || resp.StatusCode != http.StatusUnauthorized || i == len(tokens)-1 {
			return resp, err
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
	}
	return nil, nil // not reached: the last token always returns
}
