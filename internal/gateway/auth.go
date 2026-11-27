package gateway

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type Identity struct {
	Subject string    `json:"subject"`
	Tenants []string  `json:"tenants"`
	Roles   []string  `json:"roles"`
	Scopes  []string  `json:"scopes"`
	Expires time.Time `json:"expires,omitempty"`
}

func (p Identity) CanEnter(tenant string) bool { return slices.Contains(p.Tenants, tenant) }
func (p Identity) HasRole(role string) bool    { return slices.Contains(p.Roles, role) }
func (p Identity) HasScope(scope string) bool  { return slices.Contains(p.Scopes, scope) }

type Token struct {
	Token string `json:"token"`
	Identity
}

type authToken struct {
	digest [32]byte
	id     Identity
}

type Auth struct {
	Issuer      string
	Audience    string
	JWKS        string
	Client      *http.Client
	tokens      []authToken
	mu          sync.Mutex
	keys        map[string]*rsa.PublicKey
	nextRefresh time.Time
}

func (a *Auth) SetTokens(tokens []Token) error {
	for _, t := range tokens {
		if len(t.Token) < 24 || t.Subject == "" || len(t.Tenants) == 0 || len(t.Scopes) == 0 {
			return errors.New("API token requires at least 24 characters, subject, tenants, and scopes")
		}
		a.tokens = append(a.tokens, authToken{digest: sha256.Sum256([]byte(t.Token)), id: t.Identity})
	}
	return nil
}

type claims struct {
	jwt.RegisteredClaims
	Tenants []string `json:"tenants"`
	Roles   []string `json:"roles"`
	Scope   string   `json:"scope"`
}

func (a *Auth) Authenticate(ctx context.Context, raw string) (Identity, error) {
	if raw == "" || len(raw) > 16384 {
		return Identity{}, errors.New("invalid credential")
	}
	digest := sha256.Sum256([]byte(raw))
	for _, token := range a.tokens {
		if subtle.ConstantTimeCompare(digest[:], token.digest[:]) == 1 {
			if !token.id.Expires.IsZero() && time.Now().After(token.id.Expires) {
				return Identity{}, errors.New("expired credential")
			}
			return token.id, nil
		}
	}
	if a.Issuer == "" || a.Audience == "" || a.JWKS == "" {
		return Identity{}, errors.New("invalid credential")
	}
	c := new(claims)
	_, err := jwt.ParseWithClaims(raw, c, func(t *jwt.Token) (any, error) {
		key, _ := t.Header["kid"].(string)
		return a.key(ctx, key)
	}, jwt.WithIssuer(a.Issuer), jwt.WithAudience(a.Audience), jwt.WithExpirationRequired(), jwt.WithValidMethods([]string{"RS256"}))
	if err != nil || c.Subject == "" || len(c.Tenants) == 0 {
		return Identity{}, errors.New("invalid credential")
	}
	return Identity{Subject: c.Subject, Tenants: c.Tenants, Roles: c.Roles, Scopes: strings.Fields(c.Scope), Expires: c.ExpiresAt.Time}, nil
}

func (a *Auth) key(ctx context.Context, id string) (*rsa.PublicKey, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if id == "" {
		return nil, errors.New("missing key ID")
	}
	if time.Now().After(a.nextRefresh) {
		a.nextRefresh = time.Now().Add(2 * time.Second)
		a.keys = nil
		refresh, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(refresh, http.MethodGet, a.JWKS, nil)
		if err != nil {
			return nil, err
		}
		res, err := a.Client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return nil, errors.New("JWKS unavailable")
		}
		body, err := readBounded(res.Body, 64<<10)
		if err != nil {
			return nil, err
		}
		var doc struct {
			Keys []struct{ Kid, Kty, N, E, Use, Alg string } `json:"keys"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			return nil, err
		}
		next := make(map[string]*rsa.PublicKey)
		for _, k := range doc.Keys {
			if k.Kty != "RSA" || (k.Use != "" && k.Use != "sig") || (k.Alg != "" && k.Alg != "RS256") {
				continue
			}
			n, nErr := base64.RawURLEncoding.DecodeString(k.N)
			e, eErr := base64.RawURLEncoding.DecodeString(k.E)
			exponent := new(big.Int).SetBytes(e)
			modulus := new(big.Int).SetBytes(n)
			if nErr == nil && eErr == nil && modulus.BitLen() >= 2048 && exponent.IsInt64() &&
				exponent.Int64() >= 3 && exponent.Int64() <= 1<<31-1 {
				next[k.Kid] = &rsa.PublicKey{N: modulus, E: int(exponent.Int64())}
			}
		}
		a.keys = next
		a.nextRefresh = time.Now().Add(time.Minute)
	}
	if key := a.keys[id]; key != nil {
		return key, nil
	}
	return nil, errors.New("unknown signing key")
}

type identityKey struct{}

func withIdentity(ctx context.Context, p Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, p)
}

func identity(ctx context.Context) Identity {
	p, _ := ctx.Value(identityKey{}).(Identity)
	return p
}

func bearer(r *http.Request) string {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return token
}

func policyAllows(p Identity, t Tool) bool {
	if p.Subject == "" || !p.CanEnter(t.Service.Tenant) || !p.HasScope("tools:invoke") ||
		(!p.Expires.IsZero() && time.Now().After(p.Expires)) {
		return false
	}
	for _, subject := range t.Service.Policy.Scopes {
		if !p.HasScope(subject) {
			return false
		}
	}
	return slices.ContainsFunc(t.Service.Policy.Roles, p.HasRole)
}
