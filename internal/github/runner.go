package github

import (
	"bytes"
	"cmp"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/actions/scaleset"

	"github.com/zebradil/brigada/internal/runservice"
)

// Kinds of errors that mean something, as GitHub spells them.
const (
	runnerNotFound = "RunnerNotFound"
	sessionInvalid = "RunnerSessionInvalid"
	versionTooOld  = "RunnerVersionTooOld"
	ackJobNotFound = "AcknowledgeJobNotFound"
	invalidClient  = "invalid_client"
)

// apiError is an unsuccessful answer. It leaves out the body, which may quote the request.
type apiError struct {
	op         string
	code       int
	source     string // the service that answered, if it says so
	kind       string
	retryAfter time.Duration
}

func (e *apiError) Error() string {
	return strings.TrimSpace(fmt.Sprintf("%s: HTTP %d %s", e.op, e.code, e.kind))
}

func kind(err error) string {
	if e, ok := errors.AsType[*apiError](err); ok {
		return e.kind
	}
	return ""
}

// answered tells whether op itself, not the token request before it, was answered with one of codes.
func answered(err error, op string, codes ...int) bool {
	e, ok := errors.AsType[*apiError](err)
	return ok && e.op == op && slices.Contains(codes, e.code)
}

// clean removes the URL that net/http puts into its errors, because its query is not for logs.
func clean(err error) error {
	if e, ok := errors.AsType[*url.Error](err); ok {
		return e.Err
	}
	return err
}

// exceptionName finds the last part of a .NET type name in "Name.Space.SomeException, Assembly".
var exceptionName = regexp.MustCompile(`^(?:\w+\.)*(\w+)(?:,|$)`)

// fromLibrary makes an *apiError of the scale set library's error, whose text quotes GitHub's reply.
func fromLibrary(op string, err error) error {
	if err == nil {
		return nil
	}
	e, ok := errors.AsType[*scaleset.RequestResponseError](err)
	if !ok || e.Response == nil {
		return fmt.Errorf("%s: %w", op, clean(err))
	}
	out := &apiError{op: op, code: e.Response.StatusCode, kind: "unexpected reply"}
	if out.code/100 != 2 {
		var body struct{ TypeName string }
		_ = json.NewDecoder(e.Response.Body).Decode(&body)
		out.kind = ""
		if m := exceptionName.FindStringSubmatch(body.TypeName); m != nil {
			out.kind = m[1]
		}
	}
	if limited, ok := errors.AsType[*scaleset.RateLimitError](err); ok {
		out.retryAfter = limited.RetryAfter
	}
	return out
}

// maxWait is the longest pause between two attempts, unless the operation has a time limit of its own.
const maxWait = 30 * time.Second

// backoff is what GitHub asked for in err or else a random time that grows with attempt from 1 to 30 seconds. It is
// never longer than most.
func backoff(attempt int, err error, most time.Duration) time.Duration {
	if e, ok := errors.AsType[*apiError](err); ok && e.retryAfter > 0 {
		return min(e.retryAfter, most)
	}
	limit := min(maxWait, 2*time.Second<<min(attempt, 4))
	return min(time.Second+mathrand.N(limit-time.Second), most)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// pace waits a second if a poll that brought nothing took less than that, so that it is not repeated in a hot loop.
func pace(ctx context.Context, asked time.Time) error {
	if time.Since(asked) >= time.Second {
		return nil
	}
	return sleep(ctx, time.Second)
}

// runner is what a just-in-time configuration holds.
type runner struct {
	file               []byte // .runner, which the Worker needs
	broker             string // base URL
	clientID, audience string
	tokenURL           string
	pss                bool
	key                *rsa.PrivateKey
}

// parseJIT reads an encoded just-in-time configuration. Its errors never quote it.
func parseJIT(encoded string) (*runner, error) {
	var files map[string][]byte
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || json.Unmarshal(raw, &files) != nil {
		return nil, errors.New("just-in-time configuration has an unknown format")
	}
	var settings struct{ ServerURLV2 string }
	var credentials struct {
		Data struct {
			ClientID, AuthorizationURL, OAuthEndpointURL string
			RequireFipsCryptography                      any
		}
	}
	var key struct{ Modulus, Exponent, D, P, Q []byte }
	content := func(name string) []byte { return bytes.TrimPrefix(files[name], []byte("\xef\xbb\xbf")) }
	for name, into := range map[string]any{
		".runner": &settings, ".credentials": &credentials, ".credentials_rsaparams": &key,
	} {
		if json.Unmarshal(content(name), into) != nil {
			return nil, fmt.Errorf("just-in-time configuration: %s is not the expected JSON", name)
		}
	}
	number := func(b []byte) *big.Int { return new(big.Int).SetBytes(b) }
	d := credentials.Data
	r := &runner{
		file: content(".runner"), broker: settings.ServerURLV2, clientID: d.ClientID, audience: d.AuthorizationURL,
		tokenURL: cmp.Or(d.OAuthEndpointURL, d.AuthorizationURL),
		pss:      strings.EqualFold(fmt.Sprint(d.RequireFipsCryptography), "true"),
		key: &rsa.PrivateKey{
			PublicKey: rsa.PublicKey{N: number(key.Modulus), E: int(number(key.Exponent).Int64())},
			D:         number(key.D), Primes: []*big.Int{number(key.P), number(key.Q)},
		},
	}
	if r.broker == "" || r.clientID == "" || r.audience == "" {
		return nil, errors.New("just-in-time configuration lacks its broker or credentials")
	}
	if r.key.Validate() != nil {
		return nil, errors.New("just-in-time configuration has an invalid key")
	}
	r.key.Precompute()
	return r, nil
}

// assertion proves to the token endpoint that the runner holds its key.
func (r *runner) assertion(now time.Time) (string, error) {
	alg, opts := "RS256", crypto.SignerOpts(crypto.SHA256)
	if r.pss {
		alg, opts = "PS256", &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash, Hash: crypto.SHA256}
	}
	var parts [2]string
	for i, v := range []any{
		map[string]string{"typ": "JWT", "alg": alg},
		map[string]any{
			"iss": r.clientID, "sub": r.clientID, "aud": r.audience, "jti": uuid.New().String(),
			// GitHub's clock may be behind.
			"nbf": now.Add(-30 * time.Second).Unix(), "iat": now.Add(-30 * time.Second).Unix(),
			"exp": now.Add(4 * time.Minute).Unix(),
		},
	} {
		b, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		parts[i] = base64.RawURLEncoding.EncodeToString(b)
	}
	signed := parts[0] + "." + parts[1]
	sum := sha256.Sum256([]byte(signed))
	sig, err := r.key.Sign(rand.Reader, sum[:], opts)
	return signed + "." + base64.RawURLEncoding.EncodeToString(sig), err
}

// maxReply is more than any real job message has.
const maxReply = 32 << 20

// send makes one request. An answer that is not a success becomes an *apiError.
func send(ctx context.Context, c *http.Client, op, method, u string, header http.Header, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, clean(err))
	}
	req.Header = header
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "brigada")
	resp, err := c.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, clean(err))
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if resp.StatusCode/100 != 2 {
		var e struct{ Source, ErrorKind, Error string }
		if json.Unmarshal(reply, &e) == nil && strings.EqualFold(e.Error, invalidClient) {
			e.ErrorKind = invalidClient
		}
		return nil, &apiError{op, resp.StatusCode, e.Source, e.ErrorKind, runservice.RetryAfter(resp.Header)}
	}
	if len(reply) > maxReply {
		return nil, fmt.Errorf("%s: reply is too long", op)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	return reply, nil
}

// login exchanges the runner's key for an access token.
func (r *runner) login(ctx context.Context, c *http.Client) (token string, lifetime time.Duration, err error) {
	assertion, err := r.assertion(time.Now())
	if err != nil {
		return "", 0, err
	}
	form := url.Values{
		"grant_type":            {"client_credentials"},
		"client_assertion_type": {"urn:ietf:params:oauth:client-assertion-type:jwt-bearer"},
		"client_assertion":      {assertion},
	}
	reply, err := send(ctx, c, "login", http.MethodPost, r.tokenURL,
		http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, []byte(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	var t struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if json.Unmarshal(reply, &t) != nil || t.AccessToken == "" {
		return "", 0, errors.New("login: unexpected reply")
	}
	return t.AccessToken, time.Duration(t.ExpiresIn) * time.Second, nil
}

var timeSpan = regexp.MustCompile(`^(?:(\d{1,4})\.)?(\d{1,2}):(\d{1,2}):(\d{1,2}(?:\.\d+)?)$`)

// parseTimeSpan reads .NET's [d.]hh:mm:ss[.fffffff]; anything else means GitHub's default of 5 minutes.
func parseTimeSpan(s string) time.Duration {
	m := timeSpan.FindStringSubmatch(s)
	if m == nil {
		return 5 * time.Minute
	}
	days, err1 := time.ParseDuration(cmp.Or(m[1], "0") + "h")
	rest, err2 := time.ParseDuration(m[2] + "h" + m[3] + "m" + m[4] + "s")
	if err1 != nil || err2 != nil {
		return 5 * time.Minute
	}
	return 24*days + rest
}
