package server_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/oauth2/clientcredentials"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/internal/server"
)

const (
	billingSecret = "billing-secret-0123456789"
	tokenSecret   = "token-secret-0123456789-0123456789"
)

var withAuth = server.AuthConfig{
	Clients:     map[string]string{"billing": billingSecret, "reports": "reports-secret-0123456789"},
	TokenSecret: tokenSecret,
}

// startWithAuth serves the routes of a server in memory with authentication
// on, and returns its URL.
func startWithAuth(t *testing.T) string {
	t.Helper()
	s, err := server.New(server.Config{DatabaseURL: "memory:", Auth: withAuth})
	if err != nil {
		t.Fatal(err)
	}
	listener := httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		listener.Close()
		_ = s.Close()
	})
	return listener.URL
}

// requestToken posts a token request. basicID and basicSecret go in the
// Authorization header unless both are empty.
func requestToken(t *testing.T, serverURL, basicID, basicSecret string, form url.Values) (status int, header http.Header, body map[string]any) {
	t.Helper()
	request, err := http.NewRequest("POST", serverURL+"/oauth2/token", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if basicID != "" || basicSecret != "" {
		request.SetBasicAuth(basicID, basicSecret)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, &body); err != nil {
		t.Fatalf("response %d is not JSON: %s", response.StatusCode, content)
	}
	return response.StatusCode, response.Header, body
}

var clientCredentialsGrant = url.Values{"grant_type": {"client_credentials"}}

func TestToken(t *testing.T) {
	serverURL := startWithAuth(t)
	before := time.Now()

	status, header, body := requestToken(t, serverURL, "billing", billingSecret, clientCredentialsGrant)
	if status != 200 || body["token_type"] != "Bearer" || body["expires_in"] != float64(900) {
		t.Fatalf("response is %d %v", status, body)
	}
	if header.Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control is %q, want no-store", header.Get("Cache-Control"))
	}

	// The token is signed with the token secret and says who it is for, who
	// made it and until when it is valid.
	var claims jwt.RegisteredClaims
	_, err := jwt.ParseWithClaims(body["access_token"].(string), &claims, func(*jwt.Token) (any, error) {
		return []byte(tokenSecret), nil
	}, jwt.WithValidMethods([]string{"HS256"}))
	if err != nil {
		t.Fatalf("the token does not verify: %v", err)
	}
	if claims.Subject != "billing" || claims.Issuer != "collie" {
		t.Errorf("token is for %q from %q, want billing from collie", claims.Subject, claims.Issuer)
	}
	lifetime := claims.ExpiresAt.Sub(before)
	if lifetime < 14*time.Minute || lifetime > 16*time.Minute {
		t.Errorf("token is valid for %v, want 15 minutes", lifetime)
	}
}

func TestToken_CredentialsInTheForm(t *testing.T) {
	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {"reports"}, "client_secret": {"reports-secret-0123456789"}}
	status, _, body := requestToken(t, startWithAuth(t), "", "", form)
	if status != 200 || body["access_token"] == "" {
		t.Errorf("response is %d %v", status, body)
	}
}

func TestToken_Refused(t *testing.T) {
	serverURL := startWithAuth(t)
	requests := []struct {
		name      string
		id        string
		secret    string
		form      url.Values
		status    int
		wantError string
	}{
		{"wrong secret", "billing", "not-the-secret", clientCredentialsGrant, 401, "invalid_client"},
		{"unknown client", "nobody", billingSecret, clientCredentialsGrant, 401, "invalid_client"},
		{"another client's secret", "reports", billingSecret, clientCredentialsGrant, 401, "invalid_client"},
		{"no credentials", "", "", clientCredentialsGrant, 401, "invalid_client"},
		{"another grant type", "billing", billingSecret, url.Values{"grant_type": {"password"}}, 400, "unsupported_grant_type"},
		{"no grant type", "billing", billingSecret, url.Values{}, 400, "unsupported_grant_type"},
	}
	for _, request := range requests {
		status, _, body := requestToken(t, serverURL, request.id, request.secret, request.form)
		if status != request.status || body["error"] != request.wantError || body["access_token"] != nil {
			t.Errorf("%s: response is %d %v", request.name, status, body)
		}
	}
}

// The health check is for a gateway or a hosting platform, which has no
// token. It answers without one, while the API next to it does not.
func TestHealth_NeedsNoToken(t *testing.T) {
	serverURL := startWithAuth(t)

	response, err := http.Get(serverURL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"status":"ok"}` {
		t.Errorf("GET /health answered %d %s", response.StatusCode, body)
	}

	response, err = http.Get(serverURL + "/v1/eventstore/head")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET /v1/eventstore/head without a token answered %d, want 401", response.StatusCode)
	}
}

func TestToken_NoEndpointWithoutAuth(t *testing.T) {
	s, err := server.New(server.Config{DatabaseURL: "memory:", Auth: server.AuthConfig{Disabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	listener := httptest.NewServer(s.Handler())
	defer listener.Close()

	status, _, _ := requestToken(t, listener.URL, "billing", billingSecret, clientCredentialsGrant)
	if status != 404 {
		t.Errorf("response is %d, want 404", status)
	}
}

func TestAuthConfig(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		// wantError is a part of the error message, or empty for no error.
		wantError string
	}{
		{name: "two clients", env: map[string]string{
			"AUTH_CLIENTS":      "billing:" + billingSecret + ",reports:reports-secret-0123456789",
			"AUTH_TOKEN_SECRET": tokenSecret,
		}},
		{name: "disabled", env: map[string]string{"AUTH_DISABLED": "true"}},
		{name: "nothing set", env: nil, wantError: "AUTH_CLIENTS is not set"},
		{name: "short client secret", env: map[string]string{
			"AUTH_CLIENTS":      "billing:2short",
			"AUTH_TOKEN_SECRET": tokenSecret,
		}, wantError: `the secret of client "billing" is shorter than 16 characters`},
		{name: "no token secret", env: map[string]string{
			"AUTH_CLIENTS": "billing:" + billingSecret,
		}, wantError: "AUTH_TOKEN_SECRET must be at least 32 characters"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "memory:")
			for _, name := range []string{"AUTH_DISABLED", "AUTH_CLIENTS", "AUTH_TOKEN_SECRET"} {
				t.Setenv(name, "")
			}
			for name, value := range test.env {
				t.Setenv(name, value)
			}

			config, err := server.ConfigFromEnv()
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("error is %v, want it to mention %q", err, test.wantError)
				}
				// The error is logged, so it must not repeat the secret.
				if strings.Contains(err.Error(), "2short") {
					t.Errorf("error repeats the secret: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if test.name == "two clients" && (len(config.Auth.Clients) != 2 || config.Auth.Clients["billing"] != billingSecret) {
				t.Errorf("clients are %v", config.Auth.Clients)
			}
		})
	}
}

// A store client that logs in with the standard OAuth 2.0 client: it gets a
// token with the ID and secret and sends it with every request.
func storeFor(serverURL, clientID, secret string) *httpstore.EventStoreClient {
	credentials := clientcredentials.Config{
		ClientID:     clientID,
		ClientSecret: secret,
		TokenURL:     serverURL + "/oauth2/token",
	}
	return httpstore.NewEventStoreClient(serverURL, httpstore.WithHTTPClient(credentials.Client(context.Background())))
}

func TestAPI_WithClientCredentials(t *testing.T) {
	serverURL := startWithAuth(t)

	store := storeFor(serverURL, "billing", billingSecret)
	if err := store.Append(context.Background(), []collie.Event{{Type: "InvoiceSent"}}, nil); err != nil {
		t.Fatal(err)
	}
	if types := eventTypes(t, store); len(types) != 1 || types[0] != "InvoiceSent" {
		t.Errorf("read %v", types)
	}

	// The wrong secret gets no token, so no request reaches the API.
	err := storeFor(serverURL, "billing", "not-the-secret").Append(context.Background(), []collie.Event{{Type: "A"}}, nil)
	if err == nil || !strings.Contains(err.Error(), "invalid_client") {
		t.Errorf("append with the wrong secret returned %v", err)
	}

	// Without a token the API answers 401.
	err = httpstore.NewEventStoreClient(serverURL).Append(context.Background(), []collie.Event{{Type: "A"}}, nil)
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("append without a token returned %v", err)
	}

	if types := eventTypes(t, store); len(types) != 1 {
		t.Errorf("the refused appends left %v", types)
	}
}

// sign makes a token the way the server does, but with whatever is asked for.
func sign(t *testing.T, method jwt.SigningMethod, key any, claims jwt.RegisteredClaims) string {
	t.Helper()
	token, err := jwt.NewWithClaims(method, claims).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestAPI_RefusesBadTokens(t *testing.T) {
	serverURL := startWithAuth(t)
	inAnHour := jwt.NewNumericDate(time.Now().Add(time.Hour))
	anHourAgo := jwt.NewNumericDate(time.Now().Add(-time.Hour))
	ours := []byte(tokenSecret)

	good := sign(t, jwt.SigningMethodHS256, ours, jwt.RegisteredClaims{Issuer: "collie", Subject: "billing", ExpiresAt: inAnHour})
	tokens := []struct {
		name   string
		header string
		status int
	}{
		{"a good token", "Bearer " + good, 200},
		{"no header", "", 401},
		{"not a token", "Bearer not-a-token", 401},
		{"the secret itself, as Basic auth", "Basic YmlsbGluZzpiaWxsaW5nLXNlY3JldC0wMTIzNDU2Nzg5", 401},
		{"expired", "Bearer " + sign(t, jwt.SigningMethodHS256, ours, jwt.RegisteredClaims{Issuer: "collie", ExpiresAt: anHourAgo}), 401},
		{"no expiry", "Bearer " + sign(t, jwt.SigningMethodHS256, ours, jwt.RegisteredClaims{Issuer: "collie"}), 401},
		{"another issuer", "Bearer " + sign(t, jwt.SigningMethodHS256, ours, jwt.RegisteredClaims{Issuer: "someone-else", ExpiresAt: inAnHour}), 401},
		{"signed with another key", "Bearer " + sign(t, jwt.SigningMethodHS256, []byte("another-key-0123456789-0123456789"), jwt.RegisteredClaims{Issuer: "collie", ExpiresAt: inAnHour}), 401},
		{"another algorithm", "Bearer " + sign(t, jwt.SigningMethodHS512, ours, jwt.RegisteredClaims{Issuer: "collie", ExpiresAt: inAnHour}), 401},
		{"no signature", "Bearer " + sign(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, jwt.RegisteredClaims{Issuer: "collie", ExpiresAt: inAnHour}), 401},
	}
	for _, token := range tokens {
		request, err := http.NewRequest("GET", serverURL+"/v1/eventstore/head", nil)
		if err != nil {
			t.Fatal(err)
		}
		if token.header != "" {
			request.Header.Set("Authorization", token.header)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != token.status {
			t.Errorf("%s: response is %d, want %d", token.name, response.StatusCode, token.status)
		}
	}
}
