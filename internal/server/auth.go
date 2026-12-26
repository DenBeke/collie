package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/golang-jwt/jwt/v5"
	echojwt "github.com/labstack/echo-jwt/v5"
	"github.com/labstack/echo/v5"
)

// This file is the server's authentication. It follows the OAuth 2.0 client
// credentials flow: a client sends its ID and secret to the token endpoint
// and gets a token back, and it sends that token with every other request.
// The secret itself is only ever sent to the token endpoint.

// AuthConfig is the authentication part of the config.
type AuthConfig struct {
	// Disabled turns authentication off: everyone who can reach the server
	// can then read and append everything. Only for local use.
	Disabled bool `env:"DISABLED" envDefault:"false"`

	// Clients are the clients that may get a token: client ID to secret.
	// In the environment it is written as "billing:secret1,reports:secret2".
	Clients map[string]string `env:"CLIENTS"`

	// TokenSecret is the key the server signs its tokens with. Every instance
	// of the server needs the same one. Changing it makes every token that is
	// still in use invalid.
	TokenSecret string `env:"TOKEN_SECRET"`
}

const (
	// minClientSecretLength and minTokenSecretLength are in characters. A
	// secret from "openssl rand -hex 32" has 64.
	minClientSecretLength = 16
	minTokenSecretLength  = 32

	// tokenLifetime is how long a token is valid. A client gets a new one
	// with its ID and secret when the old one has expired.
	tokenLifetime = 15 * time.Minute

	// tokenIssuer is who the tokens say they come from.
	tokenIssuer = "collie"
)

// validate checks that authentication is either switched off on purpose, or
// has everything it needs. Its errors never repeat a secret.
func (c AuthConfig) validate() error {
	if c.Disabled {
		return nil
	}
	if len(c.Clients) == 0 {
		return errors.New(`AUTH_CLIENTS is not set: write it as "client-id:secret,other-id:other-secret", or set AUTH_DISABLED=true to run without authentication`)
	}
	for id, secret := range c.Clients {
		if id == "" {
			return errors.New("AUTH_CLIENTS has a client without an ID")
		}
		if len(secret) < minClientSecretLength {
			return fmt.Errorf("AUTH_CLIENTS: the secret of client %q is shorter than %d characters", id, minClientSecretLength)
		}
	}
	if len(c.TokenSecret) < minTokenSecretLength {
		return fmt.Errorf("AUTH_TOKEN_SECRET must be at least %d characters, for example from: openssl rand -hex 32", minTokenSecretLength)
	}
	return nil
}

// authenticator hands out tokens to the configured clients, and checks the
// tokens that come back with their requests.
type authenticator struct {
	clients     map[string]string
	tokenSecret []byte
}

func newAuthenticator(config AuthConfig) *authenticator {
	return &authenticator{clients: config.Clients, tokenSecret: []byte(config.TokenSecret)}
}

// tokenResponse is the body of a successful token response, as OAuth 2.0
// defines it.
type tokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	// ExpiresIn is the lifetime of the token in seconds.
	ExpiresIn int `json:"expires_in"`
}

// tokenErrorResponse is the body of a failed token response, as OAuth 2.0
// defines it.
type tokenErrorResponse struct {
	Error string `json:"error"`
}

// maxTokenRequestBytes is the largest token request the server reads: 4 KiB.
const maxTokenRequestBytes = 4 * 1024

// handleIssueToken is the HTTP endpoint that gives a client a token:
// POST /oauth2/token. The request is a form with
// grant_type=client_credentials. The client ID and secret come in the
// Authorization header as Basic auth, or in the form as client_id and
// client_secret.
func (a *authenticator) handleIssueToken(c *echo.Context) error {
	request := c.Request()
	request.Body = http.MaxBytesReader(c.Response(), request.Body, maxTokenRequestBytes)
	if err := request.ParseForm(); err != nil {
		return c.JSON(http.StatusBadRequest, tokenErrorResponse{Error: "invalid_request"})
	}
	if request.PostForm.Get("grant_type") != "client_credentials" {
		return c.JSON(http.StatusBadRequest, tokenErrorResponse{Error: "unsupported_grant_type"})
	}

	clientID, secret := clientCredentials(request)
	if !a.isValidClient(clientID, secret) {
		c.Response().Header().Set("WWW-Authenticate", `Basic realm="collie"`)
		return c.JSON(http.StatusUnauthorized, tokenErrorResponse{Error: "invalid_client"})
	}

	token, err := a.issueToken(clientID, time.Now())
	if err != nil {
		return fmt.Errorf("could not sign a token: %w", err)
	}
	// A token must not end up in a cache between the server and the client.
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, tokenResponse{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresIn:   int(tokenLifetime.Seconds()),
	})
}

// clientCredentials reads the client ID and secret from a token request.
func clientCredentials(request *http.Request) (clientID, secret string) {
	clientID, secret, ok := request.BasicAuth()
	if !ok {
		return request.PostForm.Get("client_id"), request.PostForm.Get("client_secret")
	}
	// OAuth 2.0 has clients URL-encode both values before putting them in the
	// header. If that fails, the values are used as they are.
	if decoded, err := url.QueryUnescape(clientID); err == nil {
		clientID = decoded
	}
	if decoded, err := url.QueryUnescape(secret); err == nil {
		secret = decoded
	}
	return clientID, secret
}

// isValidClient reports whether secret is the secret of the client with this
// ID. It takes the same time for an unknown client as for a wrong secret, so
// the response time gives nothing away.
func (a *authenticator) isValidClient(clientID, secret string) bool {
	wantSecret, isKnown := a.clients[clientID]
	// Hashing first gives both sides the same length, which the constant-time
	// comparison needs.
	want := sha256.Sum256([]byte(wantSecret))
	got := sha256.Sum256([]byte(secret))
	isEqual := subtle.ConstantTimeCompare(want[:], got[:]) == 1
	return isKnown && isEqual
}

// issueToken creates and signs a token that says who the client is and until
// when the token is valid.
func (a *authenticator) issueToken(clientID string, now time.Time) (string, error) {
	claims := jwt.RegisteredClaims{
		Issuer:    tokenIssuer,
		Subject:   clientID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(tokenLifetime)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.tokenSecret)
}

// requireTokenMiddleware returns the middleware that guards the API. A
// request gets through only with a valid token in its header, as
// "Authorization: Bearer <token>". Every other request is answered with 401.
//
// Finding the token in the request and answering 401 is done by echo's JWT
// middleware. What counts as a valid token is decided by verifyToken.
func (a *authenticator) requireTokenMiddleware() (echo.MiddlewareFunc, error) {
	return echojwt.Config{
		ParseTokenFunc: func(c *echo.Context, token string) (any, error) {
			return a.verifyToken(token)
		},
	}.ToMiddleware()
}

// verifyToken is the counterpart of issueToken. It accepts a token only if
// this server signed it, it names this server as its issuer, and it has an
// expiry time that has not passed.
func (a *authenticator) verifyToken(token string) (*jwt.Token, error) {
	signingKey := func(*jwt.Token) (any, error) { return a.tokenSecret, nil }
	return jwt.ParseWithClaims(token, &jwt.RegisteredClaims{}, signingKey,
		// Naming the one accepted algorithm rules out a token that claims to
		// need no signature.
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(tokenIssuer),
		jwt.WithExpirationRequired(),
	)
}
