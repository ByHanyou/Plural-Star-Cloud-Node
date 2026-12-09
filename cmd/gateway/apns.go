// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

const (
	apnsHostProd    = "https://api.push.apple.com"
	apnsHostSandbox = "https://api.sandbox.push.apple.com"
	jwtLifetime     = 45 * time.Minute
)

type apnsClient struct {
	key      *ecdsa.PrivateKey
	keyID    string
	teamID   string
	bundleID string
	http     *http.Client

	mu       sync.Mutex
	jwt      string
	jwtBirth time.Time
}

func newAPNSClient(keyPath, keyID, teamID, bundleID string) (*apnsClient, error) {
	raw, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, fmt.Errorf("read apns key %q: %w", keyPath, err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, fmt.Errorf("apns key %q is not PEM", keyPath)
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse apns key: %w", err)
	}
	ec, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("apns key is not an EC key")
	}
	return &apnsClient{
		key:      ec,
		keyID:    keyID,
		teamID:   teamID,
		bundleID: bundleID,
		http:     &http.Client{Timeout: 15 * time.Second},
	}, nil
}

func b64url(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}

func (c *apnsClient) token() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.jwt != "" && time.Since(c.jwtBirth) < jwtLifetime {
		return c.jwt, nil
	}
	header, _ := json.Marshal(map[string]string{"alg": "ES256", "kid": c.keyID})
	claims, _ := json.Marshal(map[string]any{"iss": c.teamID, "iat": time.Now().Unix()})
	signing := b64url(header) + "." + b64url(claims)
	digest := sha256.Sum256([]byte(signing))
	r, s, err := ecdsa.Sign(rand.Reader, c.key, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign apns jwt: %w", err)
	}
	sig := make([]byte, 64)
	rb, sb := r.Bytes(), s.Bytes()
	copy(sig[32-len(rb):32], rb)
	copy(sig[64-len(sb):64], sb)
	c.jwt = signing + "." + b64url(sig)
	c.jwtBirth = time.Now()
	return c.jwt, nil
}

func (c *apnsClient) pushLiveActivity(production bool, deviceToken string, contentState any) (int, error) {
	jwt, err := c.token()
	if err != nil {
		return 0, err
	}
	host := apnsHostSandbox
	if production {
		host = apnsHostProd
	}
	body, err := json.Marshal(map[string]any{
		"aps": map[string]any{
			"timestamp":     time.Now().Unix(),
			"event":         "update",
			"content-state": contentState,
		},
	})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, host+"/3/device/"+deviceToken, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("authorization", "bearer "+jwt)
	req.Header.Set("apns-topic", c.bundleID+".push-type.liveactivity")
	req.Header.Set("apns-push-type", "liveactivity")
	req.Header.Set("apns-priority", "10")
	req.Header.Set("apns-expiration", fmt.Sprintf("%d", time.Now().Add(time.Hour).Unix()))
	req.Header.Set("content-type", "application/json")

	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK {
		return http.StatusOK, nil
	}
	detail, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return res.StatusCode, fmt.Errorf("apns %d: %s", res.StatusCode, string(detail))
}

func (c *apnsClient) pushAlert(production bool, deviceToken, title, body, collapseID string) (int, error) {
	jwt, err := c.token()
	if err != nil {
		return 0, err
	}
	host := apnsHostSandbox
	if production {
		host = apnsHostProd
	}
	alert := map[string]any{"body": body}
	if title != "" {
		alert["title"] = title
	}
	payload, err := json.Marshal(map[string]any{
		"aps": map[string]any{
			"alert":     alert,
			"sound":     "default",
			"thread-id": collapseID,
		},
	})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, host+"/3/device/"+deviceToken, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("authorization", "bearer "+jwt)
	req.Header.Set("apns-topic", c.bundleID)
	req.Header.Set("apns-push-type", "alert")
	req.Header.Set("apns-priority", "10")
	req.Header.Set("apns-expiration", fmt.Sprintf("%d", time.Now().Add(time.Hour).Unix()))
	if len(collapseID) > 0 && len(collapseID) <= 64 {
		req.Header.Set("apns-collapse-id", collapseID)
	}
	req.Header.Set("content-type", "application/json")

	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK {
		return http.StatusOK, nil
	}
	detail, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return res.StatusCode, fmt.Errorf("apns %d: %s", res.StatusCode, string(detail))
}
