package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"
const leaseTTL = 15

type lease struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
	} `json:"metadata"`
	Spec struct {
		Holder   string `json:"holderIdentity"`
		Duration int    `json:"leaseDurationSeconds"`
		Renew    string `json:"renewTime"`
	} `json:"spec"`
}

func RunLeasedController(ctx context.Context, name string, c *Controller, interval time.Duration, onError func(error)) {
	ns, err := os.ReadFile(serviceAccountDir + "namespace")
	ca, caErr := os.ReadFile(serviceAccountDir + "ca.crt")
	host, hostErr := os.Hostname()
	if err != nil || caErr != nil || hostErr != nil {
		onError(errors.New("Kubernetes service account credentials unavailable"))
		return
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		onError(errors.New("invalid Kubernetes CA"))
		return
	}
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}, Timeout: 3 * time.Second}
	base := "https://kubernetes.default.svc/apis/coordination.k8s.io/v1/namespaces/" + strings.TrimSpace(string(ns)) + "/leases"
	identity := host + "-" + opaqueID()[:8]
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var cancelWorker context.CancelFunc
	var done chan struct{}
	var lastSuccess time.Time
	stop := func() {
		if cancelWorker != nil {
			cancelWorker()
			<-done
			cancelWorker = nil
		}
	}
	defer stop()
	for {
		won, err := renewLease(ctx, httpClient, base, name, identity)
		switch {
		case err != nil:
			if ctx.Err() == nil {
				onError(err)
			}
			if time.Since(lastSuccess) > 9*time.Second {
				stop()
			}
		case won:
			lastSuccess = time.Now()
			if cancelWorker == nil {
				workerCtx, cancel := context.WithCancel(ctx)
				if err := c.FenceWorker(workerCtx); err != nil {
					cancel()
					onError(err)
				} else {
					cancelWorker = cancel
					done = make(chan struct{})
					go func() { defer close(done); c.Run(workerCtx, interval, onError) }()
				}
			}
		default:
			stop()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func renewLease(ctx context.Context, client *http.Client, base, name, id string) (bool, error) {
	raw, err := os.ReadFile(serviceAccountDir + "token")
	if err != nil {
		return false, err
	}
	token := strings.TrimSpace(string(raw))
	request := func(method, url string, body []byte) ([]byte, int, error) {
		req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			return nil, 0, err
		}
		defer res.Body.Close()
		body, err = readBounded(res.Body, 64<<10)
		return body, res.StatusCode, err
	}
	url := base + "/" + name
	raw, code, err := request("GET", url, nil)
	if err != nil {
		return false, err
	}
	var candidate lease
	method := "PUT"
	switch code {
	case http.StatusOK:
		if err := json.Unmarshal(raw, &candidate); err != nil {
			return false, err
		}
		renewed, _ := time.Parse(time.RFC3339Nano, candidate.Spec.Renew)
		if candidate.Spec.Holder != "" && candidate.Spec.Holder != id &&
			time.Since(renewed) < time.Duration(candidate.Spec.Duration)*time.Second {
			return false, nil
		}
	case http.StatusNotFound:
		method, url = "POST", base
		candidate.APIVersion, candidate.Kind = "coordination.k8s.io/v1", "Lease"
		candidate.Metadata.Name = name
	default:
		return false, fmt.Errorf("lease read HTTP %d", code)
	}
	candidate.Spec.Holder, candidate.Spec.Duration, candidate.Spec.Renew = id, leaseTTL, time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")
	raw, _ = json.Marshal(candidate)
	raw, code, err = request(method, url, raw)
	if err != nil {
		return false, err
	}
	switch code {
	case http.StatusOK, http.StatusCreated:
		return true, nil
	case http.StatusConflict:
		return false, nil
	default:
		var msg struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &msg)
		return false, fmt.Errorf("lease update HTTP %d: %s", code, msg.Message)
	}
}
