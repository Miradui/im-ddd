package minio

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestStore_PresignedURLsUseUnreachablePublicEndpoint(t *testing.T) {
	// Fake internal MinIO endpoint responding to BucketExists (HEAD /<bucket>) and GetBucketLocation.
	internalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer internalSrv.Close()

	internalEndpoint := strings.TrimPrefix(internalSrv.URL, "http://")
	// Unreachable public endpoint simulating host-mapped Docker port (e.g., localhost:9000 from inside container).
	const unreachablePublicEndpoint = "minio-public.invalid:9000"

	store, err := NewStore(context.Background(), Config{
		Endpoint:       internalEndpoint,
		PublicEndpoint: unreachablePublicEndpoint,
		AccessKey:      "im_minio",
		SecretKey:      "im_minio_pass",
		Bucket:         "im-media",
		UseSSL:         false,
	})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	putURLRaw, putExp, err := store.PresignedPutObject(context.Background(), "uploads/avatar.png", 5*time.Minute)
	if err != nil {
		t.Fatalf("PresignedPutObject failed: %v", err)
	}
	if putExp.Before(time.Now().UTC()) {
		t.Fatalf("expected future expiry, got %v", putExp)
	}
	putURL, err := url.Parse(putURLRaw)
	if err != nil {
		t.Fatalf("parse put URL %q: %v", putURLRaw, err)
	}
	if putURL.Host != unreachablePublicEndpoint {
		t.Fatalf("PUT URL host = %q, want %q", putURL.Host, unreachablePublicEndpoint)
	}
	if !strings.Contains(putURL.Path, "/im-media/uploads/avatar.png") {
		t.Fatalf("PUT URL path = %q, want bucket/object path", putURL.Path)
	}
	if putURL.Query().Get("X-Amz-Signature") == "" {
		t.Fatalf("PUT URL missing X-Amz-Signature: %q", putURLRaw)
	}

	getURLRaw, _, err := store.PresignedGetObject(context.Background(), "uploads/avatar.png", 5*time.Minute)
	if err != nil {
		t.Fatalf("PresignedGetObject failed: %v", err)
	}
	getURL, err := url.Parse(getURLRaw)
	if err != nil {
		t.Fatalf("parse get URL %q: %v", getURLRaw, err)
	}
	if getURL.Host != unreachablePublicEndpoint {
		t.Fatalf("GET URL host = %q, want %q", getURL.Host, unreachablePublicEndpoint)
	}
	if getURL.Query().Get("X-Amz-Signature") == "" {
		t.Fatalf("GET URL missing X-Amz-Signature: %q", getURLRaw)
	}

	// HealthCheck must still talk to the reachable internal Endpoint, not PublicEndpoint.
	if err := store.HealthCheck(context.Background()); err != nil {
		t.Fatalf("HealthCheck against internal endpoint failed: %v", err)
	}
}

func TestStore_PresignedURLsDefaultToEndpointWhenPublicEmpty(t *testing.T) {
	internalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer internalSrv.Close()

	internalEndpoint := strings.TrimPrefix(internalSrv.URL, "http://")

	store, err := NewStore(context.Background(), Config{
		Endpoint:  internalEndpoint,
		AccessKey: "im_minio",
		SecretKey: "im_minio_pass",
		Bucket:    "im-media",
		UseSSL:    false,
	})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	putURLRaw, _, err := store.PresignedPutObject(context.Background(), "uploads/doc.pdf", 5*time.Minute)
	if err != nil {
		t.Fatalf("PresignedPutObject failed: %v", err)
	}
	putURL, err := url.Parse(putURLRaw)
	if err != nil {
		t.Fatalf("parse put URL: %v", err)
	}
	if putURL.Host != internalEndpoint {
		t.Fatalf("PUT URL host = %q, want %q", putURL.Host, internalEndpoint)
	}
}
