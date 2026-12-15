package grpc

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	certutil "k8s.io/client-go/util/cert"
)

func TestNewCABundleWatcherRejectsInvalidInitialBundle(t *testing.T) {
	invalidPath := filepath.Join(t.TempDir(), "invalid.pem")
	if err := os.WriteFile(invalidPath, []byte("not PEM data"), 0600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		path string
	}{
		{name: "missing", path: filepath.Join(t.TempDir(), "missing.pem")},
		{name: "invalid PEM", path: invalidPath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watcher, err := NewCABundleWatcher(context.Background(), tt.path, time.Second)
			if err == nil {
				t.Fatalf("NewCABundleWatcher() error = nil, want an error")
			}
			if watcher != nil {
				t.Fatalf("NewCABundleWatcher() watcher = %v, want nil", watcher)
			}
		})
	}
}

func TestCABundleWatcherInitialSnapshot(t *testing.T) {
	caPEM, _, err := certutil.GenerateSelfSignedCertKey("test-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, caPEM, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := NewCABundleWatcher(ctx, path, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if watcher.CertPool() == nil {
		t.Fatal("CertPool() = nil, want the initial certificate pool")
	}

	bundle, hash := watcher.CABundle()
	if string(bundle) != string(caPEM) {
		t.Fatalf("CABundle() = %q, want %q", bundle, caPEM)
	}
	if want := fmt.Sprintf("%x", sha256.Sum256(caPEM)); hash != want {
		t.Fatalf("CABundle() hash = %q, want lower-case SHA-256 %q", hash, want)
	}

	bundle[0] ^= 0xff
	bundleAgain, _ := watcher.CABundle()
	if string(bundleAgain) != string(caPEM) {
		t.Fatal("CABundle() exposed the watcher's internal byte slice")
	}
}

func TestCABundleWatcherReloadsChangedPEM(t *testing.T) {
	firstPEM, _, err := certutil.GenerateSelfSignedCertKey("first-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondPEM, _, err := certutil.GenerateSelfSignedCertKey("second-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, firstPEM, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := NewCABundleWatcher(ctx, path, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(path, secondPEM, 0600); err != nil {
		t.Fatal(err)
	}

	wantHash := fmt.Sprintf("%x", sha256.Sum256(secondPEM))
	deadline := time.Now().Add(2 * time.Second)
	for {
		bundle, hash := watcher.CABundle()
		if hash == wantHash && string(bundle) == string(secondPEM) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("CABundle() hash = %q, want reloaded hash %q", hash, wantHash)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCABundleWatcherReloadsKubernetesSymlinkSwap(t *testing.T) {
	firstPEM, _, err := certutil.GenerateSelfSignedCertKey("first-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondPEM, _, err := certutil.GenerateSelfSignedCertKey("second-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	firstDir := filepath.Join(root, "..v1")
	secondDir := filepath.Join(root, "..v2")
	if err := os.Mkdir(firstDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(secondDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(firstDir, "ca.pem"), firstPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secondDir, "ca.pem"), secondPEM, 0600); err != nil {
		t.Fatal(err)
	}

	dataLink := filepath.Join(root, "..data")
	if err := os.Symlink(filepath.Base(firstDir), dataLink); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}
	caPath := filepath.Join(root, "ca.pem")
	if err := os.Symlink(filepath.Join("..data", "ca.pem"), caPath); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := NewCABundleWatcher(ctx, caPath, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	nextDataLink := filepath.Join(root, "..data-next")
	if err := os.Symlink(filepath.Base(secondDir), nextDataLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dataLink); err != nil {
		t.Fatalf("remove old ..data symlink: %v", err)
	}
	if err := os.Rename(nextDataLink, dataLink); err != nil {
		t.Fatalf("simulate Kubernetes ..data symlink swap: %v", err)
	}

	wantHash := fmt.Sprintf("%x", sha256.Sum256(secondPEM))
	deadline := time.Now().Add(2 * time.Second)
	for {
		bundle, hash := watcher.CABundle()
		if hash == wantHash && string(bundle) == string(secondPEM) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("CABundle() hash = %q, want reloaded hash %q after symlink swap", hash, wantHash)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCABundleWatcherRetainsLastGoodSnapshotAfterCorruption(t *testing.T) {
	firstPEM, _, err := certutil.GenerateSelfSignedCertKey("first-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondPEM, _, err := certutil.GenerateSelfSignedCertKey("second-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, firstPEM, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := NewCABundleWatcher(ctx, path, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	firstPool := watcher.CertPool()
	firstHash := fmt.Sprintf("%x", sha256.Sum256(firstPEM))

	if err := os.WriteFile(path, []byte("corrupted PEM"), 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	bundle, hash := watcher.CABundle()
	if hash != firstHash || string(bundle) != string(firstPEM) {
		t.Fatalf("CABundle() changed after corruption: hash = %q, want %q", hash, firstHash)
	}
	if watcher.CertPool() != firstPool {
		t.Fatal("CertPool() changed after corruption")
	}

	if err := os.WriteFile(path, secondPEM, 0600); err != nil {
		t.Fatal(err)
	}
	wantHash := fmt.Sprintf("%x", sha256.Sum256(secondPEM))
	deadline := time.Now().Add(2 * time.Second)
	for {
		bundle, hash = watcher.CABundle()
		if hash == wantHash && string(bundle) == string(secondPEM) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("CABundle() did not recover after corruption: hash = %q, want %q", hash, wantHash)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCABundleWatcherKeepsSnapshotWhenPEMIsUnchanged(t *testing.T) {
	caPEM, _, err := certutil.GenerateSelfSignedCertKey("test-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, caPEM, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcher, err := NewCABundleWatcher(ctx, path, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	initialPool := watcher.CertPool()

	if err := os.WriteFile(path, caPEM, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	if watcher.CertPool() != initialPool {
		t.Fatal("CertPool() changed after rewriting identical PEM data")
	}
}

func TestCABundleWatcherSkipsReparsingWhenHashIsUnchanged(t *testing.T) {
	firstPEM, _, err := certutil.GenerateSelfSignedCertKey("first-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondPEM, _, err := certutil.GenerateSelfSignedCertKey("second-ca", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, firstPEM, 0600); err != nil {
		t.Fatal(err)
	}

	initial, err := readCABundleSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}

	parseCalls := 0
	watcher := &CABundleWatcher{
		ctx:  context.Background(),
		path: path,
		parseSnapshot: func(p string, caPEM []byte, hash string) (*caBundleSnapshot, error) {
			parseCalls++
			return parseCABundleSnapshot(p, caPEM, hash)
		},
	}
	watcher.snapshot.Store(initial)

	watcher.reload()
	if parseCalls != 0 {
		t.Fatalf("reload() parsed unchanged PEM %d times, want 0", parseCalls)
	}
	if watcher.CertPool() != initial.certPool {
		t.Fatal("CertPool() changed when PEM hash was unchanged")
	}

	if err := os.WriteFile(path, secondPEM, 0600); err != nil {
		t.Fatal(err)
	}
	watcher.reload()
	if parseCalls != 1 {
		t.Fatalf("reload() parsed changed PEM %d times, want 1", parseCalls)
	}
	if _, hash := watcher.CABundle(); hash != fmt.Sprintf("%x", sha256.Sum256(secondPEM)) {
		t.Fatalf("CABundle() hash = %q, want updated hash", hash)
	}
}
