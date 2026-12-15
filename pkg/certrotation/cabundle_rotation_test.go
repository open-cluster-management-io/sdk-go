package certrotation_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"strings"
	"testing"
	"time"

	"github.com/openshift/library-go/pkg/crypto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/cert"

	"open-cluster-management.io/sdk-go/pkg/certrotation"
)

func TestEnsureConfigMapCABundleCertsWritesNewThenOldWhenListerMissesExistingConfigMap(t *testing.T) {
	now := time.Now()
	oldCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "old-ca", now.Add(-time.Hour), 24*time.Hour))
	newCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "new-ca", now, 24*time.Hour))
	oldBundle := mustEncodeCertificates(t, oldCert)
	existing := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "ca-bundle"},
		Data: map[string]string{
			"ca-bundle.crt": oldBundle,
		},
	}

	rotation, client := newCABundleRotation(t, nil, existing)
	actualCerts, err := rotation.EnsureConfigMapCABundleCerts(newCert, oldCert)
	if err != nil {
		t.Fatalf("ensure CA bundle: %v", err)
	}
	assertCertificateOrder(t, actualCerts, newCert, oldCert)

	actual, err := client.CoreV1().ConfigMaps("hub").Get(context.Background(), "ca-bundle", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get CA bundle ConfigMap: %v", err)
	}
	persisted, err := cert.ParseCertsPEM([]byte(actual.Data["ca-bundle.crt"]))
	if err != nil {
		t.Fatalf("parse persisted CA bundle: %v", err)
	}
	if len(persisted) != 2 ||
		!sameCertificate(persisted[0], newCert) ||
		!sameCertificate(persisted[1], oldCert) {
		t.Fatal("persisted CA bundle should contain [new, old] in caller order")
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one ConfigMap write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureConfigMapCABundleCertsIsIdempotentAcrossPromotion(t *testing.T) {
	now := time.Now()
	oldCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "old-ca", now.Add(-time.Hour), 24*time.Hour))
	newCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "new-ca", now, 24*time.Hour))
	bundle := mustEncodeCertificates(t, newCert, oldCert)
	indexed := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "ca-bundle"},
		Data: map[string]string{
			"ca-bundle.crt": bundle,
		},
	}

	rotation, client := newCABundleRotation(t, indexed, indexed.DeepCopy())
	beforePromotion, err := rotation.EnsureConfigMapCABundleCerts(newCert, oldCert)
	if err != nil {
		t.Fatalf("ensure CA bundle before promotion: %v", err)
	}
	assertCertificateOrder(t, beforePromotion, newCert, oldCert)
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected API writes before promotion: %v", client.Actions())
	}

	afterPromotion, err := rotation.EnsureConfigMapCABundleCerts(newCert)
	if err != nil {
		t.Fatalf("ensure CA bundle after promotion: %v", err)
	}
	assertCertificateOrder(t, afterPromotion, newCert, oldCert)
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected API writes after promotion: %v", client.Actions())
	}
}

func TestEnsureConfigMapCABundleCertsDeduplicatesAndPrunesExpiredCertificates(t *testing.T) {
	now := time.Now()
	expiredCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "expired-ca", now.Add(-25*time.Hour), 24*time.Hour))
	retainedCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "retained-ca", now.Add(-time.Hour), 24*time.Hour))
	newCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "new-ca", now, 24*time.Hour))
	bundle := mustEncodeCertificates(t, expiredCert, retainedCert)
	indexed := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "ca-bundle"},
		Data: map[string]string{
			"ca-bundle.crt": bundle,
		},
	}

	rotation, client := newCABundleRotation(t, indexed, indexed.DeepCopy())
	actualCerts, err := rotation.EnsureConfigMapCABundleCerts(newCert, nil, newCert)
	if err != nil {
		t.Fatalf("ensure CA bundle: %v", err)
	}
	assertCertificateOrder(t, actualCerts, newCert, retainedCert)
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one ConfigMap write, got %d: %v", writes, client.Actions())
	}

	actual, err := client.CoreV1().ConfigMaps("hub").Get(context.Background(), "ca-bundle", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get CA bundle ConfigMap: %v", err)
	}
	persisted, err := cert.ParseCertsPEM([]byte(actual.Data["ca-bundle.crt"]))
	if err != nil {
		t.Fatalf("parse persisted CA bundle: %v", err)
	}
	assertCertificateOrder(t, persisted, newCert, retainedCert)
}

func TestEnsureConfigMapCABundlePreservesLegacyBehavior(t *testing.T) {
	now := time.Now()
	oldCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "old-ca", now.Add(-time.Hour), 24*time.Hour))
	newCertPEM, newKeyPEM := newCertKeyPairAt(t, "new-ca", now, 24*time.Hour)
	newCA := mustCAFromBytes(t, newCertPEM, newKeyPEM)
	newCert := newCA.Config.Certs[0]
	indexed := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "ca-bundle"},
		Data: map[string]string{
			"ca-bundle.crt": mustEncodeCertificates(t, oldCert),
		},
	}

	rotation, client := newCABundleRotation(t, indexed, indexed.DeepCopy())
	actualCerts, err := rotation.EnsureConfigMapCABundle(newCA)
	if err != nil {
		t.Fatalf("ensure legacy CA bundle: %v", err)
	}
	assertCertificateOrder(t, actualCerts, newCert, oldCert)
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one ConfigMap write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureConfigMapCABundleCertsRejectsEmptyBundle(t *testing.T) {
	now := time.Now()
	expiredCert := mustParseFirstCert(t, mustNewCertPEMAt(t, "expired-ca", now.Add(-25*time.Hour), 24*time.Hour))

	rotation, client := newCABundleRotation(t, nil)
	certs, err := rotation.EnsureConfigMapCABundleCerts(expiredCert)
	if err == nil || !strings.Contains(err.Error(), "missing ca-bundle.crt") {
		t.Fatalf("EnsureConfigMapCABundleCerts(expired) error = %v, want missing ca-bundle.crt error", err)
	}
	if certs != nil {
		t.Fatalf("EnsureConfigMapCABundleCerts(expired) certs = %v, want nil", certs)
	}
	if writes := countWriteActions(client.Actions()); writes != 0 {
		t.Fatalf("expected zero ConfigMap writes for empty bundle, got %d: %v", writes, client.Actions())
	}
}

func newCABundleRotation(
	t *testing.T,
	indexedConfigMap *corev1.ConfigMap,
	clientObjects ...runtime.Object,
) (*certrotation.CABundleRotation, *fake.Clientset) {
	t.Helper()

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	if indexedConfigMap != nil {
		if err := indexer.Add(indexedConfigMap.DeepCopy()); err != nil {
			t.Fatalf("index ConfigMap: %v", err)
		}
	}
	client := fake.NewSimpleClientset(clientObjects...)

	return &certrotation.CABundleRotation{
		Namespace: "hub",
		Name:      "ca-bundle",
		Lister:    corev1listers.NewConfigMapLister(indexer),
		Client:    client.CoreV1(),
	}, client
}

func mustNewCertPEMAt(t *testing.T, name string, notBefore time.Time, validity time.Duration) []byte {
	t.Helper()

	certPEM, _ := newCertKeyPairAt(t, name, notBefore, validity)
	return certPEM
}

func mustEncodeCertificates(t *testing.T, certificates ...*x509.Certificate) string {
	t.Helper()

	encoded, err := crypto.EncodeCertificates(certificates...)
	if err != nil {
		t.Fatalf("encode certificates: %v", err)
	}
	return string(encoded)
}

func assertCertificateOrder(t *testing.T, actual []*x509.Certificate, expected ...*x509.Certificate) {
	t.Helper()

	if len(actual) != len(expected) {
		t.Fatalf("expected %d certificates, got %d", len(expected), len(actual))
	}
	for index := range expected {
		if !sameCertificate(actual[index], expected[index]) {
			t.Fatalf("certificate at index %d does not match expected order", index)
		}
	}
}

func sameCertificate(left, right *x509.Certificate) bool {
	return left != nil && right != nil && bytes.Equal(left.Raw, right.Raw)
}

func mustCAFromBytes(t *testing.T, certPEM, keyPEM []byte) *crypto.CA {
	t.Helper()

	ca, err := crypto.GetCAFromBytes(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load CA: %v", err)
	}
	return ca
}
