package certrotation_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"testing"
	"time"

	"github.com/openshift/library-go/pkg/crypto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/cert"

	"open-cluster-management.io/sdk-go/pkg/certrotation"
)

func TestEnsureSigningCertKeyPairRotatesInOneStepAndClearsStagedCA(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-time.Hour), 24*time.Hour)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	if _, err := rotation.EnsureSigningCertKeyPair(); err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed during single-step rotation", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed during single-step rotation", certrotation.NextTLSKeyKey)
	}
	if bytes.Equal(actual.Data["tls.crt"], activeCert) {
		t.Fatal("active signing CA should have been replaced")
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishReturnsFreshActiveCAWithoutWrite(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt": activeCert,
			"tls.key": activeKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("valid active signing CA should be returned")
	}
	if staged != nil {
		t.Fatal("no staged CA should exist before the active CA reaches 80%")
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected API writes: %v", client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishStagesNextCAAtEightyPercent(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt": activeCert,
			"tls.key": activeKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("old CA should remain active during pre-publication")
	}
	if staged == nil {
		t.Fatal("next CA should be staged")
	}
	if bytes.Equal(active.Config.Certs[0].Raw, staged.Config.Certs[0].Raw) {
		t.Fatal("staged CA should differ from the active CA")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if !bytes.Equal(actual.Data["tls.crt"], activeCert) {
		t.Fatal("active tls.crt changed before the pre-publication window elapsed")
	}
	if !bytes.Equal(mustParseFirstCert(t, actual.Data[certrotation.NextTLSCertKey]).Raw, staged.Config.Certs[0].Raw) {
		t.Fatal("persisted next certificate does not match the returned staged CA")
	}
	if len(actual.Data[certrotation.NextTLSKeyKey]) == 0 {
		t.Fatalf("%s should be populated", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishKeepsStagedCADuringWindow(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("old CA should remain active during pre-publication")
	}
	if staged == nil || !bytes.Equal(staged.Config.Certs[0].Raw, mustParseFirstCert(t, nextCert).Raw) {
		t.Fatal("existing staged CA should be returned unchanged")
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected API writes during the pre-publication window: %v", client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishPromotesStagedCAAtomically(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-7*time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, nextCert).Raw) {
		t.Fatal("staged CA should become active")
	}
	if staged != nil {
		t.Fatal("staged CA should be cleared after promotion")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if !bytes.Equal(actual.Data["tls.crt"], nextCert) {
		t.Fatal("staged certificate should be promoted to tls.crt")
	}
	if !bytes.Equal(actual.Data["tls.key"], nextKey) {
		t.Fatal("staged key should be promoted to tls.key")
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed after promotion", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed after promotion", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishPromotesValidStagedCAWhenActiveExpired(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "expired-signer", now.Add(-25*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, nextCert).Raw) {
		t.Fatal("valid staged CA should replace the expired active CA")
	}
	if staged != nil {
		t.Fatal("staged CA should be cleared after disaster-recovery promotion")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if !bytes.Equal(actual.Data["tls.crt"], nextCert) || !bytes.Equal(actual.Data["tls.key"], nextKey) {
		t.Fatal("valid staged pair should be promoted to tls.*")
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed after disaster-recovery promotion", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed after disaster-recovery promotion", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishPromotesValidStagedCAWhenActiveCorrupted(t *testing.T) {
	now := time.Now()
	nextCert, nextKey := newCertKeyPairAt(t, "stale-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   []byte("invalid certificate"),
			"tls.key":                   []byte("invalid key"),
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, nextCert).Raw) {
		t.Fatal("valid staged CA should replace the corrupted active CA")
	}
	if staged != nil {
		t.Fatal("staged CA should not be returned after active CA recreation")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, err := crypto.GetCAFromBytes(actual.Data["tls.crt"], actual.Data["tls.key"]); err != nil {
		t.Fatalf("persisted active pair should be valid: %v", err)
	}
	if !bytes.Equal(actual.Data["tls.crt"], nextCert) {
		t.Fatal("valid staged certificate should be promoted after active CA corruption")
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed when active CA is recreated", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed when active CA is recreated", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishRecreatesCorruptedActiveCAWithoutValidStagedCA(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   []byte("invalid certificate"),
			"tls.key":                   []byte("invalid key"),
			certrotation.NextTLSCertKey: []byte("invalid next certificate"),
			certrotation.NextTLSKeyKey:  []byte("invalid next key"),
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil {
		t.Fatal("a fresh active CA should be created")
	}
	if staged != nil {
		t.Fatal("staged CA should not be returned after active CA recreation")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, err := crypto.GetCAFromBytes(actual.Data["tls.crt"], actual.Data["tls.key"]); err != nil {
		t.Fatalf("persisted active pair should be valid: %v", err)
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed when active CA is recreated", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed when active CA is recreated", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishRecreatesMismatchedActiveCA(t *testing.T) {
	now := time.Now()
	certPEM, _ := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	_, otherKeyPEM := newCertKeyPairAt(t, "other-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt": certPEM,
			"tls.key": otherKeyPEM,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, certPEM).Raw) {
		t.Fatal("a fresh active CA should replace the mismatched pair")
	}
	if staged != nil {
		t.Fatal("mismatched active recovery should activate the fresh CA immediately")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, err := crypto.GetCAFromBytes(actual.Data["tls.crt"], actual.Data["tls.key"]); err != nil {
		t.Fatalf("persisted active pair should match: %v", err)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishRecreatesNotYetValidActiveCA(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "future-signer", now.Add(time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt": activeCert,
			"tls.key": activeKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("a fresh active CA should replace the not-yet-valid CA")
	}
	if staged != nil {
		t.Fatal("not-yet-valid active recovery should activate the fresh CA immediately")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if bytes.Equal(actual.Data["tls.crt"], activeCert) {
		t.Fatal("persisted tls.crt should be replaced")
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishRecreatesExpiredActiveCAWithoutValidStagedCA(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "expired-signer", now.Add(-25*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "expired-staged-signer", now.Add(-25*time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("a fresh active CA should replace the expired CA")
	}
	if staged != nil {
		t.Fatal("fresh replacement should not be staged for pre-publication")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if bytes.Equal(actual.Data["tls.crt"], activeCert) {
		t.Fatal("persisted tls.crt should be replaced")
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed when expired active CA is recreated", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed when expired active CA is recreated", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishRecreatesMissingSecret(t *testing.T) {
	rotation, client := newSigningRotation(t, nil)
	rotation.PrePublishDuration = 6 * time.Hour

	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil {
		t.Fatal("a fresh active CA should be created")
	}
	if staged != nil {
		t.Fatal("missing-secret recovery should activate the fresh CA immediately")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created secret: %v", err)
	}
	if _, err := crypto.GetCAFromBytes(actual.Data["tls.crt"], actual.Data["tls.key"]); err != nil {
		t.Fatalf("created active pair should be valid: %v", err)
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should not be created while rebuilding the active CA", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should not be created while rebuilding the active CA", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishDisabledUsesSingleStepAtThreshold(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("single-step rotation should activate a fresh CA")
	}
	if staged != nil {
		t.Fatal("single-step rotation should not return a staged CA")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed during single-step rotation", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed during single-step rotation", certrotation.NextTLSKeyKey)
	}
	if writes := countWriteActions(client.Actions()); writes != 1 {
		t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
	}
}

func TestEnsureSigningCertKeyPairRemainsSingleStepWhenPrePublishConfigured(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	nextCert, nextKey := newCertKeyPairAt(t, "staged-signer", now.Add(-time.Hour), 24*time.Hour)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt":                   activeCert,
			"tls.key":                   activeKey,
			certrotation.NextTLSCertKey: nextCert,
			certrotation.NextTLSKeyKey:  nextKey,
		},
	}

	rotation, client := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, err := rotation.EnsureSigningCertKeyPair()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
		t.Fatal("legacy method should rotate directly instead of staging")
	}

	actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated secret: %v", err)
	}
	if _, ok := actual.Data[certrotation.NextTLSCertKey]; ok {
		t.Fatalf("%s should be removed by the legacy one-step method", certrotation.NextTLSCertKey)
	}
	if _, ok := actual.Data[certrotation.NextTLSKeyKey]; ok {
		t.Fatalf("%s should be removed by the legacy one-step method", certrotation.NextTLSKeyKey)
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishReplacesUnusableStagedCA(t *testing.T) {
	now := time.Now()
	activeCert, activeKey := newCertKeyPairAt(t, "active-signer", now.Add(-23*time.Hour), 24*time.Hour)
	expiredCert, expiredKey := newCertKeyPairAt(t, "expired-staged-signer", now.Add(-25*time.Hour), 24*time.Hour)
	pastEightyPercentCert, pastEightyPercentKey := newCertKeyPairAt(
		t,
		"old-staged-signer",
		now.Add(-23*time.Hour),
		24*time.Hour,
	)

	cases := []struct {
		name     string
		certData []byte
		keyData  []byte
	}{
		{
			name:     "malformed",
			certData: []byte("invalid certificate"),
			keyData:  []byte("invalid key"),
		},
		{
			name:     "expired",
			certData: expiredCert,
			keyData:  expiredKey,
		},
		{
			name:     "past eighty percent",
			certData: pastEightyPercentCert,
			keyData:  pastEightyPercentKey,
		},
		{
			name:     "same as active",
			certData: activeCert,
			keyData:  activeKey,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
				Type:       corev1.SecretTypeTLS,
				Data: map[string][]byte{
					"tls.crt":                   activeCert,
					"tls.key":                   activeKey,
					certrotation.NextTLSCertKey: tc.certData,
					certrotation.NextTLSKeyKey:  tc.keyData,
				},
			}

			rotation, client := newSigningRotation(t, secret)
			rotation.PrePublishDuration = 6 * time.Hour
			active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
			if err != nil {
				t.Fatalf("ensure signing CA: %v", err)
			}
			if active == nil || !bytes.Equal(active.Config.Certs[0].Raw, mustParseFirstCert(t, activeCert).Raw) {
				t.Fatal("active CA should remain unchanged while staging a replacement")
			}
			if staged == nil || bytes.Equal(staged.Config.Certs[0].Raw, active.Config.Certs[0].Raw) {
				t.Fatal("a distinct usable staged CA should replace unusable staged material")
			}

			actual, err := client.CoreV1().Secrets("hub").Get(context.Background(), "signer-secret", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get updated secret: %v", err)
			}
			persistedStaged := mustParseFirstCert(t, actual.Data[certrotation.NextTLSCertKey])
			if !bytes.Equal(persistedStaged.Raw, staged.Config.Certs[0].Raw) {
				t.Fatal("persisted staged certificate should match the returned replacement")
			}
			if writes := countWriteActions(client.Actions()); writes != 1 {
				t.Fatalf("expected one Secret write, got %d: %v", writes, client.Actions())
			}
		})
	}
}

func TestEnsureSigningCertKeyPairWithPrePublishAvoidsSameSecondCommonNameCollision(t *testing.T) {
	var (
		activeCert []byte
		activeKey  []byte
		second     int64
	)
	for {
		second = time.Now().Unix()
		activeCommonName := fmt.Sprintf("test-signer@%d", second)
		activeCert, activeKey = newCertKeyPairAt(t, activeCommonName, time.Now().Add(-23*time.Hour), 24*time.Hour)
		if time.Now().Unix() == second {
			break
		}
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "hub", Name: "signer-secret"},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"tls.crt": activeCert,
			"tls.key": activeKey,
		},
	}

	rotation, _ := newSigningRotation(t, secret)
	rotation.PrePublishDuration = 6 * time.Hour
	active, staged, err := rotation.EnsureSigningCertKeyPairWithPrePublish()
	if err != nil {
		t.Fatalf("ensure signing CA: %v", err)
	}
	if active == nil || staged == nil {
		t.Fatal("active and staged CAs should both be returned")
	}
	if active.Config.Certs[0].Subject.CommonName == staged.Config.Certs[0].Subject.CommonName {
		t.Fatalf("staged CA retained colliding CommonName %q", staged.Config.Certs[0].Subject.CommonName)
	}
}

func newSigningRotation(t *testing.T, secret *corev1.Secret) (*certrotation.SigningRotation, *fake.Clientset) {
	t.Helper()

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	if secret != nil {
		if err := indexer.Add(secret.DeepCopy()); err != nil {
			t.Fatalf("index secret: %v", err)
		}
	}

	var objects []runtime.Object
	if secret != nil {
		objects = append(objects, secret.DeepCopy())
	}
	client := fake.NewSimpleClientset(objects...)

	return &certrotation.SigningRotation{
		Namespace:        "hub",
		Name:             "signer-secret",
		SignerNamePrefix: "test-signer",
		Validity:         24 * time.Hour,
		Lister:           corev1listers.NewSecretLister(indexer),
		Client:           client.CoreV1(),
	}, client
}

func newCertKeyPairAt(t *testing.T, name string, notBefore time.Time, validity time.Duration) ([]byte, []byte) {
	t.Helper()

	config, err := crypto.UnsafeMakeSelfSignedCAConfigForDurationAtTime(name, func() time.Time {
		return notBefore
	}, validity)
	if err != nil {
		t.Fatalf("make CA %q: %v", name, err)
	}

	certBytes := &bytes.Buffer{}
	keyBytes := &bytes.Buffer{}
	if err := config.WriteCertConfig(certBytes, keyBytes); err != nil {
		t.Fatalf("encode CA %q: %v", name, err)
	}
	return certBytes.Bytes(), keyBytes.Bytes()
}

func mustParseFirstCert(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()

	certificates, err := cert.ParseCertsPEM(certPEM)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	if len(certificates) == 0 {
		t.Fatal("certificate PEM contained no certificates")
	}
	return certificates[0]
}

func countWriteActions(actions []k8stesting.Action) int {
	writes := 0
	for _, action := range actions {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete", "deletecollection":
			writes++
		}
	}
	return writes
}
