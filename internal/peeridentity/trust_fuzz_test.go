package peeridentity

import (
	"encoding/hex"
	"testing"
)

// The fuzz seeds below mirror the certificate fingerprint and PEM parsing
// surfaces that untrusted pairing peers can reach. ValidateFingerprint gates
// out-of-band verification, and CertificateFingerprint parses peer-supplied
// PEM, so both must reject malformed input without panicking.

func FuzzValidateFingerprint(f *testing.F) {
	f.Add("")
	f.Add(hex.EncodeToString(make([]byte, 32)))
	f.Add("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	f.Add("not-hex")
	f.Add("abcd")
	f.Fuzz(func(t *testing.T, value string) {
		err := ValidateFingerprint(value)
		if err != nil {
			return
		}
		// An accepted fingerprint must be exactly 64 lowercase-or-uppercase
		// hexadecimal characters decoding to 32 bytes; anything else would
		// weaken pin verification.
		digest, decodeErr := hex.DecodeString(value)
		if decodeErr != nil {
			t.Fatalf("ValidateFingerprint accepted non-hex value: %v", decodeErr)
		}
		if len(digest) != 32 {
			t.Fatalf("ValidateFingerprint accepted a %d-byte digest", len(digest))
		}
	})
}

func FuzzCertificateFingerprint(f *testing.F) {
	f.Add("")
	f.Add("not a certificate")
	f.Add("-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n")
	f.Fuzz(func(t *testing.T, pem string) {
		fingerprint, err := CertificateFingerprint(pem)
		if err != nil {
			if fingerprint != "" {
				t.Fatalf("CertificateFingerprint returned a fingerprint with an error: %q", fingerprint)
			}
			return
		}
		// A successful parse must yield a 64-character hex fingerprint that
		// ValidateFingerprint also accepts; otherwise the two functions could
		// disagree about what a valid pin looks like.
		if len(fingerprint) != 64 {
			t.Fatalf("CertificateFingerprint returned a %d-character fingerprint", len(fingerprint))
		}
		if err := ValidateFingerprint(fingerprint); err != nil {
			t.Fatalf("CertificateFingerprint produced a fingerprint ValidateFingerprint rejects: %v", err)
		}
	})
}
