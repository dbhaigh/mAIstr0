package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/maistr0/maistr0/internal/peeridentity"
)

func runMigrateIdentity(args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("migrate-identity", flag.ContinueOnError)
	flags.SetOutput(errOut)
	path := flags.String("identity-path", "", "path to the existing identity file")
	id := flags.String("id", "", "identity ID stored in the file")
	stopped := flags.Bool("confirm-stopped", false, "confirm all processes using this identity are stopped and state is backed up")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || strings.TrimSpace(*path) == "" || strings.TrimSpace(*id) == "" {
		return errors.New("identity-path and id are required, with no positional arguments")
	}
	if !*stopped {
		return errors.New("confirm-stopped is required after stopping all processes using this identity and backing up state")
	}
	info, err := os.Lstat(*path)
	if err != nil {
		return fmt.Errorf("inspect existing identity: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("identity-path must refer to an existing regular file")
	}
	identity, err := peeridentity.OpenProtected(*path, *id, true)
	if err != nil {
		return fmt.Errorf("migrate protected identity: %w", err)
	}
	fingerprint, err := peeridentity.CertificateFingerprint(identity.CertificatePEM())
	if err != nil {
		return fmt.Errorf("read migrated certificate fingerprint: %w", err)
	}
	_, err = fmt.Fprintf(out, "Protected identity %q; certificate SHA-256: %s\n", identity.ID(), fingerprint)
	return err
}
