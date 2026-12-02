// Command hashkey reads an API key from stdin and prints its SHA-256 hex digest.
// Secrets are read from stdin rather than command-line arguments to avoid exposing them
// in process listings or shell history.
package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const maxKeyBytes = 256

func main() {
	if len(os.Args) > 1 {
		fmt.Fprintln(os.Stderr, "usage: hashkey < key.txt (do not pass secrets as arguments)")
		os.Exit(1)
	}
	if err := hashKey(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "hashkey: %v\n", err)
		os.Exit(1)
	}
}

func hashKey(r io.Reader, w io.Writer) error {
	raw, err := io.ReadAll(io.LimitReader(r, maxKeyBytes+64))
	if err != nil {
		return fmt.Errorf("read stdin: %w", err)
	}
	key := strings.TrimRight(string(raw), "\r\n")
	if key == "" {
		return errors.New("api key must not be empty")
	}
	if len(key) > maxKeyBytes {
		return fmt.Errorf("api key exceeds maximum length of %d bytes", maxKeyBytes)
	}

	sum := sha256.Sum256([]byte(key))
	_, err = fmt.Fprintf(w, "%x\n", sum)
	return err
}
