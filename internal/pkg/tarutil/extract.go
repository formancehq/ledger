package tarutil

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// maxExtractBytes bounds expanded fixture data, including sparse tar entries.
const maxExtractBytes = 1 << 30

// ExtractTar reads an uncompressed tar stream from r and creates its directories
// and regular files in the existing targetDir, preserving ordinary permissions.
// Other entry types are skipped. Extraction never overwrites a file; the caller
// must discard any partial output after an error.
func ExtractTar(r io.Reader, targetDir string) (retErr error) {
	root, err := os.OpenRoot(targetDir)
	if err != nil {
		return fmt.Errorf("opening extraction directory: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()

	tr := tar.NewReader(r)
	var extracted int64
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}

		if err != nil {
			return fmt.Errorf("reading tar header: %w", err)
		}

		name := filepath.FromSlash(header.Name)
		if !filepath.IsLocal(name) {
			return fmt.Errorf("archive entry %q is not local to the extraction directory", header.Name)
		}
		mode := header.FileInfo().Mode().Perm()

		switch header.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(name, mode); err != nil {
				return fmt.Errorf("creating directory %s: %w", name, err)
			}
		case tar.TypeReg:
			if header.Size < 0 || header.Size > maxExtractBytes-extracted {
				return fmt.Errorf("extracting %q would exceed the archive size limit", name)
			}
			if err := root.MkdirAll(filepath.Dir(name), 0o750); err != nil {
				return fmt.Errorf("creating parent directory for %s: %w", name, err)
			}

			f, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_EXCL, mode)
			if err != nil {
				return fmt.Errorf("creating file %s: %w", name, err)
			}

			_, copyErr := io.CopyN(f, tr, header.Size)
			closeErr := f.Close()
			if copyErr != nil {
				return fmt.Errorf("writing file %s: %w", name, errors.Join(copyErr, closeErr))
			}

			if closeErr != nil {
				return fmt.Errorf("closing file %s: %w", name, closeErr)
			}
			extracted += header.Size
		}
	}

	return nil
}
