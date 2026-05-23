package filesystem

import "mime"

// init registers MIME types for common text/config file extensions that are
// frequently editable but are often missing from the base image's
// /etc/mime.types table. Empty (0-byte) files cannot be sniffed by content, so
// they fall back to mime.TypeByExtension in ListDirectory, ListDirectoryPaged,
// and stat.go; without these registrations those extensions resolve to "" and
// the file stays "application/octet-stream", which the panel treats as
// non-editable. Registering them here makes detection immune to base-image
// /etc/mime.types drift.
//
// Only clearly text-based (editable) extensions are registered here. Do NOT add
// binary extensions, as that would incorrectly mark them editable.
func init() {
	registrations := map[string]string{
		".yml":        "text/yaml",
		".yaml":       "text/yaml",
		".toml":       "text/toml",
		".properties": "text/plain",
		".ini":        "text/plain",
		".cfg":        "text/plain",
		".env":        "text/plain",
		".lang":       "text/plain",
		".mcmeta":     "application/json",
		".json5":      "application/json5",
	}
	for ext, typ := range registrations {
		// Only register when the extension isn't already resolved by the
		// system mime table, so we never override an existing mapping.
		if mime.TypeByExtension(ext) == "" {
			// mime.AddExtensionType requires the extension to start with a dot.
			_ = mime.AddExtensionType(ext, typ)
		}
	}
}
