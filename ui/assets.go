// Package ui embeds the production frontend built by npm run build.
package ui

import "embed"

//go:embed dist
var Assets embed.FS
