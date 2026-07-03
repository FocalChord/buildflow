// Package version carries the build-time version stamp for the buildflow binary.
package version

// Version is the semantic version of this build. It is overridden at link time
// via -ldflags; "dev" means a non-release build.
var Version = "dev"
