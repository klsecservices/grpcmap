package targets

import "github.com/spf13/pflag"

// BindRawFlags installs the shared input flags for scanners whose targets are
// not host:port endpoints, such as complete HTTP URLs.
func BindRawFlags(flags *pflag.FlagSet, opts *RawOptions) {
	flags.StringSliceVarP(&opts.Values, "targets", "t", nil, "Target(s), comma-separated targets, or target file(s); repeatable")
	flags.StringSliceVarP(&opts.Files, "input", "i", nil, "Read targets from file(s); use - for stdin")
}

// BindFlags installs the target flags shared by scanner modules.
func BindFlags(flags *pflag.FlagSet, opts *Options, defaultPort int) {
	opts.Port = defaultPort
	flags.StringSliceVarP(&opts.Values, "targets", "t", nil, "Target(s), comma-separated targets, or target file(s); repeatable")
	flags.StringSliceVarP(&opts.Files, "input", "i", nil, "Read targets from file(s); use - for stdin")
	flags.IntVarP(&opts.Port, "port", "p", defaultPort, "Default port for targets that omit a port")
}
