package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/term"
)

// side is one of the connection strings: the source or the target.
type side struct {
	name     string // "source" | "target"
	uri      string
	envName  string // "SRC_URI" | "DST_URI", for hints
	fromFlag bool   // the URI is passed by the flag --src/--dst, not from the environment
}

// prompter is password input in the terminal; tests replace it with a fake.
type prompter interface {
	IsTerminal() bool
	ReadPassword(prompt string) (string, error)
}

// termPrompter reads the password from the terminal on stdin without echo.
type termPrompter struct{}

func stdinFd() int { return int(os.Stdin.Fd()) } //nolint:gosec // the stdin descriptor fits into int

// IsTerminal requires a terminal on stderr too: otherwise the prompt goes to the log (started with
// 2>log), and the process silently waits for input.
func (termPrompter) IsTerminal() bool {
	return term.IsTerminal(stdinFd()) && term.IsTerminal(int(os.Stderr.Fd())) //nolint:gosec // the stderr descriptor fits into int
}

// ReadPassword prints the prompt to stderr and reads a line without echo. By default SIGINT/SIGTERM
// during the input would kill the process with echo turned off, so we intercept them: we restore
// the terminal and exit with 130.
func (termPrompter) ReadPassword(prompt string) (string, error) {
	fd := stdinFd()
	fmt.Fprint(os.Stderr, prompt)
	state, _ := term.GetState(fd)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		select {
		case <-sig:
			if state != nil {
				_ = term.Restore(fd, state)
			}
			fmt.Fprintln(os.Stderr)
			os.Exit(130)
		case <-done:
		}
	}()

	pwd, err := term.ReadPassword(fd)
	close(done)
	signal.Stop(sig)
	fmt.Fprintln(os.Stderr) // input without echo does not print the newline
	return string(pwd), err
}

// parseURI parses the URI of a side; the error has no password in its text.
func parseURI(s side) (*mongoopts.ClientOptions, error) {
	opts := mongoopts.Client().ApplyURI(s.uri)
	if err := opts.Validate(); err != nil {
		return nil, uriError(s, err)
	}
	return opts, nil
}

// resolvePassword finds the password of a side, from the URI or from the terminal, and puts it into
// opts. warn means a password in a URI passed by a flag (the caller writes a WARN). The password
// gets neither into the prompt nor into the text of errors.
func resolvePassword(s side, opts *mongoopts.ClientOptions, p prompter) (warn bool, err error) {
	auth := opts.Auth
	if auth == nil || auth.Username == "" {
		return false, nil // without authentication
	}
	if strings.EqualFold(auth.AuthMechanism, "MONGODB-X509") || strings.EqualFold(auth.AuthMechanism, "MONGODB-OIDC") {
		return false, nil // no password is needed
	}
	// an empty password in the URI (user:@host) is considered not set
	if auth.PasswordSet && auth.Password != "" {
		return s.fromFlag, nil
	}

	who := auth.Username
	if len(opts.Hosts) > 0 {
		who += "@" + opts.Hosts[0]
	}
	if !p.IsTerminal() {
		return false, fmt.Errorf("no password for %s (%s) and no terminal: "+
			"run in a terminal or pass a URI with a password through the environment variable %s", who, s.name, s.envName)
	}
	pwd, err := p.ReadPassword(fmt.Sprintf("Password for %s (%s): ", who, s.name))
	switch {
	case errors.Is(err, io.EOF):
		return false, fmt.Errorf("password input interrupted (%s)", s.name)
	case err != nil:
		return false, fmt.Errorf("read password for %s (%s): %w", who, s.name, err)
	case pwd == "":
		return false, fmt.Errorf("empty password for %s (%s)", who, s.name)
	}
	auth.Password, auth.PasswordSet = pwd, true
	return false, nil
}

// prepareClients parses both URIs, then finds the passwords in turn: source, target. An error of
// any URI (including DNS for mongodb+srv) comes before the first password prompt. onWarn is called
// at once for a side whose password is taken from a URI passed by a flag. The errors already
// contain the name of the side.
func prepareClients(src, dst side, p prompter, onWarn func(side string)) (srcOpts, dstOpts *mongoopts.ClientOptions, _ error) {
	srcOpts, err := parseURI(src)
	if err != nil {
		return nil, nil, err
	}
	if dstOpts, err = parseURI(dst); err != nil {
		return nil, nil, err
	}
	for _, c := range []struct {
		s    side
		opts *mongoopts.ClientOptions
	}{{src, srcOpts}, {dst, dstOpts}} {
		warn, err := resolvePassword(c.s, c.opts, p)
		if err != nil {
			return nil, nil, err
		}
		if warn {
			onWarn(c.s.name)
		}
	}
	return srcOpts, dstOpts, nil
}

// uriError is an error of parsing a URI. If the URI may contain a password or a secret parameter, we do not
// print the text of the driver: it can quote a part of the secret (invalid URL escape "%zz").
func uriError(s side, err error) error {
	masked, ok := shownURI(s.uri)
	var dnsErr *net.DNSError
	switch {
	case errors.As(err, &dnsErr):
		// a DNS error (mongodb+srv) has only host names, there are no secrets in it; the URI is valid
		if !ok {
			masked = "(hidden: it may contain a password)"
		}
		return fmt.Errorf("%s: DNS error for URI %s: %w", s.name, masked, dnsErr)
	case !ok:
		// unescaped "/" or "@" in the password: the password (or its tail) would stay in the text
		return fmt.Errorf("%s: invalid URI (hidden: it may contain a password); "+
			"percent-encode the characters / : @ in the password: %%2F %%3A %%40", s.name)
	case masked != s.uri:
		return fmt.Errorf("%s: invalid URI %s", s.name, masked)
	}
	switch mechanism(s.uri) {
	case "SCRAM-SHA-1", "SCRAM-SHA-256":
		return fmt.Errorf("%s: invalid URI %s: %w; remove authMechanism from the URI: "+
			"the default mechanism selects SCRAM itself, and the program will ask for the password", s.name, masked, err)
	case "PLAIN", "MONGODB-AWS":
		return fmt.Errorf("%s: invalid URI %s: %w; the program does not ask for a password with this authMechanism: "+
			"pass a URI with a password through the environment variable %s", s.name, masked, err, s.envName)
	}
	return fmt.Errorf("%s: invalid URI %s: %w", s.name, masked, err)
}

// mayHavePassword is a rough check for an invalid URI: there is a ":" before the last "@". Without
// a scheme at the start (mongodb:user:pw@h, mongodb:user:pw@h://x) the whole string is checked: it
// is better to hide than to print a password. A false positive ("@" in the parameters) only hides
// the error text.
func mayHavePassword(uri string) bool {
	if i := schemeEnd(uri); i >= 0 {
		uri = uri[i:]
	}
	at := strings.LastIndex(uri, "@")
	return at >= 0 && strings.Contains(uri[:at], ":")
}

// mechanism is the value of authMechanism from the URI in upper case, "" means it is not set.
func mechanism(uri string) string {
	const key = "authmechanism="
	i := strings.Index(strings.ToLower(uri), key)
	if i < 0 {
		return ""
	}
	v, _, _ := strings.Cut(uri[i+len(key):], "&")
	return strings.ToUpper(v)
}

// flagGiven reports whether a long option is passed on the command line: "--name" or "--name=...".
// Arguments after "--" are positional. go-flags does not let through a value of another option that
// is equal to "--name" ("expected argument"), so parsing by the arity of options is not needed.
func flagGiven(args []string, name string) bool {
	opt := "--" + name
	for _, a := range args {
		if a == "--" {
			return false
		}
		if a == opt || strings.HasPrefix(a, opt+"=") {
			return true
		}
	}
	return false
}
