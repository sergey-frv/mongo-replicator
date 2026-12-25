package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// fakePrompter gives the set answer and records the prompts.
type fakePrompter struct {
	terminal bool
	answers  []string // one per call of ReadPassword
	err      error
	prompts  []string
}

func (f *fakePrompter) IsTerminal() bool { return f.terminal }

func (f *fakePrompter) ReadPassword(prompt string) (string, error) {
	f.prompts = append(f.prompts, prompt)
	if f.err != nil {
		return "", f.err
	}
	if len(f.answers) == 0 {
		return "", errors.New("unexpected password prompt")
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	return a, nil
}

// clientOptions is parsing the URI and finding the password of one side, as in prepareClients.
func clientOptions(s side, p prompter) (*mongoopts.ClientOptions, bool, error) {
	opts, err := parseURI(s)
	if err != nil {
		return nil, false, err
	}
	warn, err := resolvePassword(s, opts, p)
	if err != nil {
		return nil, false, err
	}
	return opts, warn, nil
}

func srcSide(uri string, fromFlag bool) side {
	return side{name: "source", uri: uri, envName: "SRC_URI", fromFlag: fromFlag}
}

func TestFlagGiven(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"--src x", []string{"--src", "x", "--db", "a"}, true},
		{"--src=x", []string{"--dst", "d", "--src=x"}, true},
		{"no arguments (env only)", nil, false},
		{"other options", []string{"--dst", "d", "--db", "a"}, false},
		{"--srcfoo", []string{"--srcfoo", "x"}, false},
		{"value of another option after =", []string{"--db=--src"}, false},
		{"after --", []string{"--dst", "d", "--", "--src"}, false},
		{"single dash", []string{"-src", "x"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, flagGiven(c.args, "src"), "--src is given")
		})
	}
}

func TestClientOptionsNoUser(t *testing.T) {
	p := &fakePrompter{terminal: true}

	opts, warn, err := clientOptions(srcSide("mongodb://h1:27017/?replicaSet=rs8", true), p)

	require.NoError(t, err)
	assert.Empty(t, p.prompts, "prompter must not be called")
	assert.False(t, warn, "WARN about a password in a flag")
	assert.Nil(t, opts.Auth, "no authentication")
}

func TestClientOptionsNoPrompt(t *testing.T) {
	cases := []struct {
		name     string
		uri      string
		fromFlag bool
		user     string
		password string
		warn     bool
	}{
		{"X509", "mongodb://CN=client@h1/?authMechanism=MONGODB-X509&tls=true", false, "CN=client", "", false},
		{"x509 in lower case", "mongodb://CN=client@h1/?authMechanism=mongodb-x509&tls=true", false, "CN=client", "", false},
		{"password in a URI from a flag", "mongodb://repl:s3cret@h1:27017/?authSource=admin", true, "repl", "s3cret", true},
		{"password in a URI from the environment", "mongodb://repl:s3cret@h1:27017/?authSource=admin", false, "repl", "s3cret", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := &fakePrompter{terminal: true}

			opts, warn, err := clientOptions(srcSide(c.uri, c.fromFlag), p)

			require.NoError(t, err)
			assert.Empty(t, p.prompts, "prompter must not be called")
			assert.Equal(t, c.warn, warn, "WARN about a password in a flag")
			require.NotNil(t, opts.Auth, "credentials from the URI")
			assert.Equal(t, c.user, opts.Auth.Username, "user name")
			assert.Equal(t, c.password, opts.Auth.Password, "password")
		})
	}
}

func TestClientOptionsPrompt(t *testing.T) {
	cases := []struct {
		name     string
		uri      string
		fromFlag bool
	}{
		{"no password in the URI", "mongodb://repl@h1:27017,h2:27017/?replicaSet=rs8&authSource=admin", true},
		{"empty password in the URI", "mongodb://repl:@h1:27017,h2:27017/?authSource=admin", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := &fakePrompter{terminal: true, answers: []string{"t3rm-pass"}}

			opts, warn, err := clientOptions(srcSide(c.uri, c.fromFlag), p)

			require.NoError(t, err)
			assert.False(t, warn, "password from the terminal: no WARN")
			require.Len(t, p.prompts, 1, "one password prompt")
			assert.Contains(t, p.prompts[0], "repl@h1:27017", "prompt names the user and the host")
			assert.Contains(t, p.prompts[0], "source", "prompt names the side")
			assert.NotContains(t, p.prompts[0], "t3rm-pass", "no password in the prompt")
			require.NotNil(t, opts.Auth, "credentials from the URI")
			assert.Equal(t, "repl", opts.Auth.Username, "user name")
			assert.Equal(t, "t3rm-pass", opts.Auth.Password, "password from the terminal")
			assert.True(t, opts.Auth.PasswordSet, "password is set")
			assert.Equal(t, "admin", opts.Auth.AuthSource, "authSource from the URI")
		})
	}
}

func TestClientOptionsPromptErrors(t *testing.T) {
	const uri = "mongodb://repl@h1:27017/"
	cases := []struct {
		name string
		s    side
		p    *fakePrompter
		want []string
	}{
		{"no terminal, source", srcSide(uri, false), &fakePrompter{}, []string{"no terminal", "repl@h1:27017", "source", "SRC_URI"}},
		{"no terminal, target", side{name: "target", uri: uri, envName: "DST_URI"}, &fakePrompter{}, []string{"no terminal", "target", "DST_URI"}},
		{"empty input", srcSide(uri, false), &fakePrompter{terminal: true, answers: []string{""}}, []string{"empty password", "repl@h1:27017"}},
		{"Ctrl+D", srcSide(uri, false), &fakePrompter{terminal: true, err: io.EOF}, []string{"password input interrupted"}},
		{"read error", srcSide(uri, false), &fakePrompter{terminal: true, err: errors.New("ioctl failed")}, []string{"read password", "ioctl failed"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			opts, _, err := clientOptions(c.s, c.p)

			require.Error(t, err)
			assert.Nil(t, opts, "no options on error")
			for _, w := range c.want {
				assert.Contains(t, err.Error(), w, "operator hint")
			}
		})
	}
}

func TestClientOptionsURIErrors(t *testing.T) {
	cases := []struct {
		name    string
		uri     string
		want    []string
		notWant []string
	}{
		{"SCRAM without a password", "mongodb://repl@h1/?authMechanism=SCRAM-SHA-256",
			[]string{"source", "invalid URI", "password required", "remove authMechanism"}, nil},
		{"PLAIN without a password", "mongodb://repl@h1/?authSource=%24external&authMechanism=PLAIN",
			[]string{"source", "invalid URI", "SRC_URI"}, []string{"remove authMechanism"}},
		{"unknown mechanism", "mongodb://repl@h1/?authMechanism=BOGUS",
			[]string{"source", "invalid URI", "BOGUS"}, []string{"remove authMechanism", "SRC_URI"}},
		{"malformed URI without a password", "mongodb://h1/?replicaSet=rs8&connectTimeoutMS=abc",
			[]string{"source", "invalid URI", "connectTimeoutMS"}, []string{"authMechanism"}},
		{"malformed URI with a password", "mongodb://repl:p%zzSecret@h1/",
			[]string{"source", "invalid URI", "mongodb://repl:xxxxx@h1/"}, []string{"zz", "Secret", "escape"}},
		{"@ and / in the password, only its beginning is masked", "mongodb://repl:prefix@x/Secret@h1/?connectTimeoutMS=bad",
			[]string{"source", "invalid URI", "hidden: it may contain a password"}, []string{"Secret", "prefix", "connectTimeoutMS"}},
		{"TLS key password in the query", "mongodb://h1/?tlsCertificateKeyFilePassword=Secret&connectTimeoutMS=bad",
			[]string{"source", "invalid URI", "tlsCertificateKeyFilePassword=xxxxx&connectTimeoutMS=bad"}, []string{"Secret"}},
		{"? in the TLS key password", "mongodb://h1/?tlsCertificateKeyFilePassword=alpha?Secret&connectTimeoutMS=bad",
			[]string{"source", "invalid URI", "tlsCertificateKeyFilePassword=xxxxx&connectTimeoutMS=bad"}, []string{"alpha", "Secret"}},
		{"malformed escape in the TLS key password", "mongodb://h1/?tlsCertificateKeyFilePassword=p%zzSecret",
			[]string{"source", "invalid URI", "tlsCertificateKeyFilePassword=xxxxx"}, []string{"zz", "Secret", "escape"}},
		{"AWS token in the query", "mongodb://h1/?authMechanism=MONGODB-AWS&authMechanismProperties=AWS_SESSION_TOKEN:Secret&connectTimeoutMS=bad",
			[]string{"source", "invalid URI", "authMechanismProperties=xxxxx"}, []string{"Secret"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := &fakePrompter{terminal: true, answers: []string{"x"}}

			opts, _, err := clientOptions(srcSide(c.uri, true), p)

			require.Error(t, err)
			assert.Nil(t, opts, "no options on error")
			assert.Empty(t, p.prompts, "before the password prompt")
			for _, w := range c.want {
				assert.Contains(t, err.Error(), w, "operator hint")
			}
			for _, w := range c.notWant {
				assert.NotContains(t, err.Error(), w, "unwanted text in the error")
			}
		})
	}
}

// TestURIErrorDNS: a DNS error is printed with its cause, even with a password in the URI, but the
// password itself is not.
func TestURIErrorDNS(t *testing.T) {
	dnsErr := &net.DNSError{Err: "no such host", Name: "_mongodb._tcp.cluster.example.com", IsNotFound: true}
	wrapped := fmt.Errorf("error parsing uri: see https://pkg.go.dev/x: %w", dnsErr)
	cases := []struct {
		name    string
		uri     string
		want    []string
		notWant []string
	}{
		{"password is masked", "mongodb+srv://repl:Secret@cluster.example.com/?authSource=admin",
			[]string{"source", "mongodb+srv://repl:xxxxx@cluster.example.com/", "no such host", "_mongodb._tcp.cluster.example.com"},
			[]string{"Secret"}},
		{"@ and / in the password, URI is not shown", "mongodb+srv://repl:pre@x/Secret@cluster.example.com/",
			[]string{"no such host"}, []string{"Secret", "pre"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := uriError(srcSide(c.uri, false), wrapped)

			require.ErrorIs(t, err, dnsErr, "DNS error is kept")
			for _, w := range c.want {
				assert.Contains(t, err.Error(), w, "operator hint")
			}
			for _, w := range c.notWant {
				assert.NotContains(t, err.Error(), w, "no password in the error text")
			}
		})
	}
}

// TestClientOptionsNoPasswordLeak: the password is found neither in the prompt nor in the errors.
func TestClientOptionsNoPasswordLeak(t *testing.T) {
	const pwd = "Leak3dP4ss"
	cases := []struct {
		name string
		uri  string
		p    *fakePrompter
	}{
		{"from the terminal", "mongodb://repl@h1/", &fakePrompter{terminal: true, answers: []string{pwd}}},
		{"from the URI", "mongodb://repl:" + pwd + "@h1/", &fakePrompter{terminal: true}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := clientOptions(srcSide(c.uri, true), c.p)

			require.NoError(t, err)
			assertNoPassword(t, c.p.prompts, pwd)
		})
	}
}

// TestClientOptionsNoPasswordLeakErrors: the password is found neither in the prompt nor in the
// error text.
func TestClientOptionsNoPasswordLeakErrors(t *testing.T) {
	const pwd = "Leak3dP4ss"
	cases := []struct {
		name string
		uri  string
		p    *fakePrompter
	}{
		{"malformed URI with a password", "mongodb://repl:" + pwd + "%zz@h1/", &fakePrompter{terminal: true}},
		{"unescaped / in the password", "mongodb://repl:" + pwd + "/x@h1/", &fakePrompter{terminal: true}},
		{"without ://", "mongodb:repl:" + pwd + "@h1/", &fakePrompter{terminal: true}},
		{":// after the password", "mongodb:repl:" + pwd + "@h1://bad", &fakePrompter{terminal: true}},
		{":// after the password and userinfo after it", "mongodb:repl:" + pwd + "@h1://u:p@h2/", &fakePrompter{terminal: true}},
		{"password in the URI and a wrong mechanism", "mongodb://repl:" + pwd + "@h1/?authMechanism=BOGUS", &fakePrompter{terminal: true}},
		{"read error", "mongodb://repl@h1/", &fakePrompter{terminal: true, err: errors.New("read")}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := clientOptions(srcSide(c.uri, true), c.p)

			require.Error(t, err)
			assert.NotContains(t, err.Error(), pwd, "no password in the error text")
			assert.NotContains(t, err.Error(), pwd[:4], "nor a part of the password")
			assertNoPassword(t, c.p.prompts, pwd)
		})
	}
}

// assertNoPassword checks that no prompt contains the password.
func assertNoPassword(t *testing.T, prompts []string, pwd string) {
	t.Helper()
	for _, pr := range prompts {
		assert.NotContains(t, pr, pwd, "no password in the prompt")
	}
}

func dstSide(uri string, fromFlag bool) side {
	return side{name: "target", uri: uri, envName: "DST_URI", fromFlag: fromFlag}
}

// warnRecorder records the onWarn calls together with the number of password prompts at the moment
// of the call.
type warnRecorder struct {
	p     *fakePrompter
	sides []string
	at    []int
}

func (w *warnRecorder) onWarn(name string) {
	w.sides = append(w.sides, name)
	w.at = append(w.at, len(w.p.prompts))
}

func TestPrepareClientsBothPrompted(t *testing.T) {
	// the same user on both sides, still two prompts
	p := &fakePrompter{terminal: true, answers: []string{"src-pass", "dst-pass"}}
	w := &warnRecorder{p: p}

	srcOpts, dstOpts, err := prepareClients(
		srcSide("mongodb://repl@s1:27017/?authSource=admin", false),
		dstSide("mongodb://repl@d1:27017/?authSource=admin", false), p, w.onWarn)

	require.NoError(t, err)
	require.Len(t, p.prompts, 2, "a password prompt for each side")
	assert.Contains(t, p.prompts[0], "repl@s1:27017", "first prompt: source host")
	assert.Contains(t, p.prompts[0], "source", "first prompt: source")
	assert.Contains(t, p.prompts[1], "repl@d1:27017", "second prompt: target host")
	assert.Contains(t, p.prompts[1], "target", "second prompt: target")
	assert.Equal(t, "src-pass", srcOpts.Auth.Password, "source password")
	assert.Equal(t, "dst-pass", dstOpts.Auth.Password, "target password")
	assert.Empty(t, w.sides, "passwords from the terminal: no WARN")
}

func TestPrepareClientsMixed(t *testing.T) {
	// source: the password in the URI from the environment; target: from the terminal
	p := &fakePrompter{terminal: true, answers: []string{"dst-pass"}}
	w := &warnRecorder{p: p}

	srcOpts, dstOpts, err := prepareClients(
		srcSide("mongodb://repl:src-pass@s1/", false),
		dstSide("mongodb://repl@d1/", false), p, w.onWarn)

	require.NoError(t, err)
	require.Len(t, p.prompts, 1, "password prompt for the target only")
	assert.Contains(t, p.prompts[0], "target", "prompt: target")
	assert.Equal(t, "src-pass", srcOpts.Auth.Password, "source password from the URI")
	assert.Equal(t, "dst-pass", dstOpts.Auth.Password, "target password from the terminal")
	assert.Empty(t, w.sides, "password from the environment: no WARN")
}

func TestPrepareClientsWarnBeforeDstPrompt(t *testing.T) {
	p := &fakePrompter{terminal: true, answers: []string{"dst-pass"}}
	w := &warnRecorder{p: p}

	_, dstOpts, err := prepareClients(
		srcSide("mongodb://repl:src-pass@s1/", true),
		dstSide("mongodb://repl@d1/", false), p, w.onWarn)

	require.NoError(t, err)
	assert.Equal(t, []string{"source"}, w.sides, "WARN for the source only")
	assert.Equal(t, []int{0}, w.at, "WARN for the source comes before the target password prompt")
	assert.Equal(t, "dst-pass", dstOpts.Auth.Password, "target password from the terminal")
}

func TestPrepareClientsWarnBothSides(t *testing.T) {
	p := &fakePrompter{terminal: true}
	w := &warnRecorder{p: p}

	_, _, err := prepareClients(
		srcSide("mongodb://repl:a@s1/", true),
		dstSide("mongodb://repl:b@d1/", true), p, w.onWarn)

	require.NoError(t, err)
	assert.Equal(t, []string{"source", "target"}, w.sides, "WARN for both sides")
	assert.Empty(t, p.prompts, "passwords from the URI: no prompt")
}

func TestPrepareClientsErrors(t *testing.T) {
	t.Run("source error: no prompt for the target", func(t *testing.T) {
		p := &fakePrompter{terminal: true, answers: []string{""}}
		w := &warnRecorder{p: p}

		srcOpts, dstOpts, err := prepareClients(
			srcSide("mongodb://repl@s1/", false),
			dstSide("mongodb://repl@d1/", false), p, w.onWarn)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "source", "error names the side")
		assert.Nil(t, srcOpts, "no source options")
		assert.Nil(t, dstOpts, "no target options")
		require.Len(t, p.prompts, 1, "one password prompt")
		assert.Contains(t, p.prompts[0], "source", "prompt: source")
	})
	t.Run("target URI error comes before the source password prompt", func(t *testing.T) {
		p := &fakePrompter{terminal: true, answers: []string{"src-pass"}}
		w := &warnRecorder{p: p}

		srcOpts, dstOpts, err := prepareClients(
			srcSide("mongodb://repl:a@s1/", true),
			dstSide("mongodb://h1/?connectTimeoutMS=abc", false), p, w.onWarn)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "target", "error names the side")
		assert.Nil(t, srcOpts, "no source options")
		assert.Nil(t, dstOpts, "no target options")
		assert.Empty(t, p.prompts, "the program did not ask for a password")
		assert.Empty(t, w.sides, "no WARN")
	})
	t.Run("target password error", func(t *testing.T) {
		p := &fakePrompter{terminal: true, answers: []string{"src-pass", ""}}
		w := &warnRecorder{p: p}

		srcOpts, dstOpts, err := prepareClients(
			srcSide("mongodb://repl@s1/", false),
			dstSide("mongodb://repl@d1/", false), p, w.onWarn)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "target", "error names the side")
		assert.Nil(t, srcOpts, "no source options")
		assert.Nil(t, dstOpts, "no target options")
		assert.Len(t, p.prompts, 2, "a password prompt for each side")
	})
}

func TestMayHavePassword(t *testing.T) {
	cases := []struct {
		name string
		uri  string
		want bool
	}{
		{"/ in the password", "mongodb://repl:a/b@h1/", true},
		{"password", "mongodb://repl:a@h1/", true},
		{"user name only", "mongodb://repl@h1:27017/", false},
		{"without a user name", "mongodb://h1:27017/?replicaSet=rs8", false},
		{"without ://: the whole string is checked", "mongodb:repl:a@h1/", true},
		{":// not at the beginning is not a scheme", "mongodb:repl:a@h1://bad", true},
		{":// in the password", "mongodb://repl:a://b@h1/", true},
		{"without :// and without a user name", "mongodb:h1/", false},
		{"not a URI", "garbage", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, mayHavePassword(c.uri), "the URI may contain a password")
		})
	}
}

func TestMechanism(t *testing.T) {
	cases := []struct{ name, uri, want string }{
		{"value in lower case", "mongodb://u@h/?authMechanism=scram-sha-256&authSource=admin", "SCRAM-SHA-256"},
		{"key in upper case", "mongodb://u@h/?authSource=$external&AUTHMECHANISM=PLAIN", "PLAIN"},
		{"authMechanismProperties only", "mongodb://u@h/?authMechanismProperties=SERVICE_NAME:x", ""},
		{"not set", "mongodb://u@h/", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, mechanism(c.uri), "authMechanism")
		})
	}
}
