package main

import (
	"net/url"
	"strings"
)

// maskURI replaces the password in a URI with xxxxx. The parsing is by strings, not by url.Parse:
// net/url may fail to parse a multi-host URI (h1:27017,h2:27017). We look for the userinfo up to
// the first "/": the driver allows "?" in the password, but not "/".
func maskURI(uri string) string {
	start := schemeEnd(uri)
	if start < 0 {
		return uri
	}
	rest := uri[start:]
	end := strings.IndexByte(rest, '/')
	if end < 0 {
		end = len(rest)
	}
	at := strings.LastIndex(rest[:end], "@")
	if at < 0 {
		return uri
	}
	colon := strings.Index(rest[:at], ":")
	if colon < 0 {
		return uri
	}
	return uri[:start+colon+1] + "xxxxx" + uri[start+at:]
}

// schemeEnd is the index after "<scheme>://" at the start of the URI, -1 means there is no scheme.
// A "://" further in the string (mongodb:u:pw@h://x) is not considered a scheme: otherwise the
// password before it would not be looked for.
func schemeEnd(uri string) int {
	i := strings.Index(uri, "://")
	if i <= 0 {
		return -1
	}
	for _, r := range uri[:i] {
		switch {
		case 'a' <= r && r <= 'z', 'A' <= r && r <= 'Z', '0' <= r && r <= '9', strings.ContainsRune("+-.", r):
		default:
			return -1
		}
	}
	return i + len("://")
}

// secretOptions are the URI parameters (keys in lower case) whose values are secret.
var secretOptions = map[string]bool{
	"tlscertificatekeyfilepassword":   true,
	"sslclientcertificatekeypassword": true,
	"authmechanismproperties":         true, // AWS_SESSION_TOKEN:...
}

// maskOptions replaces the values of the secret URI parameters with xxxxx. The driver takes the
// query after the first "?" and splits the pairs only by "&" and ";": a "?" in a value is a part of
// the value. The first "?" of the query cannot be found by strings ("?" is allowed in the user name
// too), so we split by "&" and ";", and look for the key at the start of a pair and after each "?"
// in it (maskPair).
func maskOptions(uri string) string {
	var b strings.Builder
	for {
		i := strings.IndexAny(uri, "&;")
		if i < 0 {
			b.WriteString(maskPair(uri))
			return b.String()
		}
		b.WriteString(maskPair(uri[:i]))
		b.WriteByte(uri[i])
		uri = uri[i+1:]
	}
}

// maskPair masks, to the end of the pair, the value of the first secret key found at its start or
// after a "?" (tlsCertificateKeyFilePassword=a?b has the value "a?b").
func maskPair(pair string) string {
	for start := 0; ; {
		if key, _, ok := strings.Cut(pair[start:], "="); ok && secretKey(key) {
			return pair[:start] + key + "=xxxxx"
		}
		q := strings.IndexByte(pair[start:], '?')
		if q < 0 {
			return pair
		}
		start += q + 1
	}
}

// secretKey reports whether key is the key of a secret parameter. We compare after unescape: the
// driver accepts an escaped key too. A key that cannot be parsed is considered secret.
func secretKey(key string) bool {
	k, err := url.QueryUnescape(key)
	return err != nil || secretOptions[strings.ToLower(k)]
}

// shownURI is a URI for output without parsing by the driver: with the password and the secret
// parameters masked. false means it must not be printed: maskURI did not find the password of an
// invalid URI (an unescaped "/") or did not find all of it (unescaped "@" and "/":
// mongodb://u:p@x/Secret@h/ has the tail "x/Secret"). A valid URI with a password does not need an
// extra "@" after the scheme; a false positive only hides the URI.
func shownURI(uri string) (string, bool) {
	userMasked := maskURI(uri)
	masked := maskOptions(userMasked)
	if userMasked == uri {
		return masked, !mayHavePassword(uri)
	}
	return masked, strings.Count(userMasked[schemeEnd(userMasked):], "@") == 1
}

// logURI is a URI for the log before it is parsed: with the secrets masked, and if the password may
// stay in the text (an invalid URI), it does not print the URI at all.
func logURI(uri string) string {
	if shown, ok := shownURI(uri); ok {
		return shown
	}
	return "(hidden: it may contain a password)"
}
