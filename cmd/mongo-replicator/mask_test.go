package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMaskURI(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"with a password", "mongodb://user:secret@h1:27017/db?replicaSet=rs8", "mongodb://user:xxxxx@h1:27017/db?replicaSet=rs8"},
		{"without userinfo", "mongodb://h1:27017/?replicaSet=rs8", "mongodb://h1:27017/?replicaSet=rs8"},
		{"user only", "mongodb://user@h1:27017/", "mongodb://user@h1:27017/"},
		{"multi-host", "mongodb://u:p@h1:27017,h2:27017/admin?replicaSet=x", "mongodb://u:xxxxx@h1:27017,h2:27017/admin?replicaSet=x"},
		{"multi-host without / before ?", "mongodb://u:p@h1,h2?replicaSet=x", "mongodb://u:xxxxx@h1,h2?replicaSet=x"},
		{"srv", "mongodb+srv://u:p@cluster.example.com/?tls=true", "mongodb+srv://u:xxxxx@cluster.example.com/?tls=true"},
		{"percent-encoding", "mongodb://u%40x:p%40%3Ass@h1/", "mongodb://u%40x:xxxxx@h1/"},
		{"raw @ in the password", "mongodb://u:p@ss@h1/", "mongodb://u:xxxxx@h1/"},
		{"? in the password", "mongodb://u:p?ss@h1/", "mongodb://u:xxxxx@h1/"},
		{"@ in the query", "mongodb://h1/?authSource=a@b", "mongodb://h1/?authSource=a@b"},
		{"without a host", "mongodb://u:p@", "mongodb://u:xxxxx@"},
		{":// not at the beginning", "mongodb:u:p@h1://x:y@h2/", "mongodb:u:p@h1://x:y@h2/"},
		{"scheme with an invalid character", "mongo db://u:p@h1/", "mongo db://u:p@h1/"},
		{"not a URI", "garbage", "garbage"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, maskURI(c.in))
		})
	}
}

func TestLogURI(t *testing.T) {
	const hidden = "(hidden: it may contain a password)"
	cases := []struct{ name, in, want string }{
		{"password is masked", "mongodb://u:Secret@h1/", "mongodb://u:xxxxx@h1/"},
		{"user only", "mongodb://u@h1:27017/", "mongodb://u@h1:27017/"},
		{"not a URI", "garbage", "garbage"},
		{"unescaped / in the password", "mongodb://u:Secret/x@h1/", hidden},
		{"without ://", "mongodb:u:Secret@h1/", hidden},
		{":// after the password", "mongodb:u:Secret@h1://bad", hidden},
		{":// after the password and userinfo after it", "mongodb:u:Secret@h1://x:y@h2/", hidden},
		// maskURI masks only the start of the password
		{"unescaped @ and / in the password", "mongodb://u:prefix@x/Secret@h/?connectTimeoutMS=bad", hidden},
		{"unescaped @ in the user name", "mongodb://u@x:Secret@h1/", hidden},
		{"@ in the query without a password", "mongodb://h1/?authSource=a@b", "mongodb://h1/?authSource=a@b"},
		{"password and a secret in the query", "mongodb://u:Secret@h1/?tls=true&tlsCertificateKeyFilePassword=Secret",
			"mongodb://u:xxxxx@h1/?tls=true&tlsCertificateKeyFilePassword=xxxxx"},
		{"secret in the query without ://", "mongodb:h1/?tlsCertificateKeyFilePassword=Secret",
			"mongodb:h1/?tlsCertificateKeyFilePassword=xxxxx"},
		{"? in the secret value", "mongodb://u:Secret@h1/?tlsCertificateKeyFilePassword=alpha?Secret",
			"mongodb://u:xxxxx@h1/?tlsCertificateKeyFilePassword=xxxxx"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, logURI(c.in))
		})
	}
}

func TestMaskOptions(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"tls", "mongodb://h1/?tlsCertificateKeyFilePassword=Secret&tls=true",
			"mongodb://h1/?tlsCertificateKeyFilePassword=xxxxx&tls=true"},
		{"ssl, letter case", "mongodb://h1/?SSLClientCertificateKeyPassword=Secret",
			"mongodb://h1/?SSLClientCertificateKeyPassword=xxxxx"},
		{"aws, separator ;", "mongodb://h1/?authMechanism=MONGODB-AWS;authMechanismProperties=AWS_SESSION_TOKEN:Secret",
			"mongodb://h1/?authMechanism=MONGODB-AWS;authMechanismProperties=xxxxx"},
		{"escaped key", "mongodb://h1/?tlsCertificateKeyFilePassw%6Frd=Secret",
			"mongodb://h1/?tlsCertificateKeyFilePassw%6Frd=xxxxx"},
		{"unparsable key", "mongodb://h1/?tls%zz=Secret", "mongodb://h1/?tls%zz=xxxxx"},
		{"empty value", "mongodb://h1/?tlsCertificateKeyFilePassword=", "mongodb://h1/?tlsCertificateKeyFilePassword=xxxxx"},
		{"? in the value", "mongodb://h1/?tlsCertificateKeyFilePassword=alpha?Secret&tls=true",
			"mongodb://h1/?tlsCertificateKeyFilePassword=xxxxx&tls=true"},
		{"? in the value after ;", "mongodb://h1/?tls=true;authMechanismProperties=AWS_SESSION_TOKEN:a?Secret",
			"mongodb://h1/?tls=true;authMechanismProperties=xxxxx"},
		{"? in the user name", "mongodb://us?er@h1/?tlsCertificateKeyFilePassword=a?Secret",
			"mongodb://us?er@h1/?tlsCertificateKeyFilePassword=xxxxx"},
		{"without secrets", "mongodb://h1/db?replicaSet=rs&authSource=a@b", "mongodb://h1/db?replicaSet=rs&authSource=a@b"},
		{"not a URI", "garbage", "garbage"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, maskOptions(c.in))
		})
	}
}
