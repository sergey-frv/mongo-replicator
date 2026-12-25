//go:build integration

package main

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// A password from the terminal reaches the authentication, a wrong one gives isAuthFailed. mongod
// in compose runs without --auth, but it checks the credentials passed by a client.
func TestIntegrationPromptedPasswordAuth(t *testing.T) {
	ctx := context.Background()
	srcURI := os.Getenv("IT_SRC_URI")
	require.NotEmpty(t, srcURI, "IT_SRC_URI is not set: run integration tests with make test-integration")
	const user, pwd = "it_prompt_user", "it-Pr0mpt-pass"
	createUser(ctx, t, srcURI, user, pwd)
	uri := strings.Replace(srcURI, "://", "://"+user+"@", 1) + "&authSource=admin"

	okErr := promptAndConnect(ctx, t, uri, pwd)
	wrongErr := promptAndConnect(ctx, t, uri, "wrong-pass")

	require.NoError(t, okErr, "correct password from the terminal")
	require.Error(t, wrongErr, "wrong password from the terminal")
	assert.True(t, isAuthFailed(wrongErr), "authentication error: %v", wrongErr)
	assert.NotContains(t, wrongErr.Error(), "wrong-pass", "no password in the error text")
}

// createUser creates a user without roles in admin; after the test it is deleted.
func createUser(ctx context.Context, t *testing.T, uri, user, pwd string) {
	t.Helper()
	admin, err := connect(ctx, mongoopts.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(ctx) })
	db := admin.Database("admin")
	_ = db.RunCommand(ctx, bson.D{{Key: "dropUser", Value: user}}).Err() // from the previous run
	require.NoError(t, db.RunCommand(ctx, bson.D{
		{Key: "createUser", Value: user}, {Key: "pwd", Value: pwd}, {Key: "roles", Value: bson.A{}},
	}).Err())
	t.Cleanup(func() { _ = db.RunCommand(ctx, bson.D{{Key: "dropUser", Value: user}}).Err() })
}

// promptAndConnect gets the options with the password answer from the terminal and connects; it
// returns the connection error.
func promptAndConnect(ctx context.Context, t *testing.T, uri, answer string) error {
	t.Helper()
	p := &fakePrompter{terminal: true, answers: []string{answer}}
	opts, _, err := clientOptions(srcSide(uri, false), p)
	require.NoError(t, err)
	require.Len(t, p.prompts, 1, "one password prompt")
	c, err := connect(ctx, opts)
	if err == nil {
		_ = c.Disconnect(ctx)
	}
	return err
}
