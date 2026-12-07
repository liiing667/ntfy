package user

import (
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// TestTokenLifecycle_RevocationAndRetriedUsageBatch verifies the two invariants called out by the
// device-access scenario:
//
//   - a failed token-usage batch is retained and converges after the database recovers;
//   - revoking a token writes a checkable tombstone, and a late usage update cannot resurrect it.
func TestTokenLifecycle_RevocationAndRetriedUsageBatch(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "user.db")
	conf := &Config{
		DefaultAccess:       PermissionReadWrite,
		BcryptCost:          bcrypt.MinCost,
		QueueWriterInterval: time.Hour, // The test drives writes explicitly.
	}
	a, err := newTestSQLiteManager(filename, "", conf)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })

	require.NoError(t, a.AddUser("device-owner", "device-password", RoleUser, false))
	owner, err := a.User("device-owner")
	require.NoError(t, err)

	revokedDevice, err := a.CreateToken(owner.ID, "device-a", time.Now().Add(time.Hour), netip.MustParseAddr("127.0.0.1"), false)
	require.NoError(t, err)
	keptDevice, err := a.CreateToken(owner.ID, "device-b", time.Now().Add(time.Hour), netip.MustParseAddr("127.0.0.1"), false)
	require.NoError(t, err)

	// Inject one failing usage write by forcing every UPDATE on user_token to abort.
	_, err = testDB(a).Exec(`CREATE TRIGGER device_lifecycle_usage_fail
		BEFORE UPDATE ON user_token
		BEGIN
			SELECT RAISE(ABORT, 'injected usage write failure');
		END`)
	require.NoError(t, err)

	expectedUpdate := &TokenUpdate{
		LastAccess: time.Unix(1700000123, 0).UTC(),
		LastOrigin: netip.MustParseAddr("203.0.113.24"),
	}
	a.EnqueueTokenUpdate(keptDevice.Value, expectedUpdate)
	require.Error(t, a.writeTokenUpdateQueue())

	a.mu.Lock()
	_, batchRetained := a.tokenQueue[keptDevice.Value]
	a.mu.Unlock()
	require.True(t, batchRetained, "failed batch must be retained instead of being discarded")

	// The failed transaction did not partially update the token row.
	beforeRecovery, err := a.Token(owner.ID, keptDevice.Value)
	require.NoError(t, err)
	require.NotEqual(t, expectedUpdate.LastAccess.Unix(), beforeRecovery.LastAccess.Unix())

	// Recover the database writer and retry the retained batch.
	_, err = testDB(a).Exec(`DROP TRIGGER device_lifecycle_usage_fail`)
	require.NoError(t, err)
	require.NoError(t, a.writeTokenUpdateQueue())

	recovered, err := a.Token(owner.ID, keptDevice.Value)
	require.NoError(t, err)
	require.Equal(t, expectedUpdate.LastAccess.Unix(), recovered.LastAccess.Unix())
	require.Equal(t, expectedUpdate.LastOrigin, recovered.LastOrigin)

	// Revoke device A through the same transactional path as the management API.
	_, err = testDB(a).Exec(`UPDATE user_token SET last_access = ?, last_origin = ? WHERE token = ?`,
		int64(1700000000), "198.51.100.1", revokedDevice.Value)
	require.NoError(t, err)
	pendingA := &TokenUpdate{
		LastAccess: time.Unix(1700000456, 0).UTC(),
		LastOrigin: netip.MustParseAddr("203.0.113.45"),
	}
	a.EnqueueTokenUpdate(revokedDevice.Value, pendingA)
	revocation, err := a.RevokeToken(owner.ID, revokedDevice.Value, TokenRevocationInput{
		Reason:          "device lost; local lifecycle drill",
		RevokedByUserID: owner.ID,
		RevokedByToken:  keptDevice.Value,
	})
	require.NoError(t, err)
	require.Equal(t, "device-a", revocation.Label)
	require.Equal(t, "device lost; local lifecycle drill", revocation.Reason)
	require.Equal(t, hashToken(revokedDevice.Value), revocation.TokenHash)
	require.Equal(t, hashToken(keptDevice.Value), revocation.RevokedByTokenHash)
	require.Len(t, revocation.TokenPrefix, 12)
	require.Equal(t, pendingA.LastAccess.Unix(), revocation.LastAccess.Unix(), "revocation basis must use the pending real access")
	require.Equal(t, pendingA.LastOrigin, revocation.LastOrigin)

	activeTokens, err := a.Tokens(owner.ID)
	require.NoError(t, err)
	require.Len(t, activeTokens, 1)
	require.Equal(t, keptDevice.Value, activeTokens[0].Value)

	revocations, err := a.TokenRevocations(owner.ID)
	require.NoError(t, err)
	require.Len(t, revocations, 1)
	require.Equal(t, revocation.TokenHash, revocations[0].TokenHash)
	require.Equal(t, revocation.Reason, revocations[0].Reason)

	_, err = a.AuthenticateToken(revokedDevice.Value)
	require.ErrorIs(t, err, ErrUnauthenticated)

	// A late usage observation/audit batch for the old credential must be a no-op UPDATE, not an
	// upsert or resurrection. The token remains absent and authentication still fails.
	a.EnqueueTokenUpdate(revokedDevice.Value, &TokenUpdate{
		LastAccess: time.Now(),
		LastOrigin: netip.MustParseAddr("198.51.100.9"),
	})
	require.NoError(t, a.writeTokenUpdateQueue())

	activeTokens, err = a.Tokens(owner.ID)
	require.NoError(t, err)
	require.Len(t, activeTokens, 1)
	require.Equal(t, keptDevice.Value, activeTokens[0].Value)
	_, err = a.AuthenticateToken(revokedDevice.Value)
	require.ErrorIs(t, err, ErrUnauthenticated)

	// The tombstone is still the only revocation basis and is not converted into an active token.
	revocations, err = a.TokenRevocations(owner.ID)
	require.NoError(t, err)
	require.Len(t, revocations, 1)
	require.Equal(t, revocation.TokenHash, revocations[0].TokenHash)
}

// TestTokenLifecycle_CloseFlushesPendingBatch ensures graceful restart does not lose the
// coalesced latest usage observation.
func TestTokenLifecycle_CloseFlushesPendingBatch(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "user.db")
	conf := &Config{DefaultAccess: PermissionReadWrite, BcryptCost: bcrypt.MinCost}
	a, err := newTestSQLiteManager(filename, "", conf)
	require.NoError(t, err)
	require.NoError(t, a.AddUser("restart-owner", "pw", RoleUser, false))
	owner, err := a.User("restart-owner")
	require.NoError(t, err)
	token, err := a.CreateToken(owner.ID, "restart-device", time.Now().Add(time.Hour), netip.MustParseAddr("127.0.0.1"), false)
	require.NoError(t, err)

	want := &TokenUpdate{LastAccess: time.Unix(1700000777, 0).UTC(), LastOrigin: netip.MustParseAddr("203.0.113.77")}
	a.EnqueueTokenUpdate(token.Value, want)
	require.NoError(t, a.Close())

	reopened, err := newTestSQLiteManager(filename, "", conf)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Token(owner.ID, token.Value)
	require.NoError(t, err)
	require.Equal(t, want.LastAccess.Unix(), got.LastAccess.Unix())
	require.Equal(t, want.LastOrigin, got.LastOrigin)
}
