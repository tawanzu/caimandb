package caimandb

import "testing"

// TestManageUsersGrant covers the new "manage_users" grantable action
// (acl.go, authorizeCreateUser/authorizeDropUser in hierarchy.go): a
// DEVELOPER or USER account with this grant in their own database can
// create and drop DEVELOPER/USER accounts there, without needing to be
// promoted to SUBADMIN (which would also hand them full read/write on
// every block in the database). Deliberately conservative: this grant
// can never create or drop SUBADMIN/ADMIN/ADMIN_GENERAL, no matter what
// -- that stays reserved to the fixed role hierarchy.
func TestManageUsersGrant(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const db = "manage_users_test_db"
	if err := e.CreateDB(db); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}

	// A plain DEVELOPER in this db, with no grant yet.
	if err := e.CreateUserWithOpts("dev1", "password123", CreateUserOpts{Role: RoleDeveloper, Database: db}); err != nil {
		t.Fatalf("creating dev1 failed: %v", err)
	}
	devSess := &Session{authUser: "dev1", authRole: RoleDeveloper, authDatabase: db}

	t.Run("without the grant, DEVELOPER cannot create users", func(t *testing.T) {
		opts := CreateUserOpts{Role: RoleUser, Database: db}
		if err := authorizeCreateUser(e, devSess, &opts); err == nil {
			t.Fatalf("expected an error creating a user without the manage_users grant, got nil")
		}
	})

	if err := e.GrantAccess("dev1", db, "*", []string{"manage_users"}, "test"); err != nil {
		t.Fatalf("GrantAccess failed: %v", err)
	}

	t.Run("with the grant, DEVELOPER can create a USER in the same db", func(t *testing.T) {
		opts := CreateUserOpts{Role: RoleUser, Database: db}
		if err := authorizeCreateUser(e, devSess, &opts); err != nil {
			t.Fatalf("authorizeCreateUser failed with the grant: %v", err)
		}
		if err := e.CreateUserWithOpts("granted_user1", "password123", opts); err != nil {
			t.Fatalf("CreateUserWithOpts failed: %v", err)
		}
	})

	t.Run("with the grant, DEVELOPER can create another DEVELOPER in the same db", func(t *testing.T) {
		opts := CreateUserOpts{Role: RoleDeveloper, Database: db}
		if err := authorizeCreateUser(e, devSess, &opts); err != nil {
			t.Fatalf("authorizeCreateUser failed with the grant: %v", err)
		}
	})

	t.Run("the grant never allows creating SUBADMIN, even with it held", func(t *testing.T) {
		opts := CreateUserOpts{Role: RoleSubadmin, Database: db}
		if err := authorizeCreateUser(e, devSess, &opts); err == nil {
			t.Fatalf("expected an error creating a SUBADMIN via the manage_users grant, got nil")
		}
	})

	t.Run("the grant never allows creating ADMIN or ADMIN_GENERAL", func(t *testing.T) {
		for _, role := range []string{RoleAdmin, RoleGeneralAdmin} {
			opts := CreateUserOpts{Role: role, Database: db}
			if err := authorizeCreateUser(e, devSess, &opts); err == nil {
				t.Fatalf("expected an error creating role %s via the manage_users grant, got nil", role)
			}
		}
	})

	t.Run("the grant does not extend to a different database", func(t *testing.T) {
		const otherDB = "manage_users_other_db"
		if err := e.CreateDB(otherDB); err != nil {
			t.Fatalf("CreateDB failed: %v", err)
		}
		opts := CreateUserOpts{Role: RoleUser, Database: otherDB}
		if err := authorizeCreateUser(e, devSess, &opts); err == nil {
			t.Fatalf("expected an error creating a user in a different database via the manage_users grant, got nil")
		}
	})

	t.Run("DROP USER: with the grant, DEVELOPER can drop a USER/DEVELOPER in the same db", func(t *testing.T) {
		target, ok := e.GetUserByUsername("granted_user1")
		if !ok {
			t.Fatalf("granted_user1 not found")
		}
		if err := authorizeDropUser(e, devSess, target); err != nil {
			t.Fatalf("authorizeDropUser failed with the grant: %v", err)
		}
	})

	t.Run("DROP USER: the grant never allows dropping a SUBADMIN", func(t *testing.T) {
		if err := e.CreateUserWithOpts("sub1", "password123", CreateUserOpts{Role: RoleSubadmin, Database: db}); err != nil {
			t.Fatalf("creating sub1 failed: %v", err)
		}
		target, ok := e.GetUserByUsername("sub1")
		if !ok {
			t.Fatalf("sub1 not found")
		}
		if err := authorizeDropUser(e, devSess, target); err == nil {
			t.Fatalf("expected an error dropping a SUBADMIN via the manage_users grant, got nil")
		}
	})

	t.Run("revoking the grant removes the capability again", func(t *testing.T) {
		if err := e.RevokeAccess("dev1", db, "*", []string{"manage_users"}); err != nil {
			t.Fatalf("RevokeAccess failed: %v", err)
		}
		opts := CreateUserOpts{Role: RoleUser, Database: db}
		if err := authorizeCreateUser(e, devSess, &opts); err == nil {
			t.Fatalf("expected an error creating a user after the grant was revoked, got nil")
		}
	})

	t.Run("nil eng fails closed instead of panicking or allowing", func(t *testing.T) {
		if err := e.GrantAccess("dev1", db, "*", []string{"manage_users"}, "test"); err != nil {
			t.Fatalf("GrantAccess failed: %v", err)
		}
		opts := CreateUserOpts{Role: RoleUser, Database: db}
		if err := authorizeCreateUser(nil, devSess, &opts); err == nil {
			t.Fatalf("expected authorizeCreateUser(nil, ...) to fail closed, got nil error")
		}
	})
}
