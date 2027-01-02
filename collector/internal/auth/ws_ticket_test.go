package auth

import (
	"errors"
	"testing"
	"time"
)

func TestWebSocketTicketStore_NarrowsUnscopedAdminContext(t *testing.T) {
	tickets := NewWebSocketTicketStore(30 * time.Second)
	adminAC := &AuthContext{
		OrgID:                "org-1",
		ProjectID:            "proj-1",
		APIKeyID:             "kadmin1",
		KeyKind:              KeyKindSecret,
		Roles:                []Role{RoleProjectAdmin},
		Permissions:          ExpandRoles([]Role{RoleProjectAdmin}),
		AllowedEnvs:          []string{"prod"},
		AllowedServices:      []string{"checkout-api"},
		AllowedOrigins:       []string{"https://app.example.test"},
		AllowedIPs:           []string{"10.0.0.0/8"},
		MaxRequestsPerMinute: 120,
	}

	token, _, err := tickets.Issue(adminAC, "default", "prod")
	if err != nil {
		t.Fatalf("Issue returned unexpected error: %v", err)
	}

	redeemed, ok := tickets.Redeem(token, "default", "prod")
	if !ok {
		t.Fatal("Redeem returned ok=false, want true")
	}

	if len(redeemed.Roles) != 0 {
		t.Errorf("redeemed.Roles = %v, want empty", redeemed.Roles)
	}
	if len(redeemed.Permissions) != 1 || !redeemed.Permissions[PermEventsRead] {
		t.Errorf("redeemed.Permissions = %v, want only %q", redeemed.Permissions, PermEventsRead)
	}
	if redeemed.HasPermission(PermProjectAdmin) || redeemed.HasPermission(PermEventsDelete) || redeemed.HasPermission(PermSchemaWrite) {
		t.Errorf("redeemed context retained elevated permissions: %v", redeemed.Permissions)
	}
	if len(redeemed.CollectorGrants) != 0 {
		t.Errorf("redeemed.CollectorGrants = %+v, want empty for unscoped principal", redeemed.CollectorGrants)
	}
	if redeemed.APIKeyID != "kadmin1" || redeemed.OrgID != "org-1" || redeemed.ProjectID != "proj-1" {
		t.Errorf("redeemed identity fields altered: %+v", redeemed)
	}
	if len(redeemed.AllowedEnvs) != 1 || redeemed.AllowedEnvs[0] != "prod" {
		t.Errorf("redeemed.AllowedEnvs = %v, want [prod]", redeemed.AllowedEnvs)
	}
	if len(redeemed.AllowedServices) != 1 || redeemed.AllowedServices[0] != "checkout-api" {
		t.Errorf("redeemed.AllowedServices = %v, want [checkout-api]", redeemed.AllowedServices)
	}
	if len(redeemed.AllowedOrigins) != 1 || redeemed.AllowedOrigins[0] != "https://app.example.test" {
		t.Errorf("redeemed.AllowedOrigins = %v, want [https://app.example.test]", redeemed.AllowedOrigins)
	}
	if len(redeemed.AllowedIPs) != 1 || redeemed.AllowedIPs[0] != "10.0.0.0/8" {
		t.Errorf("redeemed.AllowedIPs = %v, want [10.0.0.0/8]", redeemed.AllowedIPs)
	}
	if redeemed.MaxRequestsPerMinute != 120 {
		t.Errorf("redeemed.MaxRequestsPerMinute = %d, want 120", redeemed.MaxRequestsPerMinute)
	}

	// Original AuthContext must not be mutated.
	if len(adminAC.Roles) != 1 || adminAC.Roles[0] != RoleProjectAdmin || !adminAC.HasPermission(PermProjectAdmin) {
		t.Errorf("original AuthContext was mutated: %+v", adminAC)
	}
}

func TestWebSocketTicketStore_NarrowsCollectorGrants(t *testing.T) {
	tickets := NewWebSocketTicketStore(30 * time.Second)
	scopedAdmin := &AuthContext{
		APIKeyID:    "kscoped1",
		KeyKind:     KeyKindSecret,
		Roles:       []Role{RoleProjectAdmin},
		Permissions: ExpandRoles([]Role{RoleProjectAdmin}),
		CollectorGrants: []CollectorGrant{
			{
				Collector:    "orders",
				Environments: []string{"prod", "staging"},
				Permissions: map[Permission]bool{
					PermEventsRead:   true,
					PermEventsWrite:  true,
					PermEventsDelete: true,
					PermProjectAdmin: true,
				},
			},
			{
				Collector:    "payments",
				Environments: []string{"prod"},
				Permissions: map[Permission]bool{
					PermEventsRead: true,
				},
			},
		},
	}

	token, _, err := tickets.Issue(scopedAdmin, "orders", "prod")
	if err != nil {
		t.Fatalf("Issue returned unexpected error: %v", err)
	}

	redeemed, ok := tickets.Redeem(token, "orders", "prod")
	if !ok {
		t.Fatal("Redeem returned ok=false, want true")
	}

	if len(redeemed.Roles) != 0 {
		t.Errorf("redeemed.Roles = %v, want empty", redeemed.Roles)
	}
	if len(redeemed.Permissions) != 1 || !redeemed.Permissions[PermEventsRead] {
		t.Errorf("redeemed.Permissions = %v, want only %q", redeemed.Permissions, PermEventsRead)
	}
	if len(redeemed.CollectorGrants) != 1 {
		t.Fatalf("len(redeemed.CollectorGrants) = %d, want 1", len(redeemed.CollectorGrants))
	}
	grant := redeemed.CollectorGrants[0]
	if grant.Collector != "orders" {
		t.Errorf("grant.Collector = %q, want %q", grant.Collector, "orders")
	}
	if len(grant.Environments) != 1 || grant.Environments[0] != "prod" {
		t.Errorf("grant.Environments = %v, want [prod]", grant.Environments)
	}
	if len(grant.Permissions) != 1 || !grant.Permissions[PermEventsRead] {
		t.Errorf("grant.Permissions = %v, want only %q", grant.Permissions, PermEventsRead)
	}
	if !redeemed.AuthorizesCollector("orders", "prod", PermEventsRead) {
		t.Error("expected redeemed context to authorize orders/prod events:read")
	}
	if redeemed.AuthorizesCollector("orders", "prod", PermProjectAdmin) {
		t.Error("redeemed context must not authorize project:admin")
	}
	if redeemed.AuthorizesCollector("orders", "staging", PermEventsRead) {
		t.Error("redeemed context must not authorize unbound environment staging")
	}
	if redeemed.AuthorizesCollector("payments", "prod", PermEventsRead) {
		t.Error("redeemed context must not authorize unbound collector payments")
	}
}

func TestWebSocketTicketStore_IssueRejectsUnauthorizedCallers(t *testing.T) {
	tickets := NewWebSocketTicketStore(30 * time.Second)

	tests := []struct {
		name        string
		ac          *AuthContext
		collector   string
		environment string
	}{
		{
			name: "ingest role lacks events:read",
			ac: &AuthContext{
				APIKeyID:    "kingest",
				Roles:       []Role{RoleIngestServer},
				Permissions: ExpandRoles([]Role{RoleIngestServer}),
			},
			collector:   "default",
			environment: "prod",
		},
		{
			name: "legacy logs admin role lacks events:read",
			ac: &AuthContext{
				APIKeyID:    "klogsadmin",
				Roles:       []Role{RoleAdmin},
				Permissions: ExpandRoles([]Role{RoleAdmin}),
			},
			collector:   "default",
			environment: "prod",
		},
		{
			name: "unscoped caller with disallowed environment",
			ac: &AuthContext{
				APIKeyID:    "kread",
				Roles:       []Role{RoleProjectReadonly},
				Permissions: ExpandRoles([]Role{RoleProjectReadonly}),
				AllowedEnvs: []string{"prod"},
			},
			collector:   "default",
			environment: "staging",
		},
		{
			name: "scoped caller requesting different collector",
			ac: &AuthContext{
				APIKeyID:    "kscoped",
				Roles:       []Role{RoleProjectReadonly},
				Permissions: ExpandRoles([]Role{RoleProjectReadonly}),
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"prod"},
					Permissions:  map[Permission]bool{PermEventsRead: true},
				}},
			},
			collector:   "payments",
			environment: "prod",
		},
		{
			name: "scoped caller requesting different environment",
			ac: &AuthContext{
				APIKeyID:    "kscoped",
				Roles:       []Role{RoleProjectReadonly},
				Permissions: ExpandRoles([]Role{RoleProjectReadonly}),
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"prod"},
					Permissions:  map[Permission]bool{PermEventsRead: true},
				}},
			},
			collector:   "orders",
			environment: "staging",
		},
		{
			name: "scoped caller with write-only collector grant",
			ac: &AuthContext{
				APIKeyID:    "kscopedwrite",
				Roles:       []Role{RoleProjectAdmin},
				Permissions: ExpandRoles([]Role{RoleProjectAdmin}),
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"prod"},
					Permissions:  map[Permission]bool{PermEventsWrite: true},
				}},
			},
			collector:   "orders",
			environment: "prod",
		},
		{
			name: "scoped caller with empty environment",
			ac: &AuthContext{
				APIKeyID:    "kscoped",
				Roles:       []Role{RoleProjectReadonly},
				Permissions: ExpandRoles([]Role{RoleProjectReadonly}),
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"prod"},
					Permissions:  map[Permission]bool{PermEventsRead: true},
				}},
			},
			collector:   "orders",
			environment: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			token, _, err := tickets.Issue(tc.ac, tc.collector, tc.environment)
			if !errors.Is(err, ErrWebSocketTicketForbidden) {
				t.Fatalf("Issue err = %v, want %v (token=%q)", err, ErrWebSocketTicketForbidden, token)
			}
			if token != "" {
				t.Fatalf("expected empty token on error, got %q", token)
			}
		})
	}
}
