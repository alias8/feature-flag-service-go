package main

import "fmt"

func seedData() {
	// Organization 1
	org1 := Organization{
		OrgID: "550e8400-e29b-41d4-a716-446655440000",
		Name:  "Test Org 1",
	}
	db.FirstOrCreate(&org1, Organization{OrgID: org1.OrgID})

	apiKey1 := ApiKey{
		ID:    "660e8400-e29b-41d4-a716-446655440000",
		Token: "test-token-1",
		OrgID: org1.OrgID,
	}
	db.FirstOrCreate(&apiKey1, ApiKey{Token: apiKey1.Token})

	db.FirstOrCreate(&Flag{Name: "darkMode", Enabled: true, OrgID: org1.OrgID}, Flag{OrgID: org1.OrgID, Name: "darkMode"})
	db.FirstOrCreate(&Flag{Name: "betaFeatures", Enabled: false, OrgID: org1.OrgID}, Flag{OrgID: org1.OrgID, Name: "betaFeatures"})

	// Organization 2
	org2 := Organization{
		OrgID: "550e8400-e29b-41d4-a716-446655440001",
		Name:  "Test Org 2",
	}
	db.FirstOrCreate(&org2, Organization{OrgID: org2.OrgID})

	apiKey2 := ApiKey{
		ID:    "660e8400-e29b-41d4-a716-446655440001",
		Token: "test-token-2",
		OrgID: org2.OrgID,
	}
	db.FirstOrCreate(&apiKey2, ApiKey{Token: apiKey2.Token})

	db.FirstOrCreate(&Flag{Name: "newUI", Enabled: true, OrgID: org2.OrgID}, Flag{OrgID: org2.OrgID, Name: "newUI"})
	db.FirstOrCreate(&Flag{Name: "analytics", Enabled: true, OrgID: org2.OrgID}, Flag{OrgID: org2.OrgID, Name: "analytics"})

	fmt.Println("Seed data ready")
}
