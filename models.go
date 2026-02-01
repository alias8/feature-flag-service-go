package main

import "time"

type Organization struct {
	OrgID     string    `gorm:"type:uuid;primaryKey"`
	Name      string    `gorm:"not null"`
	CreatedAt time.Time `gorm:"autoCreateTime"`

	// Has many relationships
	ApiKeys []ApiKey `gorm:"foreignKey:OrgID"`
	Flags   []Flag   `gorm:"foreignKey:OrgID"`
}

type ApiKey struct {
	ID        string    `gorm:"type:uuid;primaryKey;default:gen_random_uuid()"`
	Token     string    `gorm:"unique;not null"`
	OrgID     string    `gorm:"type:uuid;not null"`
	CreatedAt time.Time `gorm:"autoCreateTime"`

	// Belongs to relationship
	Organization Organization `gorm:"foreignKey:OrgID;references:OrgID"`
}

type Flag struct {
	ID        string    `gorm:"type:uuid;primaryKey;default:gen_random_uuid()"`
	Name      string    `gorm:"not null;uniqueIndex:idx_org_name"`
	Enabled   bool      `gorm:"not null"`
	OrgID     string    `gorm:"type:uuid;not null;uniqueIndex:idx_org_name"`
	CreatedAt time.Time `gorm:"autoCreateTime"`

	// Belongs to relationship
	Organization Organization `gorm:"foreignKey:OrgID;references:OrgID"`
}

type FlagData struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

type PutEventData struct {
	OrgId string     `json:"orgId"`
	Flags []FlagData `json:"flags"`
}

type PatchEventData struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}
