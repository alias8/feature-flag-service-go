CREATE TABLE organizations
(
    org_id     UUID PRIMARY KEY,
    name       VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE api_keys
(
    id         UUID PRIMARY KEY,
    token      VARCHAR(255) NOT NULL UNIQUE,
    org_id     UUID         NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    FOREIGN KEY (org_id) REFERENCES organizations (org_id)
);

CREATE TABLE flags
(
    id         UUID PRIMARY KEY,
    name       VARCHAR(255) NOT NULL,
    enabled      BOOLEAN      NOT NULL,
    org_id     UUID         NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    FOREIGN KEY (org_id) REFERENCES organizations (org_id),
    UNIQUE (org_id, name)
);