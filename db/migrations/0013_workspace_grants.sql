CREATE TABLE workspace_grants (
    profile TEXT NOT NULL,
    root TEXT NOT NULL,
    PRIMARY KEY (profile, root)
);
